//! Model request setup, streaming and settlement. No tool execution happens here.

use super::live::LiveFrame;
use super::{BackendFactory, Engine, control::Operation, persist_transition, turn_end_events};
use serde_json::Value;

use crate::provider::{Cancel, ChatBackend, Completion, Delta, ModelInfo, StreamSink};
use crate::session::{self, Call, Event, Finish, Outcome, Purpose, Seq, Session};
use crate::store::{Consumption, ProviderModelRow, Store};
use crate::{Error, Result};

pub(super) enum Step {
    Steered,
    Reply {
        assistant: Seq,
        calls: Vec<Call>,
        preempted: bool,
        images: bool,
    },
}

impl<F: BackendFactory> Engine<F> {
    pub(super) async fn request_reply(
        &self,
        journal: &mut Session,
        agent_id: &str,
        operation: Operation<'_>,
    ) -> Result<Step> {
        let config = journal.state().config().ok_or(Error::Invalid {
            seq: journal.last_seq(),
            reason: "configuration incomplete",
        })?;
        let (row, info) = self.model_row(journal)?;
        let mut snapshot = info.snapshot(row.id);
        if journal.state().format_version() == session::COMPLETED_FORMAT_VERSION {
            snapshot.max_output_tokens = snapshot
                .max_output_tokens
                .min(info.context_window / 4)
                .max(1);
        }
        let compiled = self
            .compile_reply_with_budget(
                journal,
                agent_id,
                &row,
                &info,
                snapshot.max_output_tokens,
                &operation.cancel,
            )
            .await?;
        let backend = self.factory.build(&row)?;
        let run = journal.state().run().expect("run is open");
        let context = journal.last_seq();
        let assistant = self.commit(
            journal,
            agent_id,
            Event::AssistantStart {
                run,
                purpose: Purpose::Reply,
                context,
                config,
                request: snapshot,
            },
        )?;
        let completed_items = journal.state().format_version() == session::COMPLETED_FORMAT_VERSION;
        let (result, text, reasoning) = if completed_items {
            self.capture_turn(
                journal.id(),
                assistant,
                &backend,
                compiled,
                operation.cancel.clone(),
            )
            .await
        } else {
            let result = self
                .stream_turn(
                    journal,
                    agent_id,
                    assistant,
                    &backend,
                    compiled,
                    operation.cancel.clone(),
                )
                .await;
            (result, String::new(), String::new())
        };
        let preempted = operation.finish();
        let completion = match result {
            Ok(completion) => completion,
            Err(error) => {
                let interrupted = matches!(error, Error::Cancelled);
                let status = if interrupted {
                    Outcome::Interrupted
                } else {
                    Outcome::Failed
                };
                let events = if completed_items {
                    vec![interrupted_assistant(
                        journal.state().format_version(),
                        assistant,
                        status,
                        text,
                    )]
                } else {
                    turn_end_events(journal.state(), status)
                };
                self.commit_batch(journal, agent_id, events, &[])?;
                return if interrupted && preempted {
                    Ok(Step::Steered)
                } else {
                    Err(error)
                };
            }
        };

        let validation = completion.validate();
        let status = if validation.is_ok() {
            Outcome::Completed
        } else {
            Outcome::Failed
        };
        let calls = if validation.is_ok() {
            completion.calls
        } else {
            Vec::new()
        };
        let end = journal.last_seq() + 1;
        let event = if completed_items {
            Event::AssistantFinished {
                assistant,
                status,
                finish: completion.finish,
                text,
                reasoning: if validation.is_ok() {
                    reasoning
                } else {
                    String::new()
                },
                calls: calls.clone(),
                response: completion.response,
            }
        } else {
            Event::AssistantEnd {
                assistant,
                status,
                finish: completion.finish,
                calls: calls.clone(),
                response: completion.response,
                elapsed_ms: None,
            }
        };
        let (usage, cost) = completion
            .usage
            .map(|report| usage_event(assistant, report, &info))
            .unzip();
        self.persist(
            journal,
            agent_id,
            std::iter::once(event).chain(usage),
            &[],
            cost,
        )?;
        if !completion.text.trim().is_empty() {
            let preview: String = completion.text.chars().take(280).collect();
            self.store
                .set_preview(agent_id, end, "assistant", &preview)?;
        }
        validation?;
        Ok(Step::Reply {
            assistant,
            calls,
            preempted,
            images: info.capabilities.images,
        })
    }

    /// Keep the bounded aggregate for settlement and publish deltas only to live readers.
    pub(super) async fn capture_turn<B: ChatBackend>(
        &self,
        session_id: &str,
        assistant: Seq,
        backend: &B,
        compiled: session::CompiledRequest,
        cancel: Cancel,
    ) -> (Result<Completion>, String, String) {
        let mut text = String::new();
        let mut reasoning = String::new();
        let mut over_limit = false;
        let sink = StreamSink::new(|delta| {
            if over_limit {
                return;
            }
            let (is_reasoning, chunk) = match delta {
                Delta::Text(chunk) => (false, chunk),
                Delta::Reasoning(chunk) => (true, chunk),
            };
            if text
                .len()
                .saturating_add(reasoning.len())
                .saturating_add(chunk.len())
                > self.limits.max_assistant_bytes
            {
                over_limit = true;
                cancel.cancel();
                return;
            }
            if is_reasoning {
                reasoning.push_str(&chunk);
            } else {
                text.push_str(&chunk);
            }
            // Bound bytes as well as the number of pending live frames.
            let mut rest = chunk.as_str();
            while !rest.is_empty() {
                let mut len = rest.len().min(4096);
                while !rest.is_char_boundary(len) {
                    len -= 1;
                }
                let chunk = rest[..len].to_owned();
                self.live.send(
                    session_id,
                    if is_reasoning {
                        LiveFrame::ThinkingDelta {
                            assistant,
                            text: chunk,
                        }
                    } else {
                        LiveFrame::AssistantDelta {
                            assistant,
                            text: chunk,
                        }
                    },
                );
                rest = &rest[len..];
            }
        });
        let mut result = backend.stream(compiled, sink, cancel.clone()).await;
        if over_limit {
            result = Err(Error::Limit {
                seq: assistant,
                which: "assistant bytes",
            });
        } else if let Ok(completion) = &mut result {
            // A custom backend must not turn unobserved output into durable context.
            completion.text.clone_from(&text);
            completion.reasoning.clone_from(&reasoning);
        }
        (result, text, reasoning)
    }

    /// Stream one assistant turn, journalling deltas as they arrive.
    ///
    /// Deltas are buffered (type switches and 2 KiB boundaries flush) so a fast provider
    /// does not turn into thousands of journal rows. The returned error is the provider's:
    /// the caller decides whether the turn ends `interrupted` or `failed`.
    pub(super) async fn stream_turn<B: ChatBackend>(
        &self,
        journal: &mut Session,
        agent_id: &str,
        assistant: Seq,
        backend: &B,
        compiled: session::CompiledRequest,
        cancel: Cancel,
    ) -> Result<Completion> {
        let mut streamed = StreamState::new(assistant);
        let mut stream_error: Option<Error> = None;
        let (result, flush) = {
            let sink = StreamSink::new(|delta| {
                if stream_error.is_none()
                    && let Err(error) = streamed.apply(journal, &self.store, agent_id, delta)
                {
                    stream_error = Some(error);
                }
            });
            let result = backend.stream(compiled, sink, cancel.clone()).await;
            let status = if stream_error.is_none()
                && result
                    .as_ref()
                    .is_ok_and(|completion| completion.validate().is_ok())
            {
                Outcome::Completed
            } else {
                Outcome::Interrupted
            };
            let flush = streamed.finish(journal, &self.store, agent_id, status);
            (result, flush)
        };
        // A journal write failure outranks the provider result: the log is the truth, and a
        // log we could not write must not be papered over.
        flush?;
        if let Some(error) = stream_error {
            return Err(error);
        }
        result
    }

    /// The provider row and its metadata, which every request needs.
    pub(super) fn model_row(&self, journal: &Session) -> Result<(ProviderModelRow, ModelInfo)> {
        let provider_model = journal
            .request_config()
            .provider_model
            .ok_or(Error::Invalid {
                seq: journal.last_seq(),
                reason: "configuration incomplete",
            })?;
        let row = self
            .store
            .get_provider_model(provider_model)?
            .ok_or(Error::NotFound)?;
        let info = ModelInfo::from_metadata(&row.metadata);
        Ok((row, info))
    }
}

/// Streamed text that has not reached the journal yet. Deltas are flushed on a type
/// change or once they are big enough, which keeps the write path quiet without losing
/// the interesting part of a cancellation.
struct StreamState {
    assistant: Seq,
    thinking: Option<Seq>,
    pending: Option<(bool, String)>,
}

impl StreamState {
    fn new(assistant: Seq) -> Self {
        StreamState {
            assistant,
            thinking: None,
            pending: None,
        }
    }

    fn apply(
        &mut self,
        journal: &mut Session,
        store: &Store,
        agent_id: &str,
        delta: Delta,
    ) -> Result<()> {
        let (reasoning, text) = match delta {
            Delta::Text(text) => (false, text),
            Delta::Reasoning(text) => (true, text),
        };
        if reasoning && self.thinking.is_none() {
            persist_transition(
                store,
                journal,
                agent_id,
                [Event::ThinkingStart {
                    assistant: self.assistant,
                    source: None,
                }],
                Consumption::AtTail(&[]),
                None,
            )?;
            self.thinking = Some(journal.last_seq());
        }
        if self
            .pending
            .as_ref()
            .is_some_and(|(kind, _)| *kind != reasoning)
        {
            self.flush(journal, store, agent_id)?;
        }
        let (_, pending) = self
            .pending
            .get_or_insert_with(|| (reasoning, String::new()));
        pending.push_str(&text);
        if pending.len() >= 2048 {
            self.flush(journal, store, agent_id)?;
        }
        Ok(())
    }

    fn flush(&mut self, journal: &mut Session, store: &Store, agent_id: &str) -> Result<()> {
        let Some((reasoning, text)) = self.pending.take() else {
            return Ok(());
        };
        if text.is_empty() {
            return Ok(());
        }
        let event = if reasoning {
            Event::ThinkingDelta {
                thinking: self.thinking.unwrap_or(self.assistant),
                text,
            }
        } else {
            Event::AssistantDelta {
                assistant: self.assistant,
                text,
            }
        };
        persist_transition(
            store,
            journal,
            agent_id,
            [event],
            Consumption::AtTail(&[]),
            None,
        )
    }

    fn finish(
        &mut self,
        journal: &mut Session,
        store: &Store,
        agent_id: &str,
        status: Outcome,
    ) -> Result<()> {
        self.flush(journal, store, agent_id)?;
        if let Some(thinking) = self.thinking.take() {
            persist_transition(
                store,
                journal,
                agent_id,
                [Event::ThinkingEnd {
                    thinking,
                    status,
                    elapsed_ms: None,
                }],
                Consumption::AtTail(&[]),
                None,
            )?;
        }
        Ok(())
    }
}

pub(super) fn usage_event(
    assistant: Seq,
    report: session::UsageReport,
    info: &ModelInfo,
) -> (Event, f64) {
    let cost = info.cost(&report);
    (
        Event::UsageReport {
            assistant,
            codec: "openai-completions".into(),
            report,
            raw: Value::Null,
        },
        cost,
    )
}

pub(super) fn interrupted_assistant(
    format: u32,
    assistant: Seq,
    status: Outcome,
    text: String,
) -> Event {
    if format == session::COMPLETED_FORMAT_VERSION {
        Event::AssistantFinished {
            assistant,
            status,
            finish: None,
            text,
            reasoning: String::new(),
            calls: Vec::new(),
            response: Default::default(),
        }
    } else {
        assistant_end(assistant, status, None)
    }
}

pub(super) fn assistant_end(assistant: Seq, status: Outcome, result: Option<&Completion>) -> Event {
    Event::AssistantEnd {
        assistant,
        status,
        finish: result
            .and_then(|c| c.finish)
            .filter(|finish| *finish != Finish::ToolCalls),
        calls: Vec::new(),
        response: result.map(|c| c.response.clone()).unwrap_or_default(),
        elapsed_ms: None,
    }
}
