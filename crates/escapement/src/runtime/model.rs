//! Model request setup, streaming and settlement. No tool execution happens here.

use super::live::LiveFrame;
use super::{BackendFactory, Engine, control::Operation};
use serde_json::Value;

use crate::provider::{Cancel, ChatBackend, Completion, Delta, ModelInfo, StreamSink};
use crate::session::{self, Call, Event, Outcome, Seq, Session};
use crate::store::ProviderModelRow;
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
        snapshot.max_output_tokens = snapshot
            .max_output_tokens
            .min(info.context_window / 4)
            .max(1);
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
                context,
                config,
                request: snapshot,
            },
        )?;
        let (result, text, reasoning) = self
            .capture_turn(
                journal.id(),
                assistant,
                &backend,
                compiled,
                operation.cancel.clone(),
            )
            .await;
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
                self.commit_batch(
                    journal,
                    agent_id,
                    [interrupted_assistant(assistant, status, text)],
                    &[],
                )?;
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
        let event = Event::AssistantFinished {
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

pub(super) fn interrupted_assistant(assistant: Seq, status: Outcome, text: String) -> Event {
    Event::AssistantFinished {
        assistant,
        status,
        finish: None,
        text,
        reasoning: String::new(),
        calls: Vec::new(),
        response: Default::default(),
    }
}
