//! Model request setup, streaming and settlement. No tool execution happens here.

use super::live::LiveFrame;
use super::{BackendFactory, Engine, control::Operation};
use serde_json::Value;

use crate::provider::{Cancel, ChatBackend, Completion, Delta, ModelInfo, StreamSink};
use crate::session::{self, Call, Content, Event, Finish, Outcome, Seq, Session};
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

        // A model request has no side effects, so a transient transport failure can be
        // retried. Each attempt is journalled as a failed turn; tools are only dispatched
        // after a validated completion, never from a retried stream.
        let mut attempt = 0u32;
        let (assistant, result) = loop {
            attempt += 1;
            let assistant = self.commit(
                journal,
                agent_id,
                Event::AssistantStart {
                    run,
                    context: journal.last_seq(),
                    config,
                    request: snapshot,
                },
            )?;
            let (result, text, reasoning) = self
                .capture_turn(
                    journal.id(),
                    assistant,
                    &backend,
                    compiled.clone(),
                    operation.cancel.clone(),
                )
                .await;
            match result {
                Ok(completion) => break (assistant, Ok((completion, text, reasoning))),
                Err(error) if attempt < MAX_ATTEMPTS && is_transient(&error) => {
                    let message = error.to_string();
                    self.commit_batch(
                        journal,
                        agent_id,
                        [failed_assistant(assistant, None, text, Some(message))],
                        &[],
                    )?;
                    retry_delay(attempt).await;
                }
                Err(error) => break (assistant, Err((error, text))),
            }
        };

        let (completion, text, reasoning) = match result {
            Ok(value) => value,
            Err((error, text)) => {
                let interrupted = matches!(error, Error::Cancelled);
                let message = error.to_string();
                let event = if interrupted {
                    interrupted_assistant(assistant, Outcome::Interrupted, text)
                } else {
                    failed_assistant(assistant, None, text, Some(message))
                };
                self.commit_batch(journal, agent_id, [event], &[])?;
                let preempted = operation.finish();
                return if interrupted && preempted {
                    Ok(Step::Steered)
                } else {
                    Err(error)
                };
            }
        };

        if let Err(error) = completion.validate() {
            // The provider answered, but the answer is not usable as-is. Keep the partial
            // text and the finish reason, so a length truncation is distinguishable from a
            // malformed batch, and give a length-truncated turn a bounded continuation.
            let length = completion.finish == Some(Finish::Length);
            let (usage, cost) = completion
                .usage
                .map(|report| usage_event(assistant, report, &info))
                .unzip();
            let mut events = vec![Event::AssistantFinished {
                assistant,
                status: Outcome::Failed,
                finish: completion.finish,
                text,
                reasoning: String::new(),
                calls: Vec::new(),
                response: crate::session::ResponseMeta {
                    error: Some(error.to_string()),
                    ..completion.response
                },
            }];
            events.extend(usage);
            if length && operation.continuation() {
                events.push(continuation_message());
                self.persist(journal, agent_id, events, &[], cost)?;
                return Ok(Step::Steered);
            }
            self.persist(journal, agent_id, events, &[], cost)?;
            return Err(error);
        }

        let preempted = operation.finish();
        let calls = completion.calls;
        let end = journal.last_seq() + 1;
        let event = Event::AssistantFinished {
            assistant,
            status: Outcome::Completed,
            finish: completion.finish,
            text,
            reasoning,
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

/// Attempts per model request, including the first one.
pub(super) const MAX_ATTEMPTS: u32 = 3;

/// Only failures the provider layer classified as retryable are retried. The
/// classification happens where the status/transport error is still visible; by the
/// time an error reaches here its message has lost that structure.
pub(super) fn is_transient(error: &Error) -> bool {
    matches!(error, Error::Transient(_))
}

/// Send a request whose response is not journalled per attempt (checkpoint summaries).
/// Transport failures are retried with the same budget as a reply; validation failures
/// are returned immediately.
pub(super) async fn stream_with_retry<B: ChatBackend>(
    backend: &B,
    compiled: session::CompiledRequest,
    cancel: Cancel,
) -> Result<Completion> {
    let mut attempt = 0u32;
    loop {
        attempt += 1;
        let result = backend
            .stream(compiled.clone(), StreamSink::new(|_| {}), cancel.clone())
            .await;
        match result {
            Err(error) if attempt < MAX_ATTEMPTS && is_transient(&error) => {
                retry_delay(attempt).await;
            }
            result => return result,
        }
    }
}

pub(super) async fn retry_delay(attempt: u32) {
    // Exponential backoff with a little jitter so two agents do not retry in lockstep.
    let base = 250u64 << (attempt.saturating_sub(1));
    let jitter = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.subsec_nanos() as u64 % 250)
        .unwrap_or(0);
    tokio::time::sleep(std::time::Duration::from_millis(base + jitter)).await;
}

fn failed_assistant(
    assistant: Seq,
    finish: Option<Finish>,
    text: String,
    error: Option<String>,
) -> Event {
    Event::AssistantFinished {
        assistant,
        status: Outcome::Failed,
        finish,
        text,
        reasoning: String::new(),
        calls: Vec::new(),
        response: crate::session::ResponseMeta {
            error,
            ..Default::default()
        },
    }
}

fn continuation_message() -> Event {
    Event::UserMessage {
        content: vec![Content::text(
            "Your previous response was cut off by the output limit. Continue exactly where it stopped, without repeating text that was already written.",
        )],
        source: Some("output_limit".into()),
        delivery: None,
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
