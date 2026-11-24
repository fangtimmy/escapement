//! A completed assistant's tool batch, including the nested Code Mode coordinator.

use futures_util::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use serde_json::Value;
use std::collections::VecDeque;

use super::{
    BackendFactory, Engine, RunControl,
    dispatch::{self, Dispatcher, Surface, Target},
    interrupted_tools,
};
use crate::Result;
use crate::codemode;
use crate::provider::Cancel;
use crate::session::{Call, CallRef, Content, Effect, Event, Seq, Session, ToolDecl, ToolOutcome};
use crate::tools;

impl<F: BackendFactory> Engine<F> {
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn execute_batch(
        &self,
        journal: &mut Session,
        agent_id: &str,
        control: &RunControl,
        dispatch: Dispatcher<'_>,
        assistant: Seq,
        calls: Vec<Call>,
        mut preempted: bool,
    ) -> Result<()> {
        for (index, call) in calls.into_iter().enumerate() {
            let call_ref = CallRef { assistant, index };
            if preempted || control.stop.is_cancelled() {
                self.settle_remaining(
                    journal,
                    agent_id,
                    if preempted { "preempted" } else { "cancelled" },
                )?;
                break;
            }
            let config = journal.request_config();
            let target = match dispatch::prepare(
                config.tools,
                config.mcp_servers,
                Surface::Model,
                &call.name,
                &call.arguments,
            ) {
                Ok(target) => target,
                Err(result) => {
                    self.commit(
                        journal,
                        agent_id,
                        Event::ToolEnd {
                            call: call_ref,
                            status: result.status,
                            effect: result.effect,
                            content: result.content,
                            store: Default::default(),
                            trace: Vec::new(),
                            elapsed_ms: None,
                        },
                    )?;
                    continue;
                }
            };
            let idempotency_key = target.uses_key().then(|| self.next_id("tc"));
            self.commit(
                journal,
                agent_id,
                Event::ToolStart {
                    call: call_ref,
                    idempotency_key: idempotency_key.clone(),
                },
            )?;
            let started = std::time::Instant::now();
            let operation = control.operation(target.preemptible());
            let cancel = &operation.cancel;
            let (result, codemode_store, codemode_trace) = if matches!(target, Target::Codemode) {
                let output = self
                    .run_codemode(
                        journal,
                        agent_id,
                        dispatch,
                        call_ref,
                        &call.arguments,
                        idempotency_key.as_deref().expect("codemode uses a key"),
                        cancel,
                    )
                    .await?;
                (
                    dispatch.normalize(output.result),
                    output.store,
                    output.trace,
                )
            } else {
                (
                    dispatch
                        .execute(
                            target,
                            &call.arguments,
                            journal.id(),
                            idempotency_key.as_deref(),
                            cancel,
                        )
                        .await,
                    Default::default(),
                    Vec::new(),
                )
            };
            preempted = operation.finish();
            self.commit(
                journal,
                agent_id,
                Event::ToolEnd {
                    call: call_ref,
                    status: result.status,
                    effect: result.effect,
                    content: result.content,
                    store: codemode_store,
                    trace: codemode_trace,
                    elapsed_ms: Some(started.elapsed().as_millis() as u64),
                },
            )?;
        }
        Ok(())
    }

    /// Run one `codemode` script. Nested calls are dispatched through the same tool
    /// table and environment as direct calls; only the script's output reaches the model.
    ///
    /// Nested calls are started as independent futures. The script's QuickJS thread keeps
    /// running, so `Promise.allSettled()` overlaps them; completions are journaled (trace)
    /// and answered from this loop because it is the only writer to the journal.
    #[allow(clippy::too_many_arguments)]
    async fn run_codemode(
        &self,
        journal: &mut Session,
        agent_id: &str,
        dispatch: Dispatcher<'_>,
        call: CallRef,
        arguments: &Value,
        idempotency_key: &str,
        cancel: &Cancel,
    ) -> Result<CodemodeOutput> {
        let Some(code) = arguments.get("code").and_then(Value::as_str) else {
            return Ok(CodemodeOutput {
                result: tools::ToolResult::rejected("missing \"code\""),
                store: Default::default(),
                trace: Vec::new(),
            });
        };
        let catalog: Vec<ToolDecl> = journal
            .request_config()
            .tools
            .iter()
            .filter(|tool| tool.name != codemode::TOOL_NAME)
            .cloned()
            .collect();
        let servers = journal.request_config().mcp_servers.cloned();
        let session_id = journal.id().to_string();
        let label = format!("{}-{}", call.assistant, call.index);
        let output_dir = self.data_dir.join("tool-output").join(journal.id());
        let store = serde_json::to_string(journal.state().codemode_store())?;
        let mut sandbox = match codemode::Sandbox::spawn(
            code,
            &catalog,
            &self.limits,
            Cancel::default(),
            output_dir,
            label,
            store,
        ) {
            Ok(sandbox) => sandbox,
            Err(error) => {
                return Ok(CodemodeOutput {
                    result: tools::ToolResult::failed(error),
                    store: Default::default(),
                    trace: Vec::new(),
                });
            }
        };
        let responder = sandbox.responder();
        let script_cancel = sandbox.canceller();
        let mut in_flight: FuturesUnordered<BoxFuture<'_, NestedCompletion>> =
            FuturesUnordered::new();
        let mut effect = Effect::None;
        let mut requested = 0usize;
        let mut started = 0usize;
        let mut trace: Vec<String> = Vec::new();
        let mut pending: VecDeque<QueuedNested> = VecDeque::new();

        loop {
            // Start as many accepted calls as the in-flight budget allows. This work is
            // synchronous, so the select below keeps observing cancellation and the
            // sandbox deadline even while the budget is full. The old inner `await`
            // loop blocked both of them until a call happened to finish.
            while in_flight.len() < MAX_IN_FLIGHT {
                let Some(queued) = pending.pop_front() else {
                    break;
                };
                started += 1;
                let QueuedNested {
                    number,
                    call: nested_call,
                    prepared,
                } = queued;
                let nested_key = prepared
                    .as_ref()
                    .ok()
                    .filter(|(target, _)| target.uses_key())
                    .map(|_| format!("{idempotency_key}/{number}"));
                let durable = nested_key.is_some()
                    || prepared
                        .as_ref()
                        .is_ok_and(|(target, _)| target.preemptible());
                let key = nested_key
                    .as_ref()
                    .map_or_else(String::new, |key| format!(" key={key}"));
                // Keys and side-effecting starts are durable immediately: a crash must
                // not lose the idempotency key of a call that may have run.
                if durable {
                    self.commit(
                        journal,
                        agent_id,
                        Event::ToolOutput {
                            call,
                            text: format!("nested {number}: {}{key}", nested_call.name),
                        },
                    )?;
                }
                if trace.len() < MAX_NESTED_TRACES {
                    trace.push(format!(
                        "nested {number}: {}{key} args={}",
                        nested_call.name,
                        preview(&nested_call.arguments)
                    ));
                }
                let session_id = &session_id;
                let script_cancel = &script_cancel;
                in_flight.push(Box::pin(async move {
                    let result = match prepared {
                        Ok((target, arguments)) => {
                            dispatch
                                .execute(
                                    target,
                                    &arguments,
                                    session_id,
                                    nested_key.as_deref(),
                                    script_cancel,
                                )
                                .await
                        }
                        Err(result) => result,
                    };
                    NestedCompletion {
                        call: nested_call,
                        result,
                        key: nested_key,
                        durable,
                    }
                }));
            }

            tokio::select! {
                biased;
                _ = cancel.wait() => {
                    script_cancel.cancel();
                    let fallback = codemode_cancelled(started);
                    let (status, content, store) = match sandbox.finish().await {
                        Some(result) => (result.status, result.content, result.store),
                        None => (fallback.status, fallback.content, Default::default()),
                    };
                    return Ok(CodemodeOutput {
                        result: tools::ToolResult {
                            status,
                            effect: if started > 0 {
                                Effect::Unknown
                            } else {
                                Effect::None
                            },
                            content,
                        },
                        store,
                        trace,
                    });
                }
                step = sandbox.step() => match step {
                    codemode::Step::Done(result) => {
                        // A script may finish while calls it started are still running.
                        // They are cancelled, but may already have had side effects.
                        script_cancel.cancel();
                        let effect = if !in_flight.is_empty()
                            || (result.status == ToolOutcome::Failed && effect != Effect::None)
                        {
                            Effect::Unknown
                        } else {
                            effect
                        };
                        return Ok(CodemodeOutput {
                            result: tools::ToolResult {
                                status: result.status,
                                effect,
                                content: result.content,
                            },
                            store: result.store,
                            trace,
                        });
                    }
                    codemode::Step::Call(nested_call) => {
                        requested += 1;
                        if requested > MAX_NESTED_CALLS {
                            responder.send(
                                &nested_call,
                                &tools::ToolResult::rejected(format!(
                                    "script exceeded {MAX_NESTED_CALLS} nested calls"
                                )),
                            );
                            continue;
                        }
                        let prepared = serde_json::from_str::<Value>(&nested_call.arguments)
                            .map_err(|error| {
                                tools::ToolResult::rejected(format!(
                                    "arguments are not JSON: {error}"
                                ))
                            })
                            .and_then(|arguments| {
                                dispatch::prepare(
                                    &catalog,
                                    servers.as_ref(),
                                    Surface::Script,
                                    &nested_call.name,
                                    &arguments,
                                )
                                .map(|target| (target, arguments))
                            });
                        // Queue rather than await a free slot: the select must keep
                        // polling the sandbox so a timeout or cancel is not held hostage
                        // by eight long-running nested calls.
                        pending.push_back(QueuedNested {
                            number: requested,
                            call: nested_call,
                            prepared,
                        });
                    }
                },
                Some(completion) = in_flight.next(), if !in_flight.is_empty() => {
                    effect = merge_effect(effect, completion.result.effect);
                    self.settle_nested(
                        journal,
                        agent_id,
                        call,
                        completion,
                        &responder,
                        &mut trace,
                    )
                    .await?;
                }
            }
        }
    }

    /// Record one finished nested call: durable key outcome, bounded trace, then answer.
    async fn settle_nested(
        &self,
        journal: &mut Session,
        agent_id: &str,
        call: CallRef,
        completion: NestedCompletion,
        responder: &codemode::Responder,
        trace: &mut Vec<String>,
    ) -> Result<()> {
        let key = completion
            .key
            .as_ref()
            .map_or_else(String::new, |key| format!(" key={key}"));
        let status = format!("{:?}", completion.result.status).to_lowercase();
        if completion.durable {
            self.commit(
                journal,
                agent_id,
                Event::ToolOutput {
                    call,
                    text: format!("nested: {}{key} -> {status}", completion.call.name),
                },
            )?;
        }
        if trace.len() < MAX_NESTED_TRACES {
            trace.push(format!("nested: {}{key} -> {status}", completion.call.name));
        }
        responder.send(&completion.call, &completion.result);
        Ok(())
    }

    fn settle_remaining(&self, journal: &mut Session, agent_id: &str, reason: &str) -> Result<()> {
        let events: Vec<_> = interrupted_tools(journal.state(), reason).collect();
        self.commit_batch(journal, agent_id, events, &[])
    }
}

/// Bound diagnostic traces; external call keys and outcomes are always recorded.
const MAX_NESTED_TRACES: usize = 256;
/// A script may not fan out without bound: one run should not start more than this many
/// nested calls, and no more than `MAX_IN_FLIGHT` may run at once.
const MAX_NESTED_CALLS: usize = 1_000;
const MAX_IN_FLIGHT: usize = 8;

struct NestedCompletion {
    call: codemode::NestedCall,
    result: tools::ToolResult,
    key: Option<String>,
    durable: bool,
}

/// A script call accepted by the host but not yet started because the in-flight budget
/// is full. Preparing (name lookup, argument parse) happens on receipt; the idempotency
/// key and the durable start record are only written when a slot frees.
struct QueuedNested {
    number: usize,
    call: codemode::NestedCall,
    prepared: std::result::Result<(Target, Value), tools::ToolResult>,
}

struct CodemodeOutput {
    result: tools::ToolResult,
    store: std::collections::BTreeMap<String, Option<Value>>,
    trace: Vec<String>,
}

fn codemode_cancelled(started: usize) -> tools::ToolResult {
    tools::ToolResult {
        status: ToolOutcome::Interrupted,
        effect: if started > 0 {
            Effect::Unknown
        } else {
            Effect::None
        },
        content: vec![Content::text(
            "Script interrupted; nested tool calls may already have run.",
        )],
    }
}

fn preview(arguments: &str) -> String {
    let mut text: String = arguments
        .chars()
        .map(|character| if character == '\n' { ' ' } else { character })
        .take(200)
        .collect();
    if arguments.chars().count() > 200 {
        text.push_str("...");
    }
    text
}

fn merge_effect(left: Effect, right: Effect) -> Effect {
    if left == Effect::Unknown || right == Effect::Unknown {
        Effect::Unknown
    } else if left == Effect::Applied || right == Effect::Applied {
        Effect::Applied
    } else {
        Effect::None
    }
}
