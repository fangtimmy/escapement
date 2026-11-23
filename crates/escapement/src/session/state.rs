//! Validated state derived from the journal.
//!
//! `apply` is the only writer. Every branch checks every condition before its first
//! mutation, so a rejected append leaves the state exactly as it was.

use std::collections::{BTreeMap, HashSet};

use serde_json::Value;

use crate::{Error, Limits, Result};

use super::{
    Call, CallRef, ConfigRefs, Content, DeliveryRef, Event, Outcome, Purpose, Seq, ToolOutcome,
    UsageReport,
};

/// A step boundary (the assistant turn and its tools have settled) admits new input.
/// A run boundary additionally requires the run and compaction to be closed; it gates
/// configuration changes and compaction.
fn require(condition: bool, seq: Seq, reason: &'static str) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(Error::Invalid { seq, reason })
    }
}

/// Size violations are `limit_exceeded`, not malformed input: the caller can act on
/// them (shrink the payload) and the HTTP layer reports a different code.
fn require_limit(condition: bool, seq: Seq, which: &'static str) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(Error::Limit { seq, which })
    }
}

/// One `store()` value, and the sum of all values, stay small enough that replay and a
/// single journal entry remain cheap. The numbers follow pi's codemode limits.
const MAX_STORE_VALUE_BYTES: usize = 256 * 1024;
const MAX_STORE_TOTAL_BYTES: usize = 1024 * 1024;

#[derive(Clone, Debug)]
struct AssistantTurn {
    status: Option<Outcome>,
    generated: usize,
    incomplete_thinking: bool,
    calls: Vec<Call>,
}

/// One assistant turn's calls between `assistant.end` and the last `toolcall.end`.
#[derive(Clone, Debug)]
struct ToolBatch {
    assistant: Seq,
    calls: Vec<Call>,
    settled: Vec<bool>,
    active: Option<usize>,
}

/// A completed compaction checkpoint.
#[derive(Clone, Debug)]
pub struct CompactionInfo {
    pub end: Seq,
    pub summary: String,
    pub keep_from: Option<Seq>,
}

#[derive(Clone, Debug, Default)]
pub struct State {
    session_id: String,
    cwd: String,
    format_version: u32,

    provider_model: Option<Seq>,
    reasoning: Option<Seq>,
    instructions: Option<Seq>,
    tools: Option<Seq>,
    compaction_prompt: Option<Seq>,

    run: Option<Seq>,
    run_progress: bool,
    run_compact: bool,
    has_input: bool,
    input_start: Option<Seq>,

    assistant: Option<Seq>,
    thinking: Option<Seq>,
    assistants: BTreeMap<Seq, AssistantTurn>,
    batch: Option<ToolBatch>,

    compaction: Option<Seq>,
    compaction_keep_from: Option<Seq>,
    /// Outcome of the one inner run, if it ended. A legacy crash may leave no run.
    compaction_run_end: Option<Outcome>,
    latest_compaction: Option<CompactionInfo>,
    floor: Seq,

    /// Seqs of `user.message` entries: the only legal floor and `keep_from` positions.
    user_messages: HashSet<Seq>,
    deliveries: HashSet<String>,
    usage_entries: HashSet<Seq>,
    usage: UsageReport,
    /// Values kept by `store()` in codemode scripts. Journal facts, not runner memory:
    /// every `toolcall.end` may carry the writes that produced the current state.
    codemode_store: BTreeMap<String, Value>,
}

impl State {
    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    pub fn cwd(&self) -> &str {
        &self.cwd
    }

    pub fn format_version(&self) -> u32 {
        self.format_version
    }

    pub fn config(&self) -> Option<ConfigRefs> {
        Some(ConfigRefs {
            provider_model: self.provider_model?,
            reasoning: self.reasoning?,
            instructions: self.instructions?,
            tools: self.tools?,
            compaction_prompt: self.compaction_prompt,
        })
    }

    /// Values kept across codemode calls by `store()`. Read-only; writes arrive through
    /// `toolcall.end`.
    pub fn codemode_store(&self) -> &BTreeMap<String, Value> {
        &self.codemode_store
    }

    pub fn run(&self) -> Option<Seq> {
        self.run
    }

    /// True once the current run has produced at least one completed assistant turn.
    pub fn run_progress(&self) -> bool {
        self.run_progress
    }

    pub fn has_input(&self) -> bool {
        self.has_input
    }

    pub(super) fn pending_input_start(&self) -> Option<Seq> {
        self.input_start
    }

    pub fn active_assistant(&self) -> Option<Seq> {
        self.assistant
    }

    pub fn active_thinking(&self) -> Option<Seq> {
        self.thinking
    }

    pub fn compaction(&self) -> Option<Seq> {
        self.compaction
    }

    pub fn latest_compaction(&self) -> Option<&CompactionInfo> {
        self.latest_compaction.as_ref()
    }

    /// First entry still projected into requests. 0 means "everything".
    pub fn floor(&self) -> Seq {
        self.floor
    }

    pub fn usage(&self) -> UsageReport {
        self.usage
    }

    pub fn delivered(&self, id: &str) -> bool {
        self.deliveries.contains(id)
    }

    pub fn is_step_boundary(&self) -> bool {
        self.assistant.is_none()
            && self.thinking.is_none()
            && self
                .batch
                .as_ref()
                .is_none_or(|batch| batch.active.is_none() && batch.settled.iter().all(|s| *s))
    }

    pub fn is_boundary(&self) -> bool {
        self.is_step_boundary() && self.run.is_none() && self.compaction.is_none()
    }

    pub(crate) fn is_rewind_boundary(&self) -> bool {
        self.is_boundary() && self.config().is_some() && !self.has_input
    }

    fn open_run(&self, seq: Seq) -> Result<Seq> {
        self.run.ok_or(Error::Invalid {
            seq,
            reason: "no open run",
        })
    }

    fn settle(&self, seq: Seq, call: CallRef) -> Result<&ToolBatch> {
        let batch = self.batch.as_ref().ok_or(Error::Invalid {
            seq,
            reason: "no tool batch",
        })?;
        require(
            batch.assistant == call.assistant,
            seq,
            "tool call belongs to another assistant",
        )?;
        require(
            call.index < batch.calls.len(),
            seq,
            "tool call index out of range",
        )?;
        require(!batch.settled[call.index], seq, "tool call already settled")?;
        Ok(batch)
    }

    /// Add one entry. All validation happens before any mutation.
    pub(super) fn apply(&mut self, entry: &super::Entry, limits: &Limits) -> Result<()> {
        let seq = entry.seq;

        if seq == 0 {
            let Event::SessionCreated {
                format_version,
                id,
                cwd,
            } = &entry.event
            else {
                return Err(Error::Invalid {
                    seq,
                    reason: "first event must create session",
                });
            };
            require(
                super::supports_format(*format_version),
                seq,
                "unsupported session format version",
            )?;
            require(!id.trim().is_empty(), seq, "empty session id")?;
            require(!cwd.trim().is_empty(), seq, "empty cwd")?;
            self.session_id = id.clone();
            self.cwd = cwd.clone();
            self.format_version = *format_version;
            return Ok(());
        }

        if self.session_id.is_empty() {
            return Err(Error::Invalid {
                seq,
                reason: "journal does not start with session.created",
            });
        }

        if self.format_version == super::COMPLETED_FORMAT_VERSION {
            require(
                !matches!(
                    entry.event,
                    Event::AssistantDelta { .. }
                        | Event::ThinkingStart { .. }
                        | Event::ThinkingDelta { .. }
                        | Event::ThinkingEnd { .. }
                ),
                seq,
                "deltas are not durable in this format",
            )?;
            require(
                !matches!(
                    entry.event,
                    Event::CompactionStart { .. }
                        | Event::CompactionEnd { .. }
                        | Event::RunStart { compact: true }
                ),
                seq,
                "legacy compaction in format 2",
            )?;
            if self.compaction.is_some() {
                require(
                    matches!(entry.event, Event::CheckpointEnd { .. }),
                    seq,
                    "checkpoint must finish before other events",
                )?;
            }
        }
        match &entry.event {
            Event::SessionCreated { .. } => {
                return Err(Error::Invalid {
                    seq,
                    reason: "duplicate session header",
                });
            }

            Event::ProviderModelChanged { provider_model } => {
                require(self.is_boundary(), seq, "configuration change inside a run")?;
                require(*provider_model > 0, seq, "invalid provider model")?;
                self.provider_model = Some(seq);
            }
            Event::ReasoningChanged { effort } => {
                require(self.is_boundary(), seq, "configuration change inside a run")?;
                if let Some(effort) = effort {
                    require(!effort.trim().is_empty(), seq, "empty reasoning effort")?;
                }
                self.reasoning = Some(seq);
            }
            Event::InstructionsChanged { text } => {
                require(self.is_boundary(), seq, "configuration change inside a run")?;
                require(!text.trim().is_empty(), seq, "empty instructions")?;
                require_limit(
                    text.len() <= limits.max_entry_bytes,
                    seq,
                    "instructions bytes",
                )?;
                self.instructions = Some(seq);
            }
            Event::ToolsChanged { mcp_servers, tools } => {
                require(self.is_boundary(), seq, "configuration change inside a run")?;
                super::config::validate_tools(mcp_servers, tools)
                    .map_err(|reason| Error::Invalid { seq, reason })?;
                self.tools = Some(seq);
            }
            Event::CompactionPromptChanged { text } => {
                require(self.is_boundary(), seq, "configuration change inside a run")?;
                if let Some(text) = text {
                    require(!text.trim().is_empty(), seq, "empty compaction prompt")?;
                    require_limit(
                        text.len() <= limits.max_entry_bytes,
                        seq,
                        "compaction prompt bytes",
                    )?;
                }
                self.compaction_prompt = Some(seq);
            }

            Event::UserMessage {
                content,
                source: _,
                delivery,
            } => {
                require(self.is_step_boundary(), seq, "input inside a step")?;
                validate_user_content(
                    content,
                    delivery.as_ref().map(|d| d.id.as_str()),
                    seq,
                    limits,
                )?;
                if let Some(DeliveryRef { id, .. }) = delivery {
                    require(
                        !self.deliveries.contains(id),
                        seq,
                        "delivery already consumed",
                    )?;
                }
                if let Some(DeliveryRef { id, .. }) = delivery {
                    self.deliveries.insert(id.clone());
                }
                self.user_messages.insert(seq);
                self.has_input = true;
                self.input_start.get_or_insert(seq);
            }

            Event::DeliveryRejected { .. } => {
                require(
                    self.is_step_boundary(),
                    seq,
                    "delivery rejected inside a step",
                )?;
            }
            Event::RunStart { compact } => {
                require(self.run.is_none(), seq, "run already open")?;
                require(self.is_step_boundary(), seq, "run starts inside a step")?;
                require(
                    self.compaction.is_none() || *compact,
                    seq,
                    "run starts inside a compaction",
                )?;
                // A `compact: true` run is the machinery of a compaction and exists nowhere
                // else; a plain run inside one would be a turn the summary does not account
                // for.
                require(
                    *compact == self.compaction.is_some(),
                    seq,
                    "compact flag does not match the compaction window",
                )?;
                require(
                    !*compact || self.compaction_run_end.is_none(),
                    seq,
                    "compaction already ran",
                )?;
                require(*compact || self.has_input, seq, "run starts without input")?;
                self.run = Some(seq);
                self.run_compact = *compact;
                self.run_progress = false;
                self.has_input = false;
            }
            Event::RunEnd {
                run,
                status,
                elapsed_ms: _,
            } => {
                require(self.open_run(seq)? == *run, seq, "wrong run")?;
                require(self.is_step_boundary(), seq, "run ends inside a step")?;
                if *status == Outcome::Completed {
                    require(
                        self.run_progress,
                        seq,
                        "completed run without a completed turn",
                    )?;
                }
                if self.run_compact {
                    self.compaction_run_end = Some(*status);
                }
                self.run = None;
                self.run_compact = false;
                self.run_progress = false;
                if self.format_version == super::COMPLETED_FORMAT_VERSION {
                    self.input_start = None;
                    self.has_input = false;
                }
            }

            Event::AssistantStart {
                run,
                purpose,
                context,
                config,
                request,
            } => {
                require(self.open_run(seq)? == *run, seq, "wrong run")?;
                require(self.assistant.is_none(), seq, "assistant already active")?;
                require(self.thinking.is_none(), seq, "thinking already active")?;
                require(
                    self.is_step_boundary(),
                    seq,
                    "turn starts before tools settle",
                )?;
                require(
                    *context < seq,
                    seq,
                    "context must reference an earlier entry",
                )?;
                let current = self.config().ok_or(Error::Invalid {
                    seq,
                    reason: "configuration incomplete",
                })?;
                require(*config == current, seq, "config drift")?;
                require(
                    request.compile_version <= super::COMPILE_VERSION,
                    seq,
                    "unsupported compile version",
                )?;
                require(
                    request.provider_model > 0,
                    seq,
                    "invalid provider model in request snapshot",
                )?;
                require(
                    request.max_output_tokens > 0 && request.context_window > 0,
                    seq,
                    "invalid request budget",
                )?;
                match purpose {
                    Purpose::Reply => require(
                        self.compaction.is_none(),
                        seq,
                        "reply turn inside a compaction",
                    )?,
                    Purpose::Compaction => require(
                        self.compaction.is_some(),
                        seq,
                        "compaction turn without compaction",
                    )?,
                }
                self.assistants.insert(
                    seq,
                    AssistantTurn {
                        status: None,
                        generated: 0,
                        incomplete_thinking: false,
                        calls: Vec::new(),
                    },
                );
                self.assistant = Some(seq);
                self.batch = None;
                if *purpose == Purpose::Reply {
                    self.input_start = None;
                    self.has_input = false;
                }
            }
            Event::AssistantDelta { assistant, text } => {
                require(
                    self.assistant == Some(*assistant),
                    seq,
                    "wrong active assistant",
                )?;
                require(!text.is_empty(), seq, "empty delta")?;
                require_limit(text.len() <= limits.max_delta_bytes, seq, "delta bytes")?;
                let turn = self.assistants.get(assistant).ok_or(Error::Invalid {
                    seq,
                    reason: "unknown assistant",
                })?;
                require_limit(
                    turn.generated + text.len() <= limits.max_assistant_bytes,
                    seq,
                    "assistant bytes",
                )?;
                self.assistants
                    .get_mut(assistant)
                    .expect("checked above")
                    .generated += text.len();
            }
            Event::AssistantEnd {
                assistant,
                status,
                finish,
                calls,
                ..
            } => {
                require(
                    self.format_version == super::FORMAT_VERSION,
                    seq,
                    "legacy assistant result in completed-item format",
                )?;
                self.finish_assistant(seq, *assistant, *status, *finish, calls, None, limits)?;
            }
            Event::AssistantFinished {
                assistant,
                status,
                finish,
                text,
                reasoning,
                calls,
                ..
            } => {
                require(
                    self.format_version == super::COMPLETED_FORMAT_VERSION,
                    seq,
                    "completed-item result in legacy format",
                )?;
                let generated = text.len().saturating_add(reasoning.len());
                require_limit(
                    generated <= limits.max_assistant_bytes,
                    seq,
                    "assistant bytes",
                )?;
                require(
                    *status == Outcome::Completed || (reasoning.is_empty() && calls.is_empty()),
                    seq,
                    "incomplete assistant contains reasoning or calls",
                )?;
                self.finish_assistant(
                    seq,
                    *assistant,
                    *status,
                    *finish,
                    calls,
                    Some(generated),
                    limits,
                )?;
            }
            Event::ThinkingStart {
                assistant,
                source: _,
            } => {
                require(
                    self.assistant == Some(*assistant),
                    seq,
                    "thinking without active assistant",
                )?;
                require(self.thinking.is_none(), seq, "thinking already active")?;
                self.thinking = Some(seq);
            }
            Event::ThinkingDelta { thinking, text } => {
                require(
                    self.thinking == Some(*thinking),
                    seq,
                    "wrong active thinking",
                )?;
                require(!text.is_empty(), seq, "empty thinking delta")?;
                require_limit(text.len() <= limits.max_delta_bytes, seq, "delta bytes")?;
                let assistant = self.assistant.ok_or(Error::Invalid {
                    seq,
                    reason: "thinking without active assistant",
                })?;
                let turn = self.assistants.get(&assistant).ok_or(Error::Invalid {
                    seq,
                    reason: "unknown assistant",
                })?;
                require_limit(
                    turn.generated + text.len() <= limits.max_assistant_bytes,
                    seq,
                    "assistant bytes",
                )?;
                self.assistants
                    .get_mut(&assistant)
                    .expect("checked above")
                    .generated += text.len();
            }
            Event::ThinkingEnd {
                thinking,
                status,
                elapsed_ms: _,
            } => {
                require(
                    self.thinking == Some(*thinking),
                    seq,
                    "wrong active thinking",
                )?;
                if *status != Outcome::Completed {
                    let assistant = self.assistant.ok_or(Error::Invalid {
                        seq,
                        reason: "thinking without active assistant",
                    })?;
                    if let Some(turn) = self.assistants.get_mut(&assistant) {
                        turn.incomplete_thinking = true;
                    }
                }
                self.thinking = None;
            }
            Event::UsageReport {
                assistant,
                codec: _,
                report,
                raw: _,
            } => {
                require(
                    self.assistants.contains_key(assistant) || self.assistant == Some(*assistant),
                    seq,
                    "usage for unknown assistant",
                )?;
                // Check before mutating: a rejected append must leave the state untouched,
                // which is what lets `prepare` validate against a copy and `open` replay in
                // place.
                require(
                    !self.usage_entries.contains(assistant),
                    seq,
                    "duplicate usage report",
                )?;
                self.usage_entries.insert(*assistant);
                self.usage.input_tokens += report.input_tokens;
                self.usage.output_tokens += report.output_tokens;
                self.usage.cache_read_tokens += report.cache_read_tokens;
                self.usage.cache_write_tokens += report.cache_write_tokens;
            }

            Event::ToolStart { call, .. } => {
                require(self.assistant.is_none(), seq, "tool starts inside a turn")?;
                let batch = self.settle(seq, *call)?;
                require(batch.active.is_none(), seq, "another tool is active")?;
                let batch = self.batch.as_mut().expect("checked above");
                batch.active = Some(call.index);
            }
            Event::ToolOutput { call, text } => {
                let batch = self.settle(seq, *call)?;
                require(
                    batch.active == Some(call.index),
                    seq,
                    "tool output without active call",
                )?;
                require(!text.is_empty(), seq, "empty tool output")?;
            }
            Event::ToolEnd {
                call,
                status,
                effect,
                content,
                store,
                elapsed_ms: _,
            } => {
                require(self.assistant.is_none(), seq, "tool ends inside a turn")?;
                let batch = self.settle(seq, *call)?;
                require(
                    batch.active.is_none() || batch.active == Some(call.index),
                    seq,
                    "another tool is active",
                )?;
                if *status == ToolOutcome::Rejected {
                    require(
                        *effect == super::Effect::None,
                        seq,
                        "rejected tool call cannot have effects",
                    )?;
                }
                validate_content(content, seq, limits)?;
                if !store.is_empty() {
                    let mut codemode_store = self.codemode_store.clone();
                    for (key, value) in store {
                        require(!key.is_empty(), seq, "codemode store key is empty")?;
                        require(key.len() <= 256, seq, "codemode store key is too long")?;
                        match value {
                            Some(value) => {
                                let bytes = serde_json::to_vec(value)?.len();
                                require_limit(
                                    bytes <= MAX_STORE_VALUE_BYTES,
                                    seq,
                                    "codemode store value bytes",
                                )?;
                                codemode_store.insert(key.clone(), value.clone());
                            }
                            None => {
                                codemode_store.remove(key);
                            }
                        }
                    }
                    let total: usize = codemode_store
                        .iter()
                        .map(|(key, value)| {
                            key.len() + serde_json::to_vec(value).map(|v| v.len()).unwrap_or(0)
                        })
                        .sum();
                    require_limit(total <= MAX_STORE_TOTAL_BYTES, seq, "codemode store bytes")?;
                    self.codemode_store = codemode_store;
                }
                let batch = self.batch.as_mut().expect("checked above");
                batch.settled[call.index] = true;
                if batch.active == Some(call.index) {
                    batch.active = None;
                }
            }

            Event::CheckpointStart {
                context,
                keep_from,
                request,
            } => {
                require(
                    self.format_version == super::COMPLETED_FORMAT_VERSION,
                    seq,
                    "checkpoint requires format 2",
                )?;
                require(
                    self.is_step_boundary() && self.compaction.is_none(),
                    seq,
                    "checkpoint requires a settled step",
                )?;
                require(
                    *context == seq - 1,
                    seq,
                    "checkpoint context is not the current head",
                )?;
                require(
                    *keep_from > self.floor && *keep_from <= *context,
                    seq,
                    "checkpoint cut does not advance the floor",
                )?;
                require(
                    self.user_messages.contains(keep_from)
                        || self.assistants.contains_key(keep_from),
                    seq,
                    "checkpoint cut is not a message or model boundary",
                )?;
                require(
                    self.input_start.is_none_or(|start| *keep_from <= start),
                    seq,
                    "checkpoint cuts unprocessed input",
                )?;
                require(
                    (1..=super::COMPILE_VERSION).contains(&request.compile_version),
                    seq,
                    "unsupported checkpoint projection",
                )?;
                self.compaction = Some(seq);
                self.compaction_keep_from = Some(*keep_from);
            }
            Event::CheckpointEnd {
                checkpoint,
                status,
                summary,
                usage,
            } => {
                require(
                    self.format_version == super::COMPLETED_FORMAT_VERSION,
                    seq,
                    "checkpoint requires format 2",
                )?;
                require(
                    self.compaction == Some(*checkpoint),
                    seq,
                    "no checkpoint open",
                )?;
                let keep_from = self
                    .compaction_keep_from
                    .expect("open checkpoint has a cut");
                match (status, summary) {
                    (Outcome::Completed, Some(summary)) => {
                        require(!summary.trim().is_empty(), seq, "empty summary")?;
                        require_limit(
                            summary.len() <= limits.max_summary_bytes,
                            seq,
                            "summary bytes",
                        )?;
                        self.floor = keep_from;
                        self.latest_compaction = Some(CompactionInfo {
                            end: seq,
                            summary: summary.clone(),
                            keep_from: Some(keep_from),
                        });
                    }
                    (Outcome::Completed, None) | (_, Some(_)) => {
                        return Err(Error::Invalid {
                            seq,
                            reason: "checkpoint outcome and summary disagree",
                        });
                    }
                    _ => {}
                }
                if let Some(report) = usage {
                    self.usage.input_tokens =
                        self.usage.input_tokens.saturating_add(report.input_tokens);
                    self.usage.output_tokens = self
                        .usage
                        .output_tokens
                        .saturating_add(report.output_tokens);
                    self.usage.cache_read_tokens = self
                        .usage
                        .cache_read_tokens
                        .saturating_add(report.cache_read_tokens);
                    self.usage.cache_write_tokens = self
                        .usage
                        .cache_write_tokens
                        .saturating_add(report.cache_write_tokens);
                }
                self.compaction = None;
                self.compaction_keep_from = None;
            }
            Event::CompactionStart { context, keep_from } => {
                require(self.is_boundary(), seq, "compaction starts mid-run")?;
                require(
                    *context < seq,
                    seq,
                    "context must reference an earlier entry",
                )?;
                if let Some(keep_from) = keep_from {
                    require(*keep_from < seq, seq, "keep_from must be earlier")?;
                    // The floor has to land on a turn boundary, otherwise the projection
                    // begins with a tool result or a half turn and every later request is
                    // malformed — and the floor never moves back.
                    require(
                        self.user_messages.contains(keep_from),
                        seq,
                        "keep_from must be a user message",
                    )?;
                }
                self.compaction = Some(seq);
                self.compaction_keep_from = *keep_from;
                self.compaction_run_end = None;
            }
            Event::CompactionEnd {
                compaction,
                status,
                summary,
                elapsed_ms: _,
            } => {
                require(
                    self.compaction == Some(*compaction),
                    seq,
                    "no compaction open",
                )?;
                require(self.run.is_none(), seq, "compaction ends inside a run")?;
                require(
                    self.compaction_run_end.is_some() || *status == Outcome::Interrupted,
                    seq,
                    "compaction must contain exactly one compact run",
                )?;
                require(
                    self.is_step_boundary(),
                    seq,
                    "compaction ends inside a turn",
                )?;
                require(
                    *status == Outcome::Completed || summary.is_none(),
                    seq,
                    "failed compaction cannot carry a summary",
                )?;
                if *status == Outcome::Completed {
                    require(
                        self.compaction_run_end == Some(Outcome::Completed),
                        seq,
                        "compaction run did not complete",
                    )?;
                    let summary = summary.as_ref().ok_or(Error::Invalid {
                        seq,
                        reason: "completed compaction without summary",
                    })?;
                    require(!summary.trim().is_empty(), seq, "empty summary")?;
                    require_limit(
                        summary.len() <= limits.max_summary_bytes,
                        seq,
                        "summary bytes",
                    )?;
                    self.floor = self.compaction_keep_from.unwrap_or(seq + 1);
                    self.latest_compaction = Some(CompactionInfo {
                        end: seq,
                        summary: summary.clone(),
                        keep_from: self.compaction_keep_from,
                    });
                }
                self.compaction = None;
                self.compaction_keep_from = None;
                self.compaction_run_end = None;
            }
        }

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_assistant(
        &mut self,
        seq: Seq,
        assistant: Seq,
        status: Outcome,
        finish: Option<super::Finish>,
        calls: &[Call],
        generated: Option<usize>,
        limits: &Limits,
    ) -> Result<()> {
        require(
            self.assistant == Some(assistant),
            seq,
            "wrong active assistant",
        )?;
        require(self.thinking.is_none(), seq, "thinking must end first")?;
        let incomplete = self
            .assistants
            .get(&assistant)
            .map(|turn| turn.incomplete_thinking)
            .unwrap_or(false);
        let mut wire_ids = Vec::with_capacity(calls.len());
        for call in calls {
            require(!call.name.trim().is_empty(), seq, "empty tool name in call")?;
            require(
                call.arguments.is_object(),
                seq,
                "tool arguments must be an object",
            )?;
            require(!call.wire_id.trim().is_empty(), seq, "empty wire id")?;
            require(
                !self.wire_ids_contains(&call.wire_id),
                seq,
                "duplicate wire id",
            )?;
            require(
                !wire_ids.contains(&call.wire_id),
                seq,
                "duplicate wire id in one turn",
            )?;
            validate_arguments_size(&call.arguments, seq, limits)?;
            wire_ids.push(call.wire_id.clone());
        }
        if status == Outcome::Completed {
            require(
                !incomplete,
                seq,
                "completed assistant has interrupted thinking",
            )?;
            let expected = if calls.is_empty() {
                super::Finish::Stop
            } else {
                super::Finish::ToolCalls
            };
            require(finish == Some(expected), seq, "inconsistent finish")?;
            require(
                self.assistants.get(&assistant).is_some_and(|turn| {
                    generated.unwrap_or(turn.generated) > 0 || !calls.is_empty()
                }),
                seq,
                "completed assistant has no content",
            )?;
        }
        if let Some(turn) = self.assistants.get_mut(&assistant) {
            turn.status = Some(status);
            turn.calls = calls.to_vec();
        }
        self.assistant = None;
        if status == Outcome::Completed {
            self.run_progress = true;
            self.batch = Some(ToolBatch {
                assistant,
                calls: calls.to_vec(),
                settled: vec![false; calls.len()],
                active: None,
            });
        }
        Ok(())
    }

    fn wire_ids_contains(&self, id: &str) -> bool {
        self.assistants
            .values()
            .any(|turn| turn.calls.iter().any(|call| call.wire_id == id))
    }

    /// Report the unclosed calls and whether each entered execution.
    pub(crate) fn unsettled_calls(&self) -> impl Iterator<Item = (CallRef, bool)> + '_ {
        self.batch.iter().flat_map(|batch| {
            batch
                .settled
                .iter()
                .enumerate()
                .filter(|(_, done)| !**done)
                .map(|(index, _)| {
                    (
                        CallRef {
                            assistant: batch.assistant,
                            index,
                        },
                        batch.active == Some(index),
                    )
                })
        })
    }

    /// Calls of the current batch, in order.
    pub fn batch_calls(&self) -> Option<(Seq, Vec<Call>, Vec<bool>)> {
        self.batch
            .as_ref()
            .map(|batch| (batch.assistant, batch.calls.clone(), batch.settled.clone()))
    }
}

pub(super) fn validate_user_content(
    content: &[Content],
    delivery_id: Option<&str>,
    seq: Seq,
    limits: &Limits,
) -> Result<()> {
    require(!content.is_empty(), seq, "empty message")?;
    validate_content(content, seq, limits)?;
    require(
        delivery_id.is_none_or(|id| !id.trim().is_empty()),
        seq,
        "empty delivery id",
    )
}

fn validate_content(content: &[Content], seq: Seq, limits: &Limits) -> Result<()> {
    let mut total = 0usize;
    for part in content {
        match part {
            Content::Text { text } => {
                require(!text.is_empty(), seq, "empty text part")?;
                total += text.len();
            }
            Content::Image {
                mime_type, data, ..
            } => {
                require(
                    matches!(
                        mime_type.as_str(),
                        "image/png" | "image/jpeg" | "image/webp" | "image/gif"
                    ),
                    seq,
                    "unsupported image mime type",
                )?;
                require(!data.is_empty(), seq, "empty image data")?;
                require_limit(data.len() <= limits.max_image_bytes * 2, seq, "image bytes")?;
                total += data.len();
            }
        }
    }
    require(total > 0, seq, "empty content")?;
    Ok(())
}

fn validate_arguments_size(arguments: &serde_json::Value, seq: Seq, limits: &Limits) -> Result<()> {
    let len = serde_json::to_vec(arguments)
        .map(|v| v.len())
        .unwrap_or(usize::MAX);
    require_limit(len <= limits.max_delta_bytes * 4, seq, "arguments bytes")
}
