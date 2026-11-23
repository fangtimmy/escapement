//! Journal format: the append-only event log for one agent loop.
//!
//! Everything an agent is, was, or is about to do is reconstructible from these
//! entries. The format is strict on purpose: unknown event types and unknown fields
//! are refused, and `State` enforces a state machine at append time so a session can
//! never reach a shape the runtime cannot explain.

mod compaction;
pub mod compile;
mod config;
pub mod schema;
mod state;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

use crate::{Error, Limits, Result};

pub(crate) use compaction::{checkpoint_cut, compile_checkpoint, projected_tokens};
pub use compaction::{compile_compaction, context_tokens, keep_from, should_compact};
pub use compile::{CompiledRequest, compile, compile_at};
pub use config::{McpBinding, McpServer, McpServers, RequestConfig};
pub use state::{CompactionInfo, State};

/// Validate one call's arguments against a declared tool's schema subset.
pub fn validate_arguments(
    decl: &ToolDecl,
    arguments: &serde_json::Value,
) -> std::result::Result<(), &'static str> {
    schema::validate_arguments(&decl.parameters, arguments)
}

/// Position of an entry in a session journal. Starts at 0 and never reuses a value.
pub type Seq = u64;

/// Journal format version. Bump when an event shape changes incompatibly.
pub const FORMAT_VERSION: u32 = 1;
/// The opt-in format for completed assistant messages and non-durable live frames.
pub const COMPLETED_FORMAT_VERSION: u32 = 2;

pub(crate) fn supports_format(version: u32) -> bool {
    matches!(version, FORMAT_VERSION | COMPLETED_FORMAT_VERSION)
}

/// Projection rules version. Bump when `compile` output for the same journal changes.
pub const COMPILE_VERSION: u32 = 2;

/// One journal row.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    pub seq: Seq,
    pub at: String,
    pub event: Event,
}

/// A piece of model-visible content.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum Content {
    Text {
        text: String,
    },
    /// Inline image, already normalized at ingress (see docs/spec/core.md §4.5).
    Image {
        mime_type: String,
        /// Base64, no data URL prefix.
        data: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<ImageDetail>,
    },
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ImageDetail {
    Low,
    High,
    Auto,
}

impl Content {
    pub fn text(text: impl Into<String>) -> Self {
        Content::Text { text: text.into() }
    }

    /// Approximate serialized size, used for journal limits.
    pub fn as_text(&self) -> Option<&str> {
        match self {
            Content::Text { text } => Some(text),
            Content::Image { .. } => None,
        }
    }

    pub fn is_image(&self) -> bool {
        matches!(self, Content::Image { .. })
    }
}

/// A tool the model may call. `parameters` must stay inside the supported JSON Schema
/// subset, otherwise the declaration is refused.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolDecl {
    pub name: String,
    pub description: String,
    pub parameters: Value,
    /// Routing is a journal fact, not part of the model-facing declaration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp: Option<McpBinding>,
}

/// One tool call requested by the model.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Call {
    pub name: String,
    pub arguments: Value,
    /// Provider-assigned id echoed back on the tool result.
    pub wire_id: String,
}

/// A reference to one call inside an assistant turn. This is the identity of a tool
/// call everywhere else in the journal, so a rejected call needs no synthetic id.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CallRef {
    pub assistant: Seq,
    pub index: usize,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Completed,
    Interrupted,
    Failed,
    Cancelled,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolOutcome {
    Completed,
    Rejected,
    Interrupted,
    Failed,
}

/// Side-effect classification. `Unknown` is never retried automatically.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Effect {
    None,
    Applied,
    Unknown,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Finish {
    Stop,
    ToolCalls,
    Length,
    Error,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Purpose {
    Reply,
    /// Summarizing context inside a compaction run.
    Compaction,
}

/// Where a delivery enters the loop.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Inject {
    /// After the run ends: the message opens a new run.
    Turn,
    /// After the current turn's tool batch settles, before the next request.
    Step,
    /// Interrupt the current stream or an interruptible tool, then inject.
    Preempt,
    /// No message: the next run boundary is spent on a compaction instead of a turn.
    /// Carries no content, because a summary is written by the model, not the caller.
    Compact,
}

impl Inject {
    /// Does this delivery become a `user.message`? Compaction does not: it is work the
    /// loop performs at a boundary, and the only thing it consumes is itself.
    pub fn carries_content(self) -> bool {
        !matches!(self, Inject::Compact)
    }
}

/// Provenance of an injected `user.message`.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeliveryRef {
    pub id: String,
    pub inject: Inject,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigRefs {
    pub provider_model: Seq,
    pub reasoning: Seq,
    pub instructions: Seq,
    pub tools: Seq,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction_prompt: Option<Seq>,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Capabilities {
    pub tools: bool,
    pub images: bool,
    pub reasoning: bool,
}

/// How the request behind one assistant turn was built.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequestSnapshot {
    pub compile_version: u32,
    /// Row id in `provider_models` (immutable snapshot of base_url/key/metadata).
    pub provider_model: i64,
    pub max_output_tokens: u32,
    pub context_window: u32,
    pub capabilities: Capabilities,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageReport {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_write_tokens: u64,
}

impl UsageReport {
    pub fn total(&self) -> u64 {
        self.input_tokens + self.output_tokens + self.cache_read_tokens + self.cache_write_tokens
    }
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResponseMeta {
    /// Provider response id, when it gives one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(default)]
    pub model: String,
}

/// Journal events. `deny_unknown_fields` keeps a newer writer from silently feeding
/// an older reader a meaning it does not understand.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum Event {
    SessionCreated {
        format_version: u32,
        id: String,
        cwd: String,
    },
    ProviderModelChanged {
        /// Row id in `provider_models`. Never a credential.
        provider_model: i64,
    },
    ReasoningChanged {
        effort: Option<String>,
    },
    InstructionsChanged {
        text: String,
    },
    ToolsChanged {
        #[serde(default, skip_serializing_if = "McpServers::is_empty")]
        mcp_servers: McpServers,
        tools: Vec<ToolDecl>,
    },
    CompactionPromptChanged {
        /// An explicit null resets the default; it does not fall back to an older change.
        text: Option<String>,
    },
    UserMessage {
        content: Vec<Content>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        delivery: Option<DeliveryRef>,
    },
    DeliveryRejected {
        delivery_id: String,
        reason: String,
    },
    RunStart {
        #[serde(default)]
        compact: bool,
    },
    RunEnd {
        run: Seq,
        status: Outcome,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        elapsed_ms: Option<u64>,
    },
    AssistantStart {
        run: Seq,
        purpose: Purpose,
        context: Seq,
        config: ConfigRefs,
        request: RequestSnapshot,
    },
    AssistantDelta {
        assistant: Seq,
        text: String,
    },
    AssistantEnd {
        assistant: Seq,
        status: Outcome,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        finish: Option<Finish>,
        calls: Vec<Call>,
        #[serde(default)]
        response: ResponseMeta,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        elapsed_ms: Option<u64>,
    },
    /// Format 2 commits the full assistant output once, not individual chunks.
    AssistantFinished {
        assistant: Seq,
        status: Outcome,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        finish: Option<Finish>,
        #[serde(default, skip_serializing_if = "String::is_empty")]
        text: String,
        #[serde(default, skip_serializing_if = "String::is_empty")]
        reasoning: String,
        calls: Vec<Call>,
        #[serde(default)]
        response: ResponseMeta,
    },
    ThinkingStart {
        assistant: Seq,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source: Option<String>,
    },
    ThinkingDelta {
        thinking: Seq,
        text: String,
    },
    ThinkingEnd {
        thinking: Seq,
        status: Outcome,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        elapsed_ms: Option<u64>,
    },
    UsageReport {
        assistant: Seq,
        codec: String,
        report: UsageReport,
        #[serde(default)]
        raw: Value,
    },
    ToolStart {
        call: CallRef,
        /// Persisted before sending an external call; not reused after rewind.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        idempotency_key: Option<String>,
    },
    ToolOutput {
        call: CallRef,
        text: String,
    },
    ToolEnd {
        call: CallRef,
        status: ToolOutcome,
        effect: Effect,
        content: Vec<Content>,
        /// `codemode` store writes: `Some` sets a key, `None` deletes it. Empty for every
        /// other tool. Replay applies these in order, so a rewind also rewinds the store.
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        store: BTreeMap<String, Option<Value>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        elapsed_ms: Option<u64>,
    },
    CheckpointStart {
        context: Seq,
        keep_from: Seq,
        request: RequestSnapshot,
    },
    CheckpointEnd {
        checkpoint: Seq,
        status: Outcome,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        usage: Option<UsageReport>,
    },
    CompactionStart {
        context: Seq,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        keep_from: Option<Seq>,
    },
    CompactionEnd {
        compaction: Seq,
        status: Outcome,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        elapsed_ms: Option<u64>,
    },
}

impl Event {
    /// Stable tag, used for the storage index and for read-side filtering.
    pub fn kind(&self) -> &'static str {
        match self {
            Event::SessionCreated { .. } => "session.created",
            Event::ProviderModelChanged { .. } => "provider_model.changed",
            Event::ReasoningChanged { .. } => "reasoning.changed",
            Event::InstructionsChanged { .. } => "instructions.changed",
            Event::ToolsChanged { .. } => "tools.changed",
            Event::CompactionPromptChanged { .. } => "compaction_prompt.changed",
            Event::UserMessage { .. } => "user.message",
            Event::DeliveryRejected { .. } => "delivery.rejected",
            Event::RunStart { .. } => "run.start",
            Event::RunEnd { .. } => "run.end",
            Event::AssistantStart { .. } => "assistant.start",
            Event::AssistantDelta { .. } => "assistant.delta",
            Event::AssistantEnd { .. } | Event::AssistantFinished { .. } => "assistant.end",
            Event::ThinkingStart { .. } => "thinking.start",
            Event::ThinkingDelta { .. } => "thinking.delta",
            Event::ThinkingEnd { .. } => "thinking.end",
            Event::UsageReport { .. } => "usage.report",
            Event::ToolStart { .. } => "toolcall.start",
            Event::ToolOutput { .. } => "toolcall.output",
            Event::ToolEnd { .. } => "toolcall.end",
            Event::CompactionStart { .. } | Event::CheckpointStart { .. } => {
                "context.compaction.start"
            }
            Event::CompactionEnd { .. } | Event::CheckpointEnd { .. } => "context.compaction.end",
        }
    }
}

/// Check an input as a standalone journal entry before admitting it to the inbox.
pub(crate) fn check_delivery(event: &Event, at: &str, limits: &Limits) -> Result<usize> {
    let Event::UserMessage {
        content, delivery, ..
    } = event
    else {
        unreachable!("input validation needs a user message")
    };
    // Reserve enough digits for the eventual sequence, even if the inbox waits to be drained.
    state::validate_user_content(content, delivery.as_ref().map(|d| d.id.as_str()), 0, limits)?;
    check_entry_size(
        &Entry {
            seq: Seq::MAX,
            at: at.to_owned(),
            event: event.clone(),
        },
        limits,
    )
}

fn check_entry_size(entry: &Entry, limits: &Limits) -> Result<usize> {
    let len = serde_json::to_vec(entry)?.len();
    if len > limits.max_entry_bytes {
        return Err(Error::Limit {
            seq: entry.seq,
            which: "entry bytes",
        });
    }
    Ok(len)
}

/// One session: its journal plus the validated state derived from it.
///
/// The journal is authoritative; `state` is a cache that `append` keeps in sync only
/// after the whole entry validates.
pub struct Session {
    id: String,
    cwd: String,
    limits: Limits,
    entries: Vec<Entry>,
    state: State,
}

impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Session")
            .field("id", &self.id)
            .field("cwd", &self.cwd)
            .field("entries", &self.entries.len())
            .finish()
    }
}

impl Session {
    /// Create a brand-new session journal: `session.created` followed by nothing else.
    pub fn create(id: &str, cwd: &str, at: &str, limits: Limits) -> Result<Self> {
        Self::create_with_format(id, cwd, at, limits, FORMAT_VERSION)
    }

    pub fn create_with_format(
        id: &str,
        cwd: &str,
        at: &str,
        limits: Limits,
        format_version: u32,
    ) -> Result<Self> {
        if !supports_format(format_version) {
            return Err(Error::FormatVersion {
                found: format_version,
                expected: COMPLETED_FORMAT_VERSION,
            });
        }
        let entries = Vec::new();
        let mut session = Session {
            id: id.to_string(),
            cwd: cwd.to_string(),
            limits,
            entries,
            state: State::default(),
        };
        session.append(
            Event::SessionCreated {
                format_version,
                id: id.to_string(),
                cwd: cwd.to_string(),
            },
            at.to_string(),
        )?;
        Ok(session)
    }

    /// Replay a stored journal. Refuses gaps, a bad header and an unknown version.
    pub fn open(id: &str, entries: Vec<Entry>, limits: Limits) -> Result<Self> {
        let first = entries
            .first()
            .ok_or_else(|| Error::EmptySession(id.to_string()))?;
        let Event::SessionCreated {
            format_version,
            cwd,
            ..
        } = &first.event
        else {
            return Err(Error::Invalid {
                seq: first.seq,
                reason: "first event must create session",
            });
        };
        if !supports_format(*format_version) {
            return Err(Error::FormatVersion {
                found: *format_version,
                expected: COMPLETED_FORMAT_VERSION,
            });
        }
        let cwd = cwd.clone();
        let mut session = Session {
            id: id.to_string(),
            cwd,
            limits,
            entries: Vec::with_capacity(entries.len()),
            state: State::default(),
        };
        for entry in entries {
            if entry.seq != session.entries.len() as Seq {
                return Err(Error::Gap {
                    session: id.to_string(),
                    seq: entry.seq,
                });
            }
            // Replay is not a candidate append: the journal is already stored, so there is
            // nothing to roll back and no reason to validate against a copy of the state.
            // `plan` clones the state on purpose (a failed write must not leave the journal
            // ahead of storage), which made replaying a journal quadratic in its length.
            session.state.apply(&entry, &session.limits)?;
            session.push(entry);
        }
        Ok(session)
    }

    /// Validate an event and build its entry without touching the journal. The caller
    /// persists it first and then calls [`Session::commit`], so a failed write cannot
    /// leave the in-memory journal ahead of storage.
    pub fn plan(&self, event: Event, at: String) -> Result<Entry> {
        Ok(self.prepare([event], at)?.0.pop().expect("one event"))
    }

    fn prepare(
        &self,
        events: impl IntoIterator<Item = Event>,
        at: String,
    ) -> Result<(Vec<Entry>, State)> {
        let mut probe = self.state.clone();
        let mut planned = Vec::new();
        for (seq, event) in (self.entries.len() as Seq..).zip(events) {
            let entry = Entry {
                seq,
                at: at.clone(),
                event,
            };
            check_entry_size(&entry, &self.limits)?;
            probe.apply(&entry, &self.limits)?;
            planned.push(entry);
        }
        Ok((planned, probe))
    }

    /// Prepare once, persist atomically, then publish the exact state that was validated.
    pub(crate) fn transition(
        &mut self,
        events: impl IntoIterator<Item = Event>,
        at: String,
        persist: impl FnOnce(&str, &[Entry]) -> Result<()>,
    ) -> Result<()> {
        let (entries, next) = self.prepare(events, at)?;
        persist(&self.id, &entries)?;
        self.state = next;
        for entry in entries {
            self.push(entry);
        }
        Ok(())
    }

    /// Apply a previously planned entry. Must follow the matching `plan`.
    pub fn commit(&mut self, entry: Entry) -> Result<Seq> {
        let seq = entry.seq;
        if seq != self.entries.len() as Seq {
            return Err(Error::Gap {
                session: self.id.clone(),
                seq,
            });
        }
        self.state.apply(&entry, &self.limits)?;
        self.push(entry);
        Ok(seq)
    }

    fn push(&mut self, entry: Entry) {
        if entry.seq == 0
            && let Event::SessionCreated { id, cwd, .. } = &entry.event
        {
            self.id = id.clone();
            self.cwd = cwd.clone();
        }
        self.entries.push(entry);
    }

    /// Validate and append. A rejected append changes nothing.
    pub fn append(&mut self, event: Event, at: String) -> Result<Seq> {
        self.transition([event], at, |_, _| Ok(()))?;
        Ok(self.last_seq())
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn cwd(&self) -> &str {
        &self.cwd
    }

    pub fn limits(&self) -> &Limits {
        &self.limits
    }

    pub fn entries(&self) -> &[Entry] {
        &self.entries
    }

    /// A validated journal prefix through the supplied seq, inclusive. Its configuration
    /// and message floor are both derived from that same prefix.
    pub fn prefix(&self, through: Seq) -> Result<Self> {
        let end = usize::try_from(through)
            .ok()
            .and_then(|index| index.checked_add(1));
        let entries = end.and_then(|end| self.entries.get(..end)).ok_or_else(|| {
            Error::InvalidArgument(format!("seq {through} is not in the journal"))
        })?;
        Self::open(self.id(), entries.to_vec(), self.limits.clone())
    }

    /// Advertise only prefixes that can actually be rewound to, never the inner
    /// run.end of a compaction. Keep one initial checkpoint, then conversation boundaries.
    pub(crate) fn rewind_points(&self) -> Result<Vec<(&Entry, &'static str)>> {
        let mut state = State::default();
        let mut initial = None;
        let mut seen_input = false;
        let mut points = Vec::new();
        for entry in &self.entries {
            state.apply(entry, &self.limits)?;
            seen_input |= matches!(&entry.event, Event::UserMessage { .. });
            if !state.is_rewind_boundary() {
                continue;
            }
            if !seen_input {
                initial = Some(entry);
            } else if matches!(
                &entry.event,
                Event::RunEnd { .. } | Event::CompactionEnd { .. }
            ) {
                points.push((entry, "turn"));
            }
        }
        if let Some(entry) = initial {
            points.insert(0, (entry, "empty"));
        }
        Ok(points)
    }

    pub fn request_config(&self) -> RequestConfig<'_> {
        RequestConfig::from_entries(self.entries())
    }

    pub fn state(&self) -> &State {
        &self.state
    }

    pub fn last_seq(&self) -> Seq {
        self.entries.len().saturating_sub(1) as Seq
    }
}
