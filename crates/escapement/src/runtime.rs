//! The loop engine: one agent at a time, driven by deliveries and journalled as it goes.
//!
//! Ordering rules that matter (docs/spec/core.md §6.2):
//! * deliveries are accepted durably, then injected in bounded batches at step boundaries;
//! * preemption interrupts an operation, not the run; the step settles before injection;
//! * cancellation stops the runner and leaves unconsumed deliveries in the inbox.

mod checkpoint;
mod control;
mod dispatch;
mod live;
mod model;
mod runner;
mod tool_batch;

pub use live::{LiveFrame, LiveSubscription};

use control::{RunControl, RunnerLease};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::codemode;
use crate::environment::{Access, EnvSpec, Environment};
use crate::mcp::{self, McpServerInputs};
use crate::provider::{Cancel, ChatBackend, Gateway, ModelInfo};
use crate::session::{
    self, Content, DeliveryRef, Effect, Event, Inject, Outcome, Seq, Session, ToolDecl, ToolOutcome,
};
use crate::store::{
    AgentRow, Consumption, Cursor, ProviderModelRow, Store, StoredDelivery, UsageTotals,
};
use crate::tools;
use crate::{Error, Limits, Result};

#[derive(Clone, Debug, Deserialize)]
pub struct CreateAgent {
    /// Retired. Only 2 is accepted; the field stays so an old client gets a clear error
    /// instead of silently creating a journal it cannot read.
    #[serde(default)]
    pub format_version: Option<u32>,
    /// Client-chosen identity for retry-safe creation (`ag_[A-Za-z0-9_-]{1,56}`).
    /// Repeating the request returns the existing agent instead of creating a duplicate.
    #[serde(default)]
    pub id: Option<String>,
    pub name: String,
    pub instructions: String,
    pub provider_model: i64,
    #[serde(default)]
    pub reasoning: Option<String>,
    #[serde(default)]
    pub tools: Option<Vec<ToolDecl>>,
    /// Replace the tool surface with one `codemode` tool. Defaults to on: a new agent's
    /// model writes a script that calls `read`/`write`/`edit`/`bash` and MCP tools.
    #[serde(default)]
    pub code_mode: Option<bool>,
    #[serde(default)]
    pub mcp_servers: McpServerInputs,
    #[serde(default)]
    pub compaction_prompt: Option<String>,
    #[serde(default)]
    pub cwd: Option<String>,
    /// `{"kind":"local"}` or `{"kind":"docker","image":"..."}`. Immutable after
    /// creation: changing where an agent's tools run mid-life would make its journal
    /// impossible to explain.
    #[serde(default)]
    pub environment: Option<Value>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PatchApply {
    /// Apply now; reject while a run is open.
    #[default]
    Now,
    /// Apply at the next run boundary. A running turn keeps its model.
    NextTurn,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct PatchAgent {
    #[serde(default)]
    pub instructions: Option<String>,
    #[serde(default)]
    pub provider_model: Option<i64>,
    #[serde(default)]
    pub reasoning: Option<String>,
    #[serde(default)]
    pub tools: Option<Vec<ToolDecl>>,
    /// Omitted = keep the current mode; `true` adds the `codemode` tool, `false` removes it.
    #[serde(default)]
    pub code_mode: Option<bool>,
    #[serde(default)]
    pub mcp_servers: Option<McpServerInputs>,
    /// Omitted = keep, null = reset, string = replace.
    #[serde(default, deserialize_with = "nullable_patch")]
    pub compaction_prompt: Option<Option<String>>,
    /// Only `provider_model` can be deferred; see `PatchApply`.
    #[serde(default)]
    pub apply: PatchApply,
}

fn nullable_patch<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<Option<String>>, D::Error> {
    Option::deserialize(deserializer).map(Some)
}

#[derive(Clone, Debug, Deserialize)]
pub struct Delivery {
    #[serde(default)]
    pub id: Option<String>,
    pub inject: Inject,
    /// Empty only for a compaction, which carries no message.
    #[serde(default)]
    pub content: Vec<Content>,
    #[serde(default)]
    pub source: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct DeliverAck {
    pub delivery_id: String,
    pub duplicate: bool,
    pub position: u64,
}

/// What a rewind did. `last_seq` is the new head, so a caller can tell the journal it now
/// holds from the one it asked about.
#[derive(Clone, Debug, Serialize)]
pub struct RewindAck {
    pub session_id: String,
    pub last_seq: u64,
    pub removed: usize,
}

/// A position a session can be rewound to: a boundary the journal can stand on.
#[derive(Clone, Debug, Serialize)]
pub struct Checkpoint {
    pub seq: u64,
    pub at: String,
    /// `empty` (the session, before its first turn) or `turn` (right after a run ended).
    pub kind: &'static str,
}

/// Builds the network backend for one provider row. A factory (rather than a single
/// backend) is what lets one runtime serve agents on different models.
pub trait BackendFactory: Send + Sync {
    type Backend: ChatBackend;
    fn build(&self, row: &ProviderModelRow) -> Result<Self::Backend>;
}

pub struct HttpFactory;

impl BackendFactory for HttpFactory {
    type Backend = Gateway;

    fn build(&self, row: &ProviderModelRow) -> Result<Gateway> {
        Gateway::new(
            row.id,
            &row.base_url,
            &row.api_key,
            &row.model,
            &row.metadata,
        )
    }
}

pub struct Engine<F: BackendFactory> {
    store: Arc<Store>,
    factory: F,
    limits: Limits,
    data_dir: PathBuf,
    runners: Mutex<HashMap<String, Arc<RunControl>>>,
    counter: AtomicU64,
    live: live::Live,
}

impl<F: BackendFactory> Engine<F> {
    pub fn new(store: Store, factory: F, limits: Limits, data_dir: impl Into<PathBuf>) -> Self {
        Self::with_store(Arc::new(store), factory, limits, data_dir)
    }

    pub fn with_store(
        store: Arc<Store>,
        factory: F,
        limits: Limits,
        data_dir: impl Into<PathBuf>,
    ) -> Self {
        Engine {
            store,
            factory,
            limits,
            data_dir: data_dir.into(),
            runners: Mutex::new(HashMap::new()),
            counter: AtomicU64::new(0),
            live: live::Live::default(),
        }
    }

    pub fn store(&self) -> &Store {
        &self.store
    }

    pub fn limits(&self) -> &Limits {
        &self.limits
    }

    fn next_id(&self, prefix: &str) -> String {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0);
        let counter = self.counter.fetch_add(1, Ordering::SeqCst);
        let mut hasher = Sha256::new();
        hasher.update(nanos.to_le_bytes());
        hasher.update(counter.to_le_bytes());
        let digest = hasher.finalize();
        let hex: String = digest[..8]
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        format!("{prefix}_{hex}")
    }

    // ------------------------------------------------------------- lifecycle

    pub async fn create_agent(&self, input: CreateAgent) -> Result<AgentRow> {
        Ok(self.create_agent_idempotent(input).await?.0)
    }

    /// Create an agent, or return the one already created for a client-supplied `id`.
    ///
    /// The second element is `true` only for the call that actually wrote the journal.
    pub async fn create_agent_idempotent(&self, input: CreateAgent) -> Result<(AgentRow, bool)> {
        if input
            .format_version
            .is_some_and(|version| version != session::FORMAT_VERSION)
        {
            return Err(Error::FormatVersion {
                found: input.format_version.unwrap_or_default(),
                expected: session::FORMAT_VERSION,
            });
        }
        let explicit = input.id.clone();
        if let Some(id) = &explicit {
            validate_agent_id(id)?;
            if let Some(agent) = self.store.get_agent(id)? {
                return Ok((agent, false));
            }
        }
        self.store
            .get_provider_model(input.provider_model)?
            .ok_or(Error::NotFound)?;
        if input.name.trim().is_empty() {
            return Err(Error::InvalidArgument("name must not be empty".into()));
        }
        if input.instructions.trim().is_empty() {
            return Err(Error::InvalidArgument(
                "instructions must not be empty".into(),
            ));
        }
        let now = now();
        let (id, session_id) = match &explicit {
            Some(id) => (id.clone(), derived_session_id(id)),
            None => (self.next_id("ag"), self.next_id("se")),
        };
        if let Some(owner) = self.store.agent_of_session(&session_id)? {
            return Err(Error::Conflict(format!(
                "session {session_id} already belongs to {owner}"
            )));
        }
        let cwd = input.cwd.clone().unwrap_or_else(|| {
            self.data_dir
                .join("workspaces")
                .join(&id)
                .display()
                .to_string()
        });
        let env = input
            .environment
            .unwrap_or_else(|| serde_json::json!({ "kind": "local" }));
        // Reject an unusable environment at creation, not on the first tool call.
        env_spec(&cwd, &env)?;

        let mut journal = Session::create(&session_id, &cwd, &now, self.limits.clone())?;
        journal.append(
            Event::ProviderModelChanged {
                provider_model: input.provider_model,
            },
            now.clone(),
        )?;
        journal.append(
            Event::ReasoningChanged {
                effort: input.reasoning,
            },
            now.clone(),
        )?;
        journal.append(
            Event::InstructionsChanged {
                text: input.instructions,
            },
            now.clone(),
        )?;
        let mut tools = input
            .tools
            .unwrap_or_else(|| tools::builtin_tools(&self.limits));
        validate_builtin_tools(&tools)?;
        let (mcp_servers, external) = mcp::discover(input.mcp_servers, &self.limits).await?;
        tools.extend(external);
        let tools = with_code_mode(tools, input.code_mode.unwrap_or(true), &self.limits);
        journal.append(Event::ToolsChanged { mcp_servers, tools }, now.clone())?;
        if let Some(text) = input.compaction_prompt {
            journal.append(
                Event::CompactionPromptChanged { text: Some(text) },
                now.clone(),
            )?;
        }
        std::fs::create_dir_all(&cwd)?;
        let agent = AgentRow {
            id,
            name: input.name,
            cwd,
            env,
            session_id,
            status: "idle".into(),
            created_at: now.clone(),
            updated_at: now,
            preview: None,
            usage: UsageTotals::default(),
        };
        if let Err(error) = self.store.create_agent_session(&agent, journal.entries()) {
            // Two concurrent requests with the same client id: the loser returns the
            // winner's agent instead of surfacing a primary-key error.
            if explicit.is_some()
                && let Some(existing) = self.store.get_agent(&agent.id)?
            {
                return Ok((existing, false));
            }
            return Err(error);
        }
        Ok((agent, true))
    }

    pub async fn patch_agent(&self, agent_id: &str, patch: PatchAgent) -> Result<AgentRow> {
        self.agent(agent_id)?;
        if patch.apply == PatchApply::NextTurn {
            return self.defer_provider_model(agent_id, &patch);
        }
        if self.is_running(agent_id) {
            return Err(Error::Conflict(
                "agent is running; cancel it before changing configuration".into(),
            ));
        }
        if let Some(tools) = &patch.tools {
            validate_builtin_tools(tools)?;
        }
        // Do network I/O before taking the mutation gate, then recheck the boundary.
        let discovered = match patch.mcp_servers {
            Some(servers) => Some(mcp::discover(servers, &self.limits).await?),
            None => None,
        };
        let _gate = self.lock_idle(agent_id)?;
        let mut journal = self.load(agent_id)?;
        if !journal.state().is_boundary() {
            return Err(Error::Conflict(
                "agent journal is not at a run boundary".into(),
            ));
        }
        let start = journal.entries().len();
        let at = now();
        if let Some(provider_model) = patch.provider_model {
            self.store
                .get_provider_model(provider_model)?
                .ok_or(Error::NotFound)?;
            journal.append(Event::ProviderModelChanged { provider_model }, at.clone())?;
        }
        if let Some(reasoning) = patch.reasoning {
            let effort = (!reasoning.trim().is_empty()).then_some(reasoning);
            journal.append(Event::ReasoningChanged { effort }, at.clone())?;
        }
        if let Some(text) = patch.instructions {
            journal.append(Event::InstructionsChanged { text }, at.clone())?;
        }
        if patch.tools.is_some() || discovered.is_some() || patch.code_mode.is_some() {
            let current = journal.request_config();
            let current_mode = codemode::is_enabled(current.tools);
            let mode = patch.code_mode.unwrap_or(current_mode);
            let mut tools = patch.tools.unwrap_or_else(|| {
                current
                    .tools
                    .iter()
                    .filter(|tool| tool.mcp.is_none())
                    .cloned()
                    .collect()
            });
            let (mcp_servers, external) = discovered.unwrap_or_else(|| {
                (
                    current.mcp_servers.cloned().unwrap_or_default(),
                    current
                        .tools
                        .iter()
                        .filter(|tool| tool.mcp.is_some())
                        .cloned()
                        .collect(),
                )
            });
            tools.extend(external);
            let tools = with_code_mode(tools, mode, &self.limits);
            journal.append(Event::ToolsChanged { mcp_servers, tools }, at.clone())?;
        }
        if let Some(text) = patch.compaction_prompt {
            journal.append(Event::CompactionPromptChanged { text }, at)?;
        }
        // Validate all changes on the disposable journal before writing them together.
        // A synchronous model change also supersedes any deferred one.
        if patch.provider_model.is_some() {
            self.store.append_entries_and_clear_pending_model(
                journal.id(),
                agent_id,
                &journal.entries()[start..],
            )?;
        } else {
            self.store
                .append_entries(journal.id(), &journal.entries()[start..])?;
        }
        self.agent(agent_id)
    }

    /// Queue a model change for the next run boundary. Unlike the synchronous patch this
    /// does not touch the journal, so a running step keeps the model it started with.
    fn defer_provider_model(&self, agent_id: &str, patch: &PatchAgent) -> Result<AgentRow> {
        let Some(provider_model) = patch.provider_model else {
            return Err(Error::InvalidArgument(
                "apply=next_turn requires provider_model".into(),
            ));
        };
        if patch.instructions.is_some()
            || patch.reasoning.is_some()
            || patch.tools.is_some()
            || patch.code_mode.is_some()
            || patch.mcp_servers.is_some()
            || patch.compaction_prompt.is_some()
        {
            return Err(Error::InvalidArgument(
                "apply=next_turn only supports provider_model".into(),
            ));
        }
        self.store
            .get_provider_model(provider_model)?
            .ok_or(Error::NotFound)?;
        if self.store.delivery_model(agent_id)? == Some(provider_model) {
            self.store.clear_pending_provider_model(agent_id)?;
        } else {
            self.store
                .set_pending_provider_model(agent_id, provider_model)?;
        }
        self.agent(agent_id)
    }

    pub fn delete_agent(&self, agent_id: &str) -> Result<()> {
        self.delete_agent_with_purge(agent_id, false)
    }

    pub fn delete_agent_with_purge(&self, agent_id: &str, purge: bool) -> Result<()> {
        let _gate = self.lock_idle(agent_id)?;
        let agent = self.agent(agent_id)?;
        if purge {
            self.store
                .delete_agent_and_purge(agent_id, &agent.session_id)
        } else {
            self.store.delete_agent(agent_id)
        }
    }

    /// Prevent the target runner from starting during a synchronous journal mutation.
    fn lock_idle(
        &self,
        agent_id: &str,
    ) -> Result<std::sync::MutexGuard<'_, HashMap<String, Arc<RunControl>>>> {
        let gate = self.runners.lock().unwrap();
        if gate.contains_key(agent_id) {
            return Err(Error::Conflict("agent is running".into()));
        }
        Ok(gate)
    }

    /// Release what outlives a run. Called by the daemon on delete; a container is not a
    /// source of truth, so failing to settle must not fail the delete.
    pub async fn settle(&self, agent: &AgentRow) -> Result<()> {
        let env = Environment::prepare(
            env_spec(&agent.cwd, &agent.env)?,
            self.data_dir.join("tool-output").join(&agent.session_id),
            Cancel::default(),
        )
        .await?;
        env.settle().await
    }

    pub fn agent(&self, agent_id: &str) -> Result<AgentRow> {
        self.store.get_agent(agent_id)?.ok_or(Error::NotFound)
    }

    pub fn agents(
        &self,
        cursor: Option<&Cursor>,
        limit: usize,
        status: Option<&str>,
    ) -> Result<(Vec<AgentRow>, Option<Cursor>)> {
        self.store.list_agents(cursor, limit, status)
    }

    /// Replay a session from storage. A missing or inconsistent journal is an error, not
    /// an empty session: an agent whose history cannot be read must not run.
    pub fn load(&self, agent_id: &str) -> Result<Session> {
        let agent = self.agent(agent_id)?;
        self.session(&agent.session_id)
    }

    /// Load a session without going through its agent.
    ///
    /// Reads are projections of the journal, and the journal outlives the agent: after a
    /// `DELETE` the history must stay readable (spec §9), so nothing on the read path may
    /// require the agent row to exist.
    pub fn session(&self, session_id: &str) -> Result<Session> {
        // Check the stored format before deserializing any entry. A retired format may
        // contain event variants this build cannot parse; the caller should get a clean
        // `FormatVersion`, not an "unknown variant" JSON error from somewhere inside.
        match self.store.session_format(session_id) {
            Ok(found) if found != session::FORMAT_VERSION => {
                return Err(Error::FormatVersion {
                    found,
                    expected: session::FORMAT_VERSION,
                });
            }
            Ok(_) | Err(Error::NotFound) => {}
            Err(error) => return Err(error),
        }
        let entries = self.store.all_entries(session_id)?;
        Session::open(session_id, entries, self.limits.clone())
    }

    pub fn entries(
        &self,
        session_id: &str,
        from: u64,
        until: Option<u64>,
        limit: usize,
    ) -> Result<Vec<session::Entry>> {
        self.store.entries(session_id, from, until, limit)
    }

    pub fn session_of(&self, session_id: &str) -> Result<Option<String>> {
        self.store.agent_of_session(session_id)
    }

    // -------------------------------------------------------------- delivery

    /// Durable input plus the runner action associated with its injection point.
    pub fn deliver(self: &Arc<Self>, agent_id: &str, delivery: Delivery) -> Result<DeliverAck>
    where
        F: 'static,
    {
        let inject = delivery.inject;
        let ack = self.enqueue(agent_id, delivery)?;
        if !ack.duplicate {
            match inject {
                Inject::Turn | Inject::Compact => {
                    // The acceptance was already committed. Deletion can win the
                    // subsequent wake race without retroactively rejecting the delivery.
                    match self.start(agent_id) {
                        Ok(()) | Err(Error::NotFound) => {}
                        Err(error) => return Err(error),
                    }
                }
                Inject::Preempt => {
                    let control = self.runners.lock().unwrap().get(agent_id).cloned();
                    if let Some(control) = control {
                        let _gate = control.steering.lock().unwrap();
                        if self.store.is_pending(agent_id, &ack.delivery_id)? {
                            control.preempt();
                        }
                    }
                }
                Inject::Step => {}
            }
        }
        Ok(ack)
    }

    /// Inbox-only entry point for embedders that drive the engine with `run` themselves.
    pub fn enqueue(&self, agent_id: &str, delivery: Delivery) -> Result<DeliverAck> {
        self.agent(agent_id)?;
        self.accept_input(agent_id, delivery, None)
    }

    /// A steering delivery is scoped to the run that is open now, not the next run.
    ///
    /// `run` is the `run.start` seq the caller believes it is steering. If that run has
    /// already closed the delivery is refused; when the race is narrower (the run ends
    /// after acceptance), `end_run` rejects the queued row in the same transaction.
    pub fn steer(&self, agent_id: &str, run: Seq, mut delivery: Delivery) -> Result<DeliverAck> {
        self.agent(agent_id)?;
        if run > i64::MAX as u64 || delivery.id.as_ref().is_some_and(|id| id.len() > 256) {
            return Err(Error::InvalidArgument(
                "invalid steering run or delivery id".into(),
            ));
        }
        delivery.inject = Inject::Step;
        self.accept_input(agent_id, delivery, Some(run))
    }

    fn accept_input(
        &self,
        agent_id: &str,
        delivery: Delivery,
        target: Option<Seq>,
    ) -> Result<DeliverAck> {
        // A compaction carries no message: the summary is written by the model, at a boundary,
        // from history that already exists.
        if delivery.inject.carries_content() {
            if delivery.content.is_empty() {
                return Err(Error::InvalidArgument("empty delivery".into()));
            }
        } else if !delivery.content.is_empty() {
            return Err(Error::InvalidArgument(
                "a compaction delivery carries no content".into(),
            ));
        }
        let id = delivery.id.unwrap_or_else(|| self.next_id("dl"));
        if id.trim().is_empty() {
            return Err(Error::InvalidArgument("empty delivery id".into()));
        }
        for _ in 0..3 {
            let model = self.store.delivery_model(agent_id)?;
            let supports_images = if delivery.content.iter().any(Content::is_image)
                && let Some(id) = model
            {
                let row = self.store.get_provider_model(id)?.ok_or(Error::NotFound)?;
                ModelInfo::from_metadata(&row.metadata).capabilities.images
            } else {
                false
            };
            let stored = StoredDelivery {
                id: id.clone(),
                inject: delivery.inject,
                content: crate::ingress::normalize_all(
                    &delivery.content,
                    supports_images,
                    &self.limits,
                ),
                source: delivery.source.clone(),
                accepted_at: now(),
            };
            if stored.inject.carries_content() {
                session::check_delivery(&user_event(&stored), &stored.accepted_at, &self.limits)?;
            }
            let steering = matches!(stored.inject, Inject::Step | Inject::Preempt);
            let control = if steering {
                self.runners.lock().unwrap().get(agent_id).cloned()
            } else {
                None
            };
            // Pair this check with `end_run`, which rejects queued steering in the same
            // transaction that closes the run: either the row is inserted before the
            // rejection and is discarded there, or the run is already gone and the
            // delivery is refused here. A step must never leak into the next run.
            let _gate = control
                .as_ref()
                .map(|control| control.steering.lock().unwrap());
            if steering {
                match self.store.open_run(agent_id)? {
                    Some(open) if target.is_none_or(|run| run == open) => {}
                    Some(_) => {
                        return Err(Error::Conflict("target run is no longer active".into()));
                    }
                    None => {
                        return Err(Error::Conflict(
                            "no open run; deliver a turn instead".into(),
                        ));
                    }
                }
            }
            if let Some((duplicate, position)) =
                self.store.accept_delivery(agent_id, &stored, model)?
            {
                return Ok(DeliverAck {
                    delivery_id: id,
                    duplicate,
                    position,
                });
            }
        }
        Err(Error::Conflict(
            "agent model changed during delivery".into(),
        ))
    }

    pub fn cancel(&self, agent_id: &str) {
        if let Some(control) = self.runners.lock().unwrap().get(agent_id) {
            control.cancel();
        }
    }

    /// Positions this session can be rewound to.
    ///
    /// A boundary is either the very start or the end of a run — the only places the journal
    /// can be cut without leaving a half turn behind (an assistant without its end, a call
    /// without its result, a compaction without its summary).
    pub fn checkpoints(&self, session_id: &str) -> Result<Vec<Checkpoint>> {
        let journal = self.session(session_id)?;
        Ok(journal
            .rewind_points()?
            .into_iter()
            .map(|(entry, kind)| Checkpoint {
                seq: entry.seq,
                at: entry.at.clone(),
                kind,
            })
            .collect())
    }

    /// Cut the journal back to `to_seq` and forget everything after it.
    ///
    /// The journal is the source of truth, so this does not hide a tail: it deletes it, and the
    /// queue is reconciled with the result (see `Store::rewind_session`). Usage totals are
    /// deliberately **not** rolled back — they record money already spent, which a rewind
    /// cannot unspend.
    pub fn rewind(&self, session_id: &str, to_seq: u64) -> Result<RewindAck> {
        let agent_id = self.session_of(session_id)?.ok_or(Error::NotFound)?;
        let _gate = self.lock_idle(&agent_id)?;
        self.agent(&agent_id)?;
        let journal = self.session(session_id)?;
        if to_seq >= journal.last_seq() {
            return Err(Error::InvalidArgument(
                "to_seq is not behind the journal head".into(),
            ));
        }
        let truncated = journal.prefix(to_seq)?;
        if !truncated.state().is_rewind_boundary() {
            return Err(Error::InvalidArgument(format!(
                "seq {to_seq} is not a configured run boundary"
            )));
        }
        let removed = self.store.rewind_session(session_id, &agent_id, to_seq)?;
        self.refresh_preview(&agent_id, &truncated)?;
        self.store.set_status(&agent_id, "idle")?;
        self.store.touch_agent(&agent_id)?;
        Ok(RewindAck {
            session_id: session_id.to_string(),
            last_seq: to_seq,
            removed,
        })
    }

    /// The preview is derived from the journal tail, so it has to follow a rewind.
    fn refresh_preview(&self, agent_id: &str, journal: &Session) -> Result<()> {
        let mut text = String::new();
        for entry in journal.entries().iter().rev() {
            match &entry.event {
                Event::AssistantFinished { text: delta, .. } => text.insert_str(0, delta),
                Event::AssistantStart { .. } => break,
                _ => {}
            }
        }
        let trimmed = text.trim();
        if trimmed.is_empty() {
            return self.store.clear_preview(agent_id);
        }
        let preview: String = trimmed.chars().take(280).collect();
        self.store
            .set_preview(agent_id, journal.last_seq(), "assistant", &preview)
    }

    // ------------------------------------------------------------------- run

    /// Wake an idle agent. Reserve its runner synchronously so a following cancel,
    /// patch or delete observes it before the spawned future is polled.
    pub fn start(self: &Arc<Self>, agent_id: &str) -> Result<()>
    where
        F: 'static,
    {
        self.agent(agent_id)?;
        if let Some(mut lease) = self.reserve(agent_id) {
            tokio::spawn(async move {
                if let Err(error) = lease.drive().await
                    && !matches!(error, Error::Cancelled)
                {
                    eprintln!("run {agent_id}: {error}", agent_id = lease.id);
                }
            });
        }
        Ok(())
    }

    /// Drive one agent synchronously with respect to the caller. Competes for the
    /// same runner slot as background commands.
    pub async fn run(self: &Arc<Self>, agent_id: &str) -> Result<()> {
        let mut lease = self
            .reserve(agent_id)
            .ok_or_else(|| Error::Conflict("agent is already running".into()))?;
        lease.drive().await
    }

    fn reserve(self: &Arc<Self>, id: &str) -> Option<RunnerLease<F>> {
        let mut runners = self.runners.lock().unwrap();
        if runners.contains_key(id) {
            return None;
        }
        let control = Arc::new(RunControl::default());
        runners.insert(id.to_owned(), control.clone());
        Some(RunnerLease::new(self.clone(), id.to_owned(), control))
    }

    pub fn is_running(&self, agent_id: &str) -> bool {
        self.runners.lock().unwrap().contains_key(agent_id)
    }

    /// Validate the whole transition, durably append it (and settle its inbox rows),
    /// then advance the live projection. Network I/O never runs in a transaction.
    fn commit_batch(
        &self,
        journal: &mut Session,
        agent_id: &str,
        events: impl IntoIterator<Item = Event>,
        deliveries: &[&str],
    ) -> Result<()> {
        self.persist(journal, agent_id, events, deliveries, None)
    }

    fn persist(
        &self,
        journal: &mut Session,
        agent_id: &str,
        events: impl IntoIterator<Item = Event>,
        deliveries: &[&str],
        cost: Option<f64>,
    ) -> Result<()> {
        persist_transition(
            &self.store,
            journal,
            agent_id,
            events,
            Consumption::AtTail(deliveries),
            cost,
        )
    }

    fn commit(&self, journal: &mut Session, agent_id: &str, event: Event) -> Result<Seq> {
        self.commit_batch(journal, agent_id, [event], &[])?;
        Ok(journal.last_seq())
    }

    /// Do what the caller asked for at a boundary: compact now, whatever the context size says.
    ///
    /// The request is consumed whether or not there was anything to summarise — an empty
    /// compaction would cost a model call and produce a summary of nothing, which reads like
    /// preserved history. A cancelled compaction leaves the request queued so the next `start`
    /// retries it, and a failed one is consumed (the journal holds `compaction.end{failed}`).
    async fn manual_compact(
        &self,
        journal: &mut Session,
        agent_id: &str,
        pending: &[StoredDelivery],
        cancel: &Cancel,
    ) -> Result<()> {
        let asked: Vec<&str> = pending
            .iter()
            .filter(|delivery| delivery.inject == Inject::Compact)
            .map(|delivery| delivery.id.as_str())
            .collect();
        let (row, info) = self.model_row(journal)?;
        // The newest turn is always kept, so "nothing droppable" means there is no
        // conversation to summarise yet.
        let keep = session::checkpoint_cut(
            journal,
            self.limits.keep_recent_tokens.min(info.context_window / 4),
        );
        if let Some(keep) = keep {
            self.checkpoint(journal, agent_id, &row, &info, keep, &asked, cancel)
                .await?;
        } else {
            self.store.append_transition(
                journal.id(),
                agent_id,
                &[],
                Consumption::AtTail(&asked),
                None,
            )?;
        }
        Ok(())
    }

    /// Inject each delivery as its own event, retaining provenance and acceptance order.
    /// A newly opened run and its input commit together.
    fn inject(
        &self,
        journal: &mut Session,
        agent_id: &str,
        deliveries: &[StoredDelivery],
        open_run: bool,
    ) -> Result<bool> {
        let at = now();
        let mut events = Vec::new();
        let mut consumption = Vec::new();
        let mut injected = false;
        for item in deliveries {
            if journal.state().delivered(&item.id) {
                self.store.consume(agent_id, &item.id)?;
                continue;
            }
            let event = user_event(item);
            let event = match session::check_delivery(&event, &at, &self.limits) {
                Ok(_) => {
                    injected = true;
                    event
                }
                Err(error) => {
                    let delivery_id = if item.id.len() <= 256 {
                        item.id.clone()
                    } else {
                        let hash: String = Sha256::digest(item.id.as_bytes())
                            .iter()
                            .map(|b| format!("{b:02x}"))
                            .collect();
                        format!("sha256:{hash}")
                    };
                    Event::DeliveryRejected {
                        delivery_id,
                        reason: error.to_string(),
                    }
                }
            };
            consumption.push((item.id.as_str(), events.len()));
            events.push(event);
        }
        if injected && open_run {
            events.push(Event::RunStart {});
        }
        if !events.is_empty() {
            persist_transition(
                &self.store,
                journal,
                agent_id,
                events,
                Consumption::AtEntry(&consumption),
                None,
            )?;
        }
        Ok(injected)
    }

    /// Settle open facts from a crashed runner.
    fn recover(&self, journal: &mut Session, agent_id: &str) -> Result<()> {
        let state = journal.state();
        let mut events = turn_end_events(state);
        events.extend(interrupted_tools(state, "interrupted by restart"));
        if let Some(checkpoint) = state.compaction() {
            events.push(Event::CheckpointEnd {
                checkpoint,
                status: Outcome::Interrupted,
                summary: None,
                usage: None,
            });
        }
        let rejected = if state.run().is_some() {
            // Steering belongs to the run that was open when it was accepted. A restart
            // cannot resume that run, so these are closed here, not carried forward.
            self.store.pending_steering_ids(agent_id)?
        } else {
            Vec::new()
        };
        let offset = events.len();
        events.extend(
            rejected
                .iter()
                .map(|id| rejected_steer(id, "target run interrupted by restart")),
        );
        if let Some(run) = state.run() {
            events.push(Event::RunEnd {
                run,
                status: Outcome::Interrupted,
                elapsed_ms: None,
            });
        }
        if !events.is_empty() {
            let consumption: Vec<_> = rejected
                .iter()
                .enumerate()
                .map(|(i, id)| (id.as_str(), offset + i))
                .collect();
            persist_transition(
                &self.store,
                journal,
                agent_id,
                events,
                Consumption::AtEntry(&consumption),
                None,
            )?;
        }
        Ok(())
    }
}

fn validate_agent_id(id: &str) -> Result<()> {
    let rest = id.strip_prefix("ag_").unwrap_or("");
    let valid = !rest.is_empty()
        && rest.len() <= 56
        && rest
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-');
    if valid {
        Ok(())
    } else {
        Err(Error::InvalidArgument(
            "id must match ag_[A-Za-z0-9_-]{1,56}".into(),
        ))
    }
}

/// A stable session id for a client-chosen agent id, so a retry cannot fork history.
fn derived_session_id(id: &str) -> String {
    let digest = Sha256::digest(id.as_bytes());
    let hex: String = digest[..8]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("se_{hex}")
}

fn rejected_steer(id: &str, reason: &str) -> Event {
    Event::DeliveryRejected {
        delivery_id: id.to_owned(),
        reason: reason.to_owned(),
    }
}

fn persist_transition(
    store: &Store,
    journal: &mut Session,
    agent_id: &str,
    events: impl IntoIterator<Item = Event>,
    consumption: Consumption<'_>,
    cost: Option<f64>,
) -> Result<()> {
    journal.transition(events, now(), |session_id, entries| {
        store.append_transition(session_id, agent_id, entries, consumption, cost)
    })
}

fn turn_end_events(state: &session::State) -> Vec<Event> {
    state
        .active_assistant()
        .map(|assistant| {
            model::interrupted_assistant(assistant, Outcome::Interrupted, String::new())
        })
        .into_iter()
        .collect()
}

fn interrupted_tools<'a>(
    state: &'a session::State,
    reason: &'a str,
) -> impl Iterator<Item = Event> + 'a {
    state.unsettled_calls().map(move |(call, started)| {
        let (effect, text) = if started {
            (
                Effect::Unknown,
                format!("{reason}; the tool may or may not have run"),
            )
        } else {
            (Effect::None, format!("{reason}; the tool did not start"))
        };
        Event::ToolEnd {
            call,
            status: ToolOutcome::Interrupted,
            effect,
            content: vec![Content::text(text)],
            store: Default::default(),
            trace: Vec::new(),
            elapsed_ms: None,
        }
    })
}

fn user_event(item: &StoredDelivery) -> Event {
    Event::UserMessage {
        content: item.content.clone(),
        source: item.source.clone(),
        delivery: Some(DeliveryRef {
            id: item.id.clone(),
            inject: item.inject,
        }),
    }
}

fn validate_builtin_tools(tools: &[ToolDecl]) -> Result<()> {
    if tools.iter().any(|tool| tool.mcp.is_some()) {
        return Err(Error::InvalidArgument(
            "register MCP tools through mcp_servers".into(),
        ));
    }
    if tools.iter().any(|tool| tool.name == codemode::TOOL_NAME) {
        return Err(Error::InvalidArgument(
            "codemode is a built-in; enable it with code_mode".into(),
        ));
    }
    Ok(())
}

/// Put the session's tool table into direct or code mode. The codemode declaration is
/// derived from the other tools, so a snapshot can never advertise a call that is not
/// in the table.
fn with_code_mode(mut tools: Vec<ToolDecl>, enabled: bool, limits: &Limits) -> Vec<ToolDecl> {
    tools.retain(|tool| tool.name != codemode::TOOL_NAME);
    if enabled {
        let declaration = codemode::declaration(&tools, limits);
        tools.push(declaration);
    }
    tools
}

/// Turn the stored `env` JSON plus the workspace into an `EnvSpec`.
///
/// Unknown kinds are refused rather than defaulted: silently running on the host when the
/// caller asked for a container is exactly the kind of surprise that costs a user data.
fn env_spec(cwd: &str, env: &Value) -> Result<EnvSpec> {
    let access = parse_access(env.get("access"))?;
    let kind = env.get("kind").and_then(Value::as_str).unwrap_or("local");
    match kind {
        "local" => Ok(EnvSpec::local(cwd).with_access(access)),
        "docker" => {
            if !access.is_empty() {
                // The container mounts the workspace at /workspace; host paths in a grant
                // would have no meaning inside it. Refuse rather than silently ignore.
                return Err(Error::InvalidArgument(
                    "docker environments do not support access grants yet".into(),
                ));
            }
            let image = env.get("image").and_then(Value::as_str).ok_or_else(|| {
                Error::InvalidArgument("docker environment needs an image".into())
            })?;
            Ok(EnvSpec::docker(cwd, image))
        }
        other => Err(Error::InvalidArgument(format!(
            "unknown environment kind {other:?}"
        ))),
    }
}

/// `access: {"read": ["…"], "write": ["…"]}`. Unknown keys are refused: a typo must not
/// quietly widen or narrow what an agent can touch.
fn parse_access(value: Option<&Value>) -> Result<Access> {
    let Some(value) = value else {
        return Ok(Access::default());
    };
    let object = value
        .as_object()
        .ok_or_else(|| Error::InvalidArgument("access must be an object".into()))?;
    for key in object.keys() {
        if key != "read" && key != "write" {
            return Err(Error::InvalidArgument(format!(
                "unknown access key {key:?}"
            )));
        }
    }
    Ok(Access {
        read: parse_access_roots(object.get("read"))?,
        write: parse_access_roots(object.get("write"))?,
    })
}

fn parse_access_roots(value: Option<&Value>) -> Result<Vec<PathBuf>> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };
    let items = value
        .as_array()
        .ok_or_else(|| Error::InvalidArgument("access roots must be an array".into()))?;
    let mut roots: Vec<PathBuf> = Vec::new();
    for item in items {
        let raw = item
            .as_str()
            .ok_or_else(|| Error::InvalidArgument("access roots must be strings".into()))?;
        let path = Path::new(raw);
        if raw.trim().is_empty() || !path.is_absolute() {
            return Err(Error::InvalidArgument(format!(
                "access root {raw:?} must be an absolute path"
            )));
        }
        if !roots.iter().any(|known| known == path) {
            roots.push(path.to_path_buf());
        }
    }
    Ok(roots)
}

/// Wall-clock stamp for journal entries: UTC, millisecond precision, RFC3339.
pub fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

/// Resolve one (base_url, key, model) into an immutable provider-model row id, fetching
/// metadata exactly once. Failure is a configuration error, never a guess.
pub async fn resolve_provider_model(
    store: &Store,
    base_url: &str,
    api_key: &str,
    model: &str,
) -> Result<i64> {
    let gateway = Gateway::new(0, base_url, api_key, model, &Value::Null)?;
    let (metadata, hash) = gateway.resolve(model).await?;
    store.upsert_provider_model(base_url, api_key, model, &metadata, &hash, &now())
}

/// Path helper used by the daemon, kept here so the engine's data layout has one owner.
pub fn workspace_root(data_dir: &Path) -> PathBuf {
    data_dir.join("workspaces")
}

#[cfg(test)]
mod tests {
    use super::{env_spec, parse_access};
    use serde_json::json;
    use std::path::PathBuf;

    #[test]
    fn access_grants_must_be_absolute_and_are_deduplicated() {
        let access = parse_access(Some(
            &json!({"read": ["/data/workspaces", "/data/workspaces"]}),
        ))
        .unwrap();
        assert_eq!(access.read, vec![PathBuf::from("/data/workspaces")]);
        assert!(access.write.is_empty());
    }

    #[test]
    fn access_refuses_relative_roots_and_unknown_keys() {
        assert!(parse_access(Some(&json!({"read": ["data/workspaces"]}))).is_err());
        assert!(parse_access(Some(&json!({"reed": ["/data"]}))).is_err());
        assert!(parse_access(Some(&json!({"read": "/data"}))).is_err());
        assert!(parse_access(None).unwrap().is_empty());
    }

    #[test]
    fn docker_environments_refuse_access_grants() {
        let error = env_spec(
            "/tmp/ws",
            &json!({"kind": "docker", "image": "alpine", "access": {"read": ["/data"]}}),
        )
        .unwrap_err();
        assert!(format!("{error}").contains("access grants"), "{error}");
        assert!(env_spec("/tmp/ws", &json!({"kind": "local"})).is_ok());
        assert!(
            env_spec(
                "/tmp/ws",
                &json!({"kind": "local", "access": {"read": ["/data"]}})
            )
            .is_ok()
        );
    }
}
