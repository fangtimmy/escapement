//! The loop engine: one agent at a time, driven by deliveries and journalled as it goes.
//!
//! Ordering rules that matter (docs/spec/core.md §6.2):
//! * deliveries are accepted durably, then injected in bounded batches at step boundaries;
//! * preemption interrupts an operation, not the run; the step settles before injection;
//! * cancellation stops the runner and leaves unconsumed deliveries in the inbox.

mod control;

use control::{RunControl, RunnerLease};
use futures_util::future::BoxFuture;
use futures_util::stream::{FuturesUnordered, StreamExt};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::codemode;
use crate::environment::{EnvSpec, Environment};
use crate::mcp::{self, McpClients, McpServerInputs};
use crate::provider::{Cancel, ChatBackend, Completion, Delta, Gateway, ModelInfo, StreamSink};
use crate::session::{
    self, Call, CallRef, Content, DeliveryRef, Effect, Event, FORMAT_VERSION, Finish, Inject,
    McpServers, Outcome, Purpose, Seq, Session, ToolDecl, ToolOutcome, compile,
};
use crate::store::{AgentRow, Cursor, ProviderModelRow, Store, StoredDelivery, UsageTotals};
use crate::tools::{self};
use crate::{Error, Limits, Result};

#[derive(Clone, Debug, Deserialize)]
pub struct CreateAgent {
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
        let id = self.next_id("ag");
        let session_id = self.next_id("se");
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
        self.store
            .create_agent_session(&agent, FORMAT_VERSION, journal.entries())?;
        Ok(agent)
    }

    pub async fn patch_agent(&self, agent_id: &str, patch: PatchAgent) -> Result<AgentRow> {
        self.agent(agent_id)?;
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
        self.store
            .append_entries(journal.id(), &journal.entries()[start..])?;
        self.agent(agent_id)
    }

    pub fn delete_agent(&self, agent_id: &str) -> Result<()> {
        self.delete_agent_with_purge(agent_id, false)
    }

    pub fn delete_agent_with_purge(&self, agent_id: &str, purge: bool) -> Result<()> {
        let _gate = self.lock_idle(agent_id)?;
        let agent = self.agent(agent_id)?;
        if purge {
            self.store.purge_session(agent_id, &agent.session_id)?;
        }
        self.store.delete_agent(agent_id)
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
                Inject::Turn | Inject::Compact => self.start(agent_id)?,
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
        // Existence check only; the status is deliberately not read here (see below).
        self.agent(agent_id)?;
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
        let journal = self.load(agent_id)?;
        if journal.state().delivered(&id) {
            return Ok(DeliverAck {
                delivery_id: id,
                duplicate: true,
                position: 0,
            });
        }
        // Normalize images here, not at compile time: what is stored is what the model
        // sees, and a model without image input gets a placeholder instead of a 400.
        let supports_images = self.supports_images(&journal);
        let content =
            crate::ingress::normalize_all(&delivery.content, supports_images, &self.limits);
        let stored = StoredDelivery {
            id: id.clone(),
            inject: delivery.inject,
            content,
            source: delivery.source,
            accepted_at: now(),
        };
        if stored.inject.carries_content() {
            session::check_delivery(&user_event(&stored), &stored.accepted_at, &self.limits)?;
        }
        let inserted = self.store.enqueue(agent_id, &stored)?;
        let position = self.store.pending(agent_id, None)?.len() as u64;
        if inserted {
            // Touch the agent so list ordering reflects queue activity. Not `set_status`: the
            // status read above may already be stale — a run could have started in between,
            // and writing the old value back would report a busy agent as idle.
            self.store.touch_agent(agent_id)?;
        }
        Ok(DeliverAck {
            delivery_id: id,
            duplicate: !inserted,
            position,
        })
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
                Event::AssistantDelta { text: delta, .. } => text.insert_str(0, delta),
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

    /// Does the session's model accept images? Unknown configuration counts as no.
    fn supports_images(&self, journal: &Session) -> bool {
        journal
            .request_config()
            .provider_model
            .and_then(|id| self.store.get_provider_model(id).ok().flatten())
            .map(|row| ModelInfo::from_metadata(&row.metadata).capabilities.images)
            .unwrap_or(false)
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

    async fn run_inner(&self, agent_id: &str, control: &RunControl) -> Result<()> {
        let agent = self.agent(agent_id)?;
        let mut journal = self.load(agent_id)?;
        self.recover(&mut journal, agent_id)?;
        let mcp = McpClients::default();

        let env = Environment::prepare(
            env_spec(&agent.cwd, &agent.env)?,
            self.data_dir.join("tool-output").join(&agent.session_id),
            control.stop.clone(),
        )
        .await?;

        loop {
            if control.stop.is_cancelled() {
                return self.cancel_run(&mut journal, agent_id);
            }
            // 1. Open a run when there is work of any kind waiting.
            if journal.state().run().is_none() {
                let pending = self.store.pending(agent_id, None)?;
                // A manual compaction is a boundary task, not a turn: it runs here, where a
                // run may legally start, and the only thing it consumes is itself.
                if pending
                    .iter()
                    .any(|delivery| !delivery.inject.carries_content())
                {
                    self.manual_compact(&mut journal, agent_id, &pending, &control.stop)
                        .await?;
                    continue;
                }
                if pending.is_empty() {
                    break;
                }
                // Compact before opening the run: a summary produced mid-run would change
                // the context under an open turn.
                let (row, info) = self.model_row(&journal)?;
                if session::should_compact(
                    journal.entries(),
                    journal.state().floor(),
                    info.context_window,
                    &self.limits,
                ) && let Some(keep) = session::keep_from(
                    journal.entries(),
                    journal.state().floor(),
                    self.limits.keep_recent_tokens,
                ) {
                    self.compact(
                        &mut journal,
                        agent_id,
                        &row,
                        &info,
                        keep,
                        &[],
                        &control.stop,
                    )
                    .await?;
                    self.store.set_status(agent_id, "idle")?;
                }
                if !self.inject(&mut journal, agent_id, &pending)? {
                    continue;
                }
                self.commit(&mut journal, agent_id, Event::RunStart { compact: false })?;
                self.store.set_status(agent_id, "running")?;
            }

            // Serialize choosing an injection point with signaling preemption. A
            // delivery already included in this request must not interrupt it.
            let operation = {
                let _gate = control.steering.lock().unwrap();
                if control.stop.is_cancelled() {
                    return self.cancel_run(&mut journal, agent_id);
                }
                let pending = self
                    .store
                    .pending(agent_id, Some(&[Inject::Step, Inject::Preempt]))?;
                self.inject(&mut journal, agent_id, &pending)?;
                control.operation(true)
            };

            // 3. One assistant turn.
            let config = journal.state().config().ok_or(Error::Invalid {
                seq: journal.last_seq(),
                reason: "configuration incomplete",
            })?;
            let (row, info) = self.model_row(&journal)?;
            let snapshot = info.snapshot(row.id);
            let compiled = compile(&journal, info.capabilities, snapshot.max_output_tokens)?;
            let backend = self.factory.build(&row)?;
            let run = journal.state().run().expect("run is open");
            let context = journal.last_seq();
            let assistant = self.commit(
                &mut journal,
                agent_id,
                Event::AssistantStart {
                    run,
                    purpose: Purpose::Reply,
                    context,
                    config,
                    request: snapshot,
                },
            )?;

            let result = self
                .stream_turn(
                    &mut journal,
                    agent_id,
                    assistant,
                    &backend,
                    compiled,
                    operation.cancel.clone(),
                )
                .await;
            let mut preempted = operation.finish();

            match result {
                Ok(completion) => {
                    let status = if completion.text.is_empty() && completion.calls.is_empty() {
                        // Nothing observable happened; record a failed turn rather than a
                        // "completed" one with no content, which the journal refuses.
                        Outcome::Failed
                    } else {
                        Outcome::Completed
                    };
                    let finish = completion.finish.or({
                        Some(if completion.calls.is_empty() {
                            Finish::Stop
                        } else {
                            Finish::ToolCalls
                        })
                    });
                    let calls = completion.calls.clone();
                    let end = journal.last_seq() + 1;
                    let events = [Event::AssistantEnd {
                        assistant,
                        status,
                        finish,
                        calls: calls.clone(),
                        response: completion.response.clone(),
                        elapsed_ms: None,
                    }];
                    let usage = completion
                        .usage
                        .map(|report| usage_event(assistant, report, &info));
                    let (usage, cost) = usage.unzip();
                    self.persist(
                        &mut journal,
                        agent_id,
                        events.into_iter().chain(usage),
                        &[],
                        cost,
                    )?;
                    if !completion.text.trim().is_empty() {
                        let preview: String = completion.text.chars().take(280).collect();
                        self.store
                            .set_preview(agent_id, end, "assistant", &preview)?;
                    }

                    // 4. Tools, one at a time, each call a journal fact.
                    for (index, call) in calls.iter().enumerate() {
                        let call_ref = CallRef { assistant, index };
                        if preempted || control.stop.is_cancelled() {
                            self.settle_remaining(
                                &mut journal,
                                agent_id,
                                assistant,
                                &calls,
                                index,
                                if preempted { "preempted" } else { "cancelled" },
                            )?;
                            break;
                        }
                        let declaration = journal
                            .request_config()
                            .tools
                            .iter()
                            .find(|tool| {
                                tool.name == call.name
                                    && (!codemode::is_enabled(journal.request_config().tools)
                                        || tool.name == codemode::TOOL_NAME)
                            })
                            .cloned();
                        let Some(declaration) = declaration else {
                            self.commit(
                                &mut journal,
                                agent_id,
                                Event::ToolEnd {
                                    call: call_ref,
                                    status: ToolOutcome::Rejected,
                                    effect: Effect::None,
                                    content: vec![Content::text(format!(
                                        "unknown tool {:?}",
                                        call.name
                                    ))],
                                    store: Default::default(),
                                    elapsed_ms: None,
                                },
                            )?;
                            continue;
                        };
                        if session::validate_arguments(&declaration, &call.arguments).is_err() {
                            self.commit(
                                &mut journal,
                                agent_id,
                                Event::ToolEnd {
                                    call: call_ref,
                                    status: ToolOutcome::Rejected,
                                    effect: Effect::None,
                                    content: vec![Content::text("invalid arguments")],
                                    store: Default::default(),
                                    elapsed_ms: None,
                                },
                            )?;
                            continue;
                        }
                        let idempotency_key = (declaration.mcp.is_some()
                            || declaration.name == codemode::TOOL_NAME)
                            .then(|| self.next_id("tc"));
                        self.commit(
                            &mut journal,
                            agent_id,
                            Event::ToolStart {
                                call: call_ref,
                                idempotency_key: idempotency_key.clone(),
                            },
                        )?;
                        let started = std::time::Instant::now();
                        let operation = control.operation(
                            declaration.mcp.is_some()
                                || call.name == "bash"
                                || call.name == codemode::TOOL_NAME,
                        );
                        let cancel = &operation.cancel;
                        let mut codemode_store = std::collections::BTreeMap::new();
                        let result = if call.name == codemode::TOOL_NAME {
                            let output = self
                                .run_codemode(
                                    &mut journal,
                                    agent_id,
                                    &env,
                                    &mcp,
                                    call_ref,
                                    &call.arguments,
                                    idempotency_key.as_deref(),
                                    info.capabilities.images,
                                    cancel,
                                )
                                .await?;
                            codemode_store = output.store;
                            output.result
                        } else if let Some(binding) = &declaration.mcp {
                            let server = journal
                                .request_config()
                                .mcp_servers
                                .and_then(|servers| servers.get(&binding.server))
                                .expect("journal validates MCP bindings");
                            mcp.call(
                                binding,
                                server,
                                &call.arguments,
                                mcp::ToolContext {
                                    idempotency_key: idempotency_key.as_deref().unwrap(),
                                    session_id: journal.id(),
                                    limits: &self.limits,
                                    cancel,
                                },
                            )
                            .await
                        } else {
                            tools::execute(
                                &env,
                                journal.request_config().tools,
                                &call.name,
                                &call.arguments,
                                &self.limits,
                                cancel,
                            )
                            .await
                        };
                        preempted = operation.finish();
                        // A tool returns raw bytes (e.g. `read` of a png); normalization
                        // happens here so the journal only ever holds inline-ready images.
                        let content = crate::ingress::normalize_all(
                            &result.content,
                            info.capabilities.images,
                            &self.limits,
                        );
                        self.commit(
                            &mut journal,
                            agent_id,
                            Event::ToolEnd {
                                call: call_ref,
                                status: result.status,
                                effect: result.effect,
                                content,
                                store: codemode_store,
                                elapsed_ms: Some(started.elapsed().as_millis() as u64),
                            },
                        )?;
                    }

                    if control.stop.is_cancelled() {
                        return self.cancel_run(&mut journal, agent_id);
                    }
                    if calls.is_empty() {
                        // A steer already in the inbox gets the next step even if
                        // the current model reply did not ask for another tool batch.
                        if status == Outcome::Completed && self.store.has_steering(agent_id)? {
                            continue;
                        }
                        self.end_run(&mut journal, agent_id, status)?;
                        if status == Outcome::Failed {
                            return Err(Error::Upstream("empty completion".into()));
                        }
                    }
                }
                Err(Error::Cancelled) => {
                    self.close_turn(&mut journal, agent_id, assistant, Outcome::Interrupted)?;
                    if preempted && !control.stop.is_cancelled() {
                        continue;
                    }
                    return self.cancel_run(&mut journal, agent_id);
                }
                Err(error) => {
                    self.close_turn(&mut journal, agent_id, assistant, Outcome::Failed)?;
                    self.end_run(&mut journal, agent_id, Outcome::Failed)?;
                    return Err(error);
                }
            }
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
        env: &Environment,
        mcp: &McpClients,
        call: CallRef,
        arguments: &Value,
        idempotency_key: Option<&str>,
        images: bool,
        cancel: &Cancel,
    ) -> Result<CodemodeOutput> {
        let Some(code) = arguments.get("code").and_then(Value::as_str) else {
            return Ok(CodemodeOutput {
                result: tools::ToolResult::rejected("missing \"code\""),
                store: Default::default(),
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
                });
            }
        };
        let responder = sandbox.responder();
        let script_cancel = sandbox.canceller();
        let mut in_flight: FuturesUnordered<BoxFuture<'_, NestedCompletion>> =
            FuturesUnordered::new();
        let mut effect = Effect::None;
        let mut started = 0usize;
        let mut traced = 0usize;

        loop {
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
                        });
                    }
                    codemode::Step::Call(nested_call) => {
                        started += 1;
                        let nested_key = idempotency_key.map(|key| format!("{key}/{started}"));
                        if traced < MAX_NESTED_TRACES {
                            traced += 1;
                            let trace = if catalog
                                .iter()
                                .find(|tool| tool.name == nested_call.name)
                                .and_then(|tool| tool.mcp.as_ref())
                                .is_some()
                            {
                                format!(
                                    "nested {started}: {} key={} args={}",
                                    nested_call.name,
                                    nested_key.as_deref().unwrap_or("-"),
                                    preview(&nested_call.arguments),
                                )
                            } else {
                                format!(
                                    "nested {started}: {} args={}",
                                    nested_call.name,
                                    preview(&nested_call.arguments),
                                )
                            };
                            self.commit(
                                journal,
                                agent_id,
                                Event::ToolOutput {
                                    call,
                                    text: trace,
                                },
                            )?;
                        }
                        let catalog = &catalog;
                        let servers = servers.as_ref();
                        let session_id = &session_id;
                        let script_cancel = &script_cancel;
                        let arguments = nested_call.arguments.clone();
                        let name = nested_call.name.clone();
                        let key = nested_key.clone();
                        in_flight.push(Box::pin(async move {
                            let result = self
                                .run_nested(
                                    catalog,
                                    servers,
                                    session_id,
                                    env,
                                    mcp,
                                    &name,
                                    &arguments,
                                    key.as_deref(),
                                    images,
                                    script_cancel,
                                )
                                .await;
                            NestedCompletion {
                                call: nested_call,
                                result,
                            }
                        }));
                    }
                },
                Some(completion) = in_flight.next(), if !in_flight.is_empty() => {
                    effect = merge_effect(effect, completion.result.effect);
                    if traced < MAX_NESTED_TRACES {
                        let status = format!("{:?}", completion.result.status).to_lowercase();
                        self.commit(
                            journal,
                            agent_id,
                            Event::ToolOutput {
                                call,
                                text: format!(
                                    "nested: {} -> {status}",
                                    completion.call.name
                                ),
                            },
                        )?;
                    }
                    responder.send(&completion.call, &completion.result);
                }
            }
        }
    }

    /// Dispatch one call made from inside a script. It is validated exactly like a
    /// model-issued call; the difference is only that it is not a journal tool call.
    #[allow(clippy::too_many_arguments)]
    async fn run_nested(
        &self,
        tools: &[ToolDecl],
        servers: Option<&McpServers>,
        session_id: &str,
        env: &Environment,
        mcp: &McpClients,
        name: &str,
        arguments: &str,
        idempotency_key: Option<&str>,
        images: bool,
        cancel: &Cancel,
    ) -> tools::ToolResult {
        let arguments = match serde_json::from_str::<Value>(arguments) {
            Ok(arguments) => arguments,
            Err(error) => {
                return tools::ToolResult::rejected(format!("arguments are not JSON: {error}"));
            }
        };
        let declaration = tools
            .iter()
            .find(|tool| tool.name == name && tool.name != codemode::TOOL_NAME)
            .cloned();
        let Some(declaration) = declaration else {
            return tools::ToolResult::rejected(format!("unknown tool {name:?}"));
        };
        if let Err(reason) = session::validate_arguments(&declaration, &arguments) {
            return tools::ToolResult::rejected(format!("invalid arguments for {name}: {reason}"));
        }
        let result = if let Some(binding) = &declaration.mcp {
            let server = servers
                .and_then(|servers| servers.get(&binding.server))
                .expect("journal validates MCP bindings");
            mcp.call(
                binding,
                server,
                &arguments,
                mcp::ToolContext {
                    idempotency_key: idempotency_key.unwrap_or("codemode"),
                    session_id,
                    limits: &self.limits,
                    cancel,
                },
            )
            .await
        } else {
            tools::execute(env, tools, name, &arguments, &self.limits, cancel).await
        };
        let content = crate::ingress::normalize_all(&result.content, images, &self.limits);
        tools::ToolResult {
            status: result.status,
            effect: result.effect,
            content,
        }
    }

    fn end_run(&self, journal: &mut Session, agent_id: &str, status: Outcome) -> Result<()> {
        if let Some(run) = journal.state().run() {
            self.commit(
                journal,
                agent_id,
                Event::RunEnd {
                    run,
                    status,
                    elapsed_ms: None,
                },
            )?;
        }
        Ok(())
    }

    fn cancel_run(&self, journal: &mut Session, agent_id: &str) -> Result<()> {
        self.end_run(journal, agent_id, Outcome::Cancelled)?;
        Err(Error::Cancelled)
    }

    /// Stream one assistant turn, journalling deltas as they arrive.
    ///
    /// Deltas are buffered (type switches and 2 KiB boundaries flush) so a fast provider
    /// does not turn into thousands of journal rows. The returned error is the provider's:
    /// the caller decides whether the turn ends `interrupted` or `failed`.
    async fn stream_turn<B: ChatBackend>(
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
            let store: &Store = &self.store;
            let session_id = journal.id().to_string();
            let agent_key = agent_id.to_string();
            let sink = StreamSink::new(|delta| {
                if let Err(error) = streamed.apply(journal, store, &agent_key, &session_id, delta)
                    && stream_error.is_none()
                {
                    stream_error = Some(error);
                }
            });
            let result = backend.stream(compiled, sink, cancel.clone()).await;
            let status = if result.is_ok() {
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
    fn model_row(&self, journal: &Session) -> Result<(ProviderModelRow, ModelInfo)> {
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

    /// Replace history before `keep_from` with a summary.
    ///
    /// A compaction is a real run in the journal (`compact: true`, purpose `compaction`),
    /// so its prompt, usage and outcome are all inspectable. If it fails, nothing moves:
    /// the floor only advances when a summary was actually produced.
    #[allow(clippy::too_many_arguments)]
    async fn compact(
        &self,
        journal: &mut Session,
        agent_id: &str,
        row: &ProviderModelRow,
        info: &ModelInfo,
        keep_from: Seq,
        deliveries: &[&str],
        cancel: &Cancel,
    ) -> Result<()> {
        let config = journal.state().config().ok_or(Error::Invalid {
            seq: journal.last_seq(),
            reason: "configuration incomplete",
        })?;
        let context = journal.last_seq();
        let compiled = session::compile_compaction(journal, keep_from, info.capabilities)?;
        let backend = self.factory.build(row)?;
        let compaction = context + 1;
        let run = compaction + 1;
        let assistant = run + 1;
        self.commit_batch(
            journal,
            agent_id,
            [
                Event::CompactionStart {
                    context,
                    keep_from: Some(keep_from),
                },
                Event::RunStart { compact: true },
                Event::AssistantStart {
                    run,
                    purpose: Purpose::Compaction,
                    context,
                    config,
                    request: info.snapshot(row.id),
                },
            ],
            &[],
        )?;
        self.store.set_status(agent_id, "running")?;

        let result = self
            .stream_turn(
                journal,
                agent_id,
                assistant,
                &backend,
                compiled,
                cancel.clone(),
            )
            .await;

        let summary = result
            .as_ref()
            .ok()
            .map(|completion| completion.text.trim())
            .filter(|text| !text.is_empty() && text.len() <= self.limits.max_summary_bytes);
        let outcome = match (&result, summary) {
            (Ok(_), Some(_)) => Outcome::Completed,
            (Err(Error::Cancelled), _) => Outcome::Interrupted,
            _ => Outcome::Failed,
        };
        let (usage, cost) = result
            .as_ref()
            .ok()
            .and_then(|completion| completion.usage)
            .map(|report| usage_event(assistant, report, info))
            .unzip();
        let events = [assistant_end(assistant, outcome, result.as_ref().ok())]
            .into_iter()
            .chain(usage)
            .chain([
                Event::RunEnd {
                    run,
                    status: outcome,
                    elapsed_ms: None,
                },
                Event::CompactionEnd {
                    compaction,
                    status: outcome,
                    summary: summary.map(str::to_owned),
                    elapsed_ms: None,
                },
            ]);
        let deliveries = if outcome == Outcome::Interrupted {
            &[]
        } else {
            deliveries
        };
        self.persist(journal, agent_id, events, deliveries, cost)?;

        match result {
            // Failing to compact is not a reason to fail the agent: the next request may
            // still fit, and if it does not, the provider says so with a specific error.
            Err(Error::Upstream(message)) => {
                eprintln!("compaction for {agent_id} failed: {message}");
                Ok(())
            }
            Err(Error::Cancelled) => Err(Error::Cancelled),
            _ => Ok(()),
        }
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
        let entries = journal.plan_batch(events, now())?;
        self.store
            .append_transition(journal.id(), agent_id, &entries, deliveries, cost)?;
        for entry in entries {
            journal.commit(entry)?;
        }
        Ok(())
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
        // `keep_from` is the same rule the automatic trigger uses: the newest turn is always
        // kept, so "nothing droppable" means there is no conversation to summarise yet.
        if let Some(keep) = session::keep_from(
            journal.entries(),
            journal.state().floor(),
            self.limits.keep_recent_tokens,
        ) {
            self.compact(journal, agent_id, &row, &info, keep, &asked, cancel)
                .await?;
        } else {
            self.store
                .append_transition(journal.id(), agent_id, &[], &asked, None)?;
        }
        Ok(())
    }

    /// Merge in acceptance order, splitting at the journal byte limit. Invalid legacy
    /// deliveries get a terminal journal event rather than poisoning the queue.
    fn inject(
        &self,
        journal: &mut Session,
        agent_id: &str,
        deliveries: &[StoredDelivery],
    ) -> Result<bool> {
        let at = now();
        let mut batch: Option<(Event, usize)> = None;
        let mut ids = Vec::new();
        let mut injected = false;
        for item in deliveries
            .iter()
            .filter(|item| item.inject.carries_content())
        {
            if journal.state().delivered(&item.id) {
                self.store.consume(agent_id, &item.id)?;
                continue;
            }
            let event = user_event(item);
            let size = match session::check_delivery(&event, &at, &self.limits) {
                Ok(size) => size,
                Err(error) => {
                    if let Some((event, _)) = batch.take() {
                        self.commit_batch(journal, agent_id, [event], &ids)?;
                        ids.clear();
                    }
                    let delivery_id = if item.id.len() <= 256 {
                        item.id.clone()
                    } else {
                        let hash: String = Sha256::digest(item.id.as_bytes())
                            .iter()
                            .map(|b| format!("{b:02x}"))
                            .collect();
                        format!("sha256:{hash}")
                    };
                    self.commit_batch(
                        journal,
                        agent_id,
                        [Event::DeliveryRejected {
                            delivery_id,
                            reason: error.to_string(),
                        }],
                        &[&item.id],
                    )?;
                    continue;
                }
            };
            // Appending a nonempty JSON array contributes its encoded length minus
            // one (replace the closing bracket with a comma and append the items).
            let additional = serde_json::to_vec(&item.content)?.len() - 1;
            if batch
                .as_ref()
                .is_some_and(|(_, bytes)| bytes + additional > self.limits.max_entry_bytes)
            {
                let (event, _) = batch.take().unwrap();
                self.commit_batch(journal, agent_id, [event], &ids)?;
                ids.clear();
            }
            if let Some((Event::UserMessage { content, .. }, bytes)) = &mut batch {
                let Event::UserMessage { content: more, .. } = event else {
                    unreachable!()
                };
                content.extend(more);
                *bytes += additional;
            } else {
                batch = Some((event, size));
            }
            ids.push(item.id.as_str());
            injected = true;
        }
        if let Some((event, _)) = batch {
            self.commit_batch(journal, agent_id, [event], &ids)?;
        }
        Ok(injected)
    }

    /// Settle open facts from a crashed runner (including legacy half-written compaction).
    fn recover(&self, journal: &mut Session, agent_id: &str) -> Result<()> {
        let state = journal.state();
        let mut events = Vec::new();
        if let Some(thinking) = state.active_thinking() {
            events.push(Event::ThinkingEnd {
                thinking,
                status: Outcome::Interrupted,
                elapsed_ms: None,
            });
        }
        if let Some(assistant) = state.active_assistant() {
            events.push(assistant_end(assistant, Outcome::Interrupted, None));
        }
        if let Some((assistant, _, settled)) = state.batch_calls() {
            for (index, _) in settled.into_iter().enumerate().filter(|(_, done)| !done) {
                events.push(Event::ToolEnd {
                    call: CallRef { assistant, index },
                    status: ToolOutcome::Interrupted,
                    effect: Effect::Unknown,
                    content: vec![Content::text(
                        "interrupted by restart; the command may or may not have run",
                    )],
                    store: Default::default(),
                    elapsed_ms: None,
                });
            }
        }
        if let Some(run) = state.run() {
            events.push(Event::RunEnd {
                run,
                status: Outcome::Interrupted,
                elapsed_ms: None,
            });
        }
        if let Some(compaction) = state.compaction() {
            events.push(Event::CompactionEnd {
                compaction,
                status: Outcome::Interrupted,
                summary: None,
                elapsed_ms: None,
            });
        }
        // Recover legacy writes (or a crash during a split batch) after input was
        // consumed but before run.start. Do not reopen an interrupted run itself.
        if state.has_input() && state.run().is_none() {
            events.push(Event::RunStart { compact: false });
        }
        if !events.is_empty() {
            self.commit_batch(journal, agent_id, events, &[])?;
        }
        Ok(())
    }

    fn close_turn(
        &self,
        journal: &mut Session,
        agent_id: &str,
        assistant: Seq,
        status: Outcome,
    ) -> Result<()> {
        if journal.state().active_thinking().is_some() {
            let thinking = journal.state().active_thinking().expect("checked");
            self.commit(
                journal,
                agent_id,
                Event::ThinkingEnd {
                    thinking,
                    status: Outcome::Interrupted,
                    elapsed_ms: None,
                },
            )?;
        }
        if journal.state().active_assistant() == Some(assistant) {
            self.commit(
                journal,
                agent_id,
                Event::AssistantEnd {
                    assistant,
                    status,
                    finish: None,
                    calls: Vec::new(),
                    response: Default::default(),
                    elapsed_ms: None,
                },
            )?;
        }
        Ok(())
    }

    fn settle_remaining(
        &self,
        journal: &mut Session,
        agent_id: &str,
        assistant: Seq,
        calls: &[Call],
        from: usize,
        reason: &str,
    ) -> Result<()> {
        for index in from..calls.len() {
            self.commit(
                journal,
                agent_id,
                Event::ToolEnd {
                    call: CallRef { assistant, index },
                    status: ToolOutcome::Interrupted,
                    effect: Effect::Unknown,
                    content: vec![Content::text(reason.to_string())],
                    store: Default::default(),
                    elapsed_ms: None,
                },
            )?;
        }
        Ok(())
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
        session_id: &str,
        delta: Delta,
    ) -> Result<()> {
        let (reasoning, text) = match delta {
            Delta::Text(text) => (false, text),
            Delta::Reasoning(text) => (true, text),
        };
        if reasoning && self.thinking.is_none() {
            let entry = journal.plan(
                Event::ThinkingStart {
                    assistant: self.assistant,
                    source: None,
                },
                now(),
            )?;
            store.append_consuming(session_id, agent_id, &entry, &[])?;
            let seq = journal.commit(entry)?;
            self.thinking = Some(seq);
        }
        if self
            .pending
            .as_ref()
            .is_some_and(|(kind, _)| *kind != reasoning)
        {
            self.flush(journal, store, agent_id, session_id)?;
        }
        let buffer = &mut self.pending;
        let mut taken = match buffer.take() {
            Some((kind, text)) if kind == reasoning => text,
            other => {
                debug_assert!(other.is_none());
                String::new()
            }
        };
        taken.push_str(&text);
        if taken.len() >= 2048 {
            *buffer = Some((reasoning, taken));
            self.flush(journal, store, agent_id, session_id)?;
        } else {
            *buffer = Some((reasoning, taken));
        }
        Ok(())
    }

    fn flush(
        &mut self,
        journal: &mut Session,
        store: &Store,
        agent_id: &str,
        session_id: &str,
    ) -> Result<()> {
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
        let entry = journal.plan(event, now())?;
        store.append_consuming(session_id, agent_id, &entry, &[])?;
        journal.commit(entry)?;
        Ok(())
    }

    fn finish(
        &mut self,
        journal: &mut Session,
        store: &Store,
        agent_id: &str,
        status: Outcome,
    ) -> Result<()> {
        let session_id = journal.id().to_string();
        self.flush(journal, store, agent_id, &session_id)?;
        if let Some(thinking) = self.thinking.take() {
            let entry = journal.plan(
                Event::ThinkingEnd {
                    thinking,
                    status,
                    elapsed_ms: None,
                },
                now(),
            )?;
            store.append_consuming(&session_id, agent_id, &entry, &[])?;
            journal.commit(entry)?;
        }
        Ok(())
    }
}

fn usage_event(assistant: Seq, report: session::UsageReport, info: &ModelInfo) -> (Event, f64) {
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

fn assistant_end(assistant: Seq, status: Outcome, result: Option<&Completion>) -> Event {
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

/// How many nested-call trace lines one script may add to the journal. A script that
/// calls thousands of tools still runs; the audit trail just stops growing.
const MAX_NESTED_TRACES: usize = 256;

struct NestedCompletion {
    call: codemode::NestedCall,
    result: tools::ToolResult,
}

struct CodemodeOutput {
    result: tools::ToolResult,
    store: std::collections::BTreeMap<String, Option<Value>>,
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
    let kind = env.get("kind").and_then(Value::as_str).unwrap_or("local");
    match kind {
        "local" => Ok(EnvSpec::local(cwd)),
        "docker" => {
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
