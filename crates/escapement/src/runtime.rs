//! The loop engine: one agent at a time, driven by deliveries and journalled as it goes.
//!
//! Ordering rules that matter (docs/spec/core.md §6.2):
//! * deliveries are merged into one `user.message` per injection point, in acceptance
//!   order, so a burst of steers reads as one instruction rather than several turns;
//! * `Step`/`Preempt` only land at a turn boundary, so no message ever interrupts a
//!   half-recorded turn;
//! * a cancelled turn ends as `interrupted` and leaves the delivery in the inbox, so the
//!   next run picks it up instead of losing it.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::environment::{EnvSpec, Environment};
use crate::mcp::{self, McpClients, McpServerInputs};
use crate::provider::{Cancel, ChatBackend, Completion, Delta, Gateway, ModelInfo, StreamSink};
use crate::session::{
    self, Call, CallRef, Content, DeliveryRef, Effect, Event, FORMAT_VERSION, Finish, Inject,
    Outcome, Purpose, Seq, Session, ToolDecl, ToolOutcome, compile,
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
    cancels: Mutex<HashMap<String, Cancel>>,
    running: Mutex<HashSet<String>>,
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
            cancels: Mutex::new(HashMap::new()),
            running: Mutex::new(HashSet::new()),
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
        if patch.tools.is_some() || discovered.is_some() {
            let current = journal.request_config();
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
    fn lock_idle(&self, agent_id: &str) -> Result<std::sync::MutexGuard<'_, HashSet<String>>> {
        let gate = self.running.lock().unwrap();
        if gate.contains(agent_id) {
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

    pub fn deliver(&self, agent_id: &str, delivery: Delivery) -> Result<DeliverAck> {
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
        if let Some(cancel) = self.cancels.lock().unwrap().get(agent_id) {
            cancel.cancel();
        }
    }

    /// Positions this session can be rewound to.
    ///
    /// A boundary is either the very start or the end of a run — the only places the journal
    /// can be cut without leaving a half turn behind (an assistant without its end, a call
    /// without its result, a compaction without its summary).
    pub fn checkpoints(&self, session_id: &str) -> Result<Vec<Checkpoint>> {
        let journal = self.session(session_id)?;
        let mut points: Vec<Checkpoint> = Vec::new();
        // The last configuration event seen so far. Configuration must survive a rewind, so
        // the earliest position a caller may return to is "everything configured, no message
        // yet" — not seq 0, which would leave a session that cannot compile a request.
        let mut config_head = 0;
        for entry in journal.entries() {
            match &entry.event {
                Event::SessionCreated { .. }
                | Event::ProviderModelChanged { .. }
                | Event::ReasoningChanged { .. }
                | Event::InstructionsChanged { .. }
                | Event::ToolsChanged { .. }
                | Event::CompactionPromptChanged { .. } => config_head = entry.seq,
                Event::RunEnd { .. } => {
                    if points.is_empty() && config_head < entry.seq {
                        points.push(Checkpoint {
                            seq: config_head,
                            at: entry.at.clone(),
                            kind: "empty",
                        });
                    }
                    points.push(Checkpoint {
                        seq: entry.seq,
                        at: entry.at.clone(),
                        kind: "turn",
                    });
                }
                _ => {}
            }
        }
        Ok(points)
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
        let kept: Vec<_> = journal
            .entries()
            .iter()
            .filter(|entry| entry.seq <= to_seq)
            .cloned()
            .collect();
        // Replaying the prefix is the cheapest honest test of "can the journal stand here?":
        // every append-time invariant runs again, and `is_boundary` answers whether a run could
        // start from it.
        let truncated = Session::open(session_id, kept, self.limits.clone())?;
        if !truncated.state().is_boundary() {
            return Err(Error::InvalidArgument(format!(
                "seq {to_seq} is not a turn boundary"
            )));
        }
        // Configuration is not history: dropping it would leave a session that no request can
        // be compiled for, which is never what "go back" means.
        if truncated.state().config().is_none() {
            return Err(Error::InvalidArgument(
                "rewinding this far would drop the session's configuration".into(),
            ));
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
            .state()
            .provider_model_id()
            .and_then(|id| self.store.get_provider_model(id).ok().flatten())
            .map(|row| ModelInfo::from_metadata(&row.metadata).capabilities.images)
            .unwrap_or(false)
    }

    fn cancel_token(&self, agent_id: &str) -> Cancel {
        let mut cancels = self.cancels.lock().unwrap();
        cancels.entry(agent_id.to_string()).or_default().clone()
    }

    // ------------------------------------------------------------------- run

    /// Drive the agent until its inbox has no run-opening work left. Safe to call when
    /// the agent is already running; the second caller gets `conflict`.
    ///
    /// The queue is re-checked *before* the flag is released, which is what makes
    /// "one runner per agent" safe: a delivery that lands between the loop's last read and
    /// the end of the run is picked up here instead of waiting for the next caller.
    pub async fn run(self: &Arc<Self>, agent_id: &str) -> Result<()> {
        {
            let mut running = self.running.lock().unwrap();
            if !running.insert(agent_id.to_string()) {
                return Err(Error::Conflict("agent is already running".into()));
            }
            self.cancels
                .lock()
                .unwrap()
                .insert(agent_id.into(), Cancel::default());
        }
        loop {
            let result = self.run_inner(agent_id).await;
            let mut running = self.running.lock().unwrap();
            // A new delivery either lands before the check or its runner starts after
            // we release the gate. It cannot be stranded by a conflicting runner.
            let result = match result {
                Ok(()) => match self.store.pending(agent_id, None) {
                    Ok(pending) if !pending.is_empty() => continue,
                    Ok(_) => Ok(()),
                    Err(error) => Err(error),
                },
                Err(error) => Err(error),
            };
            self.cancels.lock().unwrap().remove(agent_id);
            let status = if matches!(result, Ok(()) | Err(Error::Cancelled)) {
                "idle"
            } else {
                "error"
            };
            let _ = self.store.set_status(agent_id, status);
            running.remove(agent_id);
            return result;
        }
    }

    pub fn is_running(&self, agent_id: &str) -> bool {
        self.running.lock().unwrap().contains(agent_id)
    }

    async fn run_inner(self: &Arc<Self>, agent_id: &str) -> Result<()> {
        let agent = self.agent(agent_id)?;
        let mut journal = self.load(agent_id)?;
        self.recover(&mut journal, agent_id)?;
        let mut mcp = McpClients::default();

        let env = Environment::prepare(
            env_spec(&agent.cwd, &agent.env)?,
            self.data_dir.join("tool-output").join(&agent.session_id),
            Cancel::default(),
        )
        .await?;

        loop {
            // 1. Open a run when there is work of any kind waiting.
            if journal.state().run().is_none() {
                let pending = self.store.pending(agent_id, None)?;
                // A manual compaction is a boundary task, not a turn: it runs here, where a
                // run may legally start, and the only thing it consumes is itself.
                if pending
                    .iter()
                    .any(|delivery| !delivery.inject.carries_content())
                {
                    self.manual_compact(&mut journal, agent_id, &pending)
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
                    self.compact(&mut journal, agent_id, &row, &info, keep)
                        .await?;
                    self.store.set_status(agent_id, "idle")?;
                }
                self.inject(&mut journal, agent_id, &pending)?;
                self.commit(&mut journal, agent_id, Event::RunStart { compact: false })?;
                self.store.set_status(agent_id, "running")?;
            }

            // 2. Step/Preempt deliveries land after the previous tool batch and before the request.
            if journal.state().is_step_boundary() {
                let pending = self
                    .store
                    .pending(agent_id, Some(&[Inject::Step, Inject::Preempt]))?;
                if !pending.is_empty() {
                    self.inject(&mut journal, agent_id, &pending)?;
                }
            }

            // 3. One assistant turn.
            let config = journal.state().config().ok_or(Error::Invalid {
                seq: journal.last_seq(),
                reason: "configuration incomplete",
            })?;
            let (row, info) = self.model_row(&journal)?;
            let snapshot = info.snapshot(row.id);
            let compiled = compile(
                journal.entries(),
                journal.state(),
                info.capabilities,
                snapshot.max_output_tokens,
                &self.limits,
            )?;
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

            let cancel = self.cancel_token(agent_id);
            let result = self
                .stream_turn(
                    &mut journal,
                    agent_id,
                    assistant,
                    &backend,
                    compiled,
                    cancel.clone(),
                )
                .await;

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
                    let end = self.commit(
                        &mut journal,
                        agent_id,
                        Event::AssistantEnd {
                            assistant,
                            status,
                            finish,
                            calls: calls.clone(),
                            response: completion.response.clone(),
                            elapsed_ms: None,
                        },
                    )?;
                    if let Some(usage) = completion.usage {
                        self.commit(
                            &mut journal,
                            agent_id,
                            Event::UsageReport {
                                assistant,
                                codec: "openai-completions".into(),
                                report: usage,
                                raw: Value::Null,
                            },
                        )?;
                        let cost = info.cost(&usage);
                        self.store.add_usage(
                            agent_id,
                            usage.input_tokens,
                            usage.output_tokens,
                            usage.cache_read_tokens,
                            usage.cache_write_tokens,
                            cost,
                        )?;
                    }
                    if !completion.text.trim().is_empty() {
                        let preview: String = completion.text.chars().take(280).collect();
                        self.store
                            .set_preview(agent_id, end, "assistant", &preview)?;
                    }

                    // 4. Tools, one at a time, each call a journal fact.
                    for (index, call) in calls.iter().enumerate() {
                        let call_ref = CallRef { assistant, index };
                        if cancel.is_cancelled() {
                            self.settle_remaining(
                                &mut journal,
                                agent_id,
                                assistant,
                                &calls,
                                index,
                                "cancelled",
                            )?;
                            break;
                        }
                        let declaration = journal
                            .state()
                            .tools()
                            .iter()
                            .find(|tool| tool.name == call.name)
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
                                    elapsed_ms: None,
                                },
                            )?;
                            continue;
                        }
                        let idempotency_key = declaration.mcp.as_ref().map(|_| self.next_id("tc"));
                        self.commit(
                            &mut journal,
                            agent_id,
                            Event::ToolStart {
                                call: call_ref,
                                idempotency_key: idempotency_key.clone(),
                            },
                        )?;
                        let started = std::time::Instant::now();
                        let result = if let Some(binding) = &declaration.mcp {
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
                                    cancel: &cancel,
                                },
                            )
                            .await
                        } else {
                            tools::execute(
                                &env,
                                journal.state().tools(),
                                &call.name,
                                &call.arguments,
                                &self.limits,
                                &cancel,
                            )
                            .await
                        };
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
                                elapsed_ms: Some(started.elapsed().as_millis() as u64),
                            },
                        )?;
                    }

                    // 5. A turn with no tool calls ends the run.
                    if calls.is_empty() {
                        let run = journal.state().run().expect("run is open");
                        // A turn that produced nothing observable is a provider fault, not
                        // a successful run: say so instead of closing with `completed`.
                        let outcome = if status == Outcome::Failed {
                            Outcome::Failed
                        } else {
                            Outcome::Completed
                        };
                        self.commit(
                            &mut journal,
                            agent_id,
                            Event::RunEnd {
                                run,
                                status: outcome,
                                elapsed_ms: None,
                            },
                        )?;
                        if outcome == Outcome::Failed {
                            self.store.set_status(agent_id, "error")?;
                            return Err(Error::Upstream("empty completion".into()));
                        }
                        self.store.set_status(agent_id, "idle")?;
                    } else if cancel.is_cancelled() {
                        let run = journal.state().run().expect("run is open");
                        self.commit(
                            &mut journal,
                            agent_id,
                            Event::RunEnd {
                                run,
                                status: Outcome::Cancelled,
                                elapsed_ms: None,
                            },
                        )?;
                        // Return rather than continue: the inbox still holds the delivery that
                        // was being worked on, so looping would open another run and cancel it
                        // too — for as long as anything is queued.
                        return Err(Error::Cancelled);
                    }
                }
                Err(Error::Cancelled) => {
                    self.close_turn(&mut journal, agent_id, assistant, Outcome::Interrupted)?;
                    if let Some(run) = journal.state().run() {
                        self.commit(
                            &mut journal,
                            agent_id,
                            Event::RunEnd {
                                run,
                                status: Outcome::Cancelled,
                                elapsed_ms: None,
                            },
                        )?;
                    }
                    // The delivery that caused the preempt is still in the inbox.
                    self.store.set_status(agent_id, "idle")?;
                    return Err(Error::Cancelled);
                }
                Err(error) => {
                    self.close_turn(&mut journal, agent_id, assistant, Outcome::Failed)?;
                    if let Some(run) = journal.state().run() {
                        self.commit(
                            &mut journal,
                            agent_id,
                            Event::RunEnd {
                                run,
                                status: Outcome::Failed,
                                elapsed_ms: None,
                            },
                        )?;
                    }
                    return Err(error);
                }
            }
        }

        self.store.set_status(agent_id, "idle")?;
        Ok(())
    }

    fn store_of(&self) -> &Store {
        &self.store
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
            let flush = streamed.finish(journal, self.store_of(), agent_id, status);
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
    async fn compact(
        &self,
        journal: &mut Session,
        agent_id: &str,
        row: &ProviderModelRow,
        info: &ModelInfo,
        keep_from: Seq,
    ) -> Result<()> {
        let config = journal.state().config().ok_or(Error::Invalid {
            seq: journal.last_seq(),
            reason: "configuration incomplete",
        })?;
        let context = journal.last_seq();
        let compiled = session::compile_compaction(
            journal.entries(),
            journal.state(),
            keep_from,
            info.capabilities,
            &self.limits,
        )?;
        let backend = self.factory.build(row)?;
        self.commit(
            journal,
            agent_id,
            Event::CompactionStart {
                context,
                keep_from: Some(keep_from),
            },
        )?;
        let run = self.commit(journal, agent_id, Event::RunStart { compact: true })?;
        self.store.set_status(agent_id, "running")?;

        let assistant = self.commit(
            journal,
            agent_id,
            Event::AssistantStart {
                run,
                purpose: Purpose::Compaction,
                context,
                config,
                request: info.snapshot(row.id),
            },
        )?;
        let cancel = self.cancel_token(agent_id);
        let result = self
            .stream_turn(journal, agent_id, assistant, &backend, compiled, cancel)
            .await;

        let compaction = journal.state().compaction().ok_or(Error::Invalid {
            seq: journal.last_seq(),
            reason: "compaction lost",
        })?;
        let outcome = match &result {
            Ok(completion) if !completion.text.trim().is_empty() => Outcome::Completed,
            Ok(_) => Outcome::Failed,
            Err(Error::Cancelled) => Outcome::Interrupted,
            Err(_) => Outcome::Failed,
        };
        self.finish_compaction(
            journal,
            agent_id,
            assistant,
            run,
            compaction,
            outcome,
            result.as_ref().ok(),
        )?;

        match result {
            Ok(completion) if outcome == Outcome::Completed => {
                if let Some(usage) = completion.usage {
                    self.commit(
                        journal,
                        agent_id,
                        Event::UsageReport {
                            assistant,
                            codec: "openai-completions".into(),
                            report: usage,
                            raw: Value::Null,
                        },
                    )?;
                    self.store.add_usage(
                        agent_id,
                        usage.input_tokens,
                        usage.output_tokens,
                        usage.cache_read_tokens,
                        usage.cache_write_tokens,
                        info.cost(&usage),
                    )?;
                }
                Ok(())
            }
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

    /// Close the three open facts of a compaction, in the only legal order.
    #[allow(clippy::too_many_arguments)]
    fn finish_compaction(
        &self,
        journal: &mut Session,
        agent_id: &str,
        assistant: Seq,
        run: Seq,
        compaction: Seq,
        outcome: Outcome,
        completion: Option<&Completion>,
    ) -> Result<()> {
        if journal.state().active_assistant() == Some(assistant) {
            self.commit(
                journal,
                agent_id,
                Event::AssistantEnd {
                    assistant,
                    status: outcome,
                    finish: completion.and_then(|completion| completion.finish),
                    calls: Vec::new(),
                    response: completion
                        .map(|completion| completion.response.clone())
                        .unwrap_or_default(),
                    elapsed_ms: None,
                },
            )?;
        }
        if journal.state().run() == Some(run) {
            self.commit(
                journal,
                agent_id,
                Event::RunEnd {
                    run,
                    status: outcome,
                    elapsed_ms: None,
                },
            )?;
        }
        let summary = completion
            .filter(|_| outcome == Outcome::Completed)
            .map(|completion| completion.text.trim().to_string());
        self.commit(
            journal,
            agent_id,
            Event::CompactionEnd {
                compaction,
                status: outcome,
                summary,
                elapsed_ms: None,
            },
        )?;
        Ok(())
    }

    // ------------------------------------------------------------- internals

    /// Every journal write goes through here: validate, persist (consuming deliveries),
    /// then commit in memory. A storage failure leaves the in-memory journal untouched.
    fn commit(&self, journal: &mut Session, agent_id: &str, event: Event) -> Result<Seq> {
        let deliveries = crate::store::delivery_ids_of(&event);
        let entry = journal.plan(event, now())?;
        let ids: Vec<&str> = deliveries.iter().map(|id| id.as_str()).collect();
        self.store
            .append_consuming(journal.id(), agent_id, &entry, &ids)?;
        journal.commit(entry)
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
    ) -> Result<()> {
        let asked: Vec<&StoredDelivery> = pending
            .iter()
            .filter(|delivery| !delivery.inject.carries_content())
            .collect();
        let (row, info) = self.model_row(journal)?;
        // `keep_from` is the same rule the automatic trigger uses: the newest turn is always
        // kept, so "nothing droppable" means there is no conversation to summarise yet.
        if let Some(keep) = session::keep_from(
            journal.entries(),
            journal.state().floor(),
            self.limits.keep_recent_tokens,
        ) {
            self.compact(journal, agent_id, &row, &info, keep).await?;
        }
        for delivery in asked {
            self.store.consume(agent_id, &delivery.id)?;
        }
        self.store.set_status(agent_id, "idle")?;
        Ok(())
    }

    /// Merge deliveries into one `user.message`, recording the first id as the delivery
    /// reference (idempotency) and consuming all of them atomically.
    fn inject(
        &self,
        journal: &mut Session,
        agent_id: &str,
        deliveries: &[StoredDelivery],
    ) -> Result<()> {
        // Compaction deliveries carry no message; they are consumed by the compaction itself.
        let deliveries: Vec<&StoredDelivery> = deliveries
            .iter()
            .filter(|delivery| delivery.inject.carries_content())
            .collect();
        if deliveries.is_empty() {
            return Ok(());
        }
        // A delivery whose id is already in the journal has been consumed, whatever the queue
        // says. Skipping it here rather than recording a second `user.message` is what keeps a
        // stale queue row from turning into a session that can never run again.
        let mut fresh = Vec::with_capacity(deliveries.len());
        for delivery in deliveries {
            if journal.state().delivered(&delivery.id) {
                self.store.consume(agent_id, &delivery.id)?;
            } else {
                fresh.push(delivery);
            }
        }
        if fresh.is_empty() {
            return Ok(());
        }
        let mut content = Vec::new();
        for delivery in &fresh {
            content.extend(delivery.content.iter().cloned());
        }
        let source = fresh.iter().find_map(|delivery| delivery.source.clone());
        let reference = DeliveryRef {
            id: fresh[0].id.clone(),
            inject: fresh[0].inject,
        };
        let event = Event::UserMessage {
            content,
            source,
            delivery: Some(reference),
        };
        let entry = journal.plan(event, now())?;
        let ids: Vec<&str> = fresh.iter().map(|delivery| delivery.id.as_str()).collect();
        self.store
            .append_consuming(journal.id(), agent_id, &entry, &ids)?;
        journal.commit(entry)?;
        Ok(())
    }

    /// Bring a journal left open by a crash back to a boundary, without inventing success.
    fn recover(&self, journal: &mut Session, agent_id: &str) -> Result<()> {
        while !journal.state().is_step_boundary() {
            if let Some(thinking) = journal.state().active_thinking() {
                self.commit(
                    journal,
                    agent_id,
                    Event::ThinkingEnd {
                        thinking,
                        status: Outcome::Interrupted,
                        elapsed_ms: None,
                    },
                )?;
                continue;
            }
            if let Some(assistant) = journal.state().active_assistant() {
                self.commit(
                    journal,
                    agent_id,
                    Event::AssistantEnd {
                        assistant,
                        status: Outcome::Interrupted,
                        finish: None,
                        calls: Vec::new(),
                        response: Default::default(),
                        elapsed_ms: None,
                    },
                )?;
                continue;
            }
            match journal.state().batch_calls() {
                Some((assistant, _calls, settled)) => {
                    let Some(index) = settled.iter().position(|settled| !settled) else {
                        break;
                    };
                    self.commit(
                        journal,
                        agent_id,
                        Event::ToolEnd {
                            call: CallRef { assistant, index },
                            status: ToolOutcome::Interrupted,
                            effect: Effect::Unknown,
                            content: vec![Content::text(
                                "interrupted by restart; the command may or may not have run",
                            )],
                            elapsed_ms: None,
                        },
                    )?;
                }
                None => break,
            }
        }
        if let Some(run) = journal.state().run() {
            self.commit(
                journal,
                agent_id,
                Event::RunEnd {
                    run,
                    status: Outcome::Interrupted,
                    elapsed_ms: None,
                },
            )?;
        }
        // A crash can land between `inject` (which consumes the delivery and writes
        // `user.message`) and the `run.start` that follows it. The message is then in the
        // journal with nothing to drive it, and `run_inner` would find an empty queue and exit
        // — the input would sit there looking answered. Opening the run here is exactly what
        // the next iteration of the loop would have done.
        if journal.state().has_input() && journal.state().run().is_none() {
            self.commit(&mut *journal, agent_id, Event::RunStart { compact: false })?;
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

fn validate_builtin_tools(tools: &[ToolDecl]) -> Result<()> {
    if tools.iter().any(|tool| tool.mcp.is_some()) {
        return Err(Error::InvalidArgument(
            "register MCP tools through mcp_servers".into(),
        ));
    }
    Ok(())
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
