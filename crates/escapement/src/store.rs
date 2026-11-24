//! Storage: one SQLite file holding agents, sessions, journal entries, the inbox and
//! provider-model snapshots.
//!
//! The journal is the source of truth; the other tables are either runtime bookkeeping
//! (agent status, preview, usage totals) or queue state (inbox). `append_transition`
//! atomically appends journal facts, settles inbox rows and accounts for usage.

use std::path::Path;
use std::sync::Mutex;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::session::{Content, Entry, Event, Inject, UsageReport};
use crate::{Error, Result};

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS provider_models (
  id           INTEGER PRIMARY KEY AUTOINCREMENT,
  base_url     TEXT NOT NULL,
  api_key      TEXT NOT NULL,
  model        TEXT NOT NULL,
  metadata     TEXT NOT NULL,
  content_hash TEXT NOT NULL UNIQUE,
  created_at   TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS agents (
  id              TEXT PRIMARY KEY,
  name            TEXT NOT NULL,
  cwd             TEXT NOT NULL,
  env             TEXT NOT NULL,
  session_id      TEXT NOT NULL UNIQUE,
  status          TEXT NOT NULL,
  created_at      TEXT NOT NULL,
  updated_at      TEXT NOT NULL,
  preview_seq     INTEGER,
  preview_text    TEXT,
  usage_input     INTEGER NOT NULL DEFAULT 0,
  usage_output    INTEGER NOT NULL DEFAULT 0,
  usage_cache_read  INTEGER NOT NULL DEFAULT 0,
  usage_cache_write INTEGER NOT NULL DEFAULT 0,
  cost            TEXT NOT NULL DEFAULT '0'
);
CREATE INDEX IF NOT EXISTS agents_updated ON agents (updated_at DESC, id DESC);

-- A configuration change requested while the agent was running. It is applied by the
-- runner at the next run boundary, before any queued input opens a run. Kept separate
-- from `agents` so the journal stays the source of truth for the active model.
CREATE TABLE IF NOT EXISTS agent_pending_provider_models (
  agent_id       TEXT PRIMARY KEY REFERENCES agents (id) ON DELETE CASCADE,
  provider_model INTEGER NOT NULL,
  created_at     TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS sessions (
  id             TEXT PRIMARY KEY,
  agent_id       TEXT NOT NULL,
  format_version INTEGER NOT NULL,
  created_at     TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS entries (
  session_id TEXT NOT NULL,
  seq        INTEGER NOT NULL,
  at         TEXT NOT NULL,
  kind       TEXT NOT NULL,
  body       TEXT NOT NULL,
  PRIMARY KEY (session_id, seq)
);
CREATE INDEX IF NOT EXISTS entries_by_kind ON entries (session_id, kind, seq);

CREATE TABLE IF NOT EXISTS inbox (
  agent_id    TEXT NOT NULL,
  delivery_id TEXT NOT NULL,
  inject      TEXT NOT NULL,
  content     TEXT NOT NULL,
  source      TEXT,
  accepted_at TEXT NOT NULL,
  -- Set when the delivery has been journalled. The row is kept rather than deleted so the
  -- primary key stays a durable idempotency gate: two concurrent `deliver` calls with the same
  -- id can never both be "fresh", even if the journal entry is written in between.
  consumed_seq INTEGER,
  PRIMARY KEY (agent_id, delivery_id)
);
"#;

/// Bring an existing database up to the current schema. `CREATE TABLE IF NOT EXISTS` does not
/// add columns, and a journal written by the previous version must still open.
fn migrate(conn: &Connection) -> Result<()> {
    let tx = conn.unchecked_transaction()?;
    let has_column = tx
        .prepare("SELECT 1 FROM pragma_table_info('inbox') WHERE name = 'consumed_seq'")?
        .exists([])?;
    if !has_column {
        tx.execute("ALTER TABLE inbox ADD COLUMN consumed_seq INTEGER", [])?;
    }
    tx.execute_batch(
        "CREATE INDEX IF NOT EXISTS inbox_pending ON inbox (agent_id) WHERE consumed_seq IS NULL;",
    )?;
    let schema_version: u32 = tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if schema_version == 0 {
        // Older daemons deleted consumed rows. Restore the identities still visible in
        // history; merged messages cannot recover IDs no longer present in either table.
        tx.execute_batch(r#"
            INSERT INTO inbox (agent_id, delivery_id, inject, content, accepted_at, consumed_seq)
            SELECT agent_id, delivery_id, COALESCE(inject, 'turn'), '[]', at, seq
            FROM (
                SELECT s.agent_id, e.at, e.seq, e.kind,
                       CASE e.kind WHEN 'user.message' THEN json_extract(e.body, '$.event.delivery.id')
                                   ELSE json_extract(e.body, '$.event.delivery_id') END AS delivery_id,
                       json_extract(e.body, '$.event.delivery.inject') AS inject
                FROM entries e JOIN sessions s ON s.id = e.session_id
                WHERE e.kind IN ('user.message', 'delivery.rejected')
            ) AS legacy
            WHERE delivery_id IS NOT NULL
              AND (kind = 'user.message' OR delivery_id NOT LIKE 'sha256:%')
            ON CONFLICT (agent_id, delivery_id) DO UPDATE SET
                consumed_seq = COALESCE(inbox.consumed_seq, excluded.consumed_seq);
        "#)?;
        tx.pragma_update(None, "user_version", 1)?;
    }
    if schema_version < 2 {
        // `target_run` is no longer used; an older database may still carry the column.
        tx.pragma_update(None, "user_version", 2)?;
    }
    tx.commit()?;
    Ok(())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AgentRow {
    pub id: String,
    pub name: String,
    pub cwd: String,
    pub env: Value,
    pub session_id: String,
    pub status: String,
    pub created_at: String,
    pub updated_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub preview: Option<Preview>,
    pub usage: UsageTotals,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Preview {
    pub seq: u64,
    pub role: String,
    pub text: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct UsageTotals {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_write_tokens: u64,
    /// Decimal string; cost depends on the provider row that served each turn.
    pub cost: String,
}

impl Default for UsageTotals {
    fn default() -> Self {
        UsageTotals {
            input_tokens: 0,
            output_tokens: 0,
            cache_read_tokens: 0,
            cache_write_tokens: 0,
            cost: "0".into(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct ProviderModelRow {
    pub id: i64,
    pub base_url: String,
    pub api_key: String,
    pub model: String,
    pub metadata: Value,
    pub content_hash: String,
    pub created_at: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StoredDelivery {
    pub id: String,
    pub inject: Inject,
    pub content: Vec<Content>,
    pub source: Option<String>,
    pub accepted_at: String,
}

/// Keyset cursor over `(updated_at, id)`. Opaque to clients on purpose: the sort key is
/// an implementation detail, and changing it must not break pagination contracts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cursor {
    pub updated_at: String,
    pub id: String,
}

impl Cursor {
    pub fn encode(&self) -> String {
        URL_SAFE_NO_PAD.encode(format!("{}\u{1f}{}", self.updated_at, self.id))
    }

    pub fn decode(value: &str) -> Result<Self> {
        let raw = URL_SAFE_NO_PAD
            .decode(value)
            .map_err(|_| Error::InvalidArgument("malformed cursor".into()))?;
        let text = String::from_utf8(raw)
            .map_err(|_| Error::InvalidArgument("malformed cursor".into()))?;
        let (updated_at, id) = text
            .split_once('\u{1f}')
            .ok_or_else(|| Error::InvalidArgument("malformed cursor".into()))?;
        Ok(Cursor {
            updated_at: updated_at.to_string(),
            id: id.to_string(),
        })
    }
}

pub(crate) enum Consumption<'a> {
    /// Control work settles at the transition's last event (or at 0 for a no-op).
    AtTail(&'a [&'a str]),
    /// Each message settles at its own event, indexed within this transition.
    AtEntry(&'a [(&'a str, usize)]),
}

pub struct Store {
    conn: Mutex<Connection>,
}

impl Store {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let conn = Connection::open(path)?;
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;\nPRAGMA synchronous = NORMAL;\nPRAGMA foreign_keys = ON;",
        )?;
        conn.execute_batch(SCHEMA)?;
        migrate(&conn)?;
        Ok(Store {
            conn: Mutex::new(conn),
        })
    }

    pub fn in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        conn.execute_batch(SCHEMA)?;
        migrate(&conn)?;
        Ok(Store {
            conn: Mutex::new(conn),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.conn
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    // ---------------------------------------------------------------- agents

    pub fn insert_agent(&self, agent: &AgentRow) -> Result<()> {
        insert_agent_row(&self.lock(), agent)
    }

    pub(crate) fn create_agent_session(&self, agent: &AgentRow, entries: &[Entry]) -> Result<()> {
        let mut conn = self.lock();
        let tx = conn.transaction()?;
        insert_session_row(
            &tx,
            &agent.session_id,
            &agent.id,
            crate::session::FORMAT_VERSION,
            &agent.created_at,
        )?;
        insert_agent_row(&tx, agent)?;
        insert_entries(&tx, &agent.session_id, entries)?;
        tx.commit()?;
        Ok(())
    }

    pub fn insert_session(&self, session_id: &str, agent_id: &str, created_at: &str) -> Result<()> {
        insert_session_row(
            &self.lock(),
            session_id,
            agent_id,
            crate::session::FORMAT_VERSION,
            created_at,
        )
    }

    pub fn get_agent(&self, id: &str) -> Result<Option<AgentRow>> {
        let conn = self.lock();
        let row = conn
            .query_row(
                "SELECT id, name, cwd, env, session_id, status, created_at, updated_at,
                        preview_seq, preview_text,
                        usage_input, usage_output, usage_cache_read, usage_cache_write, cost
                 FROM agents WHERE id = ?1",
                params![id],
                row_to_agent,
            )
            .optional()?;
        row.transpose()
    }

    pub fn list_agents(
        &self,
        cursor: Option<&Cursor>,
        limit: usize,
        status: Option<&str>,
    ) -> Result<(Vec<AgentRow>, Option<Cursor>)> {
        let limit = limit.clamp(1, 200);
        let conn = self.lock();
        // Keyset pagination: never OFFSET, so inserts and deletes cannot shift a page.
        let mut stmt = conn.prepare(
            "SELECT id, name, cwd, env, session_id, status, created_at, updated_at,
                    preview_seq, preview_text,
                    usage_input, usage_output, usage_cache_read, usage_cache_write, cost
             FROM agents
             WHERE (?1 IS NULL OR status = ?1)
               AND (?2 IS NULL OR updated_at < ?2 OR (updated_at = ?2 AND id < ?3))
             ORDER BY updated_at DESC, id DESC
             LIMIT ?4",
        )?;
        let rows = stmt
            .query_map(
                params![
                    status,
                    cursor.map(|c| c.updated_at.clone()),
                    cursor.map(|c| c.id.clone()),
                    (limit + 1) as i64
                ],
                row_to_agent,
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut agents = rows.into_iter().collect::<Result<Vec<_>>>()?;
        let next = if agents.len() > limit {
            agents.truncate(limit);
            agents.last().map(|agent| Cursor {
                updated_at: agent.updated_at.clone(),
                id: agent.id.clone(),
            })
        } else {
            None
        };
        Ok((agents, next))
    }

    pub fn set_status(&self, id: &str, status: &str) -> Result<()> {
        let conn = self.lock();
        conn.execute(
            "UPDATE agents SET status = ?2 WHERE id = ?1",
            params![id, status],
        )?;
        Ok(())
    }

    /// Bump `updated_at` without touching `status`: used where the caller only knows that the
    /// queue changed, not what the agent is doing.
    pub fn touch_agent(&self, id: &str) -> Result<()> {
        let conn = self.lock();
        conn.execute(
            "UPDATE agents SET updated_at = ?2 WHERE id = ?1",
            params![id, crate::runtime::now()],
        )?;
        Ok(())
    }

    pub fn set_preview(&self, id: &str, seq: u64, role: &str, text: &str) -> Result<()> {
        let preview = Preview {
            seq,
            role: role.to_string(),
            text: text.to_string(),
        };
        let conn = self.lock();
        conn.execute(
            "UPDATE agents SET preview_seq = ?2, preview_text = ?3 WHERE id = ?1",
            params![id, seq as i64, serde_json::to_string(&preview)?],
        )?;
        Ok(())
    }

    /// Forget the preview. It is derived from the journal tail, so a session that no longer
    /// has a tail must not keep advertising one.
    pub fn clear_preview(&self, id: &str) -> Result<()> {
        let conn = self.lock();
        conn.execute(
            "UPDATE agents SET preview_seq = NULL, preview_text = NULL WHERE id = ?1",
            params![id],
        )?;
        Ok(())
    }

    pub fn delete_agent(&self, id: &str) -> Result<()> {
        let conn = self.lock();
        conn.execute(
            "DELETE FROM agent_pending_provider_models WHERE agent_id = ?1",
            params![id],
        )?;
        conn.execute("DELETE FROM agents WHERE id = ?1", params![id])?;
        Ok(())
    }

    /// Destroy a session's journal and its queue. The only destructive operation here, so it
    /// is a separate call rather than a flag on `delete_agent`.
    pub(crate) fn delete_agent_and_purge(&self, agent_id: &str, session_id: &str) -> Result<()> {
        self.purge(agent_id, session_id, true)
    }

    pub fn purge_session(&self, agent_id: &str, session_id: &str) -> Result<()> {
        self.purge(agent_id, session_id, false)
    }

    fn purge(&self, agent_id: &str, session_id: &str, delete_agent: bool) -> Result<()> {
        let mut conn = self.lock();
        let tx = conn.transaction()?;
        tx.execute(
            "DELETE FROM entries WHERE session_id = ?1",
            params![session_id],
        )?;
        tx.execute("DELETE FROM sessions WHERE id = ?1", params![session_id])?;
        tx.execute("DELETE FROM inbox WHERE agent_id = ?1", params![agent_id])?;
        tx.execute(
            "DELETE FROM agent_pending_provider_models WHERE agent_id = ?1",
            params![agent_id],
        )?;
        if delete_agent {
            tx.execute("DELETE FROM agents WHERE id = ?1", params![agent_id])?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Truncate a journal to `to_seq`, discarding every entry after it.
    ///
    /// The append-only rule survives this because the journal that remains is still the whole
    /// truth: nothing refers to a seq that is gone. Two derived things are repaired here so a
    /// rewind cannot leave the queue lying about what happened:
    ///
    /// - a delivery whose `user.message` was truncated is no longer consumed, so its row is
    ///   dropped and the business is free to deliver that id again;
    /// - pending deliveries (never journalled) are left alone.
    ///
    /// Callers must have established that `to_seq` is a boundary; this layer only moves rows.
    pub fn rewind_session(&self, session_id: &str, agent_id: &str, to_seq: u64) -> Result<usize> {
        let mut conn = self.lock();
        let tx = conn.transaction()?;
        let removed = tx.execute(
            "DELETE FROM entries WHERE session_id = ?1 AND seq > ?2",
            params![session_id, to_seq as i64],
        )?;
        tx.execute(
            "DELETE FROM inbox WHERE agent_id = ?1 AND consumed_seq > ?2",
            params![agent_id, to_seq as i64],
        )?;
        tx.commit()?;
        Ok(removed)
    }

    // --------------------------------------------------------------- entries

    /// Append an entry or an atomic batch, always at the head of the journal.
    pub fn append_entry(&self, session_id: &str, entry: &Entry) -> Result<()> {
        self.append_entries(session_id, std::slice::from_ref(entry))
    }

    pub(crate) fn append_entries(&self, session_id: &str, entries: &[Entry]) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut conn = self.lock();
        let tx = conn.transaction()?;
        insert_entries(&tx, session_id, entries)?;
        tx.commit()?;
        Ok(())
    }

    /// Append entries and clear a pending model change in one transaction. Applying the
    /// change must not leave a stale pending row that would be replayed after a crash.
    pub(crate) fn append_entries_and_clear_pending_model(
        &self,
        session_id: &str,
        agent_id: &str,
        entries: &[Entry],
    ) -> Result<()> {
        let mut conn = self.lock();
        let tx = conn.transaction()?;
        insert_entries(&tx, session_id, entries)?;
        tx.execute(
            "DELETE FROM agent_pending_provider_models WHERE agent_id = ?1",
            params![agent_id],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// A vetted transition commits the journal, inbox settlements and accounting together.
    pub(crate) fn append_transition(
        &self,
        session_id: &str,
        agent_id: &str,
        entries: &[Entry],
        consumption: Consumption<'_>,
        usage_cost: Option<f64>,
    ) -> Result<()> {
        let mut conn = self.lock();
        let tx = conn.transaction()?;
        insert_entries(&tx, session_id, entries)?;
        if let Some(cost) = usage_cost {
            let mut reports = entries.iter().filter_map(|entry| match &entry.event {
                Event::UsageReport { report, .. }
                | Event::CheckpointEnd {
                    usage: Some(report),
                    ..
                } => Some(report),
                _ => None,
            });
            let report = reports
                .next()
                .filter(|_| reports.next().is_none())
                .ok_or_else(|| {
                    Error::Store("accounting requires exactly one usage event".into())
                })?;
            account_usage(&tx, agent_id, report, cost)?;
        }
        let mut settle = tx.prepare_cached(
            "UPDATE inbox SET consumed_seq = ?3
             WHERE agent_id = ?1 AND delivery_id = ?2 AND consumed_seq IS NULL",
        )?;
        match consumption {
            Consumption::AtTail(ids) => {
                let seq = entries.last().map_or(0, |entry| entry.seq);
                for id in ids {
                    settle.execute(params![agent_id, id, seq as i64])?;
                }
            }
            Consumption::AtEntry(items) => {
                for &(id, offset) in items {
                    let entry = entries
                        .get(offset)
                        .ok_or_else(|| Error::Store("missing delivery event".into()))?;
                    if settle.execute(params![agent_id, id, entry.seq as i64])? != 1 {
                        return Err(Error::Store("delivery is no longer pending".into()));
                    }
                }
            }
        }
        drop(settle);
        tx.commit()?;
        Ok(())
    }

    pub fn entries(
        &self,
        session_id: &str,
        from: u64,
        until: Option<u64>,
        limit: usize,
    ) -> Result<Vec<Entry>> {
        let limit = limit.clamp(1, 1000);
        let conn = self.lock();
        let mut stmt = conn.prepare(
            "SELECT body FROM entries
             WHERE session_id = ?1 AND seq >= ?2 AND (?3 IS NULL OR seq <= ?3)
             ORDER BY seq ASC LIMIT ?4",
        )?;
        let bodies = stmt
            .query_map(
                params![
                    session_id,
                    from as i64,
                    until.map(|u| u as i64),
                    limit as i64
                ],
                |row| row.get::<_, String>(0),
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        bodies
            .into_iter()
            .map(|body| Ok(serde_json::from_str::<Entry>(&body)?))
            .collect()
    }

    pub fn all_entries(&self, session_id: &str) -> Result<Vec<Entry>> {
        let conn = self.lock();
        let mut stmt =
            conn.prepare("SELECT body FROM entries WHERE session_id = ?1 ORDER BY seq ASC")?;
        let bodies = stmt
            .query_map(params![session_id], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        bodies
            .into_iter()
            .map(|body| Ok(serde_json::from_str::<Entry>(&body)?))
            .collect()
    }

    pub fn last_seq(&self, session_id: &str) -> Result<u64> {
        let conn = self.lock();
        let seq: i64 = conn.query_row(
            "SELECT COALESCE(MAX(seq), 0) FROM entries WHERE session_id = ?1",
            params![session_id],
            |row| row.get(0),
        )?;
        Ok(seq as u64)
    }

    /// `PRAGMA integrity_check`, for operators and for the stress harness: a journal that
    /// cannot be read is not a journal, and nothing else in the system would notice.
    pub fn integrity_check(&self) -> Result<bool> {
        let conn = self.lock();
        let result: String = conn.query_row("PRAGMA integrity_check", [], |row| row.get(0))?;
        Ok(result == "ok")
    }

    /// Startup housekeeping: a daemon owns its data directory, so nothing can legitimately be
    /// `running` before it serves its first request.
    pub fn clear_running_status(&self) -> Result<usize> {
        let conn = self.lock();
        Ok(conn.execute(
            "UPDATE agents SET status = 'idle' WHERE status = 'running'",
            [],
        )?)
    }

    pub(crate) fn session_format(&self, session_id: &str) -> Result<u32> {
        self.lock()
            .query_row(
                "SELECT format_version FROM sessions WHERE id = ?1",
                [session_id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(Error::NotFound)
    }

    pub fn agent_of_session(&self, session_id: &str) -> Result<Option<String>> {
        let conn = self.lock();
        Ok(conn
            .query_row(
                "SELECT agent_id FROM sessions WHERE id = ?1",
                params![session_id],
                |row| row.get(0),
            )
            .optional()?)
    }

    // ---------------------------------------------------------------- inbox

    /// Enqueue a delivery. Returns false when the id was already queued (idempotent).
    pub fn enqueue(&self, agent_id: &str, delivery: &StoredDelivery) -> Result<bool> {
        insert_delivery(
            &self.lock(),
            agent_id,
            delivery,
            &serde_json::to_string(&delivery.content)?,
        )
    }

    pub fn delivery_model(&self, agent_id: &str) -> Result<Option<i64>> {
        delivery_model(&self.lock(), agent_id)
    }

    pub fn pending_provider_model(&self, agent_id: &str) -> Result<Option<i64>> {
        Ok(self
            .lock()
            .query_row(
                "SELECT provider_model FROM agent_pending_provider_models WHERE agent_id = ?1",
                [agent_id],
                |row| row.get(0),
            )
            .optional()?)
    }

    pub(crate) fn set_pending_provider_model(
        &self,
        agent_id: &str,
        provider_model: i64,
    ) -> Result<()> {
        self.lock().execute(
            "INSERT INTO agent_pending_provider_models (agent_id, provider_model, created_at)
             VALUES (?1, ?2, ?3)
             ON CONFLICT (agent_id) DO UPDATE SET
                 provider_model = excluded.provider_model,
                 created_at = excluded.created_at",
            params![agent_id, provider_model, crate::runtime::now()],
        )?;
        Ok(())
    }

    pub(crate) fn clear_pending_provider_model(&self, agent_id: &str) -> Result<()> {
        self.lock().execute(
            "DELETE FROM agent_pending_provider_models WHERE agent_id = ?1",
            [agent_id],
        )?;
        Ok(())
    }

    /// Check that the model used by ingress is still current, and the agent still
    /// exists. Normalization and serialization do not hold the SQLite lock.
    pub(crate) fn accept_delivery(
        &self,
        agent_id: &str,
        delivery: &StoredDelivery,
        model: Option<i64>,
    ) -> Result<Option<(bool, u64)>> {
        let json = serde_json::to_string(&delivery.content)?;
        let mut conn = self.lock();
        let tx = conn.transaction()?;
        if delivery_model(&tx, agent_id)? != model {
            return Ok(None);
        }
        let inserted = insert_delivery(&tx, agent_id, delivery, &json)?;
        if inserted {
            tx.execute(
                "UPDATE agents SET updated_at = MAX(updated_at, ?2) WHERE id = ?1",
                params![agent_id, delivery.accepted_at],
            )?;
        }
        let position = if !inserted && tx.query_row(
            "SELECT consumed_seq IS NOT NULL FROM inbox WHERE agent_id = ?1 AND delivery_id = ?2",
            params![agent_id, delivery.id],
            |row| row.get::<_, bool>(0),
        )? {
            0
        } else {
            tx.query_row("SELECT COUNT(*) FROM inbox WHERE agent_id = ?1 AND consumed_seq IS NULL", [agent_id], |row| row.get::<_, i64>(0))?
        };
        tx.commit()?;
        Ok(Some((!inserted, position as u64)))
    }

    pub(crate) fn is_pending(&self, agent_id: &str, id: &str) -> Result<bool> {
        Ok(self.lock().prepare("SELECT 1 FROM inbox WHERE agent_id = ?1 AND delivery_id = ?2 AND consumed_seq IS NULL")?.exists(params![agent_id, id])?)
    }

    pub(crate) fn has_work(&self, agent_id: &str) -> Result<bool> {
        Ok(self
            .lock()
            .prepare("SELECT 1 FROM inbox WHERE agent_id = ?1 AND consumed_seq IS NULL")?
            .exists([agent_id])?)
    }

    pub(crate) fn has_steering(&self, agent_id: &str) -> Result<bool> {
        Ok(self.lock().prepare("SELECT 1 FROM inbox WHERE agent_id = ?1 AND consumed_seq IS NULL AND inject IN ('step', 'preempt')")?.exists([agent_id])?)
    }

    /// True while a run has been opened and not yet closed.
    pub(crate) fn open_run(&self, agent_id: &str) -> Result<Option<u64>> {
        open_run(&self.lock(), agent_id)
    }

    pub(crate) fn pending_batch(
        &self,
        agent_id: &str,
        kind: PendingKind,
        max_bytes: usize,
    ) -> Result<Vec<StoredDelivery>> {
        self.read_pending(agent_id, Some(kind), max_bytes)
    }

    pub fn pending(
        &self,
        agent_id: &str,
        inject: Option<&[Inject]>,
    ) -> Result<Vec<StoredDelivery>> {
        let mut deliveries = self.read_pending(agent_id, None, usize::MAX)?;
        if let Some(allowed) = inject {
            deliveries.retain(|item| allowed.contains(&item.inject));
        }
        Ok(deliveries)
    }

    fn read_pending(
        &self,
        agent_id: &str,
        kind: Option<PendingKind>,
        max_bytes: usize,
    ) -> Result<Vec<StoredDelivery>> {
        let conn = self.lock();
        let filter = match kind {
            Some(PendingKind::Messages) => " AND inject = 'turn'",
            Some(PendingKind::Steering) => " AND inject IN ('step', 'preempt')",
            Some(PendingKind::Compaction) => " AND inject = 'compact'",
            None => "",
        };
        let statement = format!(
            "SELECT delivery_id, inject, content, source, accepted_at
             FROM inbox WHERE agent_id = ?1 AND consumed_seq IS NULL{filter} ORDER BY rowid ASC LIMIT ?2"
        );
        let mut stmt = conn.prepare_cached(&statement)?;
        let limit = if kind.is_some() { 32 } else { -1 };
        let mut rows = stmt.query(params![agent_id, limit])?;
        let mut total = 0usize;
        let mut deliveries = Vec::new();
        while let Some(row) = rows.next()? {
            let content = row
                .get_ref(2)?
                .as_str()
                .map_err(|err| Error::Store(err.to_string()))?;
            total = total.saturating_add(content.len());
            if !deliveries.is_empty() && total > max_bytes {
                break;
            }
            deliveries.push(StoredDelivery {
                id: row.get(0)?,
                inject: parse_inject(
                    row.get_ref(1)?
                        .as_str()
                        .map_err(|err| Error::Store(err.to_string()))?,
                )?,
                content: serde_json::from_str(content)?,
                source: row.get(3)?,
                accepted_at: row.get(4)?,
            });
        }
        Ok(deliveries)
    }

    /// Pending steering IDs, without reading their content. Caller holds the steering gate.
    pub(crate) fn pending_steering_ids(&self, agent: &str) -> Result<Vec<String>> {
        let conn = self.lock();
        let mut query = conn.prepare_cached("SELECT delivery_id FROM inbox WHERE agent_id = ?1 AND consumed_seq IS NULL AND inject IN ('step', 'preempt') ORDER BY rowid")?;
        Ok(query
            .query_map(params![agent], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?)
    }

    /// Mark a delivery as journalled. The row stays, so a later `deliver` with the same id is
    /// still recognised as a duplicate.
    pub fn consume(&self, agent_id: &str, delivery_id: &str) -> Result<()> {
        let conn = self.lock();
        conn.execute(
            "UPDATE inbox SET consumed_seq = COALESCE(consumed_seq, 0)
             WHERE agent_id = ?1 AND delivery_id = ?2",
            params![agent_id, delivery_id],
        )?;
        Ok(())
    }

    // ------------------------------------------------------- provider models

    /// Insert an immutable provider-model snapshot, or reuse the identical one.
    pub fn upsert_provider_model(
        &self,
        base_url: &str,
        api_key: &str,
        model: &str,
        metadata: &Value,
        content_hash: &str,
        created_at: &str,
    ) -> Result<i64> {
        let conn = self.lock();
        if let Some(id) = conn
            .query_row(
                "SELECT id FROM provider_models WHERE content_hash = ?1",
                params![content_hash],
                |row| row.get::<_, i64>(0),
            )
            .optional()?
        {
            return Ok(id);
        }
        conn.execute(
            "INSERT INTO provider_models (base_url, api_key, model, metadata, content_hash, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                base_url,
                api_key,
                model,
                serde_json::to_string(metadata)?,
                content_hash,
                created_at
            ],
        )?;
        Ok(conn.last_insert_rowid())
    }

    pub fn get_provider_model(&self, id: i64) -> Result<Option<ProviderModelRow>> {
        let conn = self.lock();
        Ok(conn
            .query_row(
                "SELECT id, base_url, api_key, model, metadata, content_hash, created_at
                 FROM provider_models WHERE id = ?1",
                params![id],
                |row| {
                    Ok(ProviderModelRow {
                        id: row.get(0)?,
                        base_url: row.get(1)?,
                        api_key: row.get(2)?,
                        model: row.get(3)?,
                        metadata: serde_json::from_str(&row.get::<_, String>(4)?)
                            .unwrap_or(Value::Null),
                        content_hash: row.get(5)?,
                        created_at: row.get(6)?,
                    })
                },
            )
            .optional()?)
    }

    pub fn list_provider_models(&self, after: i64, limit: usize) -> Result<Vec<ProviderModelRow>> {
        let conn = self.lock();
        let mut stmt = conn.prepare(
            "SELECT id, base_url, api_key, model, metadata, content_hash, created_at
             FROM provider_models WHERE id > ?1 ORDER BY id ASC LIMIT ?2",
        )?;
        let rows = stmt
            .query_map(params![after, limit.clamp(1, 200) as i64], |row| {
                Ok(ProviderModelRow {
                    id: row.get(0)?,
                    base_url: row.get(1)?,
                    api_key: row.get(2)?,
                    model: row.get(3)?,
                    metadata: serde_json::from_str(&row.get::<_, String>(4)?)
                        .unwrap_or(Value::Null),
                    content_hash: row.get(5)?,
                    created_at: row.get(6)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }
}

#[derive(Clone, Copy)]
pub(crate) enum PendingKind {
    Messages,
    Steering,
    Compaction,
}

fn open_run(conn: &Connection, agent: &str) -> Result<Option<u64>> {
    let latest = |kind| {
        conn.query_row(
        "SELECT (SELECT MAX(seq) FROM entries WHERE session_id = agents.session_id AND kind = ?2) FROM agents WHERE id = ?1",
        params![agent, kind], |row| row.get::<_, Option<i64>>(0),
    )
    };
    let start = latest("run.start")?;
    let end = latest("run.end")?;
    Ok(start
        .filter(|start| end.is_none_or(|end| *start > end))
        .map(|seq| seq as u64))
}

fn delivery_model(conn: &Connection, agent_id: &str) -> Result<Option<i64>> {
    conn.query_row(
        "SELECT (SELECT json_extract(body, '$.event.provider_model') FROM entries
                  WHERE session_id = a.session_id AND kind = 'provider_model.changed'
                  ORDER BY seq DESC LIMIT 1)
         FROM agents a WHERE a.id = ?1",
        [agent_id],
        |row| row.get(0),
    )
    .optional()?
    .ok_or(Error::NotFound)
}

fn insert_delivery(
    conn: &Connection,
    agent_id: &str,
    delivery: &StoredDelivery,
    content: &str,
) -> Result<bool> {
    let inserted = conn.execute(
        "INSERT INTO inbox (agent_id, delivery_id, inject, content, source, accepted_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6) ON CONFLICT (agent_id, delivery_id) DO NOTHING",
        params![
            agent_id,
            delivery.id,
            inject_str(delivery.inject),
            content,
            delivery.source,
            delivery.accepted_at
        ],
    )?;
    Ok(inserted == 1)
}

fn inject_str(inject: Inject) -> &'static str {
    match inject {
        Inject::Turn => "turn",
        Inject::Step => "step",
        Inject::Preempt => "preempt",
        Inject::Compact => "compact",
    }
}

fn parse_inject(value: &str) -> Result<Inject> {
    match value {
        "turn" => Ok(Inject::Turn),
        "step" => Ok(Inject::Step),
        "preempt" => Ok(Inject::Preempt),
        "compact" => Ok(Inject::Compact),
        other => Err(Error::Store(format!("unknown inject value {other}"))),
    }
}

fn account_usage(conn: &Connection, agent_id: &str, report: &UsageReport, cost: f64) -> Result<()> {
    let current: String =
        conn.query_row("SELECT cost FROM agents WHERE id = ?1", [agent_id], |row| {
            row.get(0)
        })?;
    let total = decimal(current.parse::<f64>().unwrap_or(0.0) + cost);
    conn.execute(
        "UPDATE agents SET usage_input = usage_input + ?2, usage_output = usage_output + ?3,
         usage_cache_read = usage_cache_read + ?4, usage_cache_write = usage_cache_write + ?5,
         cost = ?6 WHERE id = ?1",
        params![
            agent_id,
            report.input_tokens as i64,
            report.output_tokens as i64,
            report.cache_read_tokens as i64,
            report.cache_write_tokens as i64,
            total
        ],
    )?;
    Ok(())
}

fn insert_agent_row(conn: &Connection, agent: &AgentRow) -> Result<()> {
    conn.execute(
        "INSERT INTO agents (id, name, cwd, env, session_id, status, created_at, updated_at, cost)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![
            agent.id,
            agent.name,
            agent.cwd,
            serde_json::to_string(&agent.env)?,
            agent.session_id,
            agent.status,
            agent.created_at,
            agent.updated_at,
            agent.usage.cost,
        ],
    )?;
    Ok(())
}

fn insert_session_row(
    conn: &Connection,
    session_id: &str,
    agent_id: &str,
    format_version: u32,
    created_at: &str,
) -> Result<()> {
    conn.execute(
        "INSERT INTO sessions (id, agent_id, format_version, created_at) VALUES (?1, ?2, ?3, ?4)",
        params![session_id, agent_id, format_version as i64, created_at],
    )?;
    Ok(())
}

fn insert_entries(conn: &Connection, session_id: &str, entries: &[Entry]) -> Result<()> {
    let first: i64 = conn.query_row(
        "SELECT COALESCE(MAX(seq), -1) + 1 FROM entries WHERE session_id = ?1",
        params![session_id],
        |row| row.get(0),
    )?;
    for (next, entry) in (first..).zip(entries) {
        if entry.seq as i64 != next {
            return Err(Error::Gap {
                session: session_id.to_string(),
                seq: entry.seq,
            });
        }
        conn.execute(
            "INSERT INTO entries (session_id, seq, at, kind, body) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                session_id,
                next,
                entry.at,
                entry.event.kind(),
                serde_json::to_string(entry)?
            ],
        )?;
    }
    if let Some(at) = entries.iter().map(|entry| &entry.at).max() {
        conn.execute(
            "UPDATE agents SET updated_at = ?2 WHERE session_id = ?1 AND updated_at < ?2",
            params![session_id, at],
        )?;
    }
    Ok(())
}

fn row_to_agent(row: &rusqlite::Row<'_>) -> rusqlite::Result<Result<AgentRow>> {
    let preview: Option<String> = row.get(9)?;
    Ok(Ok(AgentRow {
        id: row.get(0)?,
        name: row.get(1)?,
        cwd: row.get(2)?,
        env: serde_json::from_str(&row.get::<_, String>(3)?).unwrap_or(Value::Null),
        session_id: row.get(4)?,
        status: row.get(5)?,
        created_at: row.get(6)?,
        updated_at: row.get(7)?,
        preview: preview.and_then(|text| serde_json::from_str(&text).ok()),
        usage: UsageTotals {
            input_tokens: row.get::<_, i64>(10)? as u64,
            output_tokens: row.get::<_, i64>(11)? as u64,
            cache_read_tokens: row.get::<_, i64>(12)? as u64,
            cache_write_tokens: row.get::<_, i64>(13)? as u64,
            cost: row.get(14)?,
        },
    }))
}

/// Render money as plain decimal text: no exponent, no more than 12 fractional digits,
/// trailing zeros trimmed. `1.6e-5` becomes `0.000016`.
pub fn decimal(value: f64) -> String {
    if !value.is_finite() {
        return "0".into();
    }
    if value == 0.0 {
        return "0".into();
    }
    let mut text = format!("{value:.12}");
    while text.ends_with('0') {
        text.pop();
    }
    if text.ends_with('.') {
        text.pop();
    }
    if text.is_empty() || text == "-0" {
        return "0".into();
    }
    text
}

/// What the runtime records when it appends a user message: the deliveries that produced
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accounting_failure_rolls_back_events_and_rewind_does_not_refund() {
        let store = Store::in_memory().unwrap();
        let agent = AgentRow {
            id: "agent".into(),
            session_id: "session".into(),
            name: "test".into(),
            cwd: "/tmp".into(),
            env: Value::Null,
            status: "idle".into(),
            created_at: "a".into(),
            updated_at: "a".into(),
            preview: None,
            usage: UsageTotals::default(),
        };
        store.insert_agent(&agent).unwrap();
        let report = UsageReport {
            input_tokens: 10,
            output_tokens: 3,
            ..Default::default()
        };
        let entries = [
            Entry {
                seq: 0,
                at: "b".into(),
                event: Event::InstructionsChanged {
                    text: "test".into(),
                },
            },
            Entry {
                seq: 1,
                at: "b".into(),
                event: Event::UsageReport {
                    assistant: 0,
                    codec: "test".into(),
                    report,
                    raw: Value::Null,
                },
            },
        ];
        store.lock().execute_batch("CREATE TRIGGER fail_usage BEFORE UPDATE OF usage_input ON agents BEGIN SELECT RAISE(ABORT, 'forced fault'); END;").unwrap();
        assert!(
            store
                .append_transition(
                    "session",
                    "agent",
                    &entries,
                    Consumption::AtTail(&[]),
                    Some(0.25)
                )
                .is_err()
        );
        assert!(store.all_entries("session").unwrap().is_empty());
        assert_eq!(
            store
                .get_agent("agent")
                .unwrap()
                .unwrap()
                .usage
                .input_tokens,
            0
        );
        store
            .lock()
            .execute_batch("DROP TRIGGER fail_usage")
            .unwrap();
        store
            .append_transition(
                "session",
                "agent",
                &entries,
                Consumption::AtTail(&[]),
                Some(0.25),
            )
            .unwrap();
        assert_eq!(store.all_entries("session").unwrap().len(), 2);
        store.rewind_session("session", "agent", 0).unwrap();
        let usage = store.get_agent("agent").unwrap().unwrap().usage;
        assert_eq!(usage.input_tokens, 10);
        assert_eq!(usage.output_tokens, 3);
        assert_eq!(usage.cost, "0.25");
    }

    #[test]
    fn failed_inbox_write_leaves_storage_and_live_projection_unchanged() {
        let store = Store::in_memory().unwrap();
        let mut journal =
            crate::Session::create("session", "/tmp", "a", crate::Limits::default()).unwrap();
        store
            .append_entries(journal.id(), journal.entries())
            .unwrap();
        let delivery = StoredDelivery {
            id: "d1".into(),
            inject: Inject::Turn,
            content: vec![Content::text("question")],
            source: None,
            accepted_at: "b".into(),
        };
        store.enqueue("agent", &delivery).unwrap();
        let event = Event::UserMessage {
            content: delivery.content,
            source: None,
            delivery: Some(crate::session::DeliveryRef {
                id: delivery.id.clone(),
                inject: delivery.inject,
            }),
        };
        let persist = |id: &str, entries: &[Entry]| {
            store.append_transition(
                id,
                "agent",
                entries,
                Consumption::AtEntry(&[(&delivery.id, 0)]),
                None,
            )
        };
        store.lock().execute_batch("CREATE TRIGGER fail_consumption BEFORE UPDATE OF consumed_seq ON inbox BEGIN SELECT RAISE(ABORT, 'forced fault'); END;").unwrap();
        let before = journal.state().clone();
        assert!(
            journal
                .transition([event.clone(), Event::RunStart {}], "b".into(), persist)
                .is_err()
        );
        assert_eq!(
            journal.state(),
            &before,
            "a failed write must not move the projection"
        );
        assert_eq!(journal.last_seq(), 0);
        assert!(!journal.state().delivered(&delivery.id));
        assert!(journal.state().run().is_none());
        assert_eq!(store.all_entries(journal.id()).unwrap(), journal.entries());
        assert!(store.is_pending("agent", &delivery.id).unwrap());
        store
            .lock()
            .execute_batch("DROP TRIGGER fail_consumption")
            .unwrap();
        journal
            .transition([event, Event::RunStart {}], "b".into(), persist)
            .unwrap();
        let replay = crate::Session::open(
            journal.id(),
            store.all_entries(journal.id()).unwrap(),
            journal.limits().clone(),
        )
        .unwrap();
        assert_eq!(replay.entries(), journal.entries());
        assert_eq!(replay.state().run(), journal.state().run());
        assert!(journal.state().delivered(&delivery.id));
        assert!(!store.is_pending("agent", &delivery.id).unwrap());
        let consumed: i64 = store
            .lock()
            .query_row(
                "SELECT consumed_seq FROM inbox WHERE delivery_id = 'd1'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(consumed, 1, "the message, not the run start");

        // A batch that fails validation halfway is rolled back the same way, not just the
        // first event: the run was already staged when the config change was refused.
        let before = journal.state().clone();
        let error = journal
            .transition(
                [Event::InstructionsChanged {
                    text: "inside a run".into(),
                }],
                "c".into(),
                |_, _| Ok(()),
            )
            .unwrap_err();
        assert!(matches!(error, Error::Invalid { .. }), "{error:?}");
        assert_eq!(journal.state(), &before);
    }

    #[test]
    fn migration_rebuilds_deduplication_from_the_legacy_message_reference() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        insert_session_row(&conn, "session", "agent", 1, "a").unwrap();
        insert_entries(
            &conn,
            "session",
            &[Entry {
                seq: 0,
                at: "b".into(),
                event: Event::UserMessage {
                    content: vec![Content::text("old merged message")],
                    source: None,
                    delivery: Some(crate::session::DeliveryRef {
                        id: "legacy".into(),
                        inject: Inject::Step,
                    }),
                },
            }],
        )
        .unwrap();
        migrate(&conn).unwrap();
        let restored: (String, i64) = conn.query_row("SELECT inject, consumed_seq FROM inbox WHERE agent_id = 'agent' AND delivery_id = 'legacy'", [], |row| Ok((row.get(0)?, row.get(1)?))).unwrap();
        assert_eq!(restored, ("step".into(), 0));
        migrate(&conn).unwrap();
        let version: u32 = conn
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();
        assert_eq!(version, 2);
    }

    #[test]
    fn acceptance_rejects_a_stale_model_snapshot_and_a_deleted_agent() {
        let store = Store::in_memory().unwrap();
        let agent = AgentRow {
            id: "agent".into(),
            session_id: "session".into(),
            name: "test".into(),
            cwd: "/tmp".into(),
            env: Value::Null,
            status: "idle".into(),
            created_at: "a".into(),
            updated_at: "a".into(),
            preview: None,
            usage: UsageTotals::default(),
        };
        store
            .create_agent_session(
                &agent,
                &[Entry {
                    seq: 0,
                    at: "a".into(),
                    event: Event::ProviderModelChanged { provider_model: 1 },
                }],
            )
            .unwrap();
        let original = store.delivery_model(&agent.id).unwrap();
        store
            .append_entry(
                &agent.session_id,
                &Entry {
                    seq: 1,
                    at: "b".into(),
                    event: Event::ProviderModelChanged { provider_model: 2 },
                },
            )
            .unwrap();
        let delivery = StoredDelivery {
            id: "d1".into(),
            inject: Inject::Turn,
            content: vec![Content::text("question")],
            source: None,
            accepted_at: "c".into(),
        };
        assert_eq!(
            store
                .accept_delivery(&agent.id, &delivery, original)
                .unwrap(),
            None
        );
        assert!(store.pending(&agent.id, None).unwrap().is_empty());
        assert_eq!(
            store
                .accept_delivery(&agent.id, &delivery, Some(2))
                .unwrap(),
            Some((false, 1))
        );
        store
            .delete_agent_and_purge(&agent.id, &agent.session_id)
            .unwrap();
        assert!(matches!(
            store.accept_delivery(&agent.id, &delivery, Some(2)),
            Err(Error::NotFound)
        ));
        assert!(store.pending(&agent.id, None).unwrap().is_empty());
    }

    #[test]
    fn creating_the_same_agent_twice_fails_and_the_winner_remains() {
        let store = Store::in_memory().unwrap();
        let agent = AgentRow {
            id: "agent".into(),
            session_id: "session".into(),
            name: "test".into(),
            cwd: "/tmp".into(),
            env: Value::Null,
            status: "idle".into(),
            created_at: "a".into(),
            updated_at: "a".into(),
            preview: None,
            usage: UsageTotals::default(),
        };
        store.create_agent_session(&agent, &[]).unwrap();
        // The engine's idempotent-create branch relies on this: the loser gets an error,
        // then re-reads the winner by id instead of surfacing the primary-key failure.
        assert!(store.create_agent_session(&agent, &[]).is_err());
        let winner = store.get_agent(&agent.id).unwrap().unwrap();
        assert_eq!(winner.session_id, agent.session_id);
    }

    #[test]
    fn money_is_written_as_plain_decimal_text() {
        assert_eq!(decimal(0.0), "0");
        assert_eq!(decimal(1.6e-5), "0.000016");
        assert_eq!(decimal(0.000001), "0.000001");
        assert_eq!(decimal(12.5), "12.5");
        assert_eq!(decimal(-0.0), "0");
        assert_eq!(decimal(f64::NAN), "0");
    }
}
