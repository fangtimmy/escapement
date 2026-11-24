//! HTTP + SSE face of the runtime.
//!
//! The contract is deliberately narrow: business layers send commands (create/deliver/
//! cancel) and read facts (journal entries, compiled messages, usage). Nothing here
//! knows what an agent is *for*, and nothing here pushes state to a business layer:
//! business pulls by `seq`, the stream only feeds a UI.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use crate::Error;
use crate::provider::ModelInfo;
use crate::runtime::{
    CreateAgent, Delivery, Engine, HttpFactory, PatchAgent, now, resolve_provider_model,
};
use crate::session::{CompiledRequest, Entry, Event, Seq, compile};
use crate::store::Cursor;
use axum::extract::{DefaultBodyLimit, Path, Query, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::sse::{Event as Sse, KeepAlive, Sse as SseResponse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::stream::{self, Stream};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

pub const API_VERSION: u32 = 1;

type Ctx = Arc<Engine<HttpFactory>>;

/// Authentication for the mounted API. The health route is always public within the mount.
pub enum Auth {
    /// Require the given Bearer token, as in the standalone daemon.
    Bearer(String),
    /// No internal auth. The host must protect the mounted routes before exposing them.
    HostManaged,
}

/// Build a fully initialized router; nest it anywhere in an Axum 0.8 application.
/// The caller owns the engine and data directory, listener, and shutdown.
pub fn router<S>(engine: Arc<Engine<HttpFactory>>, auth_mode: Auth) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    let api = Router::new()
        .route(
            "/provider-models",
            get(list_provider_models).post(create_provider_model),
        )
        .route("/provider-models/{id}", get(get_provider_model))
        .route("/agents", get(list_agents).post(create_agent))
        .route(
            "/agents/{id}",
            get(get_agent).patch(patch_agent).delete(delete_agent),
        )
        .route("/agents/{id}/deliver", post(deliver))
        .route("/agents/{id}/steer", post(steer))
        .route("/agents/{id}/cancel", post(cancel))
        .route("/agents/{id}/start", post(start))
        .route("/sessions/{id}", get(get_session))
        .route("/sessions/{id}/events", get(list_events))
        .route("/sessions/{id}/messages", get(list_messages))
        .route("/sessions/{id}/checkpoints", get(list_checkpoints))
        .route("/sessions/{id}/rewind", post(rewind_session))
        .route("/sessions/{id}/usage", get(get_usage))
        .route("/sessions/{id}/stream", get(stream))
        .route("/sessions/{id}/live", get(live_stream))
        // axum's default body limit is 2 MB, which would reject the images the spec allows
        // (4 MiB each) before the core ever sees them. The core still enforces its own
        // limits; this one only has to be at least as large as `Limits::max_request_bytes`.
        .layer(DefaultBodyLimit::max(32 * 1024 * 1024));

    let api = match auth_mode {
        Auth::Bearer(token) => api.route_layer(middleware::from_fn_with_state(
            Arc::<str>::from(token),
            auth,
        )),
        Auth::HostManaged => api,
    };
    Router::new()
        .route("/health", get(health))
        .merge(api)
        .with_state(engine)
}

// ------------------------------------------------------------------ plumbing

/// A thin wrapper so `?` works in handlers and every failure keeps its taxonomy.
struct Api(Error);

impl From<serde_json::Error> for Api {
    fn from(value: serde_json::Error) -> Self {
        Api(Error::Json(value))
    }
}

impl From<Error> for Api {
    fn from(value: Error) -> Self {
        Api(value)
    }
}

impl IntoResponse for Api {
    fn into_response(self) -> Response {
        let status = match self.0.code() {
            "invalid_argument" | "limit_exceeded" => StatusCode::BAD_REQUEST,
            "not_found" => StatusCode::NOT_FOUND,
            "conflict" => StatusCode::CONFLICT,
            "upstream_error" => StatusCode::BAD_GATEWAY,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        let body = json!({
            "error": { "code": self.0.code(), "message": self.0.to_string() }
        });
        (status, Json(body)).into_response()
    }
}

type ApiResult<T> = std::result::Result<T, Api>;

async fn auth(State(token): State<Arc<str>>, request: Request, next: Next) -> Response {
    let presented = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    if !presented.is_some_and(|value| !value.is_empty() && constant_time_eq(value, &token)) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": { "code": "unauthorized", "message": "bad token" } })),
        )
            .into_response();
    }
    next.run(request).await
}

/// Compare without short-circuiting on the first differing byte.
fn constant_time_eq(left: &str, right: &str) -> bool {
    let (left, right) = (left.as_bytes(), right.as_bytes());
    if left.len() != right.len() {
        return false;
    }
    left.iter()
        .zip(right)
        .fold(0u8, |acc, (a, b)| acc | (a ^ b))
        == 0
}

#[derive(Debug, Default, Deserialize)]
struct Page {
    cursor: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
}

impl Page {
    fn limit(&self) -> usize {
        self.limit.unwrap_or(50).clamp(1, 200)
    }
    fn cursor(&self) -> ApiResult<Option<Cursor>> {
        match self.cursor.as_deref() {
            None | Some("") => Ok(None),
            Some(value) => Ok(Some(Cursor::decode(value).map_err(Api)?)),
        }
    }
}

// ------------------------------------------------------------------- health

async fn health() -> Json<Value> {
    Json(json!({
        "ok": true,
        "api_version": API_VERSION,
        "format_version": crate::session::FORMAT_VERSION,
        "compile_version": crate::session::COMPILE_VERSION,
        "supported_format_versions": [crate::session::FORMAT_VERSION],
        "time": now(),
    }))
}

// ----------------------------------------------------------- provider models

#[derive(Deserialize)]
struct NewProviderModel {
    base_url: String,
    api_key: String,
    model: String,
}

/// Creating a row is the only place metadata is fetched. The row is frozen after this
/// call: later gateway changes do not silently rewrite history.
async fn create_provider_model(
    State(ctx): State<Ctx>,
    Json(body): Json<NewProviderModel>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    let id =
        resolve_provider_model(ctx.store(), &body.base_url, &body.api_key, &body.model).await?;
    let row = ctx.store().get_provider_model(id)?.ok_or(Error::NotFound)?;
    Ok((StatusCode::CREATED, Json(provider_json(&row))))
}

fn provider_json(row: &crate::store::ProviderModelRow) -> Value {
    json!({
        "id": row.id,
        "base_url": row.base_url,
        "api_key": row.api_key,
        "model": row.model,
        "content_hash": row.content_hash,
        "created_at": row.created_at,
        "metadata": row.metadata,
    })
}

#[derive(Deserialize)]
struct AfterQuery {
    #[serde(default)]
    after: i64,
    #[serde(default)]
    limit: Option<usize>,
}

async fn list_provider_models(
    State(ctx): State<Ctx>,
    Query(query): Query<AfterQuery>,
) -> ApiResult<Json<Value>> {
    let rows = ctx
        .store()
        .list_provider_models(query.after, query.limit.unwrap_or(50))?;
    let next = rows.last().map(|row| row.id);
    Ok(Json(json!({
        "items": rows.iter().map(provider_json).collect::<Vec<_>>(),
        "next_cursor": next.map(|id| id.to_string()),
    })))
}

async fn get_provider_model(State(ctx): State<Ctx>, Path(id): Path<i64>) -> ApiResult<Json<Value>> {
    let row = ctx.store().get_provider_model(id)?.ok_or(Error::NotFound)?;
    Ok(Json(provider_json(&row)))
}

// ------------------------------------------------------------------- agents

#[derive(Deserialize)]
struct NewAgent {
    #[serde(flatten)]
    agent: CreateAgent,
}

async fn create_agent(
    State(ctx): State<Ctx>,
    Json(body): Json<NewAgent>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    let (agent, created) = ctx.create_agent_idempotent(body.agent).await?;
    let mut view = agent_json(&ctx, &agent, true)?;
    if let Some(object) = view.as_object_mut() {
        object.insert("created".into(), Value::Bool(created));
    }
    Ok((
        if created {
            StatusCode::CREATED
        } else {
            StatusCode::OK
        },
        Json(view),
    ))
}

#[derive(Debug, Default, Deserialize)]
struct AgentQuery {
    cursor: Option<String>,
    limit: Option<usize>,
    status: Option<String>,
    include: Option<String>,
}

async fn list_agents(
    State(ctx): State<Ctx>,
    Query(query): Query<AgentQuery>,
) -> ApiResult<Json<Value>> {
    let page = Page {
        cursor: query.cursor.clone(),
        limit: query.limit,
    };
    let cursor = page.cursor()?;
    let (agents, next) = ctx.agents(cursor.as_ref(), page.limit(), query.status.as_deref())?;
    let preview = query.include.as_deref() == Some("preview");
    let items = agents
        .iter()
        .map(|agent| agent_json(&ctx, agent, preview))
        .collect::<ApiResult<Vec<_>>>()?;
    Ok(Json(json!({
        "items": items,
        "next_cursor": next.as_ref().map(Cursor::encode),
    })))
}

/// The read view of an agent: `status` and `usage` are projections, `session.last_seq`
/// is the resume point a business layer polls from.
async fn get_agent(State(ctx): State<Ctx>, Path(id): Path<String>) -> ApiResult<Json<Value>> {
    let agent = ctx.agent(&id)?;
    Ok(Json(agent_json(&ctx, &agent, true)?))
}

fn agent_json(ctx: &Ctx, agent: &crate::store::AgentRow, preview: bool) -> ApiResult<Value> {
    let last_seq = ctx.store().last_seq(&agent.session_id)?;
    let provider_model = ctx.store().delivery_model(&agent.id)?;
    let provider_model_pending = ctx.store().pending_provider_model(&agent.id)?;
    let mut value = json!({
        "id": agent.id,
        "name": agent.name,
        "status": agent.status,
        "provider_model": provider_model,
        "provider_model_pending": provider_model_pending,
        "cwd": agent.cwd,
        "created_at": agent.created_at,
        "updated_at": agent.updated_at,
        "session": { "id": agent.session_id, "last_seq": last_seq, "format_version": ctx.store().session_format(&agent.session_id)? },
        "usage": {
            "input": agent.usage.input_tokens,
            "output": agent.usage.output_tokens,
            "cache_read": agent.usage.cache_read_tokens,
            "cache_write": agent.usage.cache_write_tokens,
            "cost": agent.usage.cost,
        },
    });
    if preview && let (Some(preview), Some(object)) = (&agent.preview, value.as_object_mut()) {
        object.insert("preview".into(), serde_json::to_value(preview)?);
    }
    Ok(value)
}

async fn patch_agent(
    State(ctx): State<Ctx>,
    Path(id): Path<String>,
    Json(body): Json<PatchAgent>,
) -> ApiResult<Json<Value>> {
    let agent = ctx.patch_agent(&id, body).await?;
    Ok(Json(agent_json(&ctx, &agent, true)?))
}

async fn delete_agent(
    State(ctx): State<Ctx>,
    Path(id): Path<String>,
    Query(query): Query<PurgeQuery>,
) -> ApiResult<StatusCode> {
    let agent = ctx.store().get_agent(&id)?;
    // Stop it first: a run that keeps appending after the row is gone leaves entries nothing
    // can reach, and a purge would make its next append fail with a gap.
    if ctx.is_running(&id) {
        ctx.cancel(&id);
        let mut waited = 0;
        while ctx.is_running(&id) && waited < 50 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            waited += 1;
        }
        if ctx.is_running(&id) {
            return Err(Api(Error::Conflict(
                "agent is still running; cancel and retry".into(),
            )));
        }
    }
    let agent = agent.ok_or(Error::NotFound)?;
    ctx.delete_agent_with_purge(&id, query.purge_session)?;
    // Best effort: a container that cannot be removed must not resurrect a deleted agent.
    if let Err(error) = ctx.settle(&agent).await {
        eprintln!("settle {id}: {error}");
    }
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Debug, Default, Deserialize)]
struct PurgeQuery {
    #[serde(default)]
    purge_session: bool,
}

// ----------------------------------------------------------------- delivery

async fn deliver(
    State(ctx): State<Ctx>,
    Path(id): Path<String>,
    Json(body): Json<Delivery>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    Ok((
        StatusCode::ACCEPTED,
        Json(serde_json::to_value(ctx.deliver(&id, body)?)?),
    ))
}

#[derive(Deserialize)]
struct Steering {
    run: Seq,
    id: Option<String>,
    content: Vec<crate::session::Content>,
    source: Option<String>,
}

async fn steer(
    State(ctx): State<Ctx>,
    Path(id): Path<String>,
    Json(body): Json<Steering>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    let ack = ctx.steer(
        &id,
        body.run,
        Delivery {
            id: body.id,
            inject: crate::session::Inject::Step,
            content: body.content,
            source: body.source,
        },
    )?;
    Ok((StatusCode::ACCEPTED, Json(serde_json::to_value(ack)?)))
}

async fn start(State(ctx): State<Ctx>, Path(id): Path<String>) -> ApiResult<StatusCode> {
    ctx.start(&id)?;
    Ok(StatusCode::ACCEPTED)
}

async fn cancel(State(ctx): State<Ctx>, Path(id): Path<String>) -> ApiResult<StatusCode> {
    ctx.agent(&id)?;
    ctx.cancel(&id);
    Ok(StatusCode::ACCEPTED)
}

// ------------------------------------------------------------------ sessions

async fn get_session(State(ctx): State<Ctx>, Path(id): Path<String>) -> ApiResult<Json<Value>> {
    // Deliberately not resolved through the agent: a deleted agent's journal stays readable
    // (spec §9), and the session row is the durable link.
    let agent_id = ctx.session_of(&id)?.ok_or(Error::NotFound)?;
    let status = ctx
        .store()
        .get_agent(&agent_id)?
        .map(|agent| agent.status)
        .unwrap_or_else(|| "deleted".into());
    let head = ctx.store().last_seq(&id)?;
    Ok(Json(json!({
        "id": id,
        "agent_id": agent_id,
        "status": status,
        "first_seq": 0,
        "last_seq": head,
        "format_version": ctx.store().session_format(&id)?,
    })))
}

#[derive(Debug, Default, Deserialize)]
struct EventQuery {
    #[serde(default)]
    from_seq: u64,
    until_seq: Option<u64>,
    limit: Option<usize>,
}

async fn list_events(
    State(ctx): State<Ctx>,
    Path(id): Path<String>,
    Query(query): Query<EventQuery>,
) -> ApiResult<Json<EventPage>> {
    ctx.session_of(&id)?.ok_or(Error::NotFound)?;
    let entries = ctx.entries(
        &id,
        query.from_seq,
        query.until_seq,
        query.limit.unwrap_or(200),
    )?;
    let next_seq = entries.last().map(|entry| entry.seq + 1);
    Ok(Json(EventPage {
        items: entries.into_iter().map(EventEntry::from).collect(),
        next_seq,
    }))
}

async fn list_messages(State(ctx): State<Ctx>, Path(id): Path<String>) -> ApiResult<Json<Value>> {
    // Session-first: history stays readable after the agent is deleted, and the projection uses
    // the engine's limits rather than a second copy of the defaults.
    ctx.session_of(&id)?.ok_or(Error::NotFound)?;
    let journal = ctx.session(&id)?;
    let provider_model = journal
        .request_config()
        .provider_model
        .ok_or(Error::NotFound)?;
    let row = ctx
        .store()
        .get_provider_model(provider_model)?
        .ok_or(Error::NotFound)?;
    let info = ModelInfo::from_metadata(&row.metadata);
    let compiled = compile(
        &journal,
        info.capabilities,
        info.max_output_tokens.min(32_768),
    )?;
    let CompiledRequest {
        messages,
        tools,
        max_output_tokens,
        ..
    } = compiled;
    Ok(Json(json!({
        "messages": messages,
        "tools": tools,
        "max_output_tokens": max_output_tokens,
    })))
}

#[derive(Debug, Default, Deserialize)]
struct RewindBody {
    to_seq: u64,
}

/// Every position this session can be rewound to: the start, and the end of each run.
///
/// Derived from the journal on demand — a checkpoint list is a view, not a record, so it can
/// never be stale.
async fn list_checkpoints(
    State(ctx): State<Ctx>,
    Path(id): Path<String>,
) -> ApiResult<Json<Value>> {
    let points = ctx.checkpoints(&id)?;
    Ok(Json(json!({ "items": points })))
}

/// Cut the journal back to `to_seq`, deleting everything after it.
///
async fn rewind_session(
    State(ctx): State<Ctx>,
    Path(id): Path<String>,
    Json(body): Json<RewindBody>,
) -> ApiResult<Json<Value>> {
    let ack = ctx.rewind(&id, body.to_seq)?;
    Ok(Json(serde_json::to_value(ack)?))
}

async fn get_usage(State(ctx): State<Ctx>, Path(id): Path<String>) -> ApiResult<Json<Value>> {
    let agent_id = ctx.session_of(&id)?.ok_or(Error::NotFound)?;
    let agent = ctx.agent(&agent_id)?;
    Ok(Json(serde_json::to_value(agent.usage)?))
}

/// Journal tail as SSE: `id` is the seq, so a reconnect resumes with `Last-Event-ID`.
///
/// Polling the journal (rather than subscribing to an in-process bus) means the stream
/// can never disagree with what a replay would show, and it survives a restart.
async fn stream(
    State(ctx): State<Ctx>,
    Path(id): Path<String>,
    Query(query): Query<EventQuery>,
    headers: HeaderMap,
) -> ApiResult<SseResponse<impl Stream<Item = std::result::Result<Sse, Infallible>>>> {
    ctx.session_of(&id)?.ok_or(Error::NotFound)?;
    let resume = headers
        .get("last-event-id")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    let cursor = resume.map_or(query.from_seq, |seq| seq + 1);

    struct Tail {
        engine: Arc<Engine<HttpFactory>>,
        session: String,
        cursor: u64,
        buffer: std::collections::VecDeque<Entry>,
    }

    let tail = Tail {
        engine: ctx.clone(),
        session: id,
        cursor,
        buffer: Default::default(),
    };
    let frames = stream::unfold(tail, |mut tail| async move {
        loop {
            if let Some(entry) = tail.buffer.pop_front() {
                let entry = EventEntry::from(entry);
                let frame = Sse::default()
                    .id(entry.seq.to_string())
                    .event(entry.kind)
                    .json_data(entry)
                    .ok()?;
                return Some((Ok(frame), tail));
            }
            match tail.engine.entries(&tail.session, tail.cursor, None, 64) {
                Ok(entries) if !entries.is_empty() => {
                    tail.cursor = entries
                        .last()
                        .map(|entry| entry.seq + 1)
                        .unwrap_or(tail.cursor);
                    tail.buffer = entries.into();
                }
                Ok(_) => tokio::time::sleep(Duration::from_millis(300)).await,
                Err(_) => return None,
            }
        }
    });

    Ok(SseResponse::new(frames).keep_alive(KeepAlive::default()))
}

/// Live frames are lossy and carry no persistent cursor. Durable reads stay on /stream.
async fn live_stream(
    State(ctx): State<Ctx>,
    Path(id): Path<String>,
) -> ApiResult<SseResponse<impl Stream<Item = std::result::Result<Sse, Infallible>>>> {
    let subscription = ctx.subscribe_live(&id)?;
    let frames = stream::unfold(subscription, |mut subscription| async move {
        let frame = subscription.recv().await?;
        let event = Sse::default().event("live").json_data(frame).ok()?;
        Some((Ok(event), subscription))
    });
    Ok(SseResponse::new(frames).keep_alive(KeepAlive::default()))
}

/// The journal entry as sent on both the range-read API and the SSE stream.
#[derive(Debug, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct EventEntry {
    pub seq: Seq,
    pub at: String,
    /// Stable dotted label for filtering and SSE event names. Use event.type for narrowing.
    pub kind: &'static str,
    pub event: Event,
}

impl From<Entry> for EventEntry {
    fn from(entry: Entry) -> Self {
        Self {
            seq: entry.seq,
            at: entry.at,
            kind: entry.event.kind(),
            event: entry.event,
        }
    }
}

#[derive(Serialize)]
struct EventPage {
    items: Vec<EventEntry>,
    next_seq: Option<Seq>,
}
