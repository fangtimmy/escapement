//! HTTP + SSE face of the runtime.
//!
//! The contract is deliberately narrow: business layers send commands (create/deliver/
//! cancel) and read facts (journal entries, compiled messages, usage). Nothing here
//! knows what an agent is *for*, and nothing here pushes state to a business layer:
//! business pulls by `seq`, the stream only feeds a UI.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{DefaultBodyLimit, Path, Query, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::sse::{Event as Sse, KeepAlive, Sse as SseResponse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use escapement::Error;
use escapement::provider::ModelInfo;
use escapement::runtime::{
    CreateAgent, Delivery, Engine, HttpFactory, PatchAgent, now, resolve_provider_model,
};
use escapement::session::{CompiledRequest, Inject, compile};
use escapement::store::Cursor;
use futures_util::stream::{self, Stream};
use serde::Deserialize;
use serde_json::{Value, json};

pub const API_VERSION: u32 = 1;

/// Every request carries the bearer token; the token file is the only credential.
#[derive(Clone)]
pub struct Ctx {
    pub engine: Arc<Engine<HttpFactory>>,
    pub token: Arc<String>,
}

pub fn router(ctx: Ctx) -> Router {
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
        .route("/agents/{id}/cancel", post(cancel))
        .route("/agents/{id}/start", post(start))
        .route("/sessions/{id}", get(get_session))
        .route("/sessions/{id}/events", get(list_events))
        .route("/sessions/{id}/messages", get(list_messages))
        .route("/sessions/{id}/checkpoints", get(list_checkpoints))
        .route("/sessions/{id}/rewind", post(rewind_session))
        .route("/sessions/{id}/usage", get(get_usage))
        .route("/sessions/{id}/stream", get(stream))
        .route_layer(middleware::from_fn_with_state(ctx.clone(), auth))
        // axum's default body limit is 2 MB, which would reject the images the spec allows
        // (4 MiB each) before the core ever sees them. The core still enforces its own
        // limits; this one only has to be at least as large as `Limits::max_request_bytes`.
        .layer(DefaultBodyLimit::max(32 * 1024 * 1024));

    Router::new()
        .route("/health", get(health))
        .merge(api)
        .with_state(ctx)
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

async fn auth(State(ctx): State<Ctx>, request: Request, next: Next) -> Response {
    let presented = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .unwrap_or("");
    if !constant_time_eq(presented, &ctx.token) {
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
        "format_version": escapement::session::FORMAT_VERSION,
        "compile_version": escapement::session::COMPILE_VERSION,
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
    let id = resolve_provider_model(
        ctx.engine.store(),
        &body.base_url,
        &body.api_key,
        &body.model,
    )
    .await?;
    let row = ctx
        .engine
        .store()
        .get_provider_model(id)?
        .ok_or(Error::NotFound)?;
    Ok((StatusCode::CREATED, Json(provider_json(&row))))
}

fn provider_json(row: &escapement::store::ProviderModelRow) -> Value {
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
        .engine
        .store()
        .list_provider_models(query.after, query.limit.unwrap_or(50))?;
    let next = rows.last().map(|row| row.id);
    Ok(Json(json!({
        "items": rows.iter().map(provider_json).collect::<Vec<_>>(),
        "next_cursor": next.map(|id| id.to_string()),
    })))
}

async fn get_provider_model(State(ctx): State<Ctx>, Path(id): Path<i64>) -> ApiResult<Json<Value>> {
    let row = ctx
        .engine
        .store()
        .get_provider_model(id)?
        .ok_or(Error::NotFound)?;
    Ok(Json(provider_json(&row)))
}

// ------------------------------------------------------------------- agents

async fn create_agent(
    State(ctx): State<Ctx>,
    Json(body): Json<CreateAgent>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    let agent = ctx.engine.create_agent(body)?;
    let view = agent_json(&ctx, &agent, true)?;
    Ok((StatusCode::CREATED, Json(view)))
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
    let (agents, next) =
        ctx.engine
            .agents(cursor.as_ref(), page.limit(), query.status.as_deref())?;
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
    let agent = ctx.engine.agent(&id)?;
    Ok(Json(agent_json(&ctx, &agent, true)?))
}

fn agent_json(ctx: &Ctx, agent: &escapement::store::AgentRow, preview: bool) -> ApiResult<Value> {
    let last_seq = ctx.engine.store().last_seq(&agent.session_id)?;
    let mut value = json!({
        "id": agent.id,
        "name": agent.name,
        "status": agent.status,
        "cwd": agent.cwd,
        "created_at": agent.created_at,
        "updated_at": agent.updated_at,
        "session": { "id": agent.session_id, "last_seq": last_seq },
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
    let agent = ctx.engine.patch_agent(&id, body)?;
    Ok(Json(agent_json(&ctx, &agent, true)?))
}

async fn delete_agent(
    State(ctx): State<Ctx>,
    Path(id): Path<String>,
    Query(query): Query<PurgeQuery>,
) -> ApiResult<StatusCode> {
    let agent = ctx.engine.store().get_agent(&id)?;
    // Stop it first: a run that keeps appending after the row is gone leaves entries nothing
    // can reach, and a purge would make its next append fail with a gap.
    if ctx.engine.is_running(&id) {
        ctx.engine.cancel(&id);
        let mut waited = 0;
        while ctx.engine.is_running(&id) && waited < 50 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            waited += 1;
        }
        if ctx.engine.is_running(&id) {
            return Err(Api(Error::Conflict(
                "agent is still running; cancel and retry".into(),
            )));
        }
    }
    let agent = agent.ok_or(Error::NotFound)?;
    // Purge before the agent row goes away: the queue is keyed by agent id.
    if query.purge_session {
        escapement::retention::purge_session(ctx.engine.store(), &id, &agent.session_id)?;
    }
    ctx.engine.delete_agent(&id)?;
    // Best effort: a container that cannot be removed must not resurrect a deleted agent.
    if let Err(error) = ctx.engine.settle(&agent).await {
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
    let inject = body.inject;
    let ack = ctx.engine.deliver(&id, body)?;
    // A compaction opens no run of its own, but it is queue work: something has to pick it up.
    if (inject == Inject::Turn || inject == Inject::Compact) && !ack.duplicate {
        spawn_run(ctx.engine.clone(), id);
    }
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({
            "delivery_id": ack.delivery_id,
            "duplicate": ack.duplicate,
            "position": ack.position,
        })),
    ))
}

async fn start(State(ctx): State<Ctx>, Path(id): Path<String>) -> ApiResult<StatusCode> {
    ctx.engine.agent(&id)?;
    spawn_run(ctx.engine.clone(), id);
    Ok(StatusCode::ACCEPTED)
}

async fn cancel(State(ctx): State<Ctx>, Path(id): Path<String>) -> ApiResult<StatusCode> {
    ctx.engine.agent(&id)?;
    ctx.engine.cancel(&id);
    Ok(StatusCode::ACCEPTED)
}

/// Drive an agent until its inbox has no unconsumed turns left.
///
/// `Engine::run` re-checks the queue before releasing the "one runner per agent" flag, so a
/// delivery that lands during the run is picked up by the run that owns the agent. A
/// `conflict` here therefore means someone else owns it and will do that work — retrying would
/// only burn a core fighting it for the store lock.
fn spawn_run(engine: Arc<Engine<HttpFactory>>, agent: String) {
    tokio::spawn(async move {
        if let Err(error) = engine.run(&agent).await
            && !matches!(error, Error::Conflict(_))
        {
            eprintln!("run {agent}: {error}");
        }
    });
}

// ------------------------------------------------------------------ sessions

async fn get_session(State(ctx): State<Ctx>, Path(id): Path<String>) -> ApiResult<Json<Value>> {
    // Deliberately not resolved through the agent: a deleted agent's journal stays readable
    // (spec §9), and the session row is the durable link.
    let agent_id = ctx.engine.session_of(&id)?.ok_or(Error::NotFound)?;
    let status = ctx
        .engine
        .store()
        .get_agent(&agent_id)?
        .map(|agent| agent.status)
        .unwrap_or_else(|| "deleted".into());
    let head = ctx.engine.store().last_seq(&id)?;
    Ok(Json(json!({
        "id": id,
        "agent_id": agent_id,
        "status": status,
        "first_seq": 0,
        "last_seq": head,
        "format_version": escapement::session::FORMAT_VERSION,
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
) -> ApiResult<Json<Value>> {
    ctx.engine.session_of(&id)?.ok_or(Error::NotFound)?;
    let entries = ctx.engine.entries(
        &id,
        query.from_seq,
        query.until_seq,
        query.limit.unwrap_or(200),
    )?;
    let items = entries
        .iter()
        .map(|entry| {
            json!({
                "seq": entry.seq,
                "at": entry.at,
                "kind": entry.event.kind(),
                "event": entry.event,
            })
        })
        .collect::<Vec<_>>();
    let next_seq = entries.last().map(|entry| entry.seq + 1);
    Ok(Json(json!({ "items": items, "next_seq": next_seq })))
}

async fn list_messages(State(ctx): State<Ctx>, Path(id): Path<String>) -> ApiResult<Json<Value>> {
    // Session-first: history stays readable after the agent is deleted, and the projection uses
    // the engine's limits rather than a second copy of the defaults.
    ctx.engine.session_of(&id)?.ok_or(Error::NotFound)?;
    let journal = ctx.engine.session(&id)?;
    let provider_model = journal.state().provider_model_id().ok_or(Error::NotFound)?;
    let row = ctx
        .engine
        .store()
        .get_provider_model(provider_model)?
        .ok_or(Error::NotFound)?;
    let info = ModelInfo::from_metadata(&row.metadata);
    let compiled = compile(
        journal.entries(),
        journal.state(),
        info.capabilities,
        info.max_output_tokens.min(32_768),
        ctx.engine.limits(),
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
    let points = ctx.engine.checkpoints(&id)?;
    Ok(Json(json!({ "items": points })))
}

/// Cut the journal back to `to_seq`, deleting everything after it.
///
async fn rewind_session(
    State(ctx): State<Ctx>,
    Path(id): Path<String>,
    Json(body): Json<RewindBody>,
) -> ApiResult<Json<Value>> {
    let ack = ctx.engine.rewind(&id, body.to_seq)?;
    Ok(Json(serde_json::to_value(ack)?))
}

async fn get_usage(State(ctx): State<Ctx>, Path(id): Path<String>) -> ApiResult<Json<Value>> {
    let agent_id = ctx.engine.session_of(&id)?.ok_or(Error::NotFound)?;
    let agent = ctx.engine.agent(&agent_id)?;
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
    ctx.engine.session_of(&id)?.ok_or(Error::NotFound)?;
    let resume = headers
        .get("last-event-id")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    let cursor = resume.map_or(query.from_seq, |seq| seq + 1);

    struct Tail {
        engine: Arc<Engine<HttpFactory>>,
        session: String,
        cursor: u64,
        buffer: std::collections::VecDeque<escapement::session::Entry>,
    }

    let tail = Tail {
        engine: ctx.engine.clone(),
        session: id,
        cursor,
        buffer: Default::default(),
    };
    let frames = stream::unfold(tail, |mut tail| async move {
        loop {
            if let Some(entry) = tail.buffer.pop_front() {
                let frame = Sse::default()
                    .id(entry.seq.to_string())
                    .event(entry.event.kind())
                    .json_data(entry_json(&entry))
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

fn entry_json(entry: &escapement::session::Entry) -> Value {
    json!({
        "seq": entry.seq,
        "at": entry.at,
        "kind": entry.event.kind(),
        "event": entry.event,
    })
}
