//! The `codemode` tool: one JavaScript script instead of one call per tool.
//!
//! The model writes a program; the program calls the session's other tools through
//! `await tools.<name>({...})`, filters and combines their results, and only the script's
//! output reaches the model. The script runs in a QuickJS sandbox with no timers, no
//! filesystem and no network: the only way out is a nested tool call.
//!
//! Three properties are deliberate:
//!
//! * A script is one journal tool call. Nested calls are implementation detail and are
//!   traced as `toolcall.output` lines on that call; the journal's one-open-tool
//!   invariant does not need to change, and there is no recursive tool-call tree to
//!   replay.
//! * Nested calls run in parallel. `tools.read()` returns a real Promise; the QuickJS
//!   thread drives the microtask queue while the host dispatches every started call at
//!   once. `Promise.allSettled()` therefore overlaps calls instead of serializing them.
//! * The sandbox runs on its own thread and talks to the async runtime over channels.
//!   The thread never blocks on a tool, so cancellation is a flag plus an interrupt
//!   handler rather than a task abort.

use std::cell::Cell;
use std::path::PathBuf;
use std::rc::Rc;
use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use rquickjs::promise::PromiseState;
use rquickjs::{Context, Ctx, Function, Promise, Runtime, Value};
use serde::Deserialize;
use serde_json::{Value as Json, json};
use tokio::sync::{mpsc, oneshot};

use crate::Limits;
use crate::provider::Cancel;
use crate::session::{Content, ToolDecl, ToolOutcome};
use crate::tools::ToolResult;

/// The model-facing tool name. Reserved: a caller cannot put it in `tools`.
pub const TOOL_NAME: &str = "codemode";

const MEMORY_LIMIT: usize = 256 * 1024 * 1024;
/// A script that writes more than this is refused as a runaway, not silently truncated.
const HARD_TEXT_LIMIT: usize = 16 * 1024 * 1024;
const MAX_IMAGES: usize = 8;
const MAX_OUTPUT_CALLS: usize = 100_000;
const DEFAULT_MAX_OUTPUT_TOKENS: u64 = 10_000;
const DEFAULT_TIMEOUT_MS: u64 = 300_000;
/// Description budget, in characters (~4 per token). The rest of the catalog is named
/// only, so a large MCP surface does not make every request huge.
const DESCRIPTION_BUDGET: usize = 12_000;

/// A callable tool as the model sees it in the `codemode` description.
pub fn declaration(tools: &[ToolDecl], _limits: &Limits) -> ToolDecl {
    let callable: Vec<&ToolDecl> = tools.iter().filter(|tool| tool.name != TOOL_NAME).collect();
    let identifiers = identifiers(callable.iter().copied());
    ToolDecl {
        mcp: None,
        name: TOOL_NAME.to_string(),
        description: description(&callable, &identifiers),
        parameters: json!({
            "type": "object",
            "properties": {
                "code": {
                    "type": "string",
                    "description": "Raw JavaScript source."
                }
            },
            "required": ["code"],
            "additionalProperties": false
        }),
    }
}

pub fn is_enabled(tools: &[ToolDecl]) -> bool {
    tools.iter().any(|tool| tool.name == TOOL_NAME)
}

/// A JavaScript-identifier-safe call name. `mcp__tickets__search` stays as it is; an
/// exotic explicit tool name gets one underscore per invalid byte.
pub fn identifier(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for (index, byte) in name.bytes().enumerate() {
        let valid = byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'$';
        if valid && !(index == 0 && byte.is_ascii_digit()) {
            out.push(byte as char);
        } else {
            out.push('_');
        }
    }
    if out.is_empty() {
        out.push('_');
    }
    out
}

/// One JavaScript identifier per callable tool, with deterministic suffixes so two
/// exotic names that sanitize to the same identifier stay distinct.
fn identifiers<'a>(
    tools: impl IntoIterator<Item = &'a ToolDecl>,
) -> std::collections::HashMap<String, String> {
    let mut identifiers = std::collections::HashMap::new();
    let mut used = std::collections::HashSet::new();
    for tool in tools {
        if tool.name == TOOL_NAME {
            continue;
        }
        let base = identifier(&tool.name);
        let mut id = base.clone();
        let mut suffix = 2;
        while !used.insert(id.clone()) {
            id = format!("{base}_{suffix}");
            suffix += 1;
        }
        identifiers.insert(tool.name.clone(), id);
    }
    identifiers
}

fn description(
    tools: &[&ToolDecl],
    identifiers: &std::collections::HashMap<String, String>,
) -> String {
    let mut text = String::from(
        "Run JavaScript that calls the session's other tools. Pass the program as `code`; \
         it runs as an async function body in a QuickJS sandbox, so top-level `await` and \
         `return` work. There is no Node, filesystem, network or timers: the only way out \
         is a tool call.\n\n\
         Call a tool with `await tools.<name>({ ...args })`. It resolves to a string, or to \
         an image block `{type: \"image\", data, mimeType, note}` for an image file. A \
         failed call rejects with an Error; use `Promise.allSettled()` to keep the calls \
         that succeeded. Nested calls run in parallel; calls still running when the script \
         ends are cancelled.\n\n\
         Globals: `text(value)` adds output (strings as is, other values as JSON); \
         `image(blockOrDataUrl)` adds an image; `console.log(...)` collects lines; \
         `return value` adds output; `exit()` ends the script. \
         `ALL_TOOLS`, `await searchTools(query, {limit?, namespace?})`, \
         `await describeTool(name)` and `await describeNamespace(name)` find tools that \
         are not listed below; each carries the JavaScript-safe `identifier` to call.\n\n\
         Optional first line: `// @options: {\"max_output_tokens\": 10000, \"timeout_ms\": 60000}`. \
         `timeout_ms` defaults to 300000 ms and can only be shortened.",
    );
    if tools.is_empty() {
        return text;
    }
    text.push_str("\n\nNested tools:");
    let mut omitted = Vec::new();
    for tool in tools {
        let id = &identifiers[&tool.name];
        let signature = signature(&tool.parameters);
        let section = format!(
            "\n\n### `{}`{}\n{}\n`await tools.{}` -> {}",
            id,
            if id == &tool.name {
                String::new()
            } else {
                format!(" (`{}`)", tool.name)
            },
            one_line(&tool.description, 400),
            id,
            signature,
        );
        if text.len() + section.len() <= DESCRIPTION_BUDGET {
            text.push_str(&section);
        } else {
            omitted.push(tool.name.clone());
        }
    }
    if omitted.is_empty() {
        return text;
    }
    text.push_str(&format!(
        "\n\n{} more tool(s): {}. Use `searchTools` or `describeTool` for arguments.",
        omitted.len(),
        omitted.join(", ")
    ));
    text
}

fn one_line(text: &str, max: usize) -> String {
    let joined = text.split_whitespace().collect::<Vec<_>>().join(" ");
    truncate_chars(&joined, max)
}

fn truncate_chars(text: &str, max: usize) -> String {
    if text.chars().count() <= max {
        return text.to_string();
    }
    let mut out: String = text.chars().take(max.saturating_sub(3)).collect();
    out.push_str("...");
    out
}

/// A compact `{ path: string, offset?: number }` sketch of a tool's parameters.
fn signature(schema: &Json) -> String {
    fn inner(schema: &Json, depth: usize) -> String {
        if depth > 2 {
            return "...".into();
        }
        if let Some(types) = schema.get("anyOf").or_else(|| schema.get("oneOf"))
            && let Some(types) = types.as_array()
        {
            return types
                .iter()
                .map(|schema| inner(schema, depth + 1))
                .collect::<Vec<_>>()
                .join(" | ");
        }
        match schema.get("type").and_then(Json::as_str) {
            Some("string") => "string".into(),
            Some("number" | "integer") => "number".into(),
            Some("boolean") => "boolean".into(),
            Some("array") => format!("{}[]", inner(&schema["items"], depth + 1)),
            Some("object") | None => {
                let Some(properties) = schema.get("properties").and_then(Json::as_object) else {
                    return "object".into();
                };
                let required: Vec<&str> = schema
                    .get("required")
                    .and_then(Json::as_array)
                    .map(|list| list.iter().filter_map(Json::as_str).collect())
                    .unwrap_or_default();
                let fields: Vec<String> = properties
                    .iter()
                    .map(|(name, property)| {
                        let optional = if required.contains(&name.as_str()) {
                            ""
                        } else {
                            "?"
                        };
                        format!("{name}{optional}: {}", inner(property, depth + 1))
                    })
                    .collect();
                format!("{{ {} }}", fields.join(", "))
            }
            Some(other) => other.into(),
        }
    }
    truncate_chars(&inner(schema, 0), 300)
}

#[derive(Debug, Default, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Options {
    #[serde(default)]
    max_output_tokens: Option<u64>,
    #[serde(default)]
    timeout_ms: Option<u64>,
}

fn parse_options(code: &str) -> std::result::Result<Options, String> {
    let mut lines = code.lines();
    let first = lines.next().unwrap_or_default();
    let options = if let Some(raw) = first.trim_start().strip_prefix("// @options:") {
        serde_json::from_str::<Options>(raw.trim())
            .map_err(|error| format!("invalid @options line: {error}"))?
    } else {
        Options::default()
    };
    if lines.any(|line| line.contains("@options:")) {
        return Err("the @options line must be the first line".into());
    }
    let mut options = options;
    // A script may shorten its deadline, but cannot opt out of one: the bound is a
    // safety property of the host, not a hint from the model.
    options.timeout_ms = Some(
        options
            .timeout_ms
            .unwrap_or(DEFAULT_TIMEOUT_MS)
            .clamp(1, DEFAULT_TIMEOUT_MS),
    );
    Ok(options)
}

/// One nested call, already serialized by the script.
#[derive(Debug, Clone)]
pub(crate) struct NestedCall {
    pub id: u64,
    pub name: String,
    pub arguments: String,
}

/// What the host turns one nested `ToolResult` into for the script. The script receives
/// the JSON string and parses it; failures resolve as `{ok:false,error}` so
/// `Promise.allSettled()` sees a rejection rather than losing the call.
fn nested_json(name: &str, result: &ToolResult) -> String {
    let text = result
        .content
        .iter()
        .filter_map(Content::as_text)
        .collect::<Vec<_>>()
        .join("\n");
    if result.status != ToolOutcome::Completed {
        let message = if text.trim().is_empty() {
            match result.status {
                ToolOutcome::Rejected => "tool call rejected".to_string(),
                ToolOutcome::Interrupted => "tool call interrupted".to_string(),
                _ => "tool call failed".to_string(),
            }
        } else {
            text
        };
        return json!({ "ok": false, "error": message }).to_string();
    }
    let images: Vec<&Content> = result
        .content
        .iter()
        .filter(|part| part.is_image())
        .collect();
    let value = match images.as_slice() {
        [] => json!(text),
        [image] if name == "read" => image_block(image, &text),
        _ => {
            let images = images
                .iter()
                .map(|image| image_block(image, ""))
                .collect::<Vec<_>>();
            json!({ "text": text, "images": images })
        }
    };
    json!({ "ok": true, "value": value }).to_string()
}

fn image_block(image: &Content, note: &str) -> Json {
    let Content::Image {
        mime_type, data, ..
    } = image
    else {
        unreachable!("filtered above")
    };
    json!({
        "type": "image",
        "data": data,
        "mimeType": mime_type,
        "note": note,
    })
}

/// A handle for delivering a nested result to a waiting script. Cloned so the host can
/// answer a completion without borrowing the sandbox that `step()` is awaiting.
#[derive(Clone)]
pub(crate) struct Responder(std::sync::mpsc::Sender<Response>);

impl Responder {
    pub fn send(&self, call: &NestedCall, result: &ToolResult) {
        let _ = self.0.send(Response {
            id: call.id,
            envelope: nested_json(&call.name, result),
        });
    }
}

pub(crate) enum Step {
    Call(NestedCall),
    Done(ScriptResult),
}

pub(crate) struct ScriptResult {
    pub status: ToolOutcome,
    pub content: Vec<Content>,
    /// `store()` writes from a successful script. Empty on failure, cancellation and
    /// timeout: a half-run script must not leave values behind.
    pub store: std::collections::BTreeMap<String, Option<Json>>,
}

impl ScriptResult {
    fn failed(message: impl Into<String>) -> Self {
        ScriptResult {
            status: ToolOutcome::Failed,
            content: vec![Content::text(message.into())],
            store: std::collections::BTreeMap::new(),
        }
    }
}

pub(crate) struct Sandbox {
    requests: mpsc::UnboundedReceiver<Request>,
    done: oneshot::Receiver<ScriptResult>,
    responses: std::sync::mpsc::Sender<Response>,
    cancel: Cancel,
    deadline: Option<Instant>,
    timeout_ms: Option<u64>,
}

struct Request {
    id: u64,
    name: String,
    arguments: String,
}

struct Response {
    id: u64,
    envelope: String,
}

impl Sandbox {
    /// Start one script. Configuration errors are returned before any JS runs, so they
    /// never look like a script failure.
    pub fn spawn(
        code: &str,
        tools: &[ToolDecl],
        limits: &Limits,
        cancel: Cancel,
        output_dir: PathBuf,
        label: String,
        store: String,
    ) -> std::result::Result<Sandbox, String> {
        let options = parse_options(code)?;
        let (request_tx, requests) = mpsc::unbounded_channel();
        let (response_tx, response_rx) = std::sync::mpsc::channel();
        let (done_tx, done) = oneshot::channel();
        let deadline = options
            .timeout_ms
            .and_then(|ms| Instant::now().checked_add(Duration::from_millis(ms)));
        // The sandbox has its own cancellation token: when the script ends, calls it
        // started but did not await must stop, without cancelling the whole run.
        let script_cancel = cancel.clone();

        let thread_cancel = script_cancel.clone();
        let thread_deadline = deadline;
        let source = code.to_string();
        let tools = tools.to_vec();
        let limits = limits.clone();
        let thread_options = options.clone();
        std::thread::Builder::new()
            .name("escapement-codemode".into())
            .spawn(move || {
                let result = run_vm(
                    &source,
                    &tools,
                    &limits,
                    request_tx,
                    response_rx,
                    thread_cancel,
                    thread_deadline,
                    &output_dir,
                    &label,
                    &thread_options,
                    &store,
                );
                let _ = done_tx.send(result);
            })
            .map_err(|error| format!("could not start the codemode sandbox: {error}"))?;
        Ok(Sandbox {
            requests,
            done,
            responses: response_tx,
            cancel: script_cancel,
            deadline,
            timeout_ms: options.timeout_ms,
        })
    }

    pub fn responder(&self) -> Responder {
        Responder(self.responses.clone())
    }

    /// After cancellation, give the VM a bounded chance to stop at the interrupt handler
    /// and return what it already rendered. `None` means it is wedged somewhere native.
    pub async fn finish(mut self) -> Option<ScriptResult> {
        match tokio::time::timeout(Duration::from_millis(250), &mut self.done).await {
            Ok(Ok(result)) => Some(result),
            _ => None,
        }
    }

    pub fn canceller(&self) -> Cancel {
        self.cancel.clone()
    }

    /// Wait for the next nested call or for the script to finish. Cancelling and timing
    /// out both end the script; the caller does not have to poll.
    pub async fn step(&mut self) -> Step {
        let timeout = async {
            match self.deadline {
                Some(deadline) => {
                    tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await
                }
                None => std::future::pending::<()>().await,
            }
        };
        tokio::select! {
            biased;
            _ = self.cancel.wait() => {
                self.cancel.cancel();
                Step::Done(ScriptResult {
                    status: ToolOutcome::Interrupted,
                    content: vec![Content::text(
                        "Script interrupted; nested tool calls may already have run.",
                    )],
                    store: Default::default(),
                })
            }
            _ = timeout => {
                self.cancel.cancel();
                // Give the VM a moment to stop at the interrupt handler and render what it
                // already produced. A script that is wedged in native code falls back to
                // the error-only result; either way the caller gets a `Done` promptly.
                let fallback = ScriptResult::failed(match self.timeout_ms {
                    Some(ms) => format!("Script timed out after {ms} ms."),
                    None => "Script timed out.".into(),
                });
                match tokio::time::timeout(Duration::from_millis(250), &mut self.done).await {
                    Ok(Ok(result)) => Step::Done(result),
                    _ => Step::Done(fallback),
                }
            }
            done = &mut self.done => match done {
                Ok(result) => Step::Done(result),
                Err(_) => Step::Done(ScriptResult::failed(
                    "codemode sandbox stopped unexpectedly.",
                )),
            },
            request = self.requests.recv() => match request {
                Some(request) => Step::Call(NestedCall {
                    id: request.id,
                    name: request.name,
                    arguments: request.arguments,
                }),
                // The VM drops its sender just before it sends the result. That is a
                // normal end, not a crash: wait for the result instead of inventing one.
                None => match (&mut self.done).await {
                    Ok(result) => Step::Done(result),
                    Err(_) => Step::Done(ScriptResult::failed(
                        "codemode sandbox stopped unexpectedly.",
                    )),
                },
            },
        }
    }
}

#[derive(Default)]
struct Output {
    items: Vec<Item>,
    console: Vec<String>,
    text_bytes: usize,
    calls: usize,
}

enum Item {
    Text(String),
    Image { path: String, block: Content },
}

#[allow(clippy::too_many_arguments)]
fn run_vm(
    code: &str,
    tools: &[ToolDecl],
    limits: &Limits,
    request_tx: mpsc::UnboundedSender<Request>,
    response_rx: std::sync::mpsc::Receiver<Response>,
    cancel: Cancel,
    deadline: Option<Instant>,
    output_dir: &PathBuf,
    label: &str,
    options: &Options,
    store: &str,
) -> ScriptResult {
    let started = Instant::now();
    let output = Rc::new(std::cell::RefCell::new(Output::default()));
    let runtime = match Runtime::new() {
        Ok(runtime) => runtime,
        Err(error) => return ScriptResult::failed(format!("could not create sandbox: {error}")),
    };
    runtime.set_memory_limit(MEMORY_LIMIT);
    {
        let cancel = cancel.clone();
        runtime.set_interrupt_handler(Some(Box::new(move || {
            cancel.is_cancelled() || deadline.is_some_and(|deadline| Instant::now() >= deadline)
        })));
    }
    let context = match Context::full(&runtime) {
        Ok(context) => context,
        Err(error) => return ScriptResult::failed(format!("could not create sandbox: {error}")),
    };

    let mut failure: Option<String> = None;
    let mut exited = false;
    context.with(|ctx| {
        let identifier_for = identifiers(tools.iter());
        let catalog: Vec<Json> = tools
            .iter()
            .filter(|tool| tool.name != TOOL_NAME)
            .map(|tool| {
                json!({
                    "name": tool.name,
                    "identifier": identifier_for[&tool.name],
                    "description": tool.description,
                    "parameters": tool.parameters,
                    "namespace": tool.mcp.as_ref().map(|binding| binding.server.clone()),
                })
            })
            .collect();
        let catalog_json = Json::Array(catalog).to_string();

        if let Err(error) = ctx
            .globals()
            .set("__CATALOG_DATA", catalog_json)
            .and_then(|_| ctx.globals().set("__STORE_DATA", store.to_string()))
        {
            failure = Some(format!("could not prepare sandbox: {error}"));
            return;
        }

        let in_flight = Rc::new(Cell::new(0usize));
        if let Err(error) = install_globals(
            &ctx,
            output.clone(),
            request_tx,
            output_dir.clone(),
            limits.clone(),
            label,
            in_flight.clone(),
        ) {
            failure = Some(format!("could not prepare sandbox: {error}"));
            return;
        }

        let source = format!("{PRELUDE}\n(async () => {{\n{code}\n}})()");
        let promise = match ctx.eval::<Promise, _>(source.as_bytes()) {
            Ok(promise) => promise,
            Err(_) => {
                failure = Some(error_text(&ctx, ctx.catch()));
                return;
            }
        };
        let driven = drive(&ctx, &promise, &response_rx, &in_flight, &cancel, deadline);
        if let Err(error) = driven {
            failure = Some(error);
            return;
        }
        if cancel.is_cancelled() || deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            return;
        }
        match promise.result::<Value>() {
            Some(Ok(value)) => {
                if let Err(error) = render_value(&ctx, value) {
                    failure = Some(format!("could not render script output: {error}"));
                }
            }
            Some(Err(rquickjs::Error::Exception)) => {
                let value = ctx.catch();
                if value.get::<String>().ok().as_deref() == Some(EXIT_SENTINEL) {
                    exited = true;
                } else {
                    failure = Some(error_text(&ctx, value));
                }
            }
            Some(Err(error)) => failure = Some(error.to_string()),
            None => failure = Some("script did not settle".into()),
        }
    });
    let store = if failure.is_none()
        && !cancel.is_cancelled()
        && !deadline.is_some_and(|d| Instant::now() >= d)
    {
        context.with(
            |ctx| match ctx.globals().get::<_, Function<'_>>("__storeDelta") {
                Ok(delta) => match delta.call::<_, String>(()) {
                    Ok(json) => {
                        serde_json::from_str::<std::collections::BTreeMap<String, Json>>(&json)
                            .map(|writes| {
                                writes
                                    .into_iter()
                                    .map(|(key, value)| {
                                        if value.get("delete").and_then(Json::as_bool) == Some(true)
                                        {
                                            (key, None)
                                        } else {
                                            (
                                                key,
                                                Some(
                                                    value.get("set").cloned().unwrap_or(Json::Null),
                                                ),
                                            )
                                        }
                                    })
                                    .collect()
                            })
                            .unwrap_or_default()
                    }
                    Err(_) => Default::default(),
                },
                Err(_) => Default::default(),
            },
        )
    } else {
        Default::default()
    };

    let elapsed = started.elapsed().as_millis() as u64;
    let cancelled_now = cancel.is_cancelled();
    let timed_out = deadline.is_some_and(|deadline| Instant::now() >= deadline);
    let status = if cancelled_now && !timed_out && !exited {
        ToolOutcome::Interrupted
    } else if failure.is_some() || timed_out {
        ToolOutcome::Failed
    } else {
        ToolOutcome::Completed
    };
    if timed_out {
        failure = Some(match options.timeout_ms {
            Some(ms) => format!("Script timed out after {ms} ms."),
            None => "Script timed out.".into(),
        });
    }
    let output = output.borrow();
    let content = render_output(
        &output,
        status,
        failure.as_deref(),
        elapsed,
        options,
        limits,
        (output_dir, label),
    );
    ScriptResult {
        status,
        content,
        store,
    }
}

/// Drive promises until the script settles: run QuickJS jobs, deliver host responses,
/// and wait for a response when the only pending work is an external tool call.
fn drive(
    ctx: &Ctx<'_>,
    promise: &Promise<'_>,
    response_rx: &std::sync::mpsc::Receiver<Response>,
    in_flight: &Rc<Cell<usize>>,
    cancel: &Cancel,
    deadline: Option<Instant>,
) -> std::result::Result<(), String> {
    let deliver: Function<'_> = ctx
        .globals()
        .get("__deliver")
        .map_err(|error| format!("sandbox has no delivery function: {error}"))?;
    loop {
        while let Ok(response) = response_rx.try_recv() {
            deliver
                .call::<_, ()>((response.id, response.envelope))
                .map_err(|error| format!("could not deliver a tool result: {error}"))?;
            in_flight.set(in_flight.get().saturating_sub(1));
        }
        if promise.state() != PromiseState::Pending {
            return Ok(());
        }
        if cancel.is_cancelled() || deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            return Ok(());
        }
        if ctx.execute_pending_job() {
            continue;
        }
        if in_flight.get() == 0 {
            return Err(
                "Script awaited a promise that can never settle (there are no timers).".into(),
            );
        }
        match response_rx.recv_timeout(Duration::from_millis(10)) {
            Ok(response) => {
                deliver
                    .call::<_, ()>((response.id, response.envelope))
                    .map_err(|error| format!("could not deliver a tool result: {error}"))?;
                in_flight.set(in_flight.get().saturating_sub(1));
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                return Err("the sandbox stopped before the script finished".into());
            }
        }
    }
}

fn install_globals(
    ctx: &Ctx<'_>,
    output: Rc<std::cell::RefCell<Output>>,
    request_tx: mpsc::UnboundedSender<Request>,
    output_dir: PathBuf,
    limits: Limits,
    label: &str,
    in_flight: Rc<Cell<usize>>,
) -> rquickjs::Result<()> {
    let globals = ctx.globals();

    let text_output = output.clone();
    globals.set(
        "__text",
        Function::new(ctx.clone(), move |text: String| -> String {
            push_text(&text_output, text)
        })?,
    )?;

    let console_output = output.clone();
    let console_limits = limits.clone();
    globals.set(
        "__console",
        Function::new(ctx.clone(), move |line: String| -> String {
            push_console(&console_output, line, &console_limits)
        })?,
    )?;

    let image_output = output.clone();
    let image_dir = output_dir.clone();
    let image_limits = limits.clone();
    let image_label = label.to_string();
    globals.set(
        "__image",
        Function::new(ctx.clone(), move |source: String| -> String {
            push_image(
                &image_output,
                &image_dir,
                &image_limits,
                &image_label,
                &source,
            )
        })?,
    )?;

    globals.set(
        "__send",
        Function::new(
            ctx.clone(),
            move |id: u64, name: String, arguments: String| -> () {
                in_flight.set(in_flight.get() + 1);
                let _ = request_tx.send(Request {
                    id,
                    name,
                    arguments,
                });
            },
        )?,
    )?;
    Ok(())
}

const EXIT_SENTINEL: &str = "__escapement_codemode_exit__";

/// The script-facing prelude. Kept as a constant so the tool surface is one text, not
/// a set of Rust closures with subtly different semantics.
const PRELUDE: &str = r#"
const __catalog = JSON.parse(__CATALOG_DATA);
const __pending = Object.create(null);
const __store = JSON.parse(__STORE_DATA);
const __storeWrites = Object.create(null);
let __nextCall = 0;

// Rust counts bytes; JavaScript string length counts UTF-16 units. Convert so the
// limits in both places mean the same thing.
const __utf8 = (text) => unescape(encodeURIComponent(text)).length;

function store(key, value) {
  if (typeof key !== "string" || key.length === 0) {
    throw new Error("store() needs a non-empty string key");
  }
  if (__utf8(key) > 256) throw new Error("store() key is longer than 256 bytes");
  if (value === undefined) {
    delete __store[key];
    __storeWrites[key] = { delete: true };
    return;
  }
  const json = JSON.stringify(value);
  if (json === undefined) throw new Error("store() value must be JSON-serializable");
  if (__utf8(json) > 262144) throw new Error("store() value is larger than 262144 bytes");
  __store[key] = JSON.parse(json);
  __storeWrites[key] = { set: JSON.parse(json) };
  if (__utf8(JSON.stringify(__store)) > 1048576) {
    throw new Error("the codemode store would exceed 1048576 bytes");
  }
}

function load(key) {
  const value = __store[key];
  return value === undefined ? undefined : JSON.parse(JSON.stringify(value));
}

function __call(name, args) {
  const id = __nextCall++;
  return new Promise((resolve) => {
    __pending[id] = { resolve };
    __send(id, name, args);
  });
}

function __deliver(id, envelope) {
  const entry = __pending[id];
  if (!entry) return;
  delete __pending[id];
  entry.resolve(envelope);
}

const tools = Object.create(null);
for (const tool of __catalog) {
  tools[tool.identifier] = async (args) => {
    let json;
    try {
      json = JSON.stringify(args === undefined ? {} : args);
    } catch (error) {
      throw new Error("tool arguments must be JSON: " + error);
    }
    const result = JSON.parse(await __call(tool.name, json));
    if (!result.ok) throw new Error(result.error);
    return result.value;
  };
}
Object.freeze(tools);

function __repr(value) {
  if (typeof value === "string") return value;
  if (value && typeof value === "object" && value.type === "image") {
    throw new Error("use image() to add an image");
  }
  const json = JSON.stringify(value);
  return json === undefined ? String(value) : json;
}

function __check(written) {
  if (written) throw new Error(written);
}

function text(value) {
  __check(__text(__repr(value)));
}

function image(value) {
  let block = value;
  if (typeof value === "string") {
    const match = /^data:([^;,]+);base64,(.*)$/s.exec(value);
    if (!match) throw new Error("image() needs a base64 data: URL");
    block = { type: "image", data: match[2], mimeType: match[1] };
  } else if (value && typeof value === "object" && typeof value.image_url === "string") {
    return image(value.image_url);
  }
  if (!block || block.type !== "image" || typeof block.data !== "string") {
    throw new Error("image() needs an image block or a base64 data: URL");
  }
  const mimeType = block.mimeType || block.mime_type;
  if (typeof mimeType !== "string") throw new Error("image() needs a mime type");
  __check(__image(JSON.stringify({ data: block.data, mimeType })));
}

const __consoleJoin = (args) => args.map((value) => typeof value === "string" ? value : __repr(value)).join(" ");
globalThis.console = {
  log: (...args) => __check(__console(__consoleJoin(args))),
  info: (...args) => __check(__console(__consoleJoin(args))),
  warn: (...args) => __check(__console(__consoleJoin(args))),
  error: (...args) => __check(__console(__consoleJoin(args))),
  debug: (...args) => __check(__console(__consoleJoin(args))),
};

function exit() {
  throw "__escapement_codemode_exit__";
}

const ALL_TOOLS = __catalog.map((tool) => ({
  name: tool.name,
  identifier: tool.identifier,
  description: tool.description,
}));

async function searchTools(query, options) {
  const opts = options || {};
  const text = String(query === undefined ? "" : query).toLowerCase();
  const terms = text.split(/[^a-z0-9_$]+/).filter(Boolean);
  const limit = Number.isInteger(opts.limit) && opts.limit > 0 ? opts.limit : 8;
  const namespace = typeof opts.namespace === "string" ? opts.namespace : undefined;
  const scored = [];
  for (const tool of __catalog) {
    if (namespace !== undefined && tool.namespace !== namespace) continue;
    const name = tool.name.toLowerCase();
    const hay = (tool.name + " " + tool.description).toLowerCase();
    let score = 0;
    for (const term of terms) {
      if (name === term) score += 10;
      else if (name.includes(term)) score += 5;
      if (hay.includes(term)) score += 1;
    }
    if (terms.length === 0 || score > 0) scored.push({ tool, score });
  }
  scored.sort((a, b) =>
    b.score - a.score ||
    (a.tool.name < b.tool.name ? -1 : a.tool.name > b.tool.name ? 1 : 0));
  return scored.slice(0, limit).map(({ tool }) => ({
    name: tool.name,
    identifier: tool.identifier,
    description: tool.description,
  }));
}

async function describeTool(name) {
  const found = __catalog.find((tool) => tool.name === name);
  return found && {
    name: found.name,
    identifier: found.identifier,
    description: found.description,
    parameters: found.parameters,
  };
}

async function describeNamespace(name) {
  const tools = __catalog.filter((tool) => tool.namespace === name);
  if (tools.length === 0) return undefined;
  return {
    name,
    tools: tools.map((tool) => ({
      name: tool.name,
      identifier: tool.identifier,
      description: tool.description,
    })),
  };
}

function __renderForHost(value) {
  if (value === undefined) return;
  if (value && typeof value === "object" && value.type === "image") {
    image(value);
    return;
  }
  text(value);
}

function __errorText(error) {
  if (typeof error === "string") return error;
  if (error && typeof error.message === "string") {
    return (error.name ? error.name + ": " : "") + error.message;
  }
  if (error && typeof error.stack === "string") return error.stack;
  try {
    const json = JSON.stringify(error);
    return json === undefined ? String(error) : json;
  } catch (_) {
    return String(error);
  }
}

// Rust calls these by name; function declarations in an eval are not guaranteed to be
// global properties, so publish the three the host needs explicitly.
globalThis.__deliver = __deliver;
globalThis.__renderForHost = __renderForHost;
globalThis.__errorText = __errorText;
globalThis.__storeDelta = () => JSON.stringify(__storeWrites);
"#;

fn render_value<'js>(ctx: &Ctx<'js>, value: Value<'js>) -> rquickjs::Result<()> {
    let render: Function<'js> = ctx.globals().get("__renderForHost")?;
    render.call::<_, ()>((value,))
}

fn error_text<'js>(ctx: &Ctx<'js>, value: Value<'js>) -> String {
    // When the whole source fails to parse, the prelude never ran and `__errorText`
    // does not exist yet. Read the exception's own `message`/`stack` instead of
    // reporting a useless "script exception".
    let Ok(error_text) = ctx.globals().get::<_, Function<'js>>("__errorText") else {
        return exception_message(value);
    };
    match error_text.call::<_, String>((value.clone(),)) {
        Ok(text) => text,
        Err(_) => exception_message(value),
    }
}

fn exception_message(value: Value<'_>) -> String {
    if let Some(text) = value.as_string().and_then(|text| text.to_string().ok()) {
        return text;
    }
    if let Some(object) = value.as_object() {
        if let Ok(Some(message)) = object.get::<_, Option<String>>("message") {
            return message;
        }
        if let Ok(Some(stack)) = object.get::<_, Option<String>>("stack") {
            return stack;
        }
    }
    "script exception".into()
}

fn push_text(output: &Rc<std::cell::RefCell<Output>>, text: String) -> String {
    let mut output = output.borrow_mut();
    if output.calls >= MAX_OUTPUT_CALLS {
        return format!("a script may add at most {MAX_OUTPUT_CALLS} output items");
    }
    if output.text_bytes + text.len() > HARD_TEXT_LIMIT {
        return "script output is too large; write it to a file with a tool instead".into();
    }
    output.calls += 1;
    output.text_bytes += text.len();
    output.items.push(Item::Text(text));
    String::new()
}

fn push_console(output: &Rc<std::cell::RefCell<Output>>, line: String, limits: &Limits) -> String {
    let mut output = output.borrow_mut();
    if output.calls >= MAX_OUTPUT_CALLS {
        return format!("a script may add at most {MAX_OUTPUT_CALLS} output items");
    }
    if output.text_bytes + line.len() > HARD_TEXT_LIMIT {
        return "script output is too large; write it to a file with a tool instead".into();
    }
    output.calls += 1;
    output.text_bytes += line.len();
    let line = truncate_chars(&line, limits.max_output_bytes.min(8 * 1024));
    output.console.push(line);
    String::new()
}

fn push_image(
    output: &Rc<std::cell::RefCell<Output>>,
    output_dir: &PathBuf,
    limits: &Limits,
    label: &str,
    source: &str,
) -> String {
    let Ok(value) = serde_json::from_str::<Json>(source) else {
        return "image() received an invalid block".into();
    };
    let Some(data) = value.get("data").and_then(Json::as_str) else {
        return "image() needs base64 data".into();
    };
    let Some(mime_type) = value.get("mimeType").and_then(Json::as_str) else {
        return "image() needs a mime type".into();
    };
    let Ok(bytes) = BASE64.decode(data) else {
        return "image() data is not valid base64".into();
    };
    if bytes.len() > limits.max_image_bytes {
        return format!(
            "image() data is {} bytes; the limit is {} bytes",
            bytes.len(),
            limits.max_image_bytes
        );
    }
    let mut output = output.borrow_mut();
    if output.calls >= MAX_OUTPUT_CALLS {
        return format!("a script may add at most {MAX_OUTPUT_CALLS} output items");
    }
    if output.text_bytes + data.len() > HARD_TEXT_LIMIT {
        return "script output is too large; write it to a file with a tool instead".into();
    }
    if output
        .items
        .iter()
        .filter(|item| matches!(item, Item::Image { .. }))
        .count()
        >= MAX_IMAGES
    {
        return format!("a script may add at most {MAX_IMAGES} images");
    }
    if std::fs::create_dir_all(output_dir).is_err() {
        return "could not create the image directory".into();
    }
    let extension = match mime_type {
        "image/png" => "png",
        "image/jpeg" | "image/jpg" => "jpg",
        "image/webp" => "webp",
        "image/gif" => "gif",
        "image/bmp" => "bmp",
        _ => "img",
    };
    let path = output_dir.join(format!(
        "codemode-{label}-{}.{extension}",
        output
            .items
            .iter()
            .filter(|item| matches!(item, Item::Image { .. }))
            .count()
    ));
    if std::fs::write(&path, &bytes).is_err() {
        return "could not save the image".into();
    }
    output.calls += 1;
    output.text_bytes += data.len();
    output.items.push(Item::Image {
        path: path.display().to_string(),
        block: Content::Image {
            mime_type: mime_type.to_string(),
            data: data.to_string(),
            detail: None,
        },
    });
    String::new()
}

fn render_output(
    output: &Output,
    status: ToolOutcome,
    failure: Option<&str>,
    elapsed_ms: u64,
    options: &Options,
    limits: &Limits,
    (output_dir, label): (&PathBuf, &str),
) -> Vec<Content> {
    let header = match status {
        ToolOutcome::Interrupted => format!("Script interrupted after {elapsed_ms} ms"),
        ToolOutcome::Failed => format!("Script failed in {elapsed_ms} ms"),
        _ => format!("Script completed in {elapsed_ms} ms"),
    };
    let texts: Vec<&str> = output
        .items
        .iter()
        .filter_map(|item| match item {
            Item::Text(text) => Some(text.as_str()),
            Item::Image { .. } => None,
        })
        .collect();
    let mut body = header.clone();
    let mut text_index = 0usize;
    for item in &output.items {
        match item {
            Item::Text(text) => {
                text_index += 1;
                if texts.len() > 1 {
                    body.push_str(&format!("\n\n==> text {text_index}/{} <==", texts.len()));
                }
                body.push('\n');
                body.push_str(text);
            }
            Item::Image { path, .. } => {
                body.push_str(&format!("\n\n[image saved to {path}]"));
            }
        }
    }
    if !output.console.is_empty() {
        body.push_str("\n\n<console_output>\n");
        body.push_str(&output.console.join("\n"));
        body.push_str("\n</console_output>");
    }
    if let Some(failure) = failure {
        body.push_str("\n\nScript error: ");
        body.push_str(failure);
    }
    if body == header && failure.is_none() {
        body.push_str("\n(no output)");
    }

    let cap = options
        .max_output_tokens
        .unwrap_or(DEFAULT_MAX_OUTPUT_TOKENS)
        .saturating_mul(4) as usize;
    let cap = cap.max(256).min(limits.max_output_bytes);
    if body.chars().count() > cap {
        let full = body.clone();
        body = middle_truncate(&body, cap);
        if std::fs::create_dir_all(output_dir).is_ok() {
            let path = output_dir.join(format!("codemode-{label}.log"));
            if std::fs::write(&path, full).is_ok() {
                body.push_str(&format!("\n[full output: {}]", path.display()));
            }
        }
    }

    let mut content = vec![Content::text(body)];
    for item in &output.items {
        if let Item::Image { block, .. } = item {
            content.push(block.clone());
        }
    }
    content
}

fn middle_truncate(text: &str, max: usize) -> String {
    if text.chars().count() <= max {
        return text.to_string();
    }
    let head: String = text.chars().take(max * 3 / 4).collect();
    let tail: String = text
        .chars()
        .rev()
        .take(max / 4)
        .collect::<String>()
        .chars()
        .rev()
        .collect();
    format!("{head}\n[... output truncated ...]\n{tail}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tool(name: &str, parameters: Json) -> ToolDecl {
        ToolDecl {
            mcp: None,
            name: name.into(),
            description: format!("{name} tool"),
            parameters,
        }
    }

    #[test]
    fn a_script_gets_a_five_minute_timeout_by_default() {
        let options = parse_options("return 1").unwrap();
        assert_eq!(options.timeout_ms, Some(DEFAULT_TIMEOUT_MS));
        assert_eq!(DEFAULT_TIMEOUT_MS, 300_000);
        let explicit = parse_options("// @options: {\"timeout_ms\": 5}\nreturn 1").unwrap();
        assert_eq!(explicit.timeout_ms, Some(5));
    }

    #[test]
    fn a_script_can_shorten_but_not_disable_the_timeout() {
        let long = parse_options("// @options: {\"timeout_ms\": 3600000}\nreturn 1").unwrap();
        assert_eq!(long.timeout_ms, Some(DEFAULT_TIMEOUT_MS));
        let zero = parse_options("// @options: {\"timeout_ms\": 0}\nreturn 1").unwrap();
        assert_eq!(zero.timeout_ms, Some(1));
    }

    #[test]
    fn options_must_be_first() {
        assert!(parse_options("// @options: {\"timeout_ms\": 5}\ncode").is_ok());
        assert!(parse_options("code\n// @options: {}").is_err());
        assert!(parse_options("// @options: nope").is_err());
    }

    #[test]
    fn description_lists_callable_tools_and_hides_codemode() {
        let tools = vec![
            tool(
                "read",
                json!({"type":"object","properties":{"path":{"type":"string"}}}),
            ),
            declaration(&[], &Limits::default()),
        ];
        let codemode = declaration(&tools, &Limits::default());
        assert!(codemode.description.contains("### `read`"));
        assert!(codemode.description.contains("tools.read"));
        assert!(!codemode.description.contains("### `codemode`"));
        assert_eq!(codemode.parameters["required"], json!(["code"]));
    }

    #[test]
    fn identifiers_are_javascript_safe() {
        assert_eq!(identifier("mcp__tickets__search"), "mcp__tickets__search");
        assert_eq!(identifier("a-b"), "a_b");
        assert_eq!(identifier("1x"), "_x");
    }

    #[test]
    fn a_small_output_budget_is_honored_and_spills_the_full_text() {
        let output = Output {
            items: (0..200)
                .map(|index| Item::Text(format!("line {index}")))
                .collect(),
            ..Default::default()
        };
        let dir = std::env::temp_dir().join(format!("codemode-cap-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let options = Options {
            max_output_tokens: Some(20),
            timeout_ms: None,
        };
        let content = render_output(
            &output,
            ToolOutcome::Completed,
            None,
            1,
            &options,
            &Limits::default(),
            (&dir, "test"),
        );
        let text = content[0].as_text().expect("text result");
        assert!(text.chars().count() < 500, "{text}");
        assert!(text.contains("[full output:"), "{text}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn colliding_identifiers_get_suffixes_in_the_description_too() {
        let tools = vec![
            tool("a-b", json!({"type":"object"})),
            tool("a_b", json!({"type":"object"})),
        ];
        let ids = identifiers(tools.iter());
        assert_eq!(ids["a-b"], "a_b");
        assert_eq!(ids["a_b"], "a_b_2");
        let description = declaration(&tools, &Limits::default()).description;
        assert!(description.contains("### `a_b` (`a-b`)"));
        assert!(description.contains("### `a_b_2`"));
    }
}
