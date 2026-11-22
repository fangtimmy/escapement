//! Provider access: OpenAI-compatible chat completions through the gateway, plus the
//! one-time model-metadata lookup.
//!
//! We deliberately speak exactly one protocol. Cross-provider translation, model
//! catalogs and credential stores belong to the gateway (magpie); escapement only keeps
//! an immutable row per (base_url, key, model, metadata) combination so a session can
//! always explain which endpoint served a given request.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures_util::StreamExt;
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::sync::Notify;

use crate::session::{Call, Capabilities, CompiledRequest, Finish, RequestSnapshot, UsageReport};
use crate::{Error, Result};

/// A cancellation flag shared between the HTTP layer and one in-flight stream. This is
/// what `Preempt` and `cancel` act on.
#[derive(Clone, Default)]
pub struct Cancel {
    flag: Arc<AtomicBool>,
    notify: Arc<Notify>,
}

impl Cancel {
    pub fn cancel(&self) {
        self.flag.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    pub fn is_cancelled(&self) -> bool {
        self.flag.load(Ordering::SeqCst)
    }

    pub fn check(&self) -> Result<()> {
        if self.is_cancelled() {
            Err(Error::Cancelled)
        } else {
            Ok(())
        }
    }

    pub async fn wait(&self) {
        if self.is_cancelled() {
            return;
        }
        self.notify.notified().await;
    }
}

/// One streamed delta. Owned so the runtime can hold it in a single closure while the
/// backend awaits the network: two calls cannot both borrow the journal.
#[derive(Clone, Debug)]
pub enum Delta {
    Text(String),
    Reasoning(String),
}

/// Delta callback for one turn.
pub struct StreamSink<'a> {
    pub on_delta: Box<dyn FnMut(Delta) + Send + 'a>,
}

impl<'a> StreamSink<'a> {
    pub fn new(on_delta: impl FnMut(Delta) + Send + 'a) -> Self {
        StreamSink {
            on_delta: Box::new(on_delta),
        }
    }

    /// A sink that drops every delta, for tests and one-shot calls.
    pub fn discard() -> Self {
        StreamSink::new(|_| {})
    }
}

/// One completed assistant turn, as the backend saw it.
#[derive(Clone, Debug, Default)]
pub struct Completion {
    pub text: String,
    pub reasoning: String,
    pub calls: Vec<Call>,
    pub finish: Option<Finish>,
    pub usage: Option<UsageReport>,
    pub response: crate::session::ResponseMeta,
}

/// The one seam the runtime needs from the network. Implemented for `Gateway` in
/// production and by hand in tests.
pub trait ChatBackend: Send + Sync {
    // Written as an explicit `impl Future + Send` rather than `async fn`: a trait `async fn`
    // gives no `Send` bound, and the engine's run future has to stay `Send` so the daemon can
    // spawn it.
    #[allow(clippy::manual_async_fn)]
    fn stream<'a>(
        &'a self,
        request: CompiledRequest,
        sink: StreamSink<'a>,
        cancel: Cancel,
    ) -> impl std::future::Future<Output = Result<Completion>> + Send + 'a;
}

/// What one `provider_models` row means for the runtime.
#[derive(Clone, Debug)]
pub struct ModelInfo {
    pub context_window: u32,
    pub max_output_tokens: u32,
    pub capabilities: Capabilities,
    /// Per-token prices as decimal strings, straight from the gateway.
    pub prompt: f64,
    pub completion: f64,
    pub cache_read: f64,
    pub cache_write: f64,
}

impl ModelInfo {
    pub fn from_metadata(metadata: &Value) -> ModelInfo {
        let number = |key: &str| -> Option<f64> {
            let value = metadata.get(key)?;
            match value {
                Value::String(text) => text.parse::<f64>().ok(),
                other => other.as_f64(),
            }
        };
        let context_window = number("context_window")
            .or_else(|| number("context_length"))
            .or_else(|| number("max_input_tokens"))
            .unwrap_or(0.0) as u32;
        let max_output_tokens = number("max_output_tokens").unwrap_or(0.0) as u32;
        let images = metadata
            .pointer("/modalities/input")
            .and_then(Value::as_array)
            .is_some_and(|list| list.iter().any(|item| item == "image"));
        let pricing = |key: &str| {
            metadata
                .pointer(&format!("/pricing/{key}"))
                .and_then(|value| match value {
                    Value::String(text) => text.parse::<f64>().ok(),
                    other => other.as_f64(),
                })
                .unwrap_or(0.0)
        };
        ModelInfo {
            context_window,
            max_output_tokens: if max_output_tokens == 0 {
                4096
            } else {
                max_output_tokens
            },
            capabilities: Capabilities {
                tools: metadata
                    .get("tool_call")
                    .and_then(Value::as_bool)
                    .unwrap_or(true),
                images,
                reasoning: metadata
                    .get("reasoning")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
            },
            prompt: pricing("prompt"),
            completion: pricing("completion"),
            cache_read: pricing("input_cache_read"),
            cache_write: pricing("input_cache_write"),
        }
    }

    pub fn cost(&self, usage: &UsageReport) -> f64 {
        self.prompt * usage.input_tokens as f64
            + self.completion * usage.output_tokens as f64
            + self.cache_read * usage.cache_read_tokens as f64
            + self.cache_write * usage.cache_write_tokens as f64
    }

    pub fn snapshot(&self, provider_model: i64) -> RequestSnapshot {
        RequestSnapshot {
            compile_version: crate::session::COMPILE_VERSION,
            provider_model,
            max_output_tokens: self.max_output_tokens.min(32_768),
            context_window: self.context_window,
            capabilities: self.capabilities,
        }
    }
}

/// HTTP client bound to one provider row.
#[derive(Clone)]
pub struct Gateway {
    client: reqwest::Client,
    base_url: String,
    api_key: String,
    model: String,
    pub info: ModelInfo,
    pub provider_model: i64,
}

impl Gateway {
    pub fn new(
        provider_model: i64,
        base_url: &str,
        api_key: &str,
        model: &str,
        metadata: &Value,
    ) -> Result<Self> {
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(600))
            .build()
            .map_err(|error| Error::Upstream(error.to_string()))?;
        Ok(Gateway {
            client,
            base_url: base_url.trim_end_matches('/').to_string(),
            api_key: api_key.to_string(),
            model: model.to_string(),
            info: ModelInfo::from_metadata(metadata),
            provider_model,
        })
    }

    pub fn model(&self) -> &str {
        &self.model
    }

    /// List the gateway's models. This is the only metadata source we accept.
    pub async fn models(&self) -> Result<Vec<Value>> {
        let url = format!("{}/models", self.base_url);
        let response = self
            .client
            .get(&url)
            .bearer_auth(&self.api_key)
            .send()
            .await
            .map_err(|error| Error::Upstream(error.to_string()))?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            return Err(Error::Upstream(format!(
                "{url} returned {status}: {}",
                body.trim()
            )));
        }
        let body: Value = response
            .json()
            .await
            .map_err(|error| Error::Upstream(error.to_string()))?;
        body.get("data")
            .and_then(Value::as_array)
            .cloned()
            .ok_or_else(|| Error::Upstream(format!("{url} returned no data array")))
    }

    /// Resolve one model's metadata, or fail loudly. No defaults are invented here:
    /// an unknown model means the configuration is wrong.
    pub async fn resolve(&self, model: &str) -> Result<(Value, String)> {
        let models = self.models().await?;
        let metadata = models
            .into_iter()
            .find(|entry| entry.get("id").and_then(Value::as_str) == Some(model))
            .ok_or_else(|| {
                Error::InvalidArgument(format!(
                    "model {model:?} is not offered by {}",
                    self.base_url
                ))
            })?;
        let hash = snapshot_hash(&self.base_url, &self.api_key, model, &metadata);
        Ok((metadata, hash))
    }
}

/// Content hash of one provider-model snapshot: the dedupe key for the immutable table.
pub fn snapshot_hash(base_url: &str, api_key: &str, model: &str, metadata: &Value) -> String {
    let mut hasher = Sha256::new();
    hasher.update(base_url.as_bytes());
    hasher.update([0]);
    hasher.update(api_key.as_bytes());
    hasher.update([0]);
    hasher.update(model.as_bytes());
    hasher.update([0]);
    hasher.update(metadata.to_string().as_bytes());
    hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

impl ChatBackend for Gateway {
    #[allow(clippy::manual_async_fn)]
    fn stream<'a>(
        &'a self,
        request: CompiledRequest,
        mut sink: StreamSink<'a>,
        cancel: Cancel,
    ) -> impl std::future::Future<Output = Result<Completion>> + Send + 'a {
        async move {
            let url = format!("{}/chat/completions", self.base_url);
            let body = request.to_body(&self.model, true);
            let response = self
                .client
                .post(&url)
                .bearer_auth(&self.api_key)
                .json(&body)
                .send()
                .await
                .map_err(|error| Error::Upstream(error.to_string()))?;
            if !response.status().is_success() {
                let status = response.status();
                let text = response.text().await.unwrap_or_default();
                return Err(Error::Upstream(format!(
                    "gateway returned {status}: {}",
                    text.trim()
                )));
            }

            let content_type = response
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default()
                .to_string();

            if !content_type.contains("event-stream") {
                let body: Value = response
                    .json()
                    .await
                    .map_err(|error| Error::Upstream(error.to_string()))?;
                return Ok(completion_from_message(&body, &mut sink));
            }

            let mut completion = Completion::default();
            let mut buffer = String::new();
            let mut calls: std::collections::BTreeMap<usize, (String, String, String)> =
                std::collections::BTreeMap::new();
            let mut stream = response.bytes_stream();

            loop {
                let chunk = tokio::select! {
                    biased;
                    _ = cancel.wait() => return Err(Error::Cancelled),
                    chunk = stream.next() => chunk,
                };
                let Some(chunk) = chunk else { break };
                let chunk = chunk.map_err(|error| Error::Upstream(error.to_string()))?;
                buffer.push_str(&String::from_utf8_lossy(&chunk));
                while let Some(index) = buffer.find('\n') {
                    let line = buffer[..index].trim_end_matches('\r').to_string();
                    buffer.drain(..index + 1);
                    if !consume_sse_line(&line, &mut completion, &mut calls, &mut sink)? {
                        finish_calls(&mut completion, calls);
                        return Ok(completion);
                    }
                }
            }
            if !buffer.trim().is_empty() {
                consume_sse_line(buffer.trim(), &mut completion, &mut calls, &mut sink)?;
            }
            finish_calls(&mut completion, calls);
            Ok(completion)
        }
    }
}

/// Feed one SSE line into the accumulator. Returns false on `[DONE]`.
fn consume_sse_line(
    line: &str,
    completion: &mut Completion,
    calls: &mut std::collections::BTreeMap<usize, (String, String, String)>,
    sink: &mut StreamSink<'_>,
) -> Result<bool> {
    let Some(payload) = line.strip_prefix("data:") else {
        return Ok(true);
    };
    let payload = payload.trim();
    if payload.is_empty() {
        return Ok(true);
    }
    if payload == "[DONE]" {
        return Ok(false);
    }
    let chunk: Value = serde_json::from_str(payload)?;
    if let Some(id) = chunk.get("id").and_then(Value::as_str) {
        completion.response.id = Some(id.to_string());
    }
    if let Some(model) = chunk.get("model").and_then(Value::as_str) {
        completion.response.model = model.to_string();
    }
    if let Some(usage) = chunk.get("usage").filter(|usage| usage.is_object()) {
        completion.usage = Some(usage_from(usage));
    }
    let Some(choice) = chunk
        .get("choices")
        .and_then(Value::as_array)
        .and_then(|choices| choices.first())
    else {
        return Ok(true);
    };
    if let Some(delta) = choice.get("delta") {
        if let Some(text) = delta.get("content").and_then(Value::as_str)
            && !text.is_empty()
        {
            completion.text.push_str(text);
            (sink.on_delta)(Delta::Text(text.to_string()));
        }
        if let Some(reasoning) = delta.get("reasoning_content").and_then(Value::as_str)
            && !reasoning.is_empty()
        {
            completion.reasoning.push_str(reasoning);
            (sink.on_delta)(Delta::Reasoning(reasoning.to_string()));
        }
        if let Some(list) = delta.get("tool_calls").and_then(Value::as_array) {
            for call in list {
                let index = call.get("index").and_then(Value::as_u64).unwrap_or(0) as usize;
                let entry = calls.entry(index).or_default();
                if let Some(id) = call.get("id").and_then(Value::as_str) {
                    entry.0 = id.to_string();
                }
                if let Some(name) = call.pointer("/function/name").and_then(Value::as_str) {
                    entry.1.push_str(name);
                }
                if let Some(arguments) = call.pointer("/function/arguments").and_then(Value::as_str)
                {
                    entry.2.push_str(arguments);
                }
            }
        }
    }
    if let Some(reason) = choice.get("finish_reason").and_then(Value::as_str) {
        completion.finish = Some(match reason {
            "tool_calls" => Finish::ToolCalls,
            "length" => Finish::Length,
            "error" => Finish::Error,
            _ => Finish::Stop,
        });
    }
    Ok(true)
}

fn finish_calls(
    completion: &mut Completion,
    calls: std::collections::BTreeMap<usize, (String, String, String)>,
) {
    for (index, (wire_id, name, arguments)) in calls {
        let wire_id = if wire_id.is_empty() {
            format!(
                "call_{}/{}",
                completion.response.id.clone().unwrap_or_default(),
                index
            )
        } else {
            wire_id
        };
        let arguments: Value = if arguments.trim().is_empty() {
            Value::Object(Default::default())
        } else {
            serde_json::from_str(&arguments).unwrap_or(Value::Null)
        };
        completion.calls.push(Call {
            name,
            arguments,
            wire_id,
        });
    }
}

fn usage_from(usage: &Value) -> UsageReport {
    let token = |key: &str| usage.get(key).and_then(Value::as_u64).unwrap_or(0);
    let cache_read = usage
        .pointer("/prompt_tokens_details/cached_tokens")
        .and_then(Value::as_u64)
        .or_else(|| usage.get("prompt_cache_hit_tokens").and_then(Value::as_u64))
        .unwrap_or(0);
    UsageReport {
        input_tokens: token("prompt_tokens"),
        output_tokens: token("completion_tokens"),
        cache_read_tokens: cache_read,
        cache_write_tokens: usage
            .get("prompt_cache_miss_tokens")
            .and_then(Value::as_u64)
            .unwrap_or(0),
    }
}

/// Non-streaming fallback: some gateways answer a `stream: true` request with a plain
/// completion. Accept it rather than failing a run.
fn completion_from_message(body: &Value, sink: &mut StreamSink<'_>) -> Completion {
    let mut completion = Completion {
        usage: body.get("usage").map(usage_from),
        ..Default::default()
    };
    if let Some(id) = body.get("id").and_then(Value::as_str) {
        completion.response.id = Some(id.to_string());
    }
    if let Some(model) = body.get("model").and_then(Value::as_str) {
        completion.response.model = model.to_string();
    }
    let Some(choice) = body
        .get("choices")
        .and_then(Value::as_array)
        .and_then(|choices| choices.first())
    else {
        return completion;
    };
    if let Some(message) = choice.get("message") {
        if let Some(text) = message.get("content").and_then(Value::as_str) {
            completion.text = text.to_string();
            (sink.on_delta)(Delta::Text(text.to_string()));
        }
        if let Some(reasoning) = message.get("reasoning_content").and_then(Value::as_str) {
            completion.reasoning = reasoning.to_string();
            (sink.on_delta)(Delta::Reasoning(reasoning.to_string()));
        }
        if let Some(list) = message.get("tool_calls").and_then(Value::as_array) {
            for (index, call) in list.iter().enumerate() {
                let wire_id = call
                    .get("id")
                    .and_then(Value::as_str)
                    .map(|id| id.to_string())
                    .unwrap_or_else(|| format!("call_{index}"));
                let name = call
                    .pointer("/function/name")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let arguments = call
                    .pointer("/function/arguments")
                    .and_then(Value::as_str)
                    .and_then(|text| serde_json::from_str(text).ok())
                    .unwrap_or(Value::Object(Default::default()));
                completion.calls.push(Call {
                    name,
                    arguments,
                    wire_id,
                });
            }
        }
    }
    completion.finish = Some(match choice.get("finish_reason").and_then(Value::as_str) {
        Some("tool_calls") => Finish::ToolCalls,
        Some("length") => Finish::Length,
        Some("error") => Finish::Error,
        _ => Finish::Stop,
    });
    completion
}
