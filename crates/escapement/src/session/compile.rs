//! Compile a journal into an OpenAI-compatible chat request.
//!
//! `compile` is a pure function of the journal, the derived state and the model's
//! capabilities. The rules that are easy to get wrong, and therefore live here and
//! nowhere else (docs/spec/core.md §5.1–§5.3):
//!
//! * An interrupted assistant attempt contributes its **text only**. Reasoning is
//!   dropped (a truncated reasoning block cannot be legally replayed) and so are its
//!   tool calls (we never synthesize results for calls that did not run).
//! * Images never reach the request un-normalized; an image the model cannot take is
//!   replaced by a text placeholder instead of failing the run.
//! * A completed compaction replaces everything before `floor` with one framed
//!   summary message.

use std::collections::HashMap;

use serde_json::{Map, Value, json};

use crate::{Error, Limits, Result};

use super::{Call, Capabilities, Content, Entry, Event, Outcome, Seq, Session, State, ToolDecl};

/// Everything the provider layer needs except the model id and the API key, which
/// live on the immutable `provider_models` row.
#[derive(Clone, Debug)]
pub struct CompiledRequest {
    pub messages: Vec<Value>,
    pub tools: Vec<ToolDecl>,
    pub max_output_tokens: u32,
    pub reasoning_effort: Option<String>,
}

impl CompiledRequest {
    /// Build the JSON body for `POST {base_url}/chat/completions`.
    pub fn to_body(&self, model: &str, stream: bool) -> Value {
        let mut body = Map::new();
        body.insert("model".into(), json!(model));
        body.insert("messages".into(), Value::Array(self.messages.clone()));
        if !self.tools.is_empty() {
            body.insert("tools".into(), Value::Array(tools_json(&self.tools)));
        }
        body.insert("max_tokens".into(), json!(self.max_output_tokens));
        body.insert("stream".into(), json!(stream));
        if let Some(effort) = &self.reasoning_effort {
            body.insert("reasoning_effort".into(), json!(effort));
        }
        Value::Object(body)
    }
}

/// The exact framing pi uses, so a model that has seen pi sessions reads it the same.
const COMPACTION_PREFIX: &str = "The conversation history before this point was compacted into the following summary:\n\n<summary>\n";
const COMPACTION_SUFFIX: &str = "\n</summary>";

/// Compile a journal prefix and the state replayed from that same prefix. Pass a
/// prefix ending at `assistant.start.context` to reconstruct a historical request.
pub fn compile(
    journal: &Session,
    capabilities: Capabilities,
    max_output_tokens: u32,
) -> Result<CompiledRequest> {
    let config = journal.request_config();
    // Code mode replaces the model-facing tool surface with one `codemode` declaration.
    // Every other tool stays in the journal so scripts (and a later patch) can call it;
    // only the model stops seeing it directly.
    let tools = if config
        .tools
        .iter()
        .any(|tool| tool.name == crate::codemode::TOOL_NAME)
    {
        vec![crate::codemode::declaration(config.tools, journal.limits())]
    } else {
        config
            .tools
            .iter()
            .cloned()
            .map(|mut tool| {
                tool.mcp = None;
                tool
            })
            .collect()
    };
    let request = CompiledRequest {
        messages: project_messages(
            journal.entries(),
            journal.state(),
            capabilities,
            system_message(journal.cwd(), config.instructions),
        ),
        tools,
        max_output_tokens,
        reasoning_effort: config.reasoning_effort.map(str::to_owned),
    };
    check_request_size(&request, journal.entries(), journal.limits())?;
    Ok(request)
}

pub(super) fn project_messages(
    entries: &[Entry],
    state: &State,
    capabilities: Capabilities,
    system: Value,
) -> Vec<Value> {
    let mut messages = vec![system];

    if let Some(compaction) = state.latest_compaction() {
        let text = format!(
            "{COMPACTION_PREFIX}{}{COMPACTION_SUFFIX}",
            compaction.summary
        );
        messages.push(json!({
            "role": "user",
            "content": [{ "type": "text", "text": text }],
        }));
    }

    let floor = state.floor();
    let mut calls_by_assistant: HashMap<Seq, Vec<Call>> = HashMap::new();
    let mut text = String::new();
    let mut reasoning = String::new();
    let mut open: Option<Seq> = None;

    for entry in entries {
        if entry.seq < floor {
            continue;
        }
        match &entry.event {
            Event::AssistantStart { .. } => {
                text.clear();
                reasoning.clear();
                open = Some(entry.seq);
            }
            Event::AssistantDelta {
                assistant,
                text: delta,
            } => {
                if open == Some(*assistant) {
                    text.push_str(delta);
                }
            }
            Event::ThinkingDelta {
                thinking: _,
                text: delta,
            } => {
                if open.is_some() {
                    reasoning.push_str(delta);
                }
            }
            Event::AssistantEnd {
                assistant,
                status,
                calls,
                ..
            } => {
                if open != Some(*assistant) {
                    continue;
                }
                let completed = *status == Outcome::Completed;
                let wire_calls: Vec<&Call> = if completed {
                    calls_by_assistant.insert(*assistant, calls.clone());
                    calls.iter().collect()
                } else {
                    Vec::new()
                };
                let content = if text.is_empty() {
                    Value::Null
                } else {
                    Value::Array(vec![json!({ "type": "text", "text": text })])
                };
                let mut message = Map::new();
                message.insert("role".into(), json!("assistant"));
                message.insert("content".into(), content);
                if !wire_calls.is_empty() {
                    message.insert(
                        "tool_calls".into(),
                        Value::Array(wire_calls.iter().map(|call| wire_call(call)).collect()),
                    );
                }
                if completed && capabilities.reasoning && !reasoning.is_empty() {
                    message.insert("reasoning_content".into(), json!(reasoning));
                }
                if message.get("content").is_some_and(Value::is_null)
                    && !message.contains_key("tool_calls")
                    && !message.contains_key("reasoning_content")
                {
                    // Nothing observable happened; keep the projection clean.
                    open = None;
                    continue;
                }
                messages.push(Value::Object(message));
                open = None;
            }
            Event::UserMessage { content, .. } => {
                messages.push(json!({
                    "role": "user",
                    "content": content_parts(content, capabilities),
                }));
            }
            Event::ToolEnd {
                call,
                status,
                content,
                ..
            } => {
                let wire_id = calls_by_assistant
                    .get(&call.assistant)
                    .and_then(|calls| calls.get(call.index))
                    .map(|call| call.wire_id.clone())
                    .unwrap_or_else(|| format!("call_{}_{}", call.assistant, call.index));
                let texts: Vec<&str> = content.iter().filter_map(|part| part.as_text()).collect();
                let images: Vec<Content> = content
                    .iter()
                    .filter(|part| part.is_image())
                    .cloned()
                    .collect();
                let mut body = texts.join("\n");
                if body.is_empty() {
                    body = match status {
                        super::ToolOutcome::Completed => "(no output)".to_string(),
                        super::ToolOutcome::Rejected => "(tool call rejected)".to_string(),
                        super::ToolOutcome::Interrupted => "(tool call interrupted)".to_string(),
                        super::ToolOutcome::Failed => "(tool call failed)".to_string(),
                    };
                }
                messages.push(json!({
                    "role": "tool",
                    "tool_call_id": wire_id,
                    "content": body,
                }));
                if !images.is_empty() {
                    // OpenAI-compatible tool messages are text-only, so image results
                    // ride in a following user message rather than being dropped.
                    let mut parts = vec![json!({
                        "type": "text",
                        "text": format!("Images returned by tool call {wire_id}:"),
                    })];
                    parts.extend(content_parts(&images, capabilities));
                    messages.push(json!({ "role": "user", "content": parts }));
                }
            }
            _ => {}
        }
    }

    messages
}

pub(super) fn check_request_size(
    request: &CompiledRequest,
    entries: &[Entry],
    limits: &Limits,
) -> Result<()> {
    let size = serde_json::to_vec(&request.messages)?
        .len()
        .saturating_add(serde_json::to_vec(&tools_json(&request.tools))?.len());
    if size > limits.max_request_bytes {
        return Err(Error::Limit {
            seq: entries.len() as Seq,
            which: "request bytes",
        });
    }

    Ok(())
}

fn system_message(cwd: &str, instructions: Option<&str>) -> Value {
    let mut text = String::new();
    if let Some(instructions) = instructions {
        text.push_str(instructions);
        text.push_str("\n\n");
    }
    text.push_str("Current working directory: ");
    text.push_str(cwd);
    json!({ "role": "system", "content": text })
}

fn wire_call(call: &Call) -> Value {
    json!({
        "id": call.wire_id,
        "type": "function",
        "function": {
            "name": call.name,
            "arguments": call.arguments.to_string(),
        },
    })
}

fn content_parts(content: &[Content], capabilities: Capabilities) -> Vec<Value> {
    content
        .iter()
        .map(|part| match part {
            Content::Text { text } => json!({ "type": "text", "text": text }),
            Content::Image {
                mime_type,
                data,
                detail,
            } => {
                if !capabilities.images {
                    return json!({
                        "type": "text",
                        "text": "[image omitted: model does not accept images]",
                    });
                }
                let mut image_url = Map::new();
                image_url.insert(
                    "url".into(),
                    json!(format!("data:{mime_type};base64,{data}")),
                );
                if let Some(detail) = detail {
                    let detail = match detail {
                        super::ImageDetail::Low => "low",
                        super::ImageDetail::High => "high",
                        super::ImageDetail::Auto => "auto",
                    };
                    image_url.insert("detail".into(), json!(detail));
                }
                json!({ "type": "image_url", "image_url": Value::Object(image_url) })
            }
        })
        .collect()
}

fn tools_json(tools: &[ToolDecl]) -> Vec<Value> {
    tools
        .iter()
        .map(|tool| {
            json!({
                "type": "function",
                "function": {
                    "name": tool.name,
                    "description": tool.description,
                    "parameters": tool.parameters,
                },
            })
        })
        .collect()
}
