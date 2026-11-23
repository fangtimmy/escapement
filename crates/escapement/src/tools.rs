//! The four built-in tools and their dispatch.
//!
//! Names, parameters and their semantics are copied from pi on purpose: models are
//! already good at `read {path, offset, limit}`, `write {path, content}`,
//! `edit {path, edits:[{oldText,newText}]}` and `bash {command, timeout}`. Inventing
//! aliases would cost accuracy for no benefit.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde_json::{Value, json};

use crate::environment::Environment;
use crate::provider::Cancel;
use crate::session::{Content, Effect, ToolDecl, ToolOutcome, validate_arguments};
use crate::truncate::{self, TruncatedBy};
use crate::{Error, Limits, Result};

/// What one tool call produced, in journal terms.
#[derive(Clone, Debug)]
pub struct ToolResult {
    pub status: ToolOutcome,
    pub effect: Effect,
    pub content: Vec<Content>,
}

impl ToolResult {
    fn done(content: Vec<Content>) -> Self {
        ToolResult {
            status: ToolOutcome::Completed,
            effect: Effect::Applied,
            content,
        }
    }

    fn read_only(content: Vec<Content>) -> Self {
        ToolResult {
            status: ToolOutcome::Completed,
            effect: Effect::None,
            content,
        }
    }

    pub(crate) fn failed(message: impl Into<String>) -> Self {
        ToolResult {
            status: ToolOutcome::Failed,
            effect: Effect::Unknown,
            content: vec![Content::text(message)],
        }
    }

    /// A failure that cannot have changed anything: a read, or an edit that stopped before
    /// writing. Keeping `effect = None` matters when a codemode script aggregates several
    /// calls: a missing file must not turn a pure-read script into an unknown side effect.
    fn read_failed(message: impl Into<String>) -> Self {
        ToolResult {
            status: ToolOutcome::Failed,
            effect: Effect::None,
            content: vec![Content::text(message)],
        }
    }

    pub(crate) fn rejected(message: impl Into<String>) -> Self {
        ToolResult {
            status: ToolOutcome::Rejected,
            effect: Effect::None,
            content: vec![Content::text(message)],
        }
    }
}

fn object(properties: Value, required: &[&str]) -> Value {
    json!({
        "type": "object",
        "properties": properties,
        "required": required,
        "additionalProperties": false,
    })
}

pub fn builtin_tools(limits: &Limits) -> Vec<ToolDecl> {
    vec![
        ToolDecl {
            mcp: None,
            name: "read".into(),
            description: format!(
                "Read a file. Supports text files and images (png, jpeg, webp, gif). \
                 Text output is truncated to {} lines or {}KB (whichever is hit first). \
                 Use offset/limit for large files.",
                limits.max_output_lines,
                limits.max_output_bytes / 1024
            ),
            parameters: object(
                json!({
                    "path": { "type": "string", "description": "Path to the file to read (relative or absolute)" },
                    "offset": { "type": "integer", "minimum": 1, "description": "Line number to start reading from (1-indexed)" },
                    "limit": { "type": "integer", "minimum": 1, "description": "Maximum number of lines to read" }
                }),
                &["path"],
            ),
        },
        ToolDecl {
            mcp: None,
            name: "write".into(),
            description: "Write content to a file. Creates the file if it does not exist, \
                          overwrites if it does, and creates parent directories."
                .into(),
            parameters: object(
                json!({
                    "path": { "type": "string", "description": "Path to the file to write (relative or absolute)" },
                    "content": { "type": "string", "description": "Content to write to the file" }
                }),
                &["path", "content"],
            ),
        },
        ToolDecl {
            mcp: None,
            name: "edit".into(),
            description: "Make precise file edits with exact text replacement. Each edit is \
                          matched against the original file and must be unique and non-overlapping."
                .into(),
            parameters: object(
                json!({
                    "path": { "type": "string", "description": "Path to the file to edit (relative or absolute)" },
                    "edits": {
                        "type": "array",
                        "minItems": 1,
                        "items": {
                            "type": "object",
                            "properties": {
                                "oldText": { "type": "string", "description": "Exact text to replace; must be unique in the original file" },
                                "newText": { "type": "string", "description": "Replacement text" }
                            },
                            "required": ["oldText", "newText"],
                            "additionalProperties": false
                        }
                    }
                }),
                &["path", "edits"],
            ),
        },
        ToolDecl {
            mcp: None,
            name: "bash".into(),
            description: "Execute a bash command in the workspace directory. Returns stdout and \
                          stderr. Output is truncated to the last 2000 lines or 50KB (whichever \
                          is hit first); when truncated, the full output is saved to a file. \
                          `timeout` is in seconds and has no default."
                .into(),
            parameters: object(
                json!({
                    "command": { "type": "string", "description": "Shell command to execute" },
                    "timeout": { "type": "number", "exclusiveMinimum": 0, "description": "Timeout in seconds (optional, no default timeout)" }
                }),
                &["command"],
            ),
        },
    ]
}

/// Run one call. Every path out of here becomes a `toolcall.end` fact, including the
/// failures: a tool error the model cannot see is worse than a slow one.
pub async fn execute(
    env: &Environment,
    tools: &[ToolDecl],
    name: &str,
    arguments: &Value,
    limits: &Limits,
    cancel: &Cancel,
) -> ToolResult {
    let Some(decl) = tools.iter().find(|tool| tool.name == name) else {
        return ToolResult::rejected(format!("unknown tool {name:?}"));
    };
    if let Err(reason) = validate_arguments(decl, arguments) {
        return ToolResult::rejected(format!("invalid arguments for {name}: {reason}"));
    }
    execute_builtin(env, name, arguments, limits, cancel).await
}

pub(crate) async fn execute_builtin(
    env: &Environment,
    name: &str,
    arguments: &Value,
    limits: &Limits,
    cancel: &Cancel,
) -> ToolResult {
    match name {
        "read" => read(env, arguments, limits).await,
        "write" => write(env, arguments).await,
        "edit" => edit(env, arguments).await,
        "bash" => bash(env, arguments, cancel).await,
        other => ToolResult::rejected(format!("unknown tool {other:?}")),
    }
}

fn string_arg<'a>(arguments: &'a Value, key: &str) -> Result<&'a str> {
    arguments
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| Error::InvalidArgument(format!("missing {key:?}")))
}

async fn read(env: &Environment, arguments: &Value, limits: &Limits) -> ToolResult {
    let path = match string_arg(arguments, "path") {
        Ok(path) => path,
        Err(error) => return ToolResult::rejected(error.to_string()),
    };
    let offset = arguments
        .get("offset")
        .and_then(Value::as_u64)
        .unwrap_or(1)
        .max(1);
    let limit = arguments.get("limit").and_then(Value::as_u64);

    let (resolved, bytes) = match env.read(path).await {
        Ok(read) => read,
        Err(error) => return ToolResult::read_failed(error.to_string()),
    };

    if is_image(&resolved) {
        return match image_content(&resolved, bytes) {
            Ok(content) => ToolResult::read_only(content),
            Err(error) => ToolResult::read_failed(error.to_string()),
        };
    }

    let text = String::from_utf8_lossy(&bytes).into_owned();
    let lines: Vec<&str> = {
        let mut lines: Vec<&str> = text.split('\n').collect();
        if text.ends_with('\n') {
            lines.pop();
        }
        lines
    };
    let start = (offset as usize).saturating_sub(1);
    if start >= lines.len() && !lines.is_empty() {
        return ToolResult::read_failed(format!(
            "offset {offset} is beyond end of file ({} lines total)",
            lines.len()
        ));
    }
    let end = match limit {
        Some(limit) => (start + limit as usize).min(lines.len()),
        None => lines.len(),
    };
    let slice = lines[start..end].join("\n");
    let truncated = truncate::head(&slice, limits.max_output_lines, limits.max_output_bytes);
    let mut body = truncated.content.clone();
    let mut notes = Vec::new();
    if truncated.first_line_exceeds {
        body = format!(
            "[Line {offset} is {} bytes, exceeds the {}KB limit. Use bash: sed -n '{offset}p' {path} | head -c {}]",
            truncated.total_bytes,
            limits.max_output_bytes / 1024,
            limits.max_output_bytes
        );
    } else if truncated.truncated {
        let last = offset + truncated.output_lines as u64 - 1;
        let next = last + 1;
        if truncated.truncated_by == Some(TruncatedBy::Bytes) {
            notes.push(format!(
                "[Showing lines {offset}-{last} of {} ({}KB limit). Use offset={next} to continue.]",
                truncated.total_lines,
                limits.max_output_bytes / 1024
            ));
        } else {
            notes.push(format!(
                "[Showing lines {offset}-{last} of {}. Use offset={next} to continue.]",
                truncated.total_lines
            ));
        }
    } else if end < lines.len() {
        let remaining = lines.len() - end;
        notes.push(format!(
            "[{remaining} more lines in file. Use offset={} to continue.]",
            end + 1
        ));
    }
    for note in notes {
        body.push_str("\n\n");
        body.push_str(&note);
    }
    if body.is_empty() {
        body.push_str("(empty file)");
    }
    ToolResult::read_only(vec![Content::text(body)])
}

async fn write(env: &Environment, arguments: &Value) -> ToolResult {
    let path = match string_arg(arguments, "path") {
        Ok(path) => path,
        Err(error) => return ToolResult::rejected(error.to_string()),
    };
    let content = match string_arg(arguments, "content") {
        Ok(content) => content,
        Err(error) => return ToolResult::rejected(error.to_string()),
    };
    match env.write(path, content).await {
        Ok(_) => ToolResult::done(vec![Content::text(format!("Successfully wrote to {path}"))]),
        Err(error) => ToolResult::failed(error.to_string()),
    }
}

async fn edit(env: &Environment, arguments: &Value) -> ToolResult {
    let path = match string_arg(arguments, "path") {
        Ok(path) => path,
        Err(error) => return ToolResult::rejected(error.to_string()),
    };
    let Some(edits) = arguments.get("edits").and_then(Value::as_array) else {
        return ToolResult::rejected("missing \"edits\"");
    };
    let original = match env.read(path).await {
        Ok((_, bytes)) => String::from_utf8_lossy(&bytes).into_owned(),
        Err(error) => return ToolResult::read_failed(error.to_string()),
    };

    let mut ranges: Vec<(usize, usize, String)> = Vec::new();
    for (index, edit) in edits.iter().enumerate() {
        let old = edit
            .get("oldText")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let new = edit
            .get("newText")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if old.is_empty() {
            return ToolResult::rejected(format!("edits[{index}].oldText is empty"));
        }
        let mut matches = original.match_indices(old);
        let first = matches.next().map(|(offset, _)| offset);
        match first {
            None => {
                return ToolResult::rejected(format!(
                    "edits[{index}].oldText does not appear in {path}"
                ));
            }
            Some(offset) => {
                if matches.next().is_some() {
                    return ToolResult::rejected(format!(
                        "edits[{index}].oldText appears more than once in {path}"
                    ));
                }
                ranges.push((offset, offset + old.len(), new.to_string()));
            }
        }
    }
    ranges.sort_by_key(|(start, _, _)| *start);
    for pair in ranges.windows(2) {
        if pair[0].1 > pair[1].0 {
            return ToolResult::rejected("edits overlap; merge them into one edit");
        }
    }
    let mut updated = String::with_capacity(original.len());
    let mut cursor = 0;
    for (start, end, replacement) in &ranges {
        updated.push_str(&original[cursor..*start]);
        updated.push_str(replacement);
        cursor = *end;
    }
    updated.push_str(&original[cursor..]);

    match env.write(path, &updated).await {
        Ok(_) => ToolResult::done(vec![Content::text(format!(
            "Applied {} edit(s) to {path}",
            ranges.len()
        ))]),
        Err(error) => ToolResult::failed(error.to_string()),
    }
}

async fn bash(env: &Environment, arguments: &Value, cancel: &Cancel) -> ToolResult {
    let command = match string_arg(arguments, "command") {
        Ok(command) => command,
        Err(error) => return ToolResult::rejected(error.to_string()),
    };
    let timeout = arguments.get("timeout").and_then(Value::as_u64);
    let outcome = match env.exec(command, timeout, cancel).await {
        Ok(outcome) => outcome,
        Err(Error::Cancelled) => {
            return ToolResult {
                status: ToolOutcome::Interrupted,
                effect: Effect::Unknown,
                content: vec![Content::text("Command aborted")],
            };
        }
        Err(error) => return ToolResult::failed(error.to_string()),
    };

    let mut body = outcome.output;
    let mut notes = Vec::new();
    if outcome.truncated
        && let Some(path) = &outcome.full_output_path
    {
        notes.push(format!("[full output: {path}]"));
    }
    if outcome.exit_code != 0 {
        notes.push(format!("exit code: {}", outcome.exit_code));
    }
    for note in notes {
        body.push_str("\n\n");
        body.push_str(&note);
    }
    if body.is_empty() {
        body.push_str("(no output)");
    }
    ToolResult {
        status: if outcome.exit_code < 0 {
            ToolOutcome::Failed
        } else {
            ToolOutcome::Completed
        },
        effect: if outcome.exit_code < 0 {
            Effect::Unknown
        } else {
            Effect::Applied
        },
        content: vec![Content::text(body)],
    }
}

fn is_image(path: &std::path::Path) -> bool {
    path.extension()
        .and_then(|extension| extension.to_str())
        .map(|extension| {
            matches!(
                extension.to_ascii_lowercase().as_str(),
                "png" | "jpg" | "jpeg" | "webp" | "gif"
            )
        })
        .unwrap_or(false)
}

fn mime_of(path: &std::path::Path) -> &'static str {
    match path
        .extension()
        .and_then(|extension| extension.to_str())
        .map(|extension| extension.to_ascii_lowercase())
        .as_deref()
    {
        Some("png") => "image/png",
        Some("jpg" | "jpeg") => "image/jpeg",
        Some("webp") => "image/webp",
        Some("gif") => "image/gif",
        _ => "application/octet-stream",
    }
}

/// Hand the image to the runtime unmodified: resizing, transcoding and the inline limits
/// all live in `ingress`, so there is exactly one policy instead of one per tool.
fn image_content(path: &std::path::Path, bytes: Vec<u8>) -> Result<Vec<Content>> {
    let name = path.display();
    Ok(vec![
        Content::text(format!("Read image file [{}]: {name}", mime_of(path))),
        Content::Image {
            mime_type: mime_of(path).to_string(),
            data: BASE64.encode(bytes),
            detail: None,
        },
    ])
}
