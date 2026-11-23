//! Compaction: turning history into a handover note before the context window closes.
//!
//! Two decisions shape this module:
//!
//! 1. The summary is a journal fact (`context.compaction.end{summary}`), and the compile
//!    step replaces everything before `keep_from` with it. Nothing about compaction is
//!    hidden in memory, so a replay produces the same prompt the model saw.
//! 2. We only snap to a turn boundary, never mid-turn: a summary that cuts a tool batch
//!    in half would make the next request structurally invalid.

use serde_json::{Value, json};

use super::compile::{check_request_size, project_messages};
use super::{Capabilities, CompiledRequest, Content, Entry, Event, Seq, Session};
use crate::Result;
use crate::limits::Limits;

/// Default summarizer instructions. A session may replace them without changing the
/// cut, summary framing, or run invariants.
pub const SUMMARIZER: &str = "\
You compress a conversation into a handover note for the next turn. Reply with the note
only: no preamble, no code fences, no closing question.

Use exactly these sections, omitting one only when it would be empty:

## Goal
What the user is ultimately trying to achieve, in one or two sentences.

## State
What is now true: files created or changed (with paths), commands that succeeded, values
discovered. Facts, not narration.

## Decisions
Choices made and why, so they are not relitigated.

## Open items
Known gaps, failures or questions that still need work.

## Next step
The single next action to take.

Quote exact identifiers, paths, numbers and error text rather than paraphrasing them.";

/// Appended to a compaction request.
const INSTRUCTION: &str = "\
Summarise the conversation above using the required sections. Everything before the recent
turns will be replaced by your summary, so anything you leave out is lost.";

/// One tool result as the summariser sees it. A summariser does not need the full 50 KiB a
/// `bash` call may have produced; 2000 characters keep the head of the output, which is
/// where paths, identifiers and failures usually are.
const SUMMARY_TOOL_CHARS: usize = 2000;

/// Build the request that produces a summary for `[floor, keep_from)`.
///
/// The recent turns are deliberately excluded: we compact precisely because the context no
/// longer fits, so sending it again would fail the same way. An earlier summary is included
/// by `compile`, which is what makes compaction chain instead of forgetting.
pub fn compile_compaction(
    journal: &Session,
    keep_from: Seq,
    capabilities: Capabilities,
) -> Result<CompiledRequest> {
    compile_summary(journal, keep_from, capabilities, false)
}

pub(crate) fn compile_checkpoint(
    journal: &Session,
    keep_from: Seq,
    request: super::RequestSnapshot,
) -> Result<CompiledRequest> {
    let mut compiled = compile_summary(
        journal,
        keep_from,
        request.capabilities,
        request.compile_version == 1,
    )?;
    compiled.max_output_tokens = request.max_output_tokens;
    Ok(compiled)
}

pub(super) fn compile_summary(
    journal: &Session,
    keep_from: Seq,
    capabilities: Capabilities,
    legacy: bool,
) -> Result<CompiledRequest> {
    let entries = journal.entries();
    let limits = journal.limits();
    let cut = entries
        .iter()
        .position(|entry| entry.seq >= keep_from)
        .unwrap_or(entries.len());
    let config = journal.request_config();
    let system =
        json!({ "role": "system", "content": config.compaction_prompt.unwrap_or(SUMMARIZER) });
    let mut messages = project_messages(
        &entries[..cut],
        journal.state(),
        capabilities,
        system,
        legacy,
    );
    // Trim what the summariser reads so its own prompt fits: long tool dumps are the main
    // reason history stopped fitting in the first place.
    truncate_for_summary(&mut messages);

    let appendix = file_appendix(&entries[..cut]);
    let mut instruction = if config.compaction_prompt.is_some() {
        "Summarise the conversation above. Everything before the recent turns will be replaced by your summary."
    } else {
        INSTRUCTION
    }.to_string();
    if !appendix.is_empty() {
        instruction.push_str("\n\n");
        instruction.push_str(&appendix);
    }
    messages.push(json!({
        "role": "user",
        "content": [{ "type": "text", "text": instruction }],
    }));
    let request = CompiledRequest {
        messages,
        tools: Vec::new(),
        max_output_tokens: (limits.max_summary_bytes / 4) as u32,
        reasoning_effort: config.reasoning_effort.map(str::to_owned),
    };
    check_request_size(&request, entries, limits)?;
    Ok(request)
}

/// Choose a safe cut at a request or input boundary, retaining the pending input
/// and at least the latest completed step when there is no pending input.
pub(crate) fn checkpoint_cut(journal: &Session, budget: u32) -> Option<Seq> {
    let floor = journal.state().floor();
    let pending = journal.state().pending_input_start();
    let mut boundary = pending;
    let mut tokens = 0u32;
    for entry in journal
        .entries()
        .iter()
        .rev()
        .take_while(|entry| entry.seq > floor)
    {
        tokens = tokens.saturating_add(estimate_tokens(&entry.event));
        if pending.is_some_and(|seq| entry.seq > seq) {
            continue;
        }
        if !matches!(
            entry.event,
            Event::AssistantStart { .. } | Event::UserMessage { .. }
        ) {
            continue;
        }
        if boundary.is_some() && tokens > budget {
            break;
        }
        boundary = Some(entry.seq);
    }
    let boundary = boundary?;
    journal
        .entries()
        .iter()
        .any(|entry| {
            entry.seq >= floor
                && entry.seq < boundary
                && matches!(
                    entry.event,
                    Event::AssistantFinished {
                        status: super::Outcome::Completed,
                        ..
                    }
                )
        })
        .then_some(boundary)
}

/// Estimate the next request from the visible projection, not summary-model usage
/// or the size of base64-encoded images. This is a budget guard, not a tokenizer.
pub(crate) fn projected_tokens(request: &CompiledRequest) -> u32 {
    fn bytes(value: &Value) -> usize {
        match value {
            Value::Object(parts)
                if parts.get("type").and_then(Value::as_str) == Some("image_url") =>
            {
                4096 * 3
            }
            Value::Object(parts) => parts
                .iter()
                .map(|(key, part)| key.len().saturating_add(bytes(part)))
                .fold(0, usize::saturating_add),
            Value::Array(parts) => parts.iter().map(bytes).fold(0, usize::saturating_add),
            Value::String(text) => text.len(),
            _ => 8,
        }
    }
    let messages = request
        .messages
        .iter()
        .map(bytes)
        .fold(0, usize::saturating_add);
    let tools = request
        .tools
        .iter()
        .map(|tool| {
            tool.name
                .len()
                .saturating_add(tool.description.len())
                .saturating_add(bytes(&tool.parameters))
        })
        .fold(0, usize::saturating_add);
    (messages.saturating_add(tools) / 3).min(u32::MAX as usize) as u32
}

fn truncate_for_summary(messages: &mut [Value]) {
    for message in messages.iter_mut() {
        if message.get("role").and_then(Value::as_str) != Some("tool") {
            continue;
        }
        let Some(text) = message.get("content").and_then(Value::as_str) else {
            continue;
        };
        let length = text.chars().count();
        if length <= SUMMARY_TOOL_CHARS {
            continue;
        }
        let head: String = text.chars().take(SUMMARY_TOOL_CHARS).collect();
        message["content"] = json!(format!(
            "{head}\n[truncated for the summary: {} more characters]",
            length - SUMMARY_TOOL_CHARS
        ));
    }
}

/// Files the compacted region touched, derived from the tool calls in it.
///
/// A summary that says "edited the config" is much less useful than one that says which
/// file. Deriving the list from the journal (rather than asking the model to remember)
/// means it is exact even when the model forgets.
fn file_appendix(entries: &[Entry]) -> String {
    use std::collections::BTreeSet;

    // (assistant seq, call index) -> (tool name, path argument)
    let mut calls: std::collections::HashMap<(Seq, usize), (String, Option<String>)> =
        Default::default();
    for entry in entries {
        if let Event::AssistantEnd {
            assistant,
            calls: made,
            ..
        } = &entry.event
        {
            for (index, call) in made.iter().enumerate() {
                let path = call
                    .arguments
                    .get("path")
                    .and_then(Value::as_str)
                    .map(str::to_string);
                calls.insert((*assistant, index), (call.name.clone(), path));
            }
        }
    }

    let mut read: BTreeSet<std::path::PathBuf> = BTreeSet::new();
    let mut modified: BTreeSet<std::path::PathBuf> = BTreeSet::new();
    for entry in entries {
        let Event::ToolEnd { call, status, .. } = &entry.event else {
            continue;
        };
        if *status != super::ToolOutcome::Completed {
            continue;
        }
        let Some((name, Some(path))) = calls.get(&(call.assistant, call.index)) else {
            continue;
        };
        let path = std::path::PathBuf::from(path);
        match name.as_str() {
            "read" => {
                read.insert(path);
            }
            "write" | "edit" => {
                modified.insert(path);
            }
            _ => {}
        }
    }

    let mut out = String::new();
    if !read.is_empty() {
        out.push_str("<read-files>\n");
        for path in &read {
            out.push_str(&format!("- {}\n", path.display()));
        }
        out.push_str("</read-files>");
    }
    if !modified.is_empty() {
        if !out.is_empty() {
            out.push('\n');
        }
        out.push_str("<modified-files>\n");
        for path in &modified {
            out.push_str(&format!("- {}\n", path.display()));
        }
        out.push_str("</modified-files>");
    }
    out
}

/// Rough token count for one entry. Deliberately a heuristic: the authoritative number is
/// the provider's own `usage`, which `context_tokens` prefers whenever it exists.
pub fn estimate_tokens(event: &Event) -> u32 {
    let bytes = match event {
        Event::UserMessage { content, .. } => content_text_len(content),
        Event::AssistantFinished {
            text, reasoning, ..
        } => text.len().saturating_add(reasoning.len()),
        Event::AssistantDelta { text, .. }
        | Event::ThinkingDelta { text, .. }
        | Event::InstructionsChanged { text } => text.len(),
        Event::ToolEnd { content, .. } => content_text_len(content),
        Event::CompactionEnd { summary, .. } => summary.as_deref().map_or(0, str::len),
        _ => 0,
    };
    (bytes / 4) as u32
}

fn content_text_len(content: &[Content]) -> usize {
    content
        .iter()
        .map(|part| match part {
            Content::Text { text } => text.len(),
            // An image's token cost is dominated by its geometry, not its bytes; use a
            // fixed conservative estimate rather than pretending bytes are tokens.
            Content::Image { .. } => 4 * 1024,
        })
        .sum()
}

/// How big the next request would be, in tokens.
///
/// The last observed prompt size is the truth; before any usage has been reported (first
/// turn, or a provider that never sends usage) fall back to estimating the projection.
pub fn context_tokens(entries: &[Entry], floor: Seq) -> u32 {
    // What the next request will carry, as far as the journal can tell: everything from the
    // floor on. The provider's report is exact but one turn old, so using it alone lets a
    // turn push the next request past the window before anyone notices.
    let estimated: u32 = entries
        .iter()
        .filter(|entry| entry.seq >= floor)
        .map(|entry| estimate_tokens(&entry.event))
        .sum();
    let observed = entries.iter().rev().find_map(|entry| match &entry.event {
        Event::UsageReport { report, .. } => Some(report),
        _ => None,
    });
    let observed = observed.map_or(0, |report| {
        // Cached tokens are still part of the prompt; providers differ on whether they are
        // counted in `input_tokens`, so include both and never under-estimate.
        report.input_tokens.saturating_add(report.cache_read_tokens) as u32
    });
    estimated.max(observed)
}

/// Should the next request be preceded by a compaction?
pub fn should_compact(entries: &[Entry], floor: Seq, context_window: u32, limits: &Limits) -> bool {
    if context_window == 0 {
        return false;
    }
    let budget = context_window.saturating_sub(limits.reserve_tokens);
    context_tokens(entries, floor) > budget
}

/// Where the kept region should start.
///
/// The newest turn is always kept; older turns are added back while they still fit in
/// `keep_recent` tokens. A boundary is a `user.message`, which is a turn boundary by
/// definition, so the kept part never begins with an orphaned tool result.
///
/// Returns `None` when there would be nothing to summarise — compacting a conversation
/// that fits gains nothing and only loses detail.
pub fn keep_from(entries: &[Entry], floor: Seq, keep_recent: u32) -> Option<Seq> {
    // (boundary, tokens from that boundary to the end), newest first.
    let mut sizes: Vec<(Seq, u32)> = Vec::new();
    let mut running = 0u32;
    for entry in entries.iter().rev() {
        if entry.seq < floor {
            break;
        }
        running = running.saturating_add(estimate_tokens(&entry.event));
        if matches!(entry.event, Event::UserMessage { .. }) {
            sizes.push((entry.seq, running));
        }
    }
    let (mut chosen, _) = *sizes.first()?;
    for (boundary, size) in sizes.iter().skip(1) {
        if *size > keep_recent {
            break;
        }
        chosen = *boundary;
    }

    // Is there anything before the kept region worth keeping? A summary of nothing is
    // worse than no summary: it looks like history was preserved.
    let droppable = entries.iter().any(|entry| {
        entry.seq >= floor
            && entry.seq < chosen
            && matches!(
                entry.event,
                Event::UserMessage { .. }
                    | Event::AssistantDelta { .. }
                    | Event::AssistantFinished { .. }
                    | Event::ToolEnd { .. }
            )
    });
    droppable.then_some(chosen)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::{Call, CallRef, Effect, Finish, Outcome, ToolOutcome};

    fn entry(seq: u64, event: Event) -> Entry {
        Entry {
            seq,
            at: "2026-01-01T00:00:00.000Z".into(),
            event,
        }
    }

    fn call(name: &str, path: &str) -> Call {
        Call {
            name: name.into(),
            arguments: json!({ "path": path }),
            wire_id: format!("w-{name}"),
        }
    }

    fn tool_turn(assistant: u64, calls: Vec<Call>) -> Vec<Entry> {
        let mut entries = vec![entry(
            assistant,
            Event::AssistantEnd {
                assistant,
                status: Outcome::Completed,
                finish: Some(Finish::ToolCalls),
                calls: calls.clone(),
                response: Default::default(),
                elapsed_ms: None,
            },
        )];
        for (index, _) in calls.iter().enumerate() {
            entries.push(entry(
                assistant + 1 + index as u64,
                Event::ToolEnd {
                    call: CallRef { assistant, index },
                    status: ToolOutcome::Completed,
                    effect: Effect::Applied,
                    content: vec![crate::session::Content::text("ok")],
                    store: Default::default(),
                    elapsed_ms: None,
                },
            ));
        }
        entries
    }

    #[test]
    fn the_summary_names_the_files_the_region_touched() {
        let mut entries = tool_turn(1, vec![call("write", "hello.py")]);
        entries.extend(tool_turn(10, vec![call("read", "notes.txt")]));
        let appendix = file_appendix(&entries);
        assert!(
            appendix.contains("<modified-files>\n- hello.py"),
            "{appendix}"
        );
        assert!(appendix.contains("<read-files>\n- notes.txt"), "{appendix}");
    }

    #[test]
    fn a_region_without_file_tools_adds_no_appendix() {
        let entries = tool_turn(1, vec![call("bash", "x")]);
        assert_eq!(file_appendix(&entries), "");
    }

    #[test]
    fn long_tool_results_are_truncated_for_the_summary_only() {
        let long = "x".repeat(SUMMARY_TOOL_CHARS + 500);
        let mut messages = vec![
            json!({ "role": "tool", "tool_call_id": "w1", "content": long }),
            json!({ "role": "user", "content": [{ "type": "text", "text": long }] }),
        ];
        truncate_for_summary(&mut messages);
        let tool = messages[0]["content"].as_str().unwrap();
        assert!(
            tool.ends_with("[truncated for the summary: 500 more characters]"),
            "{}",
            &tool[tool.len() - 80..]
        );
        assert_eq!(
            messages[1]["content"][0]["text"].as_str().unwrap().len(),
            SUMMARY_TOOL_CHARS + 500,
            "user text is not the summariser's business to trim"
        );
    }
}
