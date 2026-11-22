//! Compaction: turning history into a handover note before the context window closes.
//!
//! Two decisions shape this module:
//!
//! 1. The summary is a journal fact (`context.compaction.end{summary}`), and the compile
//!    step replaces everything before `keep_from` with it. Nothing about compaction is
//!    hidden in memory, so a replay produces the same prompt the model saw.
//! 2. We only snap to a turn boundary, never mid-turn: a summary that cuts a tool batch
//!    in half would make the next request structurally invalid.

use serde_json::json;

use super::compile::compile;
use super::{Capabilities, CompiledRequest, Content, Entry, Event, Seq, State};
use crate::limits::Limits;
use crate::Result;

/// The summariser's instructions. Fixed on purpose: the shape of a summary is part of the
/// journal's meaning — it is what a later turn sees in place of history — so it is not a
/// per-agent prompt the business layer gets to renegotiate.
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

/// Build the request that produces a summary for `[floor, keep_from)`.
///
/// The recent turns are deliberately excluded: we compact precisely because the context no
/// longer fits, so sending it again would fail the same way. An earlier summary is included
/// by `compile`, which is what makes compaction chain instead of forgetting.
pub fn compile_compaction(
    entries: &[Entry],
    state: &State,
    keep_from: Seq,
    capabilities: Capabilities,
    limits: &Limits,
) -> Result<CompiledRequest> {
    let cut = entries
        .iter()
        .position(|entry| entry.seq >= keep_from)
        .unwrap_or(entries.len());
    let mut compiled = compile(
        &entries[..cut],
        state,
        capabilities,
        (limits.max_summary_bytes / 4) as u32,
        limits,
    )?;
    compiled.messages[0] = json!({ "role": "system", "content": SUMMARIZER });
    compiled.messages.push(json!({
        "role": "user",
        "content": [{ "type": "text", "text": INSTRUCTION }],
    }));
    // A summariser must not call tools: a tool call here would be an effect nobody asked
    // for, in a turn whose only job is to write text.
    compiled.tools.clear();
    Ok(compiled)
}

/// Rough token count for one entry. Deliberately a heuristic: the authoritative number is
/// the provider's own `usage`, which `context_tokens` prefers whenever it exists.
pub fn estimate_tokens(event: &Event) -> u32 {
    let bytes = match event {
        Event::UserMessage { content, .. } => content_text_len(content),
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
    let observed = entries.iter().rev().find_map(|entry| match &entry.event {
        Event::UsageReport { report, .. } => Some(report),
        _ => None,
    });
    if let Some(report) = observed {
        // Cached tokens are still part of the prompt; providers differ on whether they are
        // counted in `input_tokens`, so include both and never under-estimate.
        return report
            .input_tokens
            .saturating_add(report.cache_read_tokens) as u32;
    }
    entries
        .iter()
        .filter(|entry| entry.seq >= floor)
        .map(|entry| estimate_tokens(&entry.event))
        .sum()
}

/// Should the next request be preceded by a compaction?
pub fn should_compact(
    entries: &[Entry],
    floor: Seq,
    context_window: u32,
    limits: &Limits,
) -> bool {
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
                    | Event::ToolEnd { .. }
            )
    });
    droppable.then_some(chosen)
}
