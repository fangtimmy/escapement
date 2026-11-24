/// Structural limits. These are not policy knobs for callers to tune freely —
/// they bound what a single journal entry may contain, so replay stays cheap and a
/// malformed stream cannot wedge a session. Defaults follow pi's measured behaviour
/// where the two overlap (see docs/spec/core.md §4.4).
#[derive(Clone, Debug)]
pub struct Limits {
    /// One tool call's JSON arguments. Generous because a single call may carry a
    /// whole file or a batch payload; the entry limit still bounds the journal.
    pub max_arguments_bytes: usize,
    /// One assistant turn's total generated text plus reasoning.
    pub max_assistant_bytes: usize,
    /// Serialized size of a single journal entry (images included).
    pub max_entry_bytes: usize,
    /// One inline image, after normalization.
    pub max_image_bytes: usize,
    /// Long edge of one inline image, after normalization.
    pub max_image_dimension: u32,
    /// One compaction summary.
    pub max_summary_bytes: usize,
    /// One tool call's model-facing output.
    pub max_output_bytes: usize,
    /// Lines retained from one tool call's output.
    pub max_output_lines: usize,
    /// A compiled request body.
    pub max_request_bytes: usize,
    /// Compaction triggers when context usage exceeds `context_window - reserve_tokens`.
    pub reserve_tokens: u32,
    /// Recent tokens kept verbatim when compacting.
    pub keep_recent_tokens: u32,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_arguments_bytes: 1024 * 1024,
            max_assistant_bytes: 4 * 1024 * 1024,
            max_entry_bytes: 24 * 1024 * 1024,
            max_image_bytes: 4 * 1024 * 1024,
            max_image_dimension: 2000,
            max_summary_bytes: 256 * 1024,
            max_output_bytes: 50 * 1024,
            max_output_lines: 2000,
            max_request_bytes: 32 * 1024 * 1024,
            reserve_tokens: 16_384,
            keep_recent_tokens: 20_000,
        }
    }
}
