//! Tool-output truncation.
//!
//! Two independent limits — lines and bytes — and whichever is hit first wins. Whole
//! lines only, because a half line is worse than no line: it looks valid and is not.
//! `read` keeps the head (so `offset` can continue), `bash` keeps the tail (so the error
//! is still visible).

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TruncatedBy {
    Lines,
    Bytes,
}

#[derive(Clone, Debug)]
pub struct Truncated {
    pub content: String,
    pub truncated: bool,
    pub truncated_by: Option<TruncatedBy>,
    pub total_lines: usize,
    pub total_bytes: usize,
    pub output_lines: usize,
    pub output_bytes: usize,
    /// The retained window ends inside one line that is itself over the byte limit.
    pub last_line_partial: bool,
    /// The very first line is longer than the byte limit, so nothing could be kept.
    pub first_line_exceeds: bool,
}

fn split_lines(content: &str) -> Vec<&str> {
    let mut lines: Vec<&str> = content.split('\n').collect();
    if content.ends_with('\n') {
        lines.pop();
    }
    lines
}

/// Keep the beginning of the text.
pub fn head(content: &str, max_lines: usize, max_bytes: usize) -> Truncated {
    let lines = split_lines(content);
    let total_bytes = content.len();
    if lines.len() <= max_lines && total_bytes <= max_bytes {
        return Truncated {
            content: content.to_string(),
            truncated: false,
            truncated_by: None,
            total_lines: lines.len(),
            total_bytes,
            output_lines: lines.len(),
            output_bytes: total_bytes,
            last_line_partial: false,
            first_line_exceeds: false,
        };
    }
    if lines.first().is_some_and(|line| line.len() > max_bytes) {
        return Truncated {
            content: String::new(),
            truncated: true,
            truncated_by: Some(TruncatedBy::Bytes),
            total_lines: lines.len(),
            total_bytes,
            output_lines: 0,
            output_bytes: 0,
            last_line_partial: false,
            first_line_exceeds: true,
        };
    }
    let mut kept = Vec::new();
    let mut bytes = 0;
    let mut by = TruncatedBy::Lines;
    for (index, line) in lines.iter().enumerate() {
        if index >= max_lines {
            by = TruncatedBy::Lines;
            break;
        }
        let extra = line.len() + usize::from(index > 0);
        if bytes + extra > max_bytes {
            by = TruncatedBy::Bytes;
            break;
        }
        kept.push(*line);
        bytes += extra;
    }
    let kept_text = kept.join("\n");
    let output_bytes = kept_text.len();
    Truncated {
        content: kept_text,
        truncated: true,
        truncated_by: Some(by),
        total_lines: lines.len(),
        total_bytes,
        output_lines: kept.len(),
        output_bytes,
        last_line_partial: false,
        first_line_exceeds: false,
    }
}

/// Keep the end of the text.
pub fn tail(content: &str, max_lines: usize, max_bytes: usize) -> Truncated {
    let lines = split_lines(content);
    let total_bytes = content.len();
    if lines.len() <= max_lines && total_bytes <= max_bytes {
        return Truncated {
            content: content.to_string(),
            truncated: false,
            truncated_by: None,
            total_lines: lines.len(),
            total_bytes,
            output_lines: lines.len(),
            output_bytes: total_bytes,
            last_line_partial: false,
            first_line_exceeds: false,
        };
    }
    let mut kept: Vec<&str> = Vec::new();
    let mut bytes = 0;
    let mut by = TruncatedBy::Lines;
    for line in lines.iter().rev() {
        if kept.len() >= max_lines {
            by = TruncatedBy::Lines;
            break;
        }
        let extra = line.len() + usize::from(!kept.is_empty());
        if bytes + extra > max_bytes {
            by = TruncatedBy::Bytes;
            break;
        }
        kept.push(line);
        bytes += extra;
    }
    if kept.is_empty()
        && let Some(last) = lines.last()
    {
        // One line longer than the whole budget: show its end, and say so.
        let start = last.len().saturating_sub(max_bytes);
        let content = last[start..].to_string();
        return Truncated {
            output_bytes: content.len(),
            content,
            truncated: true,
            truncated_by: Some(TruncatedBy::Bytes),
            total_lines: lines.len(),
            total_bytes,
            output_lines: 1,
            last_line_partial: true,
            first_line_exceeds: false,
        };
    }
    kept.reverse();
    let kept_text = kept.join("\n");
    let output_bytes = kept_text.len();
    Truncated {
        content: kept_text,
        truncated: true,
        truncated_by: Some(by),
        total_lines: lines.len(),
        total_bytes,
        output_lines: kept.len(),
        output_bytes,
        last_line_partial: false,
        first_line_exceeds: false,
    }
}

/// Streaming output accumulator with bounded memory: keeps a tail window and counts
/// everything that went by, so the note can tell the truth about what was dropped.
pub struct TailBuffer {
    max_bytes: usize,
    keep: Vec<u8>,
    pub total_bytes: usize,
    pub total_newlines: usize,
}

impl TailBuffer {
    pub fn new(max_bytes: usize) -> Self {
        TailBuffer {
            max_bytes: max_bytes.max(1),
            keep: Vec::new(),
            total_bytes: 0,
            total_newlines: 0,
        }
    }

    pub fn push(&mut self, chunk: &[u8]) {
        self.total_bytes += chunk.len();
        self.total_newlines += chunk.iter().filter(|byte| **byte == b'\n').count();
        self.keep.extend_from_slice(chunk);
        let keep_limit = self.max_bytes * 2;
        if self.keep.len() > keep_limit {
            let excess = self.keep.len() - keep_limit;
            self.keep.drain(..excess);
        }
    }

    /// Total lines seen, counting a final line without a trailing newline.
    pub fn total_lines(&self) -> usize {
        if self.total_bytes == 0 {
            0
        } else if self.keep.last() == Some(&b'\n') {
            self.total_newlines
        } else {
            self.total_newlines + 1
        }
    }

    pub fn tail_text(&self) -> String {
        String::from_utf8_lossy(&self.keep).into_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_content_is_untouched() {
        let out = head("a\nb\n", 10, 1024);
        assert!(!out.truncated);
        assert_eq!(out.content, "a\nb\n");
    }

    #[test]
    fn head_keeps_whole_lines() {
        let content = "one\ntwo\nthree\nfour\n";
        let out = head(content, 2, 1024);
        assert!(out.truncated);
        assert_eq!(out.content, "one\ntwo");
        assert_eq!(out.output_lines, 2);
        assert_eq!(out.total_lines, 4);
    }

    #[test]
    fn byte_limit_wins_before_the_line_limit() {
        let content = "aaaa\nbbbb\ncccc\n";
        let out = head(content, 100, 8);
        assert_eq!(out.content, "aaaa");
        assert_eq!(out.truncated_by, Some(TruncatedBy::Bytes));
    }

    #[test]
    fn an_over_long_first_line_yields_nothing() {
        let content = &"x".repeat(100);
        let out = head(content, 10, 10);
        assert!(out.first_line_exceeds);
        assert_eq!(out.content, "");
    }

    #[test]
    fn tail_keeps_the_end() {
        let content = "one\ntwo\nthree\nfour\n";
        let out = tail(content, 2, 1024);
        assert_eq!(out.content, "three\nfour");
        assert_eq!(out.total_lines, 4);
    }

    #[test]
    fn tail_of_one_huge_line_is_partial_and_says_so() {
        let content = &"y".repeat(100);
        let out = tail(content, 10, 10);
        assert!(out.last_line_partial);
        assert_eq!(out.content.len(), 10);
    }

    #[test]
    fn tail_buffer_counts_everything_it_drops() {
        let mut buffer = TailBuffer::new(4);
        buffer.push(b"aaaa\nbbbb\ncccc\n");
        assert_eq!(buffer.total_bytes, 15);
        assert_eq!(buffer.total_lines(), 3);
        assert!(buffer.tail_text().ends_with("cccc\n"));
        assert!(buffer.tail_text().len() <= 16);
    }
}
