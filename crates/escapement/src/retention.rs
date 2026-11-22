//! Housekeeping for things that are *not* facts.
//!
//! Spilled tool output (`tool-output/<session>/<seq>.log`) exists so a human can read what a
//! truncated result actually said. It is never a source of truth: the journal holds the
//! truncated text and the path, and a missing file only costs convenience. So it is the one
//! thing in the data directory that is safe to delete on a schedule.

use std::path::Path;
use std::time::{Duration, SystemTime};

use crate::Result;

/// Delete spill files older than `retention_days`. `0` disables sweeping.
///
/// Returns how many files were removed. Errors are per-file and collected, not fatal: a file
/// that cannot be removed must not stop the daemon from starting.
pub fn sweep_spills(data_dir: &Path, retention_days: u64) -> (usize, Vec<String>) {
    let mut removed = 0;
    let mut errors = Vec::new();
    if retention_days == 0 {
        return (removed, errors);
    }
    let root = data_dir.join("tool-output");
    let Ok(sessions) = std::fs::read_dir(&root) else {
        return (removed, errors);
    };
    let cutoff = SystemTime::now()
        .checked_sub(Duration::from_secs(retention_days * 24 * 60 * 60))
        .unwrap_or(SystemTime::UNIX_EPOCH);
    for session in sessions.flatten() {
        let Ok(files) = std::fs::read_dir(session.path()) else {
            continue;
        };
        for file in files.flatten() {
            let path = file.path();
            if !path.is_file() {
                continue;
            }
            let old = file
                .metadata()
                .and_then(|metadata| metadata.modified())
                .map(|modified| modified < cutoff)
                .unwrap_or(false);
            if !old {
                continue;
            }
            match std::fs::remove_file(&path) {
                Ok(()) => removed += 1,
                Err(error) => errors.push(format!("{}: {error}", path.display())),
            }
        }
        // An empty session directory is noise; removing it is not data loss.
        let empty = std::fs::read_dir(session.path())
            .map(|mut entries| entries.next().is_none())
            .unwrap_or(false);
        if empty {
            let _ = std::fs::remove_dir(session.path());
        }
    }
    (removed, errors)
}

/// Drop a session's journal. Used by `DELETE /agents/{id}?purge_session=true`.
///
/// This is the only operation in the runtime that destroys history, which is why it is
/// explicit, off by default, and not reachable from a run.
pub fn purge_session(store: &crate::Store, agent_id: &str, session_id: &str) -> Result<()> {
    store.purge_session(agent_id, session_id)
}
