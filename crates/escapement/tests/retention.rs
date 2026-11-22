//! Housekeeping: the only two things the runtime is allowed to delete.

use std::path::Path;

use escapement::retention::{purge_session, sweep_spills};
use escapement::{Limits, Store};

fn temp_dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "escapement-retention-{}-{name}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn age(path: &Path, days: u64) {
    let spec = format!("-{} days", days + 1);
    let status = std::process::Command::new("touch")
        .args(["-d", &spec])
        .arg(path)
        .status()
        .unwrap();
    assert!(status.success());
}

#[test]
fn old_spills_go_and_fresh_ones_stay() {
    let dir = temp_dir("sweep");
    let session = dir.join("tool-output").join("se_1");
    std::fs::create_dir_all(&session).unwrap();
    let old = session.join("1.log");
    let fresh = session.join("2.log");
    std::fs::write(&old, "old").unwrap();
    std::fs::write(&fresh, "fresh").unwrap();
    age(&old, 40);

    let (removed, errors) = sweep_spills(&dir, 30);
    assert_eq!(removed, 1, "{errors:?}");
    assert!(!old.exists());
    assert!(fresh.exists());

    // An empty session directory goes too.
    std::fs::remove_file(&fresh).unwrap();
    let (_, _) = sweep_spills(&dir, 30);
    assert!(!session.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_retention_of_zero_keeps_everything() {
    let dir = temp_dir("keep");
    let session = dir.join("tool-output").join("se_1");
    std::fs::create_dir_all(&session).unwrap();
    let old = session.join("1.log");
    std::fs::write(&old, "old").unwrap();
    age(&old, 400);

    let (removed, _) = sweep_spills(&dir, 0);
    assert_eq!(removed, 0);
    assert!(old.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn purging_a_session_removes_its_journal_but_not_the_agent() {
    let store = Store::in_memory().unwrap();
    let limits = Limits::default();
    let at = escapement::runtime::now();
    store
        .insert_session("se_1", "ag_1", escapement::session::FORMAT_VERSION, &at)
        .unwrap();
    let session = escapement::Session::create("se_1", "/work", &at, limits).unwrap();
    for entry in session.entries() {
        store.append_entry("se_1", entry).unwrap();
    }
    let agent = escapement::store::AgentRow {
        id: "ag_1".into(),
        name: "a".into(),
        cwd: "/work".into(),
        env: serde_json::json!({ "kind": "local" }),
        session_id: "se_1".into(),
        status: "idle".into(),
        created_at: at.clone(),
        updated_at: at,
        preview: None,
        usage: Default::default(),
    };
    store.insert_agent(&agent).unwrap();

    assert_eq!(store.last_seq("se_1").unwrap(), 0);
    purge_session(&store, "ag_1", "se_1").unwrap();
    assert!(store.all_entries("se_1").unwrap().is_empty());
    assert_eq!(store.agent_of_session("se_1").unwrap(), None);
    // Deleting history does not delete the agent record itself.
    assert!(store.get_agent("ag_1").unwrap().is_some());
}
