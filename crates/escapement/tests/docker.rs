//! Docker environment, exercised against the real daemon.
//!
//! These tests skip themselves when Docker (or the image) is unavailable, because a missing
//! container runtime is a property of the machine, not a defect in the code. They are still
//! the only way to know the exec/stream/cancel paths work at all.

use std::time::Duration;

use escapement::environment::{EnvSpec, Environment};
use escapement::provider::Cancel;

const IMAGE: &str = "busybox:1.36";

fn workspace(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("escapement-docker-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn docker_available() -> bool {
    std::process::Command::new("docker")
        .args(["image", "inspect", IMAGE])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}

macro_rules! require_docker {
    () => {
        if !docker_available() {
            eprintln!("skipping: docker image {IMAGE} is not available");
            return;
        }
    };
}

#[tokio::test]
async fn commands_run_inside_the_container_with_the_workspace_mounted() {
    require_docker!();
    let root = workspace("exec");
    let publish = root.join(".publish");
    let env = Environment::prepare(EnvSpec::docker(&root, IMAGE), &publish, Cancel::default())
        .await
        .unwrap();

    // The hostname inside is not the host's, so this proves we are in a container.
    let outcome = env
        .exec(
            "echo hello > note.txt && cat note.txt && pwd",
            None,
            &Cancel::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        outcome.output.trim(),
        "hello\n/workspace",
        "{:?}",
        outcome.output
    );
    assert_eq!(outcome.exit_code, 0);
    // The bind mount means the file is also visible on the host.
    assert_eq!(
        std::fs::read_to_string(root.join("note.txt")).unwrap(),
        "hello\n"
    );

    env.settle().await.unwrap();
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn files_round_trip_through_the_environment() {
    require_docker!();
    let root = workspace("files");
    let env = Environment::prepare(
        EnvSpec::docker(&root, IMAGE),
        root.join(".publish"),
        Cancel::default(),
    )
    .await
    .unwrap();

    let written = env
        .write("sub/hello.txt", "from the runtime\n")
        .await
        .unwrap();
    assert_eq!(written, std::path::Path::new("/workspace/sub/hello.txt"));
    let (_, bytes) = env.read("sub/hello.txt").await.unwrap();
    assert_eq!(bytes, b"from the runtime\n");

    // .. cannot climb out of the mount
    assert!(env.read("../../etc/passwd").await.is_err());

    // The container sees the same file.
    let outcome = env
        .exec("cat sub/hello.txt", None, &Cancel::default())
        .await
        .unwrap();
    assert_eq!(outcome.output, "from the runtime\n");

    env.settle().await.unwrap();
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn a_cancelled_command_kills_the_container_and_the_next_run_recreates_it() {
    require_docker!();
    let root = workspace("cancel");
    let env = Environment::prepare(
        EnvSpec::docker(&root, IMAGE),
        root.join(".publish"),
        Cancel::default(),
    )
    .await
    .unwrap();

    let cancel = Cancel::default();
    let waiter = cancel.clone();
    let task = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(400)).await;
        waiter.cancel();
    });
    let error = env
        .exec("sleep 30", Some(60), &cancel)
        .await
        .expect_err("the command must be interrupted");
    assert!(matches!(error, escapement::Error::Cancelled), "{error:?}");
    task.abort();

    // The environment heals itself rather than handing back a dead container.
    let outcome = env
        .exec("echo alive", None, &Cancel::default())
        .await
        .unwrap();
    assert_eq!(outcome.output.trim(), "alive");

    env.settle().await.unwrap();
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn a_timeout_is_reported_as_a_non_zero_exit_not_an_error() {
    require_docker!();
    let root = workspace("timeout");
    let env = Environment::prepare(
        EnvSpec::docker(&root, IMAGE),
        root.join(".publish"),
        Cancel::default(),
    )
    .await
    .unwrap();

    let outcome = env
        .exec("sleep 10", Some(1), &Cancel::default())
        .await
        .unwrap();
    assert_eq!(outcome.exit_code, -1, "a timeout is not a clean exit");

    env.settle().await.unwrap();
    let _ = std::fs::remove_dir_all(&root);
}
