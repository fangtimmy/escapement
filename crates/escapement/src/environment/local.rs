//! Where tools actually run.
//!
//! v1 has exactly one implementation: a local workspace directory. The `Environment`
//! trait arrives with the docker backend; adding an abstraction with a single
//! implementation would only be a place to hide the interesting code.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use tokio::io::AsyncReadExt;

use crate::provider::Cancel;
use crate::truncate::TailBuffer;
use crate::{Error, Result};

#[derive(Clone, Debug)]
pub struct EnvSpec {
    /// Workspace root. Everything the agent touches must resolve inside it.
    pub root: PathBuf,
    /// Shell used for `bash`.
    pub shell: String,
    /// `Some(image)` ⇒ run in a container from that image instead of on this machine.
    pub docker_image: Option<String>,
    /// Extra trees the built-in file tools may touch beyond `root`. `bash` ignores this:
    /// a shell is not a sandbox, and pretending otherwise would be a lie the journal has
    /// to keep.
    pub access: Access,
}

/// Granted roots for `read`/`write`/`edit`, as `(path, may_write)` pairs.
///
/// The workspace root is always readable and writable; these extend it without
/// moving it, so a worker can read the shared tree while still writing its own
/// directory by default.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Access {
    pub read: Vec<PathBuf>,
    pub write: Vec<PathBuf>,
}

impl Access {
    pub fn is_empty(&self) -> bool {
        self.read.is_empty() && self.write.is_empty()
    }
}

impl EnvSpec {
    pub fn local(root: impl Into<PathBuf>) -> Self {
        EnvSpec {
            root: root.into(),
            shell: "bash".to_string(),
            docker_image: None,
            access: Access::default(),
        }
    }

    pub fn docker(root: impl Into<PathBuf>, image: impl Into<String>) -> Self {
        EnvSpec {
            root: root.into(),
            shell: "sh".to_string(),
            docker_image: Some(image.into()),
            access: Access::default(),
        }
    }

    pub fn with_access(mut self, access: Access) -> Self {
        self.access = access;
        self
    }
}

#[derive(Clone, Debug)]
pub struct ExecOutcome {
    pub output: String,
    pub truncated: bool,
    pub exit_code: i32,
    pub elapsed_ms: u64,
    /// Full captured output when the model-facing text was truncated.
    pub full_output_path: Option<String>,
}

pub struct LocalEnvironment {
    spec: EnvSpec,
    publish_dir: PathBuf,
}

impl LocalEnvironment {
    pub fn new(spec: EnvSpec, publish_dir: impl Into<PathBuf>) -> Result<Self> {
        // Create before canonicalizing: a fresh workspace has no canonical path yet, and
        // a missing workspace must not be able to fail a run.
        std::fs::create_dir_all(&spec.root).map_err(|error| {
            Error::InvalidArgument(format!("workspace {}: {error}", spec.root.display()))
        })?;
        let root = spec.root.canonicalize().map_err(|error| {
            Error::InvalidArgument(format!("workspace {}: {error}", spec.root.display()))
        })?;
        let publish_dir = publish_dir.into();
        std::fs::create_dir_all(&publish_dir)?;
        Ok(LocalEnvironment {
            spec: EnvSpec { root, ..spec },
            publish_dir,
        })
    }

    pub fn root(&self) -> &Path {
        &self.spec.root
    }

    /// Resolve a model-supplied path for reading: the workspace plus read grants.
    pub fn resolve_read(&self, raw: &str) -> Result<PathBuf> {
        super::resolve_in(&self.spec.root, &self.spec.access.read, raw, "readable")
    }

    /// Resolve a model-supplied path for writing: the workspace plus write grants.
    pub fn resolve_write(&self, raw: &str) -> Result<PathBuf> {
        super::resolve_in(&self.spec.root, &self.spec.access.write, raw, "writable")
    }

    pub async fn read(&self, path: &str) -> Result<(PathBuf, Vec<u8>)> {
        let resolved = self.resolve_read(path)?;
        let bytes = tokio::fs::read(&resolved)
            .await
            .map_err(|error| Error::InvalidArgument(format!("read {path}: {error}")))?;
        Ok((resolved, bytes))
    }

    pub async fn write(&self, path: &str, content: &str) -> Result<PathBuf> {
        let resolved = self.resolve_write(path)?;
        if let Some(parent) = resolved.parent() {
            tokio::fs::create_dir_all(parent).await.map_err(|error| {
                Error::InvalidArgument(format!("mkdir {}: {error}", parent.display()))
            })?;
        }
        tokio::fs::write(&resolved, content)
            .await
            .map_err(|error| Error::InvalidArgument(format!("write {path}: {error}")))?;
        Ok(resolved)
    }

    pub async fn exec(
        &self,
        command: &str,
        timeout: Option<u64>,
        cancel: &Cancel,
    ) -> Result<ExecOutcome> {
        let started = Instant::now();
        let mut shell = tokio::process::Command::new(&self.spec.shell);
        shell
            .arg("-c")
            .arg(command)
            .current_dir(&self.spec.root)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        // A shell's children do not share its pid. Put the whole command in its own
        // process group so cancellation and timeouts can kill `sleep`, pipelines and
        // background jobs too, not just the shell that spawned them.
        #[cfg(unix)]
        shell.process_group(0);
        let mut child = shell
            .spawn()
            .map_err(|error| Error::InvalidArgument(format!("spawn shell: {error}")))?;
        // `kill_on_drop` only kills the shell. This guard kills the whole group even
        // when the future is dropped by a caller that is unwinding (for example, a
        // codemode script cancelled while a nested `bash` call is still running).
        #[cfg(unix)]
        let mut group = child.id().map(ProcessGroup::new);

        let mut stdout = child.stdout.take().expect("piped stdout");
        let mut stderr = child.stderr.take().expect("piped stderr");
        // Bounded memory: keep a tail window, count the rest.
        let mut buffer = TailBuffer::new(64 * 1024);
        let mut out_chunk = [0u8; 8192];
        let mut err_chunk = [0u8; 8192];
        let mut out_done = false;
        let mut err_done = false;
        let deadline = timeout.map(|secs| started + Duration::from_secs(secs.max(1)));
        let mut timed_out = false;

        loop {
            if out_done && err_done {
                break;
            }
            tokio::select! {
                biased;
                _ = cancel.wait() => {
                    kill_tree(&mut child);
                    let _ = child.wait().await;
                    #[cfg(unix)]
                    if let Some(group) = group.as_mut() {
                        group.disarm();
                    }
                    return Err(Error::Cancelled);
                }
                _ = async {
                    match deadline {
                        Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
                        None => std::future::pending().await,
                    }
                } => {
                    timed_out = true;
                    kill_tree(&mut child);
                    break;
                }
                result = stdout.read(&mut out_chunk), if !out_done => {
                    match result {
                        Ok(0) => out_done = true,
                        Ok(read) => buffer.push(&out_chunk[..read]),
                        Err(_) => out_done = true,
                    }
                }
                result = stderr.read(&mut err_chunk), if !err_done => {
                    match result {
                        Ok(0) => err_done = true,
                        Ok(read) => buffer.push(&err_chunk[..read]),
                        Err(_) => err_done = true,
                    }
                }
            }
        }

        let waited = child.wait().await;
        #[cfg(unix)]
        if let Some(group) = group.as_mut() {
            group.disarm();
        }
        let status =
            waited.map_err(|error| Error::InvalidArgument(format!("wait shell: {error}")))?;
        let elapsed_ms = started.elapsed().as_millis() as u64;
        let exit_code = if timed_out {
            -1
        } else {
            status.code().unwrap_or(-1)
        };
        let tail = buffer.tail_text();
        let output = crate::truncate::tail(&tail, 2000, 50 * 1024);
        let spilled = if output.truncated {
            Some(self.spill(&tail, elapsed_ms)?)
        } else {
            None
        };
        Ok(ExecOutcome {
            output: output.content,
            truncated: output.truncated,
            exit_code,
            elapsed_ms,
            full_output_path: spilled,
        })
    }

    fn spill(&self, text: &str, stamp: u64) -> Result<String> {
        let path = self
            .publish_dir
            .join(format!("tool-output-{stamp}-{}.log", std::process::id()));
        std::fs::write(&path, text)?;
        Ok(path.display().to_string())
    }
}

/// Kills the process group when dropped, unless the child was already reaped and the
/// guard was disarmed. This is what makes `kill_on_drop` cover grandchildren too.
#[cfg(unix)]
struct ProcessGroup(Option<i32>);

#[cfg(unix)]
impl ProcessGroup {
    fn new(pid: u32) -> Self {
        ProcessGroup(Some(pid as i32))
    }

    fn disarm(&mut self) {
        self.0 = None;
    }
}

#[cfg(unix)]
impl Drop for ProcessGroup {
    fn drop(&mut self) {
        if let Some(pid) = self.0 {
            // SAFETY: same as `kill_tree`; a negative pid targets the group.
            unsafe {
                libc::kill(-pid, libc::SIGKILL);
            }
        }
    }
}

/// Kill the command and everything in its process group. On non-Unix systems we can
/// only kill the direct child; Docker cancels by killing the container instead.
fn kill_tree(child: &mut tokio::process::Child) {
    #[cfg(unix)]
    if let Some(pid) = child.id() {
        // SAFETY: `kill` is a plain syscall; a negative pid targets the process group
        // created by `process_group(0)`. The pid is still ours at this point; if the
        // shell already exited the call is a harmless ESRCH.
        unsafe {
            libc::kill(-(pid as i32), libc::SIGKILL);
        }
    }
    let _ = child.start_kill();
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancellation_kills_background_children_too() {
        let root = std::env::temp_dir().join(format!("escapement-kill-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let env = LocalEnvironment::new(EnvSpec::local(root.join("ws")), root.join("out")).unwrap();
        let pid_path = root.join("child.pid");
        let command = format!("sleep 30 & echo $! > {}; wait", pid_path.display());
        let cancel = Cancel::default();
        let worker_cancel = cancel.clone();
        let handle = tokio::spawn(async move { env.exec(&command, None, &worker_cancel).await });

        let mut child = None;
        for _ in 0..100 {
            if let Ok(text) = std::fs::read_to_string(&pid_path)
                && let Ok(pid) = text.trim().parse::<i32>()
            {
                child = Some(pid);
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let child = child.expect("background child wrote its pid");

        cancel.cancel();
        assert!(matches!(handle.await.unwrap(), Err(Error::Cancelled)));
        tokio::time::sleep(Duration::from_millis(300)).await;
        // SIGKILL makes the child disappear; signal 0 only probes for existence.
        let alive = unsafe { libc::kill(child, 0) } == 0;
        assert!(!alive, "background child {child} survived cancellation");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn grants_extend_reads_but_not_writes() {
        let root = std::env::temp_dir().join(format!("escapement-access-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let shared = root.join("shared");
        let workspace = root.join("ws");
        std::fs::create_dir_all(&shared).unwrap();
        std::fs::create_dir_all(&workspace).unwrap();
        std::fs::write(shared.join("shared.txt"), b"hello").unwrap();
        let env = LocalEnvironment::new(
            EnvSpec::local(&workspace).with_access(Access {
                read: vec![shared.clone()],
                write: Vec::new(),
            }),
            root.join("out"),
        )
        .unwrap();

        let (_, bytes) = env.read("../shared/shared.txt").await.unwrap();
        assert_eq!(bytes, b"hello");
        let error = env.write("../shared/new.txt", "x").await.unwrap_err();
        assert!(
            format!("{error}").contains("escapes the workspace"),
            "{error}"
        );
        assert!(!shared.join("new.txt").exists());

        let _ = std::fs::remove_dir_all(&root);
    }
}
