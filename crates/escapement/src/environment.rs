//! Where tools actually run.
//!
//! v1 has exactly one implementation: a local workspace directory. The `Environment`
//! trait arrives with the docker backend; adding an abstraction with a single
//! implementation would only be a place to hide the interesting code.

use std::path::{Component, Path, PathBuf};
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
}

impl EnvSpec {
    pub fn local(root: impl Into<PathBuf>) -> Self {
        EnvSpec {
            root: root.into(),
            shell: "bash".to_string(),
        }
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
        std::fs::create_dir_all(&spec.root)
            .map_err(|error| Error::InvalidArgument(format!("workspace {}: {error}", spec.root.display())))?;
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

    /// Resolve a model-supplied path inside the workspace. `..` is normalized lexically
    /// so a path cannot escape even when the target does not exist yet.
    pub fn resolve(&self, raw: &str) -> Result<PathBuf> {
        if raw.trim().is_empty() {
            return Err(Error::InvalidArgument("empty path".into()));
        }
        let candidate = Path::new(raw);
        let joined = if candidate.is_absolute() {
            candidate.to_path_buf()
        } else {
            self.spec.root.join(candidate)
        };
        let mut normalized = PathBuf::new();
        for component in joined.components() {
            match component {
                Component::ParentDir => {
                    if !normalized.pop() {
                        return Err(Error::InvalidArgument(format!(
                            "path {raw:?} escapes the workspace"
                        )));
                    }
                }
                Component::CurDir => {}
                other => normalized.push(other),
            }
        }
        if !normalized.starts_with(&self.spec.root) {
            return Err(Error::InvalidArgument(format!(
                "path {raw:?} escapes the workspace"
            )));
        }
        Ok(normalized)
    }

    pub async fn read(&self, path: &str) -> Result<(PathBuf, Vec<u8>)> {
        let resolved = self.resolve(path)?;
        let bytes = tokio::fs::read(&resolved).await.map_err(|error| {
            Error::InvalidArgument(format!("read {path}: {error}"))
        })?;
        Ok((resolved, bytes))
    }

    pub async fn write(&self, path: &str, content: &str) -> Result<PathBuf> {
        let resolved = self.resolve(path)?;
        if let Some(parent) = resolved.parent() {
            tokio::fs::create_dir_all(parent).await.map_err(|error| {
                Error::InvalidArgument(format!("mkdir {}: {error}", parent.display()))
            })?;
        }
        tokio::fs::write(&resolved, content).await.map_err(|error| {
            Error::InvalidArgument(format!("write {path}: {error}"))
        })?;
        Ok(resolved)
    }

    pub async fn exec(
        &self,
        command: &str,
        timeout: Option<u64>,
        cancel: &Cancel,
    ) -> Result<ExecOutcome> {
        let started = Instant::now();
        let mut child = tokio::process::Command::new(&self.spec.shell)
            .arg("-c")
            .arg(command)
            .current_dir(&self.spec.root)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(|error| Error::InvalidArgument(format!("spawn shell: {error}")))?;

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
                    let _ = child.start_kill();
                    let _ = child.wait().await;
                    return Err(Error::Cancelled);
                }
                _ = async {
                    match deadline {
                        Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
                        None => std::future::pending().await,
                    }
                } => {
                    timed_out = true;
                    let _ = child.start_kill();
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

        let status = child.wait().await.map_err(|error| {
            Error::InvalidArgument(format!("wait shell: {error}"))
        })?;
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
