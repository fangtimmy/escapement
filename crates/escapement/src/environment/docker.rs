//! Docker environment: one long-lived toolbox container per agent.
//!
//! The container is a *tool host*, not an agent runtime: it runs `bash` commands and stores
//! files in a bind-mounted workspace. No journal, no credentials, no session files. If the
//! container disappears, the next run recreates it from the workspace on disk.
//!
//! Cancellation is coarse on purpose. Docker has no way to kill one `exec` without touching
//! the container, so a cancel stops the container: the runaway command dies, and the next run
//! starts a fresh one. Pretending we can interrupt a single process would be a lie the journal
//! then has to record.

use std::path::{Path, PathBuf};
use std::time::Instant;

use bollard::Docker;
use bollard::exec::{CreateExecOptions, StartExecResults};
use bollard::models::{ContainerCreateBody, HostConfig};
use bollard::query_parameters::{
    CreateContainerOptions, InspectContainerOptions, KillContainerOptions, RemoveContainerOptions,
    StartContainerOptions,
};
use futures_util::StreamExt;

use crate::environment::{EnvSpec, ExecOutcome};
use crate::provider::Cancel;
use crate::truncate::TailBuffer;
use crate::{Error, Result};

/// Where the workspace is mounted inside the container.
const WORKDIR: &str = "/workspace";

pub struct DockerEnvironment {
    docker: Docker,
    container: String,
    /// Host path of the workspace, bind-mounted at `/workspace`.
    root: PathBuf,
    image: String,
    publish_dir: PathBuf,
    /// Set when a cancel killed the container: the next exec must not reuse it.
    dead: std::sync::atomic::AtomicBool,
}

impl DockerEnvironment {
    pub async fn open(
        spec: EnvSpec,
        image: String,
        publish_dir: impl Into<PathBuf>,
        _cancel: Cancel,
    ) -> Result<DockerEnvironment> {
        std::fs::create_dir_all(&spec.root).map_err(|error| {
            Error::InvalidArgument(format!("workspace {}: {error}", spec.root.display()))
        })?;
        let root = spec.root.canonicalize().map_err(|error| {
            Error::InvalidArgument(format!("workspace {}: {error}", spec.root.display()))
        })?;
        let publish_dir = publish_dir.into();
        std::fs::create_dir_all(&publish_dir)?;
        let docker = Docker::connect_with_local_defaults()
            .map_err(|error| Error::InvalidArgument(format!("docker: {error}")))?;
        // Fail here, not on the first tool call: an unusable environment is a configuration
        // error and must reach the caller as one.
        docker
            .ping()
            .await
            .map_err(|error| Error::InvalidArgument(format!("docker daemon: {error}")))?;
        let container = container_name(&root);
        let env = DockerEnvironment {
            docker,
            container,
            root,
            image,
            publish_dir,
            dead: std::sync::atomic::AtomicBool::new(false),
        };
        env.ensure().await?;
        Ok(env)
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn container(&self) -> &str {
        &self.container
    }

    async fn ensure(&self) -> Result<()> {
        if self
            .docker
            .inspect_container(&self.container, None::<InspectContainerOptions>)
            .await
            .is_ok()
        {
            if !self.dead.load(std::sync::atomic::Ordering::Relaxed) {
                // A container that exists but is stopped still needs a start.
                self.docker
                    .start_container(&self.container, None::<StartContainerOptions>)
                    .await
                    .ok();
                return Ok(());
            }
            self.settle().await?;
        }
        let config = ContainerCreateBody {
            image: Some(self.image.clone()),
            // A universal keep-alive: `sleep infinity` is a GNU extension and busybox-class
            // images do not all have it.
            cmd: Some(vec![
                "sh".to_string(),
                "-c".to_string(),
                "while :; do sleep 3600; done".to_string(),
            ]),
            working_dir: Some(WORKDIR.to_string()),
            tty: Some(false),
            host_config: Some(HostConfig {
                binds: Some(vec![format!("{}:{WORKDIR}", self.root.display())]),
                auto_remove: Some(false),
                ..Default::default()
            }),
            ..Default::default()
        };
        self.docker
            .create_container(
                Some(CreateContainerOptions {
                    name: Some(self.container.clone()),
                    platform: String::new(),
                }),
                config,
            )
            .await
            .map_err(|error| {
                Error::InvalidArgument(format!("create container {}: {error}", self.image))
            })?;
        self.docker
            .start_container(&self.container, None::<StartContainerOptions>)
            .await
            .map_err(|error| Error::InvalidArgument(format!("start container: {error}")))?;
        Ok(())
    }

    fn resolve(&self, raw: &str) -> Result<PathBuf> {
        // Paths the model writes are container paths; resolve them against the container
        // root so `..` cannot climb out of the mount.
        crate::environment::resolve_within(Path::new(WORKDIR), raw)
    }

    fn host_path(&self, container_path: &Path) -> PathBuf {
        container_path
            .strip_prefix(WORKDIR)
            .map(|relative| self.root.join(relative))
            .unwrap_or_else(|_| self.root.clone())
    }

    pub async fn read(&self, path: &str) -> Result<(PathBuf, Vec<u8>)> {
        let resolved = self.resolve(path)?;
        let host = self.host_path(&resolved);
        // The workspace is a bind mount, so reading on the host reads the same bytes the
        // container sees — and avoids a tar round trip for the common case.
        let bytes = tokio::fs::read(&host)
            .await
            .map_err(|error| Error::InvalidArgument(format!("read {path}: {error}")))?;
        Ok((resolved, bytes))
    }

    pub async fn write(&self, path: &str, content: &str) -> Result<PathBuf> {
        let resolved = self.resolve(path)?;
        let host = self.host_path(&resolved);
        if let Some(parent) = host.parent() {
            tokio::fs::create_dir_all(parent).await.map_err(|error| {
                Error::InvalidArgument(format!("mkdir {}: {error}", parent.display()))
            })?;
        }
        tokio::fs::write(&host, content)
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
        self.ensure().await?;
        let started = Instant::now();
        let exec = self
            .docker
            .create_exec(
                &self.container,
                CreateExecOptions {
                    cmd: Some(vec![
                        "sh".to_string(),
                        "-c".to_string(),
                        command.to_string(),
                    ]),
                    working_dir: Some(WORKDIR.to_string()),
                    attach_stdout: Some(true),
                    attach_stderr: Some(true),
                    ..Default::default()
                },
            )
            .await
            .map_err(|error| Error::InvalidArgument(format!("docker exec: {error}")))?;

        let mut buffer = TailBuffer::new(64 * 1024);
        let mut cancelled = false;
        let mut timed_out = false;
        let deadline = timeout.map(|secs| started + std::time::Duration::from_secs(secs.max(1)));

        let output = self
            .docker
            .start_exec(&exec.id, None)
            .await
            .map_err(|error| Error::InvalidArgument(format!("docker exec: {error}")))?;
        if let StartExecResults::Attached { output: stream, .. } = output {
            let mut stream = stream;
            loop {
                let next = tokio::select! {
                    biased;
                    _ = cancel.wait() => {
                        cancelled = true;
                        break;
                    }
                    _ = async {
                        match deadline {
                            Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
                            None => std::future::pending().await,
                        }
                    } => {
                        timed_out = true;
                        break;
                    }
                    next = stream.next() => next,
                };
                match next {
                    Some(Ok(chunk)) => buffer.push(&chunk.to_string().into_bytes()),
                    Some(Err(error)) => {
                        return Err(Error::InvalidArgument(format!(
                            "docker exec stream: {error}"
                        )));
                    }
                    None => break,
                }
            }
        }

        if cancelled || timed_out {
            // Docker cannot kill one exec; stopping the container is the honest hammer.
            self.dead.store(true, std::sync::atomic::Ordering::Relaxed);
            let _ = self
                .docker
                .kill_container(
                    &self.container,
                    Some(KillContainerOptions {
                        signal: "SIGKILL".into(),
                    }),
                )
                .await;
            if cancelled {
                return Err(Error::Cancelled);
            }
        }

        let exit_code = match self.docker.inspect_exec(&exec.id).await {
            Ok(info) => info.exit_code.unwrap_or(-1) as i32,
            Err(_) => -1,
        };
        let elapsed_ms = started.elapsed().as_millis() as u64;
        let exit_code = if timed_out { -1 } else { exit_code };
        let tail = buffer.tail_text();
        let truncated = crate::truncate::tail(&tail, 2000, 50 * 1024);
        let spilled = if truncated.truncated {
            Some(self.spill(&tail, elapsed_ms)?)
        } else {
            None
        };
        Ok(ExecOutcome {
            output: truncated.content,
            truncated: truncated.truncated,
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

    /// Remove the container. The workspace on disk is not touched: it is the durable half.
    pub async fn settle(&self) -> Result<()> {
        self.docker
            .remove_container(
                &self.container,
                Some(RemoveContainerOptions {
                    force: true,
                    ..Default::default()
                }),
            )
            .await
            .or_else(|error| {
                // Already gone is the outcome we wanted.
                if error.to_string().contains("No such container") {
                    Ok(())
                } else {
                    Err(Error::InvalidArgument(format!("remove container: {error}")))
                }
            })?;
        self.dead.store(false, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }
}

fn container_name(root: &Path) -> String {
    // Derived from the workspace, so two daemons sharing a data dir converge instead of
    // fighting over names.
    let digest = crate::provider::snapshot_hash(
        &root.display().to_string(),
        "container",
        "escapement",
        &serde_json::Value::Null,
    );
    format!("escapement-{}", &digest[..16])
}
