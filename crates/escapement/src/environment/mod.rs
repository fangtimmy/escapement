//! Where tools actually run.
//!
//! Two implementations, one enum:
//!
//! | variant | shape |
//! |---|---|
//! | `local` | a workspace directory and child processes on this machine |
//! | `docker` | a long-lived toolbox container; `bash` goes through `exec`, files through the archive API |
//!
//! Why an enum instead of `dyn Environment`: nothing needs dynamic dispatch yet, and an enum
//! keeps `async fn` usable without `async_trait` or boxed futures. The variants still share
//! the exact same method set, so turning this into a trait when the remote environment
//! (spec §13) lands is mechanical.
//!
//! Invariants that outrank the implementation:
//!
//! 1. The journal, model calls and tool routing stay in the core process. Only commands and
//!    files cross into an environment.
//! 2. Session files never enter an environment — the workspace is what an agent gets.
//! 3. No long-lived credentials live inside an environment.

mod docker;
mod local;

pub use docker::DockerEnvironment;
pub use local::{Access, EnvSpec, ExecOutcome, LocalEnvironment};

use std::path::{Component, Path, PathBuf};

use crate::provider::Cancel;
use crate::{Error, Result};

pub enum Environment {
    Local(LocalEnvironment),
    Docker(DockerEnvironment),
}

impl Environment {
    /// Prepare an environment for one agent. `publish_dir` is where spilled tool output goes;
    /// a container never writes to it.
    pub async fn prepare(
        spec: EnvSpec,
        publish_dir: impl Into<PathBuf>,
        cancels: Cancel,
    ) -> Result<Environment> {
        match spec.docker_image.clone() {
            None => Ok(Environment::Local(LocalEnvironment::new(
                spec,
                publish_dir,
            )?)),
            Some(image) => Ok(Environment::Docker(
                DockerEnvironment::open(spec, image, publish_dir, cancels).await?,
            )),
        }
    }

    pub fn root(&self) -> &Path {
        match self {
            Environment::Local(env) => env.root(),
            Environment::Docker(env) => env.root(),
        }
    }

    pub async fn read(&self, path: &str) -> Result<(PathBuf, Vec<u8>)> {
        match self {
            Environment::Local(env) => env.read(path).await,
            Environment::Docker(env) => env.read(path).await,
        }
    }

    pub async fn write(&self, path: &str, content: &str) -> Result<PathBuf> {
        match self {
            Environment::Local(env) => env.write(path, content).await,
            Environment::Docker(env) => env.write(path, content).await,
        }
    }

    pub async fn exec(
        &self,
        command: &str,
        timeout: Option<u64>,
        cancel: &Cancel,
    ) -> Result<ExecOutcome> {
        match self {
            Environment::Local(env) => env.exec(command, timeout, cancel).await,
            Environment::Docker(env) => env.exec(command, timeout, cancel).await,
        }
    }

    /// Release anything that outlives a run (currently: the container). The workspace stays.
    pub async fn settle(&self) -> Result<()> {
        match self {
            Environment::Local(_) => Ok(()),
            Environment::Docker(env) => env.settle().await,
        }
    }
}

/// Resolve a model-supplied path inside a workspace root.
///
/// Lexical, not filesystem-based: a path cannot escape even when the target does not exist
/// yet, and the same rule applies to a container where "exists" would cost a round trip.
pub fn resolve_within(root: &Path, raw: &str) -> Result<PathBuf> {
    resolve_in(root, &[], raw, "workspace")
}

/// Resolve a model-supplied path against the workspace root plus granted roots.
///
/// `kind` only labels the error ("readable" / "writable"). Grants are checked after
/// lexical normalization, so `..` can neither climb out of the workspace nor be used
/// to slip past a grant.
pub fn resolve_in(root: &Path, extra: &[PathBuf], raw: &str, kind: &str) -> Result<PathBuf> {
    if raw.trim().is_empty() {
        return Err(Error::InvalidArgument("empty path".into()));
    }
    let candidate = Path::new(raw);
    let joined = if candidate.is_absolute() {
        candidate.to_path_buf()
    } else {
        root.join(candidate)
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
    if normalized.starts_with(root) || extra.iter().any(|grant| normalized.starts_with(grant)) {
        return Ok(normalized);
    }
    if extra.is_empty() {
        return Err(Error::InvalidArgument(format!(
            "path {raw:?} escapes the workspace"
        )));
    }
    let mut roots = vec![root.display().to_string()];
    roots.extend(extra.iter().map(|grant| grant.display().to_string()));
    Err(Error::InvalidArgument(format!(
        "path {raw:?} is outside the {kind} roots: {}",
        roots.join(", ")
    )))
}

#[cfg(test)]
mod tests {
    use super::{resolve_in, resolve_within};
    use std::path::{Path, PathBuf};

    #[test]
    fn grants_extend_reads_without_moving_the_workspace() {
        let root = Path::new("/data/workspaces/t1");
        let shared = PathBuf::from("/data/workspaces");
        assert_eq!(
            resolve_in(root, std::slice::from_ref(&shared), "notes.md", "readable").unwrap(),
            PathBuf::from("/data/workspaces/t1/notes.md")
        );
        assert_eq!(
            resolve_in(
                root,
                std::slice::from_ref(&shared),
                "../_router/x.pdf",
                "readable"
            )
            .unwrap(),
            PathBuf::from("/data/workspaces/_router/x.pdf")
        );
        assert_eq!(
            resolve_in(
                root,
                std::slice::from_ref(&shared),
                "../t2/a.md",
                "readable"
            )
            .unwrap(),
            PathBuf::from("/data/workspaces/t2/a.md")
        );
    }

    #[test]
    fn grants_never_widen_writes() {
        let root = Path::new("/data/workspaces/t1");
        assert!(resolve_in(root, &[], "../_router/x.pdf", "writable").is_err());
        assert!(
            resolve_in(
                root,
                &[PathBuf::from("/data/workspaces/t2")],
                "../_router/x.pdf",
                "writable"
            )
            .is_err()
        );
    }

    #[test]
    fn grants_cannot_escape_their_roots() {
        let root = Path::new("/data/workspaces/t1");
        let shared = PathBuf::from("/data/workspaces");
        assert!(
            resolve_in(
                root,
                std::slice::from_ref(&shared),
                "/etc/passwd",
                "readable"
            )
            .is_err()
        );
        assert!(
            resolve_in(
                root,
                std::slice::from_ref(&shared),
                "../../etc/passwd",
                "readable"
            )
            .is_err()
        );
    }

    #[test]
    fn the_plain_workspace_rule_is_unchanged() {
        let root = Path::new("/data/workspaces/t1");
        assert!(resolve_within(root, "a/b.md").is_ok());
        assert!(resolve_within(root, "../t2/x.md").is_err());
    }
}
