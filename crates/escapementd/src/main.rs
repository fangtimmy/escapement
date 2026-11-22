//! escapementd — the daemon that owns agents, journals and runs.
//!
//! Data layout (`$ESCAPEMENT_DATA_DIR`, default per-platform user data dir):
//!
//! ```text
//! escapement.db            SQLite: agents, sessions, entries, inbox, provider_models
//! token                    bearer token, generated on first start
//! workspaces/<agent>/      one workspace per agent (local environment root)
//! tool-output/<session>/   spilled full tool output (never a source of truth)
//! ```

mod http;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use escapement::runtime::{Engine, HttpFactory, now, workspace_root};
use escapement::{Limits, Store};

const DEFAULT_LISTEN: &str = "127.0.0.1:7411";

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::from_args()?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(serve(config))
}

struct Config {
    data_dir: PathBuf,
    listen: SocketAddr,
    token: String,
}

impl Config {
    fn from_args() -> Result<Config, Box<dyn std::error::Error>> {
        let mut data_dir = std::env::var("ESCAPEMENT_DATA_DIR").ok().map(PathBuf::from);
        let mut listen = std::env::var("ESCAPEMENT_LISTEN").unwrap_or(DEFAULT_LISTEN.into());
        let mut args = std::env::args().skip(1);
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--data-dir" => data_dir = args.next().map(PathBuf::from),
                "--listen" => listen = args.next().unwrap_or(listen),
                "-h" | "--help" => {
                    println!(
                        "escapementd [--data-dir DIR] [--listen ADDR]\n\
                         \n  ESCAPEMENT_DATA_DIR  where the database, token and workspaces live\
                         \n  ESCAPEMENT_LISTEN    default {DEFAULT_LISTEN}"
                    );
                    std::process::exit(0);
                }
                other => return Err(format!("unknown argument: {other}").into()),
            }
        }
        let data_dir = data_dir.unwrap_or_else(default_data_dir);
        std::fs::create_dir_all(&data_dir)?;
        std::fs::create_dir_all(workspace_root(&data_dir))?;
        let token = load_or_create_token(&data_dir)?;
        Ok(Config {
            data_dir,
            listen: listen.parse()?,
            token,
        })
    }
}

fn default_data_dir() -> PathBuf {
    if let Ok(dir) = std::env::var("XDG_DATA_HOME") {
        return Path::new(&dir).join("escapement");
    }
    if cfg!(windows)
        && let Ok(dir) = std::env::var("APPDATA")
    {
        return Path::new(&dir).join("escapement");
    }
    match std::env::var("HOME") {
        Ok(home) => Path::new(&home).join(".local/share/escapement"),
        Err(_) => PathBuf::from("escapement-data"),
    }
}

/// The token is the only credential; it is created once and never rewritten, so a
/// restart cannot silently invalidate callers.
fn load_or_create_token(data_dir: &Path) -> Result<String, Box<dyn std::error::Error>> {
    let path = data_dir.join("token");
    if let Ok(token) = std::fs::read_to_string(&path) {
        let token = token.trim().to_string();
        if !token.is_empty() {
            return Ok(token);
        }
    }
    let token = random_token();
    std::fs::write(&path, &token)?;
    restrict(&path)?;
    Ok(token)
}

fn random_token() -> String {
    use std::hash::{BuildHasher, Hasher};
    use std::time::{SystemTime, UNIX_EPOCH};
    let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    hasher.write_u128(nanos);
    hasher.write_u32(std::process::id());
    let first = hasher.finish();
    let mut second = std::collections::hash_map::RandomState::new().build_hasher();
    second.write_u64(first);
    second.write_u128(nanos);
    format!("{first:016x}{:016x}", second.finish())
}

#[cfg(unix)]
fn restrict(path: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
}

#[cfg(not(unix))]
fn restrict(_: &Path) -> std::io::Result<()> {
    Ok(())
}

async fn serve(config: Config) -> Result<(), Box<dyn std::error::Error>> {
    let Config {
        data_dir,
        listen,
        token,
    } = config;
    let store = Store::open(data_dir.join("escapement.db"))?;
    let engine = Arc::new(Engine::new(
        store,
        HttpFactory,
        Limits::default(),
        &data_dir,
    ));
    let ctx = http::Ctx {
        engine,
        token: Arc::new(token),
    };
    let app = http::router(ctx);

    let listener = tokio::net::TcpListener::bind(listen).await?;
    println!("escapementd listening on http://{}", listener.local_addr()?);
    println!("data dir: {}", data_dir.display());
    println!("token file: {}", data_dir.join("token").display());
    println!("started at {}", now());

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown())
        .await?;
    Ok(())
}

/// Ctrl-C stops accepting requests; in-flight runs are journalled as interrupted on the
/// next start, because the journal — not this process — owns the truth.
async fn shutdown() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut signal) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            signal.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
    println!("shutting down");
}
