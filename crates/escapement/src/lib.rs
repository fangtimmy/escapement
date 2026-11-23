//! escapement — a multi-agent loop runtime.
//!
//! The session journal is the single source of truth for an agent loop. Everything
//! else (containers, processes, in-memory state) is disposable and can be rebuilt by
//! replaying the journal. See `docs/spec/core.md`.

pub mod codemode;
pub mod environment;
pub mod error;
#[cfg(feature = "http")]
pub mod http;
pub mod ingress;
pub mod limits;
pub mod mcp;
pub mod provider;
pub mod retention;
pub mod runtime;
pub mod session;
pub mod store;
pub mod tools;
pub mod truncate;

pub use error::{Error, Result};
pub use limits::Limits;
pub use runtime::{CreateAgent, Delivery, Engine, HttpFactory, PatchAgent};
pub use session::{Content, Entry, Event, Seq, Session};
pub use store::Store;
