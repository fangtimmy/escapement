use crate::session::Seq;

/// Errors from journal validation, storage and (later) the HTTP surface.
///
/// Journal errors must name the sequence number and a static reason: the whole
/// point of validating at append is that a rejected append is explainable.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid entry at seq {seq}: {reason}")]
    Invalid { seq: Seq, reason: &'static str },

    #[error("limit exceeded at seq {seq}: {which}")]
    Limit { seq: Seq, which: &'static str },

    #[error("unsupported session format version {found} (this build speaks {expected})")]
    FormatVersion { found: u32, expected: u32 },

    #[error("session {0} is empty")]
    EmptySession(String),

    #[error("session {session} has a gap at seq {seq}")]
    Gap { session: String, seq: Seq },

    #[error("cancelled")]
    Cancelled,

    #[error("io: {0}")]
    Io(#[from] std::io::Error),

    #[error("json: {0}")]
    Json(#[from] serde_json::Error),

    #[error("store: {0}")]
    Store(String),

    #[error("not found")]
    NotFound,

    #[error("conflict: {0}")]
    Conflict(String),

    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    #[error("upstream: {0}")]
    Upstream(String),

    /// An upstream failure that may succeed if the same request is sent again:
    /// connection loss, timeout, 408, 429 or any 5xx. Format and validation failures
    /// stay `Upstream` so a retry cannot replay a bad request.
    #[error("upstream: {0}")]
    Transient(String),
}

impl Error {
    /// Stable machine-readable code for the HTTP error envelope.
    pub fn code(&self) -> &'static str {
        match self {
            Error::Invalid { .. } | Error::InvalidArgument(_) => "invalid_argument",
            Error::Limit { .. } => "limit_exceeded",
            Error::FormatVersion { .. } | Error::EmptySession(_) | Error::Gap { .. } => {
                "invalid_argument"
            }
            Error::Json(_) | Error::Store(_) | Error::Io(_) => "internal",
            Error::NotFound => "not_found",
            Error::Conflict(_) | Error::Cancelled => "conflict",
            Error::Upstream(_) | Error::Transient(_) => "upstream_error",
        }
    }
}

impl From<rusqlite::Error> for Error {
    fn from(value: rusqlite::Error) -> Self {
        Error::Store(value.to_string())
    }
}

pub type Result<T> = std::result::Result<T, Error>;
