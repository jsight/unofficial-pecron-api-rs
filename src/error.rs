use thiserror::Error;

pub type Result<T> = std::result::Result<T, PecronError>;

#[derive(Debug, Error)]
pub enum PecronError {
    #[error("authentication failed: {message}")]
    Authentication { message: String, code: Option<i64> },
    #[error("Pecron API returned code {code}: {message}")]
    Api { code: i64, message: String },
    #[error("device was not found: {0}")]
    DeviceNotFound(String),
    #[error("command failed: {message}")]
    Command { message: String, code: Option<i64> },
    #[error("cloud rate limit: {message}")]
    RateLimited {
        code: Option<i64>,
        message: String,
        retry_after: Option<std::time::Duration>,
    },
    #[error("invalid response: {0}")]
    InvalidResponse(String),
    #[error("invalid input: {0}")]
    InvalidInput(String),
    #[error("transport error: {0}")]
    Transport(String),
    #[error(transparent)]
    Http(#[from] reqwest::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("cryptographic operation failed")]
    Crypto,
    #[error(transparent)]
    Ttlv(#[from] crate::protocol::TtlvError),
}
