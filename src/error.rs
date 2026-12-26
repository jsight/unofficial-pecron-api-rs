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
    /// A managed rule reached a routed write after cloud recovery changed the
    /// target's TSL catalog. This is a stale evaluation, not a failed action.
    #[error("managed rule control catalog changed during evaluation for device {0}")]
    RuleControlCatalogChanged(String),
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
    /// A cloud MQTT control definitely did not cross the publish boundary.
    /// Control routing may safely try the next transport.
    #[error("MQTT control was not sent: {message}")]
    MqttPublishNotSent { message: String },
    /// A cloud MQTT control crossed the publish boundary, but the session
    /// could not establish whether the broker accepted it. Do not replay it
    /// through another transport.
    #[error("MQTT control publish outcome is indeterminate: {message}")]
    MqttPublishIndeterminate { message: String },
    /// A local write may have reached the device without a valid result.
    #[error("local control write outcome is indeterminate")]
    LocalControlIndeterminate,
    #[error(transparent)]
    Http(#[from] reqwest::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("cryptographic operation failed")]
    Crypto,
    #[error(transparent)]
    Ttlv(#[from] crate::protocol::TtlvError),
}
