//! Explicit low-battery notifications for applications embedding the client.
//!
//! [`AlertManager`] evaluates caller-supplied telemetry and time. It does not
//! start a timer, poll a device, log secrets, or retry in a background task.
//! Delivery failures are returned per channel so one destination cannot block
//! the others.

use std::{
    collections::{HashMap, HashSet},
    fmt,
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use reqwest::{Client, Method, header};
use serde::Serialize;
use url::Url;

use crate::{AlertConfig, PecronError, Result};

const DEFAULT_LOW_BATTERY_PERCENT: u8 = 20;
const DEFAULT_COOLDOWN_MINUTES: u64 = 30;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Notification destination, ordered in the same order as upstream delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AlertChannel {
    Telegram,
    Ntfy,
    Webhook,
}

impl AlertChannel {
    fn label(self) -> &'static str {
        match self {
            Self::Telegram => "Telegram",
            Self::Ntfy => "ntfy",
            Self::Webhook => "Webhook",
        }
    }
}

/// A low-battery warning or the one-time notice when that condition clears.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AlertKind {
    LowBattery,
    BatteryRecovered,
}

/// One formatted notification delivered to each enabled channel.
#[derive(Debug, Clone, PartialEq)]
pub struct AlertNotification {
    pub kind: AlertKind,
    pub device_key: String,
    pub device_name: String,
    pub battery_percent: f64,
    pub voltage: Option<f64>,
    pub remain_minutes: Option<i64>,
    pub message: String,
}

/// Sanitized class of destination failure. It intentionally carries no
/// reqwest error or URL, because those may contain a token or signed query.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AlertFailureKind {
    InvalidEndpoint,
    Transport,
    Rejected,
}

/// Delivery error safe to display or store in logs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AlertDeliveryError {
    pub channel: AlertChannel,
    pub kind: AlertFailureKind,
}

impl fmt::Display for AlertDeliveryError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let cause = match self.kind {
            AlertFailureKind::InvalidEndpoint => "has an invalid endpoint",
            AlertFailureKind::Transport => "could not reach its endpoint",
            AlertFailureKind::Rejected => "was rejected by its endpoint",
        };
        write!(formatter, "{} alert {cause}", self.channel.label())
    }
}

impl std::error::Error for AlertDeliveryError {}

/// Injectable boundary for channel delivery. Hosts can provide their own
/// transport while tests use a recording sender and never perform network I/O.
#[async_trait]
pub trait AlertSender: Send + Sync {
    async fn send(
        &self,
        config: &AlertConfig,
        channel: AlertChannel,
        notification: &AlertNotification,
    ) -> std::result::Result<(), AlertDeliveryError>;
}

/// HTTPS-aware HTTP sender for Telegram, ntfy, and webhook notifications.
/// Redirects are disabled so a Telegram bot token in the URL cannot be
/// forwarded to another host.
pub struct ReqwestAlertSender {
    client: Client,
}

impl ReqwestAlertSender {
    pub fn new() -> Result<Self> {
        let client = Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| PecronError::Transport("could not initialize alert HTTP client".into()))?;
        Ok(Self { client })
    }
}

#[async_trait]
impl AlertSender for ReqwestAlertSender {
    async fn send(
        &self,
        config: &AlertConfig,
        channel: AlertChannel,
        notification: &AlertNotification,
    ) -> std::result::Result<(), AlertDeliveryError> {
        let request = build_alert_request(config, channel, notification)?;
        let response = self
            .client
            .request(request.method, request.url)
            .headers(request.headers)
            .body(request.body)
            .timeout(REQUEST_TIMEOUT)
            .send()
            .await
            .map_err(|_| AlertDeliveryError {
                channel,
                kind: AlertFailureKind::Transport,
            })?;
        if !response.status().is_success() {
            return Err(AlertDeliveryError {
                channel,
                kind: AlertFailureKind::Rejected,
            });
        }
        Ok(())
    }
}

/// Delivery result for one enabled destination.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlertDeliveryReport {
    pub channel: AlertChannel,
    pub result: std::result::Result<(), AlertDeliveryError>,
}

/// Result of observing one valid device battery sample.
#[derive(Debug, Clone, PartialEq)]
pub struct AlertReport {
    /// `None` means no alert transition was due for this sample.
    pub notification: Option<AlertNotification>,
    pub deliveries: Vec<AlertDeliveryReport>,
}

/// Per-device low-battery cooldown and recovery tracking.
///
/// Call [`observe_at`](Self::observe_at) for each usable battery sample. A
/// warning fires at or below the configured threshold, defaulting to 20%.
/// Cooldown uses the upstream strict boundary (`elapsed > cooldown`), defaults
/// to 30 minutes, and starts before delivery attempts even when they fail.
/// Recovery fires once when a previously low device rises above the threshold.
pub struct AlertManager {
    config: AlertConfig,
    sender: Arc<dyn AlertSender>,
    last_alert: HashMap<String, f64>,
    low_devices: HashSet<String>,
}

impl AlertManager {
    /// Create an alert manager with the standard no-redirect HTTP sender.
    pub fn new(config: AlertConfig) -> Result<Self> {
        Self::with_sender(config, Arc::new(ReqwestAlertSender::new()?))
    }

    /// Create an alert manager with a host-supplied or test sender.
    pub fn with_sender(config: AlertConfig, sender: Arc<dyn AlertSender>) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            config,
            sender,
            last_alert: HashMap::new(),
            low_devices: HashSet::new(),
        })
    }

    /// Check one battery sample at an explicit Unix timestamp.
    ///
    /// The explicit clock keeps embedded applications in control and makes
    /// cooldown boundary behavior deterministic. Invalid telemetry returns an
    /// input error and does not change per-device alert state.
    pub async fn observe_at(
        &mut self,
        device_key: &str,
        device_name: Option<&str>,
        battery_percent: f64,
        voltage: Option<f64>,
        remain_minutes: Option<i64>,
        now_unix_seconds: f64,
    ) -> Result<AlertReport> {
        if device_key.trim().is_empty()
            || !battery_percent.is_finite()
            || !(0.0..=100.0).contains(&battery_percent)
            || !now_unix_seconds.is_finite()
            || now_unix_seconds < 0.0
            || voltage.is_some_and(|value| !value.is_finite())
        {
            return Err(PecronError::InvalidInput(
                "alert observation has an invalid device key, battery, voltage, or timestamp"
                    .into(),
            ));
        }

        let threshold = f64::from(
            self.config
                .low_battery_percent
                .unwrap_or(DEFAULT_LOW_BATTERY_PERCENT),
        );
        let (kind, due) = if battery_percent <= threshold {
            self.low_devices.insert(device_key.to_owned());
            let cooldown = self
                .config
                .cooldown_minutes
                .unwrap_or(DEFAULT_COOLDOWN_MINUTES) as f64
                * 60.0;
            let last = self.last_alert.get(device_key).copied().unwrap_or(0.0);
            let due = now_unix_seconds - last > cooldown;
            if due {
                // Upstream starts cooldown before attempting any destination.
                self.last_alert
                    .insert(device_key.to_owned(), now_unix_seconds);
            }
            (AlertKind::LowBattery, due)
        } else {
            (
                AlertKind::BatteryRecovered,
                self.low_devices.remove(device_key),
            )
        };

        if !due {
            return Ok(AlertReport {
                notification: None,
                deliveries: Vec::new(),
            });
        }

        let device_name = device_name
            .filter(|name| !name.trim().is_empty())
            .unwrap_or(device_key)
            .to_owned();
        let message = format_message(
            kind,
            device_name.clone(),
            battery_percent,
            voltage,
            remain_minutes,
        );
        let notification = AlertNotification {
            kind,
            device_key: device_key.to_owned(),
            device_name,
            battery_percent,
            voltage,
            remain_minutes,
            message,
        };

        let mut deliveries = Vec::new();
        for (channel, enabled) in [
            (AlertChannel::Telegram, self.config.telegram.enabled),
            (AlertChannel::Ntfy, self.config.ntfy.enabled),
            (AlertChannel::Webhook, self.config.webhook.enabled),
        ] {
            if !enabled {
                continue;
            }
            let result = self.sender.send(&self.config, channel, &notification).await;
            deliveries.push(AlertDeliveryReport { channel, result });
        }
        Ok(AlertReport {
            notification: Some(notification),
            deliveries,
        })
    }
}

fn format_message(
    kind: AlertKind,
    device_name: String,
    battery_percent: f64,
    voltage: Option<f64>,
    remain_minutes: Option<i64>,
) -> String {
    let voltage = voltage
        .map(|value| format!("{value:.1}V"))
        .unwrap_or_else(|| "unknown".to_owned());
    let remain = remain_minutes
        .map(|minutes| format!("{}h {}m", minutes.div_euclid(60), minutes.rem_euclid(60)))
        .unwrap_or_else(|| "unknown".to_owned());
    let percent = format_percent(battery_percent);
    match kind {
        AlertKind::LowBattery => format!(
            "⚠️ Pecron Low Battery Alert\nDevice: {device_name}\nBattery: {percent}%\nVoltage: {voltage}\nRemaining: {remain}"
        ),
        AlertKind::BatteryRecovered => format!(
            "✅ Pecron Battery Recovered\nDevice: {device_name}\nBattery: {percent}%\nVoltage: {voltage}\nRemaining: {remain}"
        ),
    }
}

fn format_percent(value: f64) -> String {
    if value.fract() == 0.0 {
        format!("{value:.0}")
    } else {
        value.to_string()
    }
}

struct AlertHttpRequest {
    method: Method,
    url: Url,
    headers: header::HeaderMap,
    body: Vec<u8>,
}

#[derive(Serialize)]
struct WebhookPayload<'a> {
    #[serde(serialize_with = "serialize_compact_percent")]
    battery_percent: f64,
    voltage: Option<f64>,
    remain_minutes: Option<i64>,
    device_key: &'a str,
    message: &'a str,
}

fn serialize_compact_percent<S>(value: &f64, serializer: S) -> std::result::Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    if value.fract() == 0.0 {
        serializer.serialize_i64(*value as i64)
    } else {
        serializer.serialize_f64(*value)
    }
}

fn build_alert_request(
    config: &AlertConfig,
    channel: AlertChannel,
    notification: &AlertNotification,
) -> std::result::Result<AlertHttpRequest, AlertDeliveryError> {
    let invalid = || AlertDeliveryError {
        channel,
        kind: AlertFailureKind::InvalidEndpoint,
    };
    let mut headers = header::HeaderMap::new();
    let (url, body) = match channel {
        AlertChannel::Telegram => {
            let token = config
                .telegram
                .bot_token
                .as_ref()
                .ok_or_else(invalid)?
                .expose_secret();
            let url = Url::parse(&format!("https://api.telegram.org/bot{token}/sendMessage"))
                .map_err(|_| invalid())?;
            let chat_id = config.telegram.chat_id.as_deref().ok_or_else(invalid)?;
            let body = url::form_urlencoded::Serializer::new(String::new())
                .append_pair("chat_id", chat_id)
                .append_pair("text", &notification.message)
                .finish()
                .into_bytes();
            headers.insert(
                header::CONTENT_TYPE,
                header::HeaderValue::from_static("application/x-www-form-urlencoded"),
            );
            (url, body)
        }
        AlertChannel::Ntfy => {
            let endpoint = config.ntfy.url.as_ref().ok_or_else(invalid)?;
            let url = parse_endpoint(endpoint.expose_secret()).map_err(|_| invalid())?;
            let title = match notification.kind {
                AlertKind::LowBattery => format!(
                    "Pecron Battery {}%",
                    format_percent(notification.battery_percent)
                ),
                AlertKind::BatteryRecovered => "Pecron Battery Recovered".to_owned(),
            };
            headers.insert(
                header::HeaderName::from_static("title"),
                header::HeaderValue::from_str(&title).map_err(|_| invalid())?,
            );
            (url, notification.message.as_bytes().to_vec())
        }
        AlertChannel::Webhook => {
            let endpoint = config.webhook.url.as_ref().ok_or_else(invalid)?;
            let url = parse_endpoint(endpoint.expose_secret()).map_err(|_| invalid())?;
            let body = serde_json::to_vec(&WebhookPayload {
                battery_percent: notification.battery_percent,
                voltage: notification.voltage,
                remain_minutes: notification.remain_minutes,
                device_key: &notification.device_key,
                message: &notification.message,
            })
            .map_err(|_| invalid())?;
            headers.insert(
                header::CONTENT_TYPE,
                header::HeaderValue::from_static("application/json"),
            );
            (url, body)
        }
    };
    Ok(AlertHttpRequest {
        method: Method::POST,
        url,
        headers,
        body,
    })
}

fn parse_endpoint(value: &str) -> std::result::Result<Url, ()> {
    let url = Url::parse(value).map_err(|_| ())?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(());
    }
    Ok(url)
}

#[cfg(test)]
mod tests {
    use serde_json::Value;

    use super::*;
    use crate::{AlertEndpointConfig, SecretString, TelegramAlertConfig};

    fn notification() -> AlertNotification {
        AlertNotification {
            kind: AlertKind::LowBattery,
            device_key: "device-a".into(),
            device_name: "Garage Power".into(),
            battery_percent: 7.0,
            voltage: Some(51.26),
            remain_minutes: Some(125),
            message: "⚠️ Pecron Low Battery Alert\nDevice: Garage Power\nBattery: 7%\nVoltage: 51.3V\nRemaining: 2h 5m".into(),
        }
    }

    fn all_channels() -> AlertConfig {
        AlertConfig {
            low_battery_percent: Some(20),
            cooldown_minutes: Some(30),
            telegram: TelegramAlertConfig {
                enabled: true,
                bot_token: Some(SecretString::new("bot-token:secret")),
                chat_id: Some("-12345".into()),
            },
            ntfy: AlertEndpointConfig {
                enabled: true,
                url: Some(SecretString::new("https://ntfy.example/pecron")),
            },
            webhook: AlertEndpointConfig {
                enabled: true,
                url: Some(SecretString::new("https://hooks.example/low-battery")),
            },
        }
    }

    #[test]
    fn test_alert_message_and_destination_requests_match_upstream_contract() {
        let config = all_channels();
        let notification = notification();

        let telegram = build_alert_request(&config, AlertChannel::Telegram, &notification).unwrap();
        assert_eq!(telegram.method, Method::POST);
        assert_eq!(
            telegram.url.as_str(),
            "https://api.telegram.org/botbot-token:secret/sendMessage"
        );
        assert_eq!(
            telegram.headers[header::CONTENT_TYPE],
            "application/x-www-form-urlencoded"
        );
        let telegram_form: std::collections::HashMap<_, _> =
            url::form_urlencoded::parse(&telegram.body)
                .into_owned()
                .collect();
        assert_eq!(telegram_form.get("chat_id").unwrap(), "-12345");
        assert_eq!(telegram_form.get("text").unwrap(), &notification.message);

        let ntfy = build_alert_request(&config, AlertChannel::Ntfy, &notification).unwrap();
        assert_eq!(ntfy.method, Method::POST);
        assert_eq!(ntfy.url.as_str(), "https://ntfy.example/pecron");
        assert_eq!(ntfy.body, notification.message.as_bytes());
        assert_eq!(ntfy.headers["title"], "Pecron Battery 7%");

        let webhook = build_alert_request(&config, AlertChannel::Webhook, &notification).unwrap();
        assert_eq!(webhook.method, Method::POST);
        assert_eq!(webhook.url.as_str(), "https://hooks.example/low-battery");
        assert_eq!(webhook.headers[header::CONTENT_TYPE], "application/json");
        assert_eq!(
            serde_json::from_slice::<Value>(&webhook.body).unwrap(),
            serde_json::json!({
                "battery_percent": 7,
                "voltage": 51.26,
                "remain_minutes": 125,
                "device_key": "device-a",
                "message": notification.message,
            })
        );
    }

    #[test]
    fn url_request_construction_never_debug_formats_secret_endpoints() {
        let mut config = all_channels();
        config.webhook.url = Some(SecretString::new(
            "https://hooks.example/private?token=webhook-secret",
        ));
        let request = build_alert_request(&config, AlertChannel::Webhook, &notification()).unwrap();
        assert!(request.url.as_str().contains("webhook-secret"));
        assert!(!format!("{config:?}").contains("webhook-secret"));
        assert!(
            !format!(
                "{}",
                AlertDeliveryError {
                    channel: AlertChannel::Webhook,
                    kind: AlertFailureKind::Transport,
                }
            )
            .contains("webhook-secret")
        );
    }
}
