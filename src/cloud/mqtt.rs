//! Pecron cloud MQTT-over-WebSocket session and telemetry events.
//!
//! The session is library-first: construction does not start network work. The
//! embedding application runs [`CloudMqttSession::run`] on its Tokio runtime and
//! signals shutdown through a `watch` channel. This keeps runtime ownership in
//! the application and makes the connection boundary replaceable in tests.

use std::{
    collections::{HashMap, HashSet},
    fmt,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use rumqttc::{AsyncClient, Event, Incoming, MqttOptions, QoS, TlsConfiguration, Transport};
use serde_json::{Map, Value};
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use url::Url;

use crate::{
    CloudTokens, Device, PecronError, Region, Result, SecretString, cloud_auth::region_settings,
    telemetry::DeviceTelemetry,
};

const MQTT_EVENT_CAPACITY: usize = 128;
const MQTT_COMMAND_CAPACITY: usize = 64;
const MQTT_KEEP_ALIVE: Duration = Duration::from_secs(60);
const MQTT_QOS: QoS = QoS::AtLeastOnce;

/// Device identifiers used to form the cloud data-channel topics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MqttDevice {
    product_key: String,
    device_key: String,
    channel_id: String,
}

impl MqttDevice {
    /// Create a channel descriptor from Pecron product and device keys.
    pub fn new(product_key: impl Into<String>, device_key: impl Into<String>) -> Result<Self> {
        let product_key = product_key.into();
        let device_key = device_key.into();
        if product_key.is_empty()
            || device_key.is_empty()
            || product_key.contains('/')
            || device_key.contains('/')
        {
            return Err(PecronError::InvalidInput(
                "MQTT product/device keys must be nonempty and cannot contain '/'".into(),
            ));
        }
        let channel_id = format!("qd{product_key}{device_key}");
        Ok(Self {
            product_key,
            device_key,
            channel_id,
        })
    }

    /// Device key used in emitted telemetry and control events.
    pub fn device_key(&self) -> &str {
        &self.device_key
    }

    /// Pecron cloud channel identifier (`qd{product_key}{device_key}`).
    pub fn channel_id(&self) -> &str {
        &self.channel_id
    }
}

impl TryFrom<&Device> for MqttDevice {
    type Error = PecronError;

    fn try_from(device: &Device) -> Result<Self> {
        Self::new(&device.product_key, &device.device_key)
    }
}

/// Backoff used when connecting or recovering the cloud MQTT session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MqttReconnectPolicy {
    initial_delay: Duration,
    maximum_delay: Duration,
}

impl MqttReconnectPolicy {
    /// Build an exponential reconnect policy with a positive bounded delay.
    pub fn new(initial_delay: Duration, maximum_delay: Duration) -> Result<Self> {
        if initial_delay.is_zero() || maximum_delay < initial_delay {
            return Err(PecronError::InvalidInput(
                "MQTT reconnect delays must be positive and maximum must be at least initial"
                    .into(),
            ));
        }
        Ok(Self {
            initial_delay,
            maximum_delay,
        })
    }

    /// First delay used before retrying after a broker failure.
    pub fn initial_delay(&self) -> Duration {
        self.initial_delay
    }

    /// Largest delay used before retrying after a broker failure.
    pub fn maximum_delay(&self) -> Duration {
        self.maximum_delay
    }
}

impl Default for MqttReconnectPolicy {
    fn default() -> Self {
        Self {
            initial_delay: Duration::from_secs(1),
            maximum_delay: Duration::from_secs(60),
        }
    }
}

/// Region, account, and device configuration for cloud MQTT.
///
/// The access token is held in a redacted [`SecretString`]. The default region
/// endpoint is WSS with normal TLS certificate validation. Request pacing and
/// reconnect delays are configurable for applications with their own quota
/// policy.
#[derive(Clone)]
pub struct CloudMqttConfig {
    region: Region,
    endpoint: Url,
    user_id: String,
    access_token: SecretString,
    devices: Vec<MqttDevice>,
    publish_throttle: Duration,
    reconnect: MqttReconnectPolicy,
}

impl fmt::Debug for CloudMqttConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CloudMqttConfig")
            .field("region", &self.region)
            .field("endpoint", &self.endpoint)
            .field("user_id", &"[REDACTED]")
            .field("access_token", &self.access_token)
            .field("devices", &self.devices)
            .field("publish_throttle", &self.publish_throttle)
            .field("reconnect", &self.reconnect)
            .finish()
    }
}

impl CloudMqttConfig {
    /// Create a cloud MQTT config using the built-in endpoint for `region`.
    pub fn new(
        region: Region,
        user_id: impl Into<String>,
        access_token: impl Into<String>,
        devices: impl IntoIterator<Item = MqttDevice>,
    ) -> Result<Self> {
        let user_id = user_id.into();
        let access_token = access_token.into();
        let devices: Vec<_> = devices.into_iter().collect();
        if user_id.is_empty() || access_token.is_empty() {
            return Err(PecronError::InvalidInput(
                "MQTT user id and access token must be nonempty".into(),
            ));
        }
        if devices.is_empty() {
            return Err(PecronError::InvalidInput(
                "at least one device is required for cloud MQTT".into(),
            ));
        }
        let mut device_keys = HashSet::new();
        let mut channels = HashSet::new();
        if devices.iter().any(|device| {
            !device_keys.insert(device.device_key.as_str())
                || !channels.insert(device.channel_id.as_str())
        }) {
            return Err(PecronError::InvalidInput(
                "MQTT devices must have unique device keys and cloud channels".into(),
            ));
        }
        let endpoint = Url::parse(region_settings(region).mqtt_websocket_url)
            .map_err(|error| PecronError::InvalidInput(error.to_string()))?;
        Ok(Self {
            region,
            endpoint,
            user_id,
            access_token: SecretString::new(access_token),
            devices,
            publish_throttle: Duration::from_millis(100),
            reconnect: MqttReconnectPolicy::default(),
        })
    }

    /// Create a config from authenticated cloud tokens and the bound device list.
    pub fn from_tokens(region: Region, tokens: &CloudTokens, devices: &[Device]) -> Result<Self> {
        let user_id = tokens.user_id().ok_or_else(|| {
            PecronError::InvalidInput(
                "the access token does not contain the uid claim required for MQTT".into(),
            )
        })?;
        let mqtt_devices = devices
            .iter()
            .map(MqttDevice::try_from)
            .collect::<Result<Vec<_>>>()?;
        Self::new(region, user_id, tokens.access_token(), mqtt_devices)
    }

    /// Set the minimum spacing for outgoing MQTT publishes.
    pub fn set_publish_throttle(&mut self, throttle: Duration) {
        self.publish_throttle = throttle;
    }

    /// Set bounded reconnect backoff. The default is one second to one minute.
    pub fn set_reconnect_policy(&mut self, policy: MqttReconnectPolicy) {
        self.reconnect = policy;
    }

    /// Cloud region for this MQTT connection.
    pub fn region(&self) -> Region {
        self.region
    }

    /// WSS endpoint selected for this cloud region.
    pub fn endpoint(&self) -> &Url {
        &self.endpoint
    }

    /// Ordered subscribe topics used after every successful connection.
    pub fn subscriptions(&self) -> Vec<String> {
        self.devices
            .iter()
            .flat_map(|device| {
                ["bus_", "ack_", "onl_"]
                    .map(|suffix| format!("q/2/d/{}/{suffix}", device.channel_id))
            })
            .collect()
    }

    fn device_topics(&self) -> HashMap<String, String> {
        self.devices
            .iter()
            .map(|device| {
                (
                    device.device_key.clone(),
                    format!("q/1/d/{}/bus", device.channel_id),
                )
            })
            .collect()
    }

    fn client_id(&self, unix_millis: u128) -> String {
        format!("qu_{}_{}", self.user_id, unix_millis)
    }
}

fn build_mqtt_options(config: &CloudMqttConfig, unix_millis: u128) -> Result<MqttOptions> {
    let mut options = MqttOptions::new(
        config.client_id(unix_millis),
        config.endpoint.as_str(),
        config.endpoint.port().unwrap_or(443),
    );
    options
        .set_credentials("", config.access_token.expose_secret())
        .set_keep_alive(MQTT_KEEP_ALIVE)
        .set_clean_session(true)
        .set_pending_throttle(config.publish_throttle);
    options.set_transport(Transport::wss_with_config(build_tls_config()?));
    Ok(options)
}

fn build_tls_config() -> Result<TlsConfiguration> {
    let native_certs = rustls_native_certs::load_native_certs();
    let mut roots = rustls::RootCertStore::empty();
    for cert in native_certs.certs {
        let _ = roots.add(cert);
    }
    if roots.is_empty() {
        return Err(PecronError::Transport(format!(
            "no usable system root certificates for MQTT TLS ({} certificate-store errors)",
            native_certs.errors.len()
        )));
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let tls = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|error| PecronError::Transport(format!("MQTT TLS setup: {error}")))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(TlsConfiguration::Rustls(Arc::new(tls)))
}

/// Cloud messages exposed to embedding applications.
#[derive(Debug, Clone, PartialEq)]
pub enum CloudMqttEvent {
    /// The broker accepted this client and device subscriptions were restored.
    Connected,
    /// The connection ended and the session will retry unless shut down.
    Disconnected { reason: String },
    /// Partial bus data and the accumulated values for this device.
    Telemetry {
        device_key: String,
        delta: Map<String, Value>,
        accumulated: Map<String, Value>,
    },
    /// Device online state from its `onl_` cloud topic.
    Online { device_key: String, online: bool },
    /// Raw acknowledgement body from the device's `ack_` topic.
    Acknowledgement { device_key: String, payload: Value },
    /// Cloud system notification from a `sys_` topic, when delivered.
    System {
        device_key: String,
        code: Option<i64>,
        message: Option<String>,
        message_type: Option<String>,
    },
    /// Invalid UTF-8 or JSON payload ignored at the MQTT boundary.
    MalformedMessage { topic: String, byte_len: usize },
}

/// One incoming packet or lifecycle transition from an MQTT connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MqttConnectionEvent {
    Connected,
    Message { topic: String, payload: Vec<u8> },
    Disconnected { reason: String },
}

/// Replaceable MQTT connection used by the session loop and deterministic tests.
#[async_trait]
pub trait MqttConnection: Send {
    async fn next_event(&mut self) -> Result<MqttConnectionEvent>;
    async fn subscribe(&mut self, topic: &str, qos: u8) -> Result<()>;
    async fn publish(&mut self, topic: &str, payload: Vec<u8>, qos: u8) -> Result<()>;
    async fn disconnect(&mut self) -> Result<()>;
}

/// Creates one authenticated cloud MQTT connection.
#[async_trait]
pub trait MqttConnector: Send + Sync {
    async fn connect(&self, config: &CloudMqttConfig) -> Result<Box<dyn MqttConnection>>;
}

/// Handle for receiving cloud messages and sending TTLV command packets.
#[derive(Clone)]
pub struct CloudMqttHandle {
    commands: mpsc::Sender<PublishCommand>,
    events: broadcast::Sender<CloudMqttEvent>,
    device_topics: Arc<HashMap<String, String>>,
}

impl fmt::Debug for CloudMqttHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CloudMqttHandle")
            .field("device_count", &self.device_topics.len())
            .finish_non_exhaustive()
    }
}

impl CloudMqttHandle {
    /// Subscribe to session events. Each receiver has an independent cursor.
    pub fn subscribe(&self) -> broadcast::Receiver<CloudMqttEvent> {
        self.events.subscribe()
    }

    /// Publish a binary TTLV control/read packet to one configured device.
    ///
    /// Pecron uses QoS 1 on the device bus. The completion means the packet was
    /// accepted by the MQTT client queue; the MQTT task continues to drive the
    /// network event loop.
    pub async fn publish_device_packet(
        &self,
        device_key: &str,
        payload: impl Into<Vec<u8>>,
    ) -> Result<()> {
        let topic = self
            .device_topics
            .get(device_key)
            .cloned()
            .ok_or_else(|| PecronError::DeviceNotFound(device_key.to_owned()))?;
        let (result_tx, result_rx) = oneshot::channel();
        self.commands
            .send(PublishCommand {
                topic,
                payload: payload.into(),
                result: result_tx,
            })
            .await
            .map_err(|_| PecronError::Transport("MQTT session has stopped".into()))?;
        result_rx
            .await
            .map_err(|_| PecronError::Transport("MQTT session stopped before publish".into()))?
    }
}

struct PublishCommand {
    topic: String,
    payload: Vec<u8>,
    result: oneshot::Sender<Result<()>>,
}

/// Cancellation-friendly MQTT session runner.
pub struct CloudMqttSession {
    config: CloudMqttConfig,
    connector: Arc<dyn MqttConnector>,
    commands: mpsc::Receiver<PublishCommand>,
    events: broadcast::Sender<CloudMqttEvent>,
}

impl fmt::Debug for CloudMqttSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CloudMqttSession")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl CloudMqttSession {
    /// Create a production WSS session and its event/publish handle.
    pub fn new(config: CloudMqttConfig) -> (Self, CloudMqttHandle) {
        Self::with_connector(config, Arc::new(RumqttConnector))
    }

    /// Create a session with an application or test supplied broker connector.
    pub fn with_connector(
        config: CloudMqttConfig,
        connector: Arc<dyn MqttConnector>,
    ) -> (Self, CloudMqttHandle) {
        let (commands_tx, commands) = mpsc::channel(MQTT_COMMAND_CAPACITY);
        let (events, _) = broadcast::channel(MQTT_EVENT_CAPACITY);
        let handle = CloudMqttHandle {
            commands: commands_tx,
            events: events.clone(),
            device_topics: Arc::new(config.device_topics()),
        };
        (
            Self {
                config,
                connector,
                commands,
                events,
            },
            handle,
        )
    }

    /// Run until `shutdown` becomes true or all shutdown senders are dropped.
    ///
    /// The method owns the MQTT loop but starts no runtime or background task.
    /// On every broker recovery it re-subscribes each configured channel once.
    pub async fn run(mut self, mut shutdown: watch::Receiver<bool>) -> Result<()> {
        let mut retry_delay = self.config.reconnect.initial_delay;
        let mut telemetry = TelemetryAccumulator::default();

        loop {
            if *shutdown.borrow() {
                return Ok(());
            }
            let connection_result = tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        return Ok(());
                    }
                    continue;
                }
                connection = self.connector.connect(&self.config) => connection,
            };
            let mut connection = match connection_result {
                Ok(connection) => connection,
                Err(error) => {
                    let _ = self.events.send(CloudMqttEvent::Disconnected {
                        reason: error.to_string(),
                    });
                    if wait_for_retry(&mut shutdown, retry_delay).await {
                        return Ok(());
                    }
                    retry_delay = next_delay(retry_delay, self.config.reconnect.maximum_delay);
                    continue;
                }
            };

            let mut connected = false;
            loop {
                tokio::select! {
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() {
                            let _ = connection.disconnect().await;
                            return Ok(());
                        }
                    }
                    command = self.commands.recv(), if connected => {
                        let Some(command) = command else {
                            let _ = connection.disconnect().await;
                            return Ok(());
                        };
                        let result = connection.publish(&command.topic, command.payload, 1).await;
                        let _ = command.result.send(result);
                    }
                    incoming = connection.next_event() => {
                        match incoming {
                            Ok(MqttConnectionEvent::Connected) => {
                                connected = true;
                                retry_delay = self.config.reconnect.initial_delay;
                                for topic in self.config.subscriptions() {
                                    if let Err(error) = connection.subscribe(&topic, 1).await {
                                        let _ = self.events.send(CloudMqttEvent::Disconnected {
                                            reason: error.to_string(),
                                        });
                                        connected = false;
                                        break;
                                    }
                                }
                                if connected {
                                    let _ = self.events.send(CloudMqttEvent::Connected);
                                } else {
                                    break;
                                }
                            }
                            Ok(MqttConnectionEvent::Message { topic, payload }) => {
                                if let Some(event) = decode_message(
                                    &topic,
                                    &payload,
                                    &self.config,
                                    &mut telemetry,
                                ) {
                                    let _ = self.events.send(event);
                                }
                            }
                            Ok(MqttConnectionEvent::Disconnected { reason }) => {
                                let _ = self.events.send(CloudMqttEvent::Disconnected { reason });
                                break;
                            }
                            Err(error) => {
                                let _ = self.events.send(CloudMqttEvent::Disconnected {
                                    reason: error.to_string(),
                                });
                                break;
                            }
                        }
                    }
                }
            }
            let _ = connection.disconnect().await;
            if wait_for_retry(&mut shutdown, retry_delay).await {
                return Ok(());
            }
            retry_delay = next_delay(retry_delay, self.config.reconnect.maximum_delay);
        }
    }
}

async fn wait_for_retry(shutdown: &mut watch::Receiver<bool>, delay: Duration) -> bool {
    tokio::select! {
        _ = tokio::time::sleep(delay) => false,
        changed = shutdown.changed() => {
            changed.is_err() || *shutdown.borrow()
        }
    }
}

fn next_delay(current: Duration, maximum: Duration) -> Duration {
    current.saturating_mul(2).min(maximum)
}

#[derive(Default)]
struct TelemetryAccumulator {
    values: HashMap<String, Map<String, Value>>,
}

fn decode_message(
    topic: &str,
    payload: &[u8],
    config: &CloudMqttConfig,
    accumulator: &mut TelemetryAccumulator,
) -> Option<CloudMqttEvent> {
    let parts: Vec<_> = topic.split('/').collect();
    if parts.len() != 5 || parts[..3] != ["q", "2", "d"] {
        return None;
    }
    let device_key = config
        .devices
        .iter()
        .find(|device| device.channel_id == parts[3])?
        .device_key
        .clone();
    let message: Value = match serde_json::from_slice(payload) {
        Ok(message) => message,
        Err(_) => {
            return Some(CloudMqttEvent::MalformedMessage {
                topic: topic.to_owned(),
                byte_len: payload.len(),
            });
        }
    };
    match parts[4] {
        "bus_" => {
            let delta = message
                .get("data")
                .and_then(|data| data.get("kv"))
                .and_then(Value::as_object)?;
            if delta.is_empty() {
                return None;
            }
            let accumulated = accumulator.values.entry(device_key.clone()).or_default();
            let previous = DeviceTelemetry::from_kv(accumulated);
            let update = DeviceTelemetry::from_kv(delta);
            *accumulated = previous.merge_partial(&update).raw;
            Some(CloudMqttEvent::Telemetry {
                device_key,
                delta: delta.clone(),
                accumulated: accumulated.clone(),
            })
        }
        "onl_" => {
            let value = message.get("data")?.get("value")?;
            Some(CloudMqttEvent::Online {
                device_key,
                online: value.as_i64() == Some(1),
            })
        }
        "ack_" => Some(CloudMqttEvent::Acknowledgement {
            device_key,
            payload: message,
        }),
        "sys_" => Some(CloudMqttEvent::System {
            device_key,
            code: message.get("code").and_then(Value::as_i64),
            message: message
                .get("msg")
                .and_then(Value::as_str)
                .map(str::to_owned),
            message_type: message
                .get("type")
                .and_then(Value::as_str)
                .map(str::to_owned),
        }),
        _ => None,
    }
}

struct RumqttConnector;

#[async_trait]
impl MqttConnector for RumqttConnector {
    async fn connect(&self, config: &CloudMqttConfig) -> Result<Box<dyn MqttConnection>> {
        let unix_millis = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis();
        let options = build_mqtt_options(config, unix_millis)?;
        let (client, eventloop) = AsyncClient::new(options, MQTT_COMMAND_CAPACITY);
        Ok(Box::new(RumqttConnection { client, eventloop }))
    }
}

struct RumqttConnection {
    client: AsyncClient,
    eventloop: rumqttc::EventLoop,
}

#[async_trait]
impl MqttConnection for RumqttConnection {
    async fn next_event(&mut self) -> Result<MqttConnectionEvent> {
        loop {
            match self.eventloop.poll().await {
                Ok(Event::Incoming(Incoming::ConnAck(ack))) => {
                    if ack.code == rumqttc::mqttbytes::v4::ConnectReturnCode::Success {
                        return Ok(MqttConnectionEvent::Connected);
                    }
                    return Ok(MqttConnectionEvent::Disconnected {
                        reason: format!("broker rejected MQTT connection: {:?}", ack.code),
                    });
                }
                Ok(Event::Incoming(Incoming::Publish(message))) => {
                    return Ok(MqttConnectionEvent::Message {
                        topic: message.topic,
                        payload: message.payload.to_vec(),
                    });
                }
                Ok(_) => continue,
                Err(error) => {
                    return Err(PecronError::Transport(format!("MQTT connection: {error}")));
                }
            }
        }
    }

    async fn subscribe(&mut self, topic: &str, qos: u8) -> Result<()> {
        let qos = if qos == 0 { QoS::AtMostOnce } else { MQTT_QOS };
        self.client
            .subscribe(topic.to_owned(), qos)
            .await
            .map_err(|error| PecronError::Transport(format!("MQTT subscribe: {error}")))
    }

    async fn publish(&mut self, topic: &str, payload: Vec<u8>, qos: u8) -> Result<()> {
        let qos = if qos == 0 { QoS::AtMostOnce } else { MQTT_QOS };
        self.client
            .publish(topic.to_owned(), qos, false, payload)
            .await
            .map_err(|error| PecronError::Transport(format!("MQTT publish: {error}")))
    }

    async fn disconnect(&mut self) -> Result<()> {
        self.client
            .disconnect()
            .await
            .map_err(|error| PecronError::Transport(format!("MQTT disconnect: {error}")))?;
        let _ = tokio::time::timeout(Duration::from_secs(2), self.eventloop.poll()).await;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::VecDeque,
        sync::atomic::{AtomicUsize, Ordering},
    };

    use serde_json::json;
    use tokio::sync::Mutex;

    use super::*;

    fn test_config() -> CloudMqttConfig {
        CloudMqttConfig::new(
            Region::US,
            "user-42",
            "cloud-token",
            [
                MqttDevice::new("PK1", "DK1").unwrap(),
                MqttDevice::new("PK2", "DK2").unwrap(),
            ],
        )
        .unwrap()
    }

    #[test]
    fn config_uses_region_wss_endpoint_and_upstream_channel_topics() {
        let config = test_config();
        assert_eq!(config.endpoint.scheme(), "wss");
        assert_eq!(config.endpoint.path(), "/ws/v2");
        assert_eq!(config.region(), Region::US);
        assert_eq!(
            config.client_id(1_700_000_000_000),
            "qu_user-42_1700000000000"
        );
        assert_eq!(
            config.subscriptions(),
            [
                "q/2/d/qdPK1DK1/bus_",
                "q/2/d/qdPK1DK1/ack_",
                "q/2/d/qdPK1DK1/onl_",
                "q/2/d/qdPK2DK2/bus_",
                "q/2/d/qdPK2DK2/ack_",
                "q/2/d/qdPK2DK2/onl_",
            ]
        );
        let debug = format!("{config:?}");
        assert!(!debug.contains("cloud-token"));
        assert!(debug.contains("[REDACTED]"));
    }

    #[test]
    fn rumqtt_config_uses_tls_credentials_throttle_and_upstream_client_id() {
        let mut config = test_config();
        config.set_publish_throttle(Duration::from_millis(250));
        let options = build_mqtt_options(&config, 1_700_000_000_000).unwrap();
        assert_eq!(options.client_id(), "qu_user-42_1700000000000");
        assert_eq!(
            options.broker_address(),
            (config.endpoint().as_str().to_owned(), 8443)
        );
        assert_eq!(options.credentials().unwrap().username, "");
        assert_eq!(options.credentials().unwrap().password, "cloud-token");
        assert!(matches!(
            options.transport(),
            rumqttc::Transport::Wss(TlsConfiguration::Rustls(_))
        ));
        assert_eq!(options.keep_alive(), MQTT_KEEP_ALIVE);
        assert!(options.clean_session());
        assert_eq!(options.pending_throttle(), Duration::from_millis(250));
    }

    #[test]
    fn every_supported_region_selects_its_configured_secure_mqtt_endpoint() {
        for (region, expected_host) in [
            (Region::US, "iot-south.landecia.com"),
            (Region::EU, "iot-south.quecteleu.com"),
            (Region::CN, "iot-south.quectelcn.com"),
        ] {
            let config = CloudMqttConfig::new(
                region,
                "uid",
                "token",
                [MqttDevice::new("PK", "DK").unwrap()],
            )
            .unwrap();
            assert_eq!(config.endpoint().scheme(), "wss");
            assert_eq!(config.endpoint().host_str(), Some(expected_host));
            assert_eq!(config.endpoint().path(), "/ws/v2");
        }
    }

    #[test]
    fn config_rejects_invalid_or_ambiguous_devices() {
        assert!(MqttDevice::new("", "DK").is_err());
        assert!(MqttDevice::new("PK/extra", "DK").is_err());
        assert!(CloudMqttConfig::new(Region::US, "", "token", []).is_err());
        assert!(
            CloudMqttConfig::new(
                Region::US,
                "uid",
                "token",
                [
                    MqttDevice::new("PK1", "DK").unwrap(),
                    MqttDevice::new("PK2", "DK").unwrap()
                ]
            )
            .is_err()
        );
    }

    #[test]
    fn bus_messages_merge_partial_state_and_empty_payloads_are_ignored() {
        let config = test_config();
        let mut accumulator = TelemetryAccumulator::default();
        let first = decode_message(
            "q/2/d/qdPK1DK1/bus_",
            br#"{"deviceKey":"DK1","data":{"kv":{"battery_percentage":78,"output_power":100}}}"#,
            &config,
            &mut accumulator,
        )
        .unwrap();
        assert_eq!(
            first,
            CloudMqttEvent::Telemetry {
                device_key: "DK1".into(),
                delta: Map::from_iter([
                    ("battery_percentage".into(), json!(78)),
                    ("output_power".into(), json!(100)),
                ]),
                accumulated: Map::from_iter([
                    ("battery_percentage".into(), json!(78)),
                    ("output_power".into(), json!(100)),
                ]),
            }
        );
        let second = decode_message(
            "q/2/d/qdPK1DK1/bus_",
            br#"{"deviceKey":"DK1","data":{"kv":{"battery_percentage":79}}}"#,
            &config,
            &mut accumulator,
        )
        .unwrap();
        assert_eq!(
            second,
            CloudMqttEvent::Telemetry {
                device_key: "DK1".into(),
                delta: Map::from_iter([("battery_percentage".into(), json!(79))]),
                accumulated: Map::from_iter([
                    ("battery_percentage".into(), json!(79)),
                    ("output_power".into(), json!(100)),
                ]),
            }
        );
        assert!(
            decode_message(
                "q/2/d/qdPK1DK1/bus_",
                br#"{"deviceKey":"DK1","data":{"kv":{}}}"#,
                &config,
                &mut accumulator,
            )
            .is_none()
        );
    }

    #[test]
    fn bus_telemetry_recursively_merges_nested_packets_and_filters_zero_voltage() {
        let config = test_config();
        let mut accumulator = TelemetryAccumulator::default();
        decode_message(
            "q/2/d/qdPK1DK1/bus_",
            br#"{"deviceKey":"DK1","data":{"kv":{"host_packet_data_jdb":{"host_packet_voltage":53.1,"host_packet_electric_percentage":95}}}}"#,
            &config,
            &mut accumulator,
        )
        .unwrap();
        let event = decode_message(
            "q/2/d/qdPK1DK1/bus_",
            br#"{"deviceKey":"DK1","data":{"kv":{"host_packet_data_jdb":{"host_packet_voltage":0,"host_packet_temp":24}}}}"#,
            &config,
            &mut accumulator,
        )
        .unwrap();
        let CloudMqttEvent::Telemetry { accumulated, .. } = event else {
            panic!("bus packet should emit telemetry");
        };
        assert_eq!(
            accumulated["host_packet_data_jdb"]["host_packet_voltage"],
            53.1
        );
        assert_eq!(accumulated["host_packet_data_jdb"]["host_packet_temp"], 24);
        assert_eq!(
            accumulated["host_packet_data_jdb"]["host_packet_electric_percentage"],
            95
        );
    }

    #[test]
    fn message_parser_handles_online_ack_system_and_bad_json_contracts() {
        let config = test_config();
        let mut accumulator = TelemetryAccumulator::default();
        assert_eq!(
            decode_message(
                "q/2/d/qdPK1DK1/onl_",
                br#"{"deviceKey":"DK1","data":{"value":1}}"#,
                &config,
                &mut accumulator,
            ),
            Some(CloudMqttEvent::Online {
                device_key: "DK1".into(),
                online: true
            })
        );
        assert_eq!(
            decode_message(
                "q/2/d/qdPK1DK1/onl_",
                br#"{"deviceKey":"DK1","data":{"value":2}}"#,
                &config,
                &mut accumulator,
            ),
            Some(CloudMqttEvent::Online {
                device_key: "DK1".into(),
                online: false
            })
        );
        assert!(matches!(
            decode_message(
                "q/2/d/qdPK1DK1/ack_",
                br#"{"deviceKey":"DK1","code":200}"#,
                &config,
                &mut accumulator,
            ),
            Some(CloudMqttEvent::Acknowledgement { device_key, .. }) if device_key == "DK1"
        ));
        assert_eq!(
            decode_message(
                "q/2/d/qdPK1DK1/sys_",
                br#"{"deviceKey":"DK1","code":4026,"msg":"limited","type":"BUSI-ERROR"}"#,
                &config,
                &mut accumulator,
            ),
            Some(CloudMqttEvent::System {
                device_key: "DK1".into(),
                code: Some(4026),
                message: Some("limited".into()),
                message_type: Some("BUSI-ERROR".into()),
            })
        );
        assert_eq!(
            decode_message(
                "q/2/d/qdPK1DK1/bus_",
                b"\xffnot-json",
                &config,
                &mut accumulator,
            ),
            Some(CloudMqttEvent::MalformedMessage {
                topic: "q/2/d/qdPK1DK1/bus_".into(),
                byte_len: 9,
            })
        );
        assert!(
            decode_message(
                "q/2/d/unknown/bus_",
                br#"{"data":{"kv":{"battery_percentage":1}}}"#,
                &config,
                &mut accumulator,
            )
            .is_none()
        );
    }

    #[test]
    fn upstream_synthetic_sensor_fixtures_survive_mqtt_payload_decoding() {
        let config = test_config();
        let mut accumulator = TelemetryAccumulator::default();
        for (device_key, channel, fixture) in [
            (
                "DK1",
                "qdPK1DK1",
                include_str!("../../tests/fixtures/mqtt_payloads/e1500_synthetic.json"),
            ),
            (
                "DK2",
                "qdPK2DK2",
                include_str!("../../tests/fixtures/mqtt_payloads/e300_synthetic.json"),
            ),
        ] {
            let values: Map<String, Value> = serde_json::from_str(fixture).unwrap();
            let payload = json!({
                "deviceKey": device_key,
                "data": { "kv": values },
            });
            let topic = format!("q/2/d/{channel}/bus_");
            let event = decode_message(
                &topic,
                &serde_json::to_vec(&payload).unwrap(),
                &config,
                &mut accumulator,
            )
            .unwrap();
            let CloudMqttEvent::Telemetry { delta, .. } = event else {
                panic!("upstream sensor fixture did not decode as telemetry");
            };
            assert_eq!(delta, serde_json::from_str(fixture).unwrap());
        }
    }

    #[derive(Clone)]
    struct ScriptedConnector {
        scripts: Arc<Mutex<VecDeque<Vec<MqttConnectionEvent>>>>,
        connect_count: Arc<AtomicUsize>,
        subscriptions: SubscriptionLog,
        published: PublishLog,
    }

    type SubscriptionLog = Arc<Mutex<Vec<Vec<(String, u8)>>>>;
    type PublishLog = Arc<Mutex<Vec<(String, Vec<u8>, u8)>>>;

    impl ScriptedConnector {
        fn new(scripts: impl IntoIterator<Item = Vec<MqttConnectionEvent>>) -> Self {
            Self {
                scripts: Arc::new(Mutex::new(scripts.into_iter().collect())),
                connect_count: Arc::new(AtomicUsize::new(0)),
                subscriptions: Arc::new(Mutex::new(Vec::new())),
                published: Arc::new(Mutex::new(Vec::new())),
            }
        }
    }

    #[async_trait]
    impl MqttConnector for ScriptedConnector {
        async fn connect(&self, _config: &CloudMqttConfig) -> Result<Box<dyn MqttConnection>> {
            self.connect_count.fetch_add(1, Ordering::SeqCst);
            let mut scripts = self.scripts.lock().await;
            let events = scripts.pop_front().unwrap_or_default();
            Ok(Box::new(ScriptedConnection {
                events: events.into(),
                subscriptions: self.subscriptions.clone(),
                published: self.published.clone(),
                index: self.connect_count.load(Ordering::SeqCst) - 1,
            }))
        }
    }

    struct ScriptedConnection {
        events: VecDeque<MqttConnectionEvent>,
        subscriptions: SubscriptionLog,
        published: PublishLog,
        index: usize,
    }

    #[async_trait]
    impl MqttConnection for ScriptedConnection {
        async fn next_event(&mut self) -> Result<MqttConnectionEvent> {
            match self.events.pop_front() {
                Some(event) => Ok(event),
                None => std::future::pending().await,
            }
        }

        async fn subscribe(&mut self, topic: &str, qos: u8) -> Result<()> {
            let mut all = self.subscriptions.lock().await;
            while all.len() <= self.index {
                all.push(Vec::new());
            }
            all[self.index].push((topic.to_owned(), qos));
            Ok(())
        }

        async fn publish(&mut self, topic: &str, payload: Vec<u8>, qos: u8) -> Result<()> {
            self.published
                .lock()
                .await
                .push((topic.to_owned(), payload, qos));
            Ok(())
        }

        async fn disconnect(&mut self) -> Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn session_resubscribes_once_after_reconnect_and_publishes_binary_device_packet() {
        let connector = Arc::new(ScriptedConnector::new([
            vec![
                MqttConnectionEvent::Connected,
                MqttConnectionEvent::Message {
                    topic: "q/2/d/qdPK1DK1/bus_".into(),
                    payload: br#"{"deviceKey":"DK1","data":{"kv":{"battery_percentage":88}}}"#
                        .to_vec(),
                },
                MqttConnectionEvent::Disconnected {
                    reason: "link lost".into(),
                },
            ],
            vec![MqttConnectionEvent::Connected],
        ]));
        let mut config = test_config();
        config.set_reconnect_policy(
            MqttReconnectPolicy::new(Duration::from_millis(1), Duration::from_millis(2)).unwrap(),
        );
        let (session, handle) = CloudMqttSession::with_connector(config, connector.clone());
        let mut events = handle.subscribe();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let runner = tokio::spawn(session.run(shutdown_rx));

        assert_eq!(events.recv().await.unwrap(), CloudMqttEvent::Connected);
        assert!(matches!(
            events.recv().await.unwrap(),
            CloudMqttEvent::Telemetry { device_key, accumulated, .. }
                if device_key == "DK1" && accumulated["battery_percentage"] == 88
        ));
        assert_eq!(
            events.recv().await.unwrap(),
            CloudMqttEvent::Disconnected {
                reason: "link lost".into()
            }
        );
        assert_eq!(events.recv().await.unwrap(), CloudMqttEvent::Connected);
        handle
            .publish_device_packet("DK1", vec![0xaa, 0xbb, 0xcc])
            .await
            .unwrap();
        shutdown_tx.send(true).unwrap();
        runner.await.unwrap().unwrap();

        assert_eq!(connector.connect_count.load(Ordering::SeqCst), 2);
        let subscriptions = connector.subscriptions.lock().await;
        assert_eq!(subscriptions.len(), 2);
        assert_eq!(subscriptions[0].len(), 6);
        assert_eq!(subscriptions[1].len(), 6);
        assert!(
            subscriptions
                .iter()
                .all(|topics| topics.iter().all(|(_, qos)| *qos == 1))
        );
        assert_eq!(
            *connector.published.lock().await,
            vec![("q/1/d/qdPK1DK1/bus".into(), vec![0xaa, 0xbb, 0xcc], 1)]
        );
    }
}
