//! Pecron cloud MQTT-over-WebSocket session and telemetry events.
//!
//! The session is library-first: construction does not start network work. The
//! embedding application runs [`CloudMqttSession::run`] on its Tokio runtime and
//! signals shutdown through a `watch` channel. This keeps runtime ownership in
//! the application and makes the connection boundary replaceable in tests.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    fmt,
    future::Future,
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicU8, AtomicU16, AtomicU64, Ordering},
    },
    task::Poll,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use rumqttc::{AsyncClient, Event, Incoming, MqttOptions, QoS, TlsConfiguration, Transport};
use serde::Deserialize;
use serde_json::{Map, Value};
use tokio::{
    sync::{broadcast, mpsc, oneshot, watch},
    time::{Instant, timeout_at},
};
use url::Url;

use crate::{
    CloudTokens, Device, PecronError, Region, Result, SecretString, TslProperty,
    cloud_auth::region_settings, telemetry::DeviceTelemetry,
};

const MQTT_EVENT_CAPACITY: usize = 128;
const MQTT_COMMAND_CAPACITY: usize = 64;
const DEFAULT_MQTT_COMMAND_TIMEOUT: Duration = Duration::from_secs(5);
const MQTT_KEEP_ALIVE: Duration = Duration::from_secs(60);
const MQTT_QOS: QoS = QoS::AtLeastOnce;
const COMMAND_PENDING: u8 = 0;
const COMMAND_ADMITTING: u8 = 1;
const COMMAND_PUBLISHING: u8 = 2;
const COMMAND_CANCELLED: u8 = 3;
const COMMAND_ADMITTED: u8 = 4;
const COMMAND_NOT_SENT: u8 = 5;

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

    /// Keep a monitor's established device-key spelling for emitted events
    /// and routed commands while retaining the verified wire channel.
    pub fn with_device_key_alias(mut self, device_key: &str) -> Result<Self> {
        if !self.device_key.eq_ignore_ascii_case(device_key) {
            return Err(PecronError::InvalidInput(
                "an MQTT device alias must match the verified device key".into(),
            ));
        }
        self.device_key = device_key.to_owned();
        Ok(self)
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

fn validate_device_routes(devices: &[MqttDevice]) -> Result<()> {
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
    Ok(())
}

fn find_device_route<'a>(devices: &'a [MqttDevice], device_key: &str) -> Option<&'a MqttDevice> {
    devices
        .iter()
        .find(|device| device.device_key == device_key)
        .or_else(|| {
            let mut aliases = devices
                .iter()
                .filter(|device| device.device_key.eq_ignore_ascii_case(device_key));
            let first = aliases.next()?;
            aliases.next().is_none().then_some(first)
        })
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
    device_tsl: HashMap<String, Vec<TslProperty>>,
    publish_throttle: Duration,
    command_timeout: Duration,
    reconnect: MqttReconnectPolicy,
    broker_rejection_delay: Duration,
}

impl fmt::Debug for CloudMqttConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CloudMqttConfig")
            .field("region", &self.region)
            .field("endpoint", &self.endpoint)
            .field("user_id", &"[REDACTED]")
            .field("access_token", &self.access_token)
            .field("devices", &self.devices)
            .field("device_tsl_count", &self.device_tsl.len())
            .field("publish_throttle", &self.publish_throttle)
            .field("command_timeout", &self.command_timeout)
            .field("reconnect", &self.reconnect)
            .field("broker_rejection_delay", &self.broker_rejection_delay)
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
        validate_device_routes(&devices)?;
        let endpoint = Url::parse(region_settings(region).mqtt_websocket_url)
            .map_err(|error| PecronError::InvalidInput(error.to_string()))?;
        Ok(Self {
            region,
            endpoint,
            user_id,
            access_token: SecretString::new(access_token),
            devices,
            device_tsl: HashMap::new(),
            publish_throttle: Duration::from_millis(100),
            command_timeout: DEFAULT_MQTT_COMMAND_TIMEOUT,
            reconnect: MqttReconnectPolicy::default(),
            broker_rejection_delay: Duration::from_secs(
                crate::config::DEFAULT_MQTT_RECONNECT_INTERVAL,
            ),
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

    /// Attach a device's product TSL so MQTT packet accumulation can preserve
    /// integer-encoded zero updates for advertised BOOL properties.
    pub fn set_device_tsl(&mut self, device_key: &str, properties: Vec<TslProperty>) -> Result<()> {
        let device = find_device_route(&self.devices, device_key).ok_or_else(|| {
            PecronError::InvalidInput(
                "MQTT TSL device key is not configured for this session".into(),
            )
        })?;
        self.device_tsl
            .insert(device.device_key.clone(), properties);
        Ok(())
    }

    fn device_tsl(&self, device_key: &str) -> &[TslProperty] {
        self.device_tsl
            .get(device_key)
            .map(Vec::as_slice)
            .unwrap_or_default()
    }

    /// Set the minimum spacing for outgoing MQTT publishes.
    pub fn set_publish_throttle(&mut self, throttle: Duration) {
        self.publish_throttle = throttle;
    }

    /// Set the end-to-end bound for MQTT command queueing and publish.
    ///
    /// Expired commands that have not crossed the publish boundary are
    /// discarded and reported as definitely unsent. Once a publish has
    /// started, a timeout is reported as indeterminate and must not be
    /// replayed through another transport.
    pub fn set_command_timeout(&mut self, timeout: Duration) -> Result<()> {
        if timeout.is_zero() {
            return Err(PecronError::InvalidInput(
                "MQTT command timeout must be positive".into(),
            ));
        }
        self.command_timeout = timeout;
        Ok(())
    }

    /// End-to-end limit for commands queued through this session.
    pub fn command_timeout(&self) -> Duration {
        self.command_timeout
    }

    /// Set bounded reconnect backoff. The default is one second to one minute.
    pub fn set_reconnect_policy(&mut self, policy: MqttReconnectPolicy) {
        self.reconnect = policy;
    }

    /// Minimum rebuild delay after a Pecron broker rejects the connection.
    /// Zero keeps the ordinary reconnect backoff.
    pub fn set_broker_rejection_delay(&mut self, delay: Duration) {
        self.broker_rejection_delay = delay;
    }

    fn retry_delay(
        &self,
        backoff: Duration,
        rejected: bool,
        attempt_elapsed: Duration,
    ) -> Duration {
        if rejected {
            backoff.max(self.broker_rejection_delay.saturating_sub(attempt_elapsed))
        } else {
            backoff
        }
    }

    /// Cloud region for this MQTT connection.
    pub fn region(&self) -> Region {
        self.region
    }

    /// Current access token for a host-supplied broker connector.
    pub fn access_token(&self) -> &str {
        self.access_token.expose_secret()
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

/// A cloud event together with the wall-clock timestamp captured at the
/// session callback boundary.  The timestamp is intentionally kept outside
/// [`CloudMqttEvent`] so existing event consumers retain their API and
/// equality semantics.
#[derive(Debug, Clone, PartialEq)]
pub struct CloudMqttIngressEvent {
    pub event: CloudMqttEvent,
    /// Monotonic timestamp captured with the callback before event-pump delay.
    pub observed_at: tokio::time::Instant,
    /// Nanosecond wall-clock timestamp captured before MQTT payload decode.
    pub observed_at_unix_nanos: u64,
    /// Millisecond compatibility view of `observed_at_unix_nanos`.
    pub observed_at_unix_ms: u64,
    /// Local minute captured at callback ingress.
    pub local_time: String,
    /// Process-wide callback-arrival identity shared with local/REST sources.
    pub arrival_id: u64,
    /// Last callback stamp for every accumulated raw MQTT field, retained by
    /// the session so a lagging cache can recover source-field chronology.
    pub mqtt_field_versions: HashMap<String, crate::transport::selection::MqttFieldVersion>,
}

/// One incoming packet or lifecycle transition from an MQTT connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MqttConnectionEvent {
    Connected,
    Message {
        topic: String,
        payload: Vec<u8>,
    },
    /// CONNACK reported a non-success status before the session was accepted.
    BrokerRejected {
        reason: String,
    },
    Disconnected {
        reason: String,
    },
}

/// Replaceable MQTT connection used by the session loop and deterministic tests.
#[async_trait]
pub trait MqttConnection: Send {
    async fn next_event(&mut self) -> Result<MqttConnectionEvent>;
    /// Poll one connection event-loop step.
    ///
    /// `None` reports adapter progress that has no user-facing packet, such
    /// as draining an outgoing subscription request. Bootstrap loops use that
    /// signal to retry admission without adding variants to
    /// [`MqttConnectionEvent`]. Existing adapters inherit the event-only
    /// behavior from `next_event`.
    async fn poll_next_event(&mut self) -> Result<Option<MqttConnectionEvent>> {
        self.next_event().await.map(Some)
    }
    async fn subscribe(&mut self, topic: &str, qos: u8) -> Result<()>;
    /// Synchronously attempt to enqueue a subscription without waiting for
    /// the EventLoop to drain its bounded request channel. `QueueFull` asks
    /// the session to poll the connection before retrying.
    fn try_subscribe(&mut self, _topic: &str, _qos: u8) -> MqttSubscribeAdmission {
        MqttSubscribeAdmission::Unsupported
    }
    /// Synchronously attempt bounded client-queue admission when the
    /// connection supports it. `Accepted` means the request has crossed the
    /// possible-send boundary; `DefinitelyNotSent` means it was rejected
    /// before admission. Implementations must keep this operation
    /// nonblocking. Return `Unsupported` to use the legacy async method.
    fn try_publish(&mut self, _topic: &str, _payload: &[u8], _qos: u8) -> MqttPublishAdmission {
        MqttPublishAdmission::Unsupported
    }
    async fn publish(&mut self, topic: &str, payload: Vec<u8>, qos: u8) -> Result<()>;
    async fn disconnect(&mut self) -> Result<()>;
}

/// Result of a nonblocking subscription request-queue admission attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MqttSubscribeAdmission {
    /// This adapter only supports the legacy asynchronous subscribe method.
    Unsupported,
    /// The request was admitted to the connection's bounded queue.
    Accepted,
    /// The bounded queue is full; poll the EventLoop and then retry.
    QueueFull,
    /// The request is invalid or the connection is closed.
    Rejected,
}

/// Result of a synchronous MQTT client-queue admission attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MqttPublishAdmission {
    /// This adapter only supports the legacy asynchronous publish method.
    Unsupported,
    /// The packet was admitted to the MQTT client's outbound queue.
    Accepted,
    /// The packet was rejected before it could be admitted to the queue.
    DefinitelyNotSent,
}

/// Creates one authenticated cloud MQTT connection.
#[async_trait]
pub trait MqttConnector: Send + Sync {
    async fn connect(&self, config: &CloudMqttConfig) -> Result<Box<dyn MqttConnection>>;
}

#[derive(Clone)]
struct SessionCredentials {
    token: Option<SecretString>,
    routes: Arc<SessionRoutes>,
}

struct SessionRoutes {
    devices: Vec<MqttDevice>,
    tsl: HashMap<String, Vec<TslProperty>>,
}

pub(crate) struct MqttPublishRoute {
    credentials: watch::Receiver<SessionCredentials>,
    device: MqttDevice,
}

impl MqttPublishRoute {
    pub(crate) fn device_key(&self) -> &str {
        self.device.device_key()
    }

    pub(crate) fn product_key(&self) -> &str {
        &self.device.product_key
    }
}

/// Handle for receiving cloud messages and sending TTLV command packets.
#[derive(Clone)]
pub struct CloudMqttHandle {
    commands: mpsc::Sender<PublishCommand>,
    credentials: watch::Sender<SessionCredentials>,
    suspended: watch::Receiver<bool>,
    account_id: Arc<str>,
    events: broadcast::Sender<CloudMqttEvent>,
    ingress_events: broadcast::Sender<CloudMqttIngressEvent>,
    latest_ingress_arrival: Arc<AtomicU64>,
    published_arrival_ids: Arc<StdMutex<VecDeque<u64>>>,
    published_arrival_floor: Arc<AtomicU64>,
    initial_routes: Arc<SessionRoutes>,
    command_timeout: Duration,
    packet_id: Arc<AtomicU16>,
}

impl fmt::Debug for CloudMqttHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CloudMqttHandle")
            .field("initial_device_count", &self.initial_routes.devices.len())
            .finish_non_exhaustive()
    }
}

impl CloudMqttHandle {
    /// Suspend broker connections while the managed host reauthenticates.
    /// Existing requests that have not crossed the publish boundary fail
    /// without sending. Reads can continue from the host's telemetry cache.
    pub async fn suspend_for_reauthentication(&self) -> Result<()> {
        let mut suspended = self.suspended.clone();
        let closed = || PecronError::Transport("Pecron MQTT session is no longer running".into());
        if self.credentials.is_closed() {
            return Err(closed());
        }
        self.credentials
            .send_modify(|credentials| credentials.token = None);
        suspended
            .wait_for(|state| *state)
            .await
            .map_err(|_| closed())?;
        Ok(())
    }

    /// Reconnect the current device subscriptions with refreshed credentials
    /// for the same account while retaining existing handles and readers.
    pub fn resume_after_reauthentication(&self, tokens: &CloudTokens) -> Result<()> {
        self.install_credentials(tokens, None)
    }

    pub(crate) fn resume_with_verified_devices(
        &self,
        tokens: &CloudTokens,
        verified_devices: Option<HashSet<String>>,
    ) -> Result<()> {
        let routes = match verified_devices {
            Some(verified) => Arc::new(SessionRoutes {
                devices: self
                    .initial_routes
                    .devices
                    .iter()
                    .filter(|device| verified.contains(&device.device_key.to_ascii_lowercase()))
                    .cloned()
                    .collect(),
                tsl: self.initial_routes.tsl.clone(),
            }),
            None => self.initial_routes.clone(),
        };
        self.install_credentials(tokens, Some(routes))
    }

    /// Resume the same account session with verified channels and their
    /// current TSL. Suspend the session first when preparing replacement
    /// routes. Existing event subscriptions continue on the same handle.
    pub fn resume_with_routes(
        &self,
        tokens: &CloudTokens,
        routes: Vec<(MqttDevice, Vec<TslProperty>)>,
    ) -> Result<()> {
        let mut devices = Vec::with_capacity(routes.len());
        let mut tsl = HashMap::with_capacity(routes.len());
        for (device, properties) in routes {
            tsl.insert(device.device_key.clone(), properties);
            devices.push(device);
        }
        validate_device_routes(&devices)?;
        self.install_credentials(tokens, Some(Arc::new(SessionRoutes { devices, tsl })))
    }

    fn install_credentials(
        &self,
        tokens: &CloudTokens,
        routes: Option<Arc<SessionRoutes>>,
    ) -> Result<()> {
        if tokens.user_id() != Some(self.account_id.as_ref()) {
            return Err(PecronError::Authentication {
                message: "Pecron reauthentication changed the account identity".into(),
                code: None,
            });
        }
        if self.credentials.is_closed() {
            return Err(PecronError::Transport(
                "Pecron MQTT session is no longer running".into(),
            ));
        }
        self.credentials.send_modify(|credentials| {
            credentials.token = Some(SecretString::new(tokens.access_token()));
            if let Some(routes) = routes {
                credentials.routes = routes;
            }
        });
        Ok(())
    }

    /// Return the next protocol packet ID shared by status reads and controls.
    ///
    /// Upstream advances one monitor-wide counter modulo 65535. This preserves
    /// that progression, including the zero value at wrap, across devices and
    /// all cloud TTLV reads and writes in one MQTT session.
    pub(crate) fn next_packet_id(&self) -> u16 {
        let mut current = self.packet_id.load(Ordering::Relaxed);
        loop {
            let next = ((u32::from(current) + 1) % u32::from(u16::MAX)) as u16;
            match self.packet_id.compare_exchange_weak(
                current,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return next,
                Err(observed) => current = observed,
            }
        }
    }

    pub(crate) fn latest_ingress_arrival(&self) -> Arc<AtomicU64> {
        self.latest_ingress_arrival.clone()
    }

    pub(crate) fn published_arrival_ids(&self) -> Arc<StdMutex<VecDeque<u64>>> {
        self.published_arrival_ids.clone()
    }

    pub(crate) fn published_arrival_floor(&self) -> Arc<AtomicU64> {
        self.published_arrival_floor.clone()
    }

    /// Whether this MQTT session is configured for the exact product/device
    /// pair. Device keys alone are insufficient because Pecron topic IDs also
    /// include the product key.
    pub(crate) fn is_configured_device(&self, product_key: &str, device_key: &str) -> bool {
        self.publish_route(device_key).is_ok_and(|route| {
            route.device_key() == device_key && route.product_key() == product_key
        })
    }

    /// Resolve a channel and pin its credential generation before building
    /// a packet whose datapoint IDs depend on that channel's product.
    pub(crate) fn publish_route(&self, device_key: &str) -> Result<MqttPublishRoute> {
        let mut credentials = self.credentials.subscribe();
        let device = {
            let state = credentials.borrow_and_update();
            if state.token.is_none() {
                return Err(PecronError::MqttPublishNotSent {
                    message: "Pecron MQTT is awaiting refreshed credentials".into(),
                });
            }
            find_device_route(&state.routes.devices, device_key).cloned()
        };
        let device = device.ok_or_else(|| {
            if self
                .initial_routes
                .devices
                .iter()
                .any(|device| device.device_key.eq_ignore_ascii_case(device_key))
            {
                PecronError::MqttPublishNotSent {
                    message: "the device has no verified MQTT route".into(),
                }
            } else {
                PecronError::DeviceNotFound(device_key.to_owned())
            }
        })?;
        Ok(MqttPublishRoute {
            credentials,
            device,
        })
    }

    /// Subscribe to session events. Each receiver has an independent cursor.
    pub fn subscribe(&self) -> broadcast::Receiver<CloudMqttEvent> {
        self.events.subscribe()
    }

    /// Subscribe to events stamped at the MQTT callback boundary.  Managed
    /// rule consumers use this independent stream so event scheduling is
    /// based on observation time rather than reader/dequeue time.
    pub fn subscribe_with_arrival(&self) -> broadcast::Receiver<CloudMqttIngressEvent> {
        self.ingress_events.subscribe()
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
        self.publish_device_packet_with_timeout(device_key, payload, self.command_timeout)
            .await
    }

    /// Publish one packet with a caller-selected queue-and-publish deadline.
    ///
    /// If this future is dropped before the session claims the command, the
    /// closed reply channel prevents it from being sent after reconnect.
    /// Synchronous queue admission reports accepted versus definitely-unsent
    /// even if the deadline races that bounded operation. Once admission is
    /// accepted, cancellation is conservatively indeterminate because the
    /// broker may receive it.
    pub async fn publish_device_packet_with_timeout(
        &self,
        device_key: &str,
        payload: impl Into<Vec<u8>>,
        timeout: Duration,
    ) -> Result<()> {
        let route = self.publish_route(device_key)?;
        self.publish_on_route(route, payload, timeout).await
    }

    pub(crate) async fn publish_control_packet(
        &self,
        route: MqttPublishRoute,
        packet: Vec<u8>,
    ) -> Result<()> {
        self.publish_on_route(route, packet, self.command_timeout)
            .await
    }

    async fn publish_on_route(
        &self,
        route: MqttPublishRoute,
        payload: impl Into<Vec<u8>>,
        timeout: Duration,
    ) -> Result<()> {
        if timeout.is_zero() {
            return Err(PecronError::MqttPublishNotSent {
                message: "the command deadline was already expired".into(),
            });
        }
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| PecronError::InvalidInput("MQTT command timeout is too large".into()))?;
        let stage = Arc::new(AtomicU8::new(COMMAND_PENDING));
        let _cancellation = PublishCancellationGuard(stage.clone());
        let (result_tx, result_rx) = oneshot::channel();
        let command = PublishCommand {
            credentials: Some(route.credentials),
            topic: format!("q/1/d/{}/bus", route.device.channel_id),
            payload: payload.into(),
            deadline,
            stage: stage.clone(),
            result: result_tx,
        };
        match timeout_at(deadline, self.commands.send(command)).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => {
                stage.store(COMMAND_CANCELLED, Ordering::Release);
                return Err(PecronError::MqttPublishNotSent {
                    message: "the MQTT session has stopped".into(),
                });
            }
            Err(_) => {
                stage.store(COMMAND_CANCELLED, Ordering::Release);
                return Err(PecronError::MqttPublishNotSent {
                    message: "the command expired before queue admission".into(),
                });
            }
        }

        wait_for_publish_completion(deadline, stage, result_rx).await
    }
}

async fn wait_for_publish_completion(
    deadline: Instant,
    stage: Arc<AtomicU8>,
    mut result_rx: oneshot::Receiver<PublishCompletion>,
) -> Result<()> {
    match timeout_at(deadline, &mut result_rx).await {
        Ok(Ok(completion)) => resolve_publish_completion(completion, deadline),
        Ok(Err(_)) => Err(classify_publish_stage(
            stage.load(Ordering::Acquire),
            "the MQTT session stopped before reporting a result",
        )),
        Err(_) => {
            let before_publish = stage.compare_exchange(
                COMMAND_PENDING,
                COMMAND_CANCELLED,
                Ordering::AcqRel,
                Ordering::Acquire,
            );
            if before_publish.is_ok() {
                return Err(PecronError::MqttPublishNotSent {
                    message: "the command expired before publish began".into(),
                });
            }
            match stage.load(Ordering::Acquire) {
                COMMAND_NOT_SENT | COMMAND_CANCELLED => Err(PecronError::MqttPublishNotSent {
                    message: "the command expired before publish admission".into(),
                }),
                // The session's async publish is itself deadline-bound.
                // Reading its stamped completion avoids returning success
                // solely because this caller was polled first or last.
                _ => match result_rx.await {
                    Ok(completion) => resolve_publish_completion(completion, deadline),
                    Err(_) => Err(classify_publish_stage(
                        stage.load(Ordering::Acquire),
                        "the MQTT session stopped before reporting a result",
                    )),
                },
            }
        }
    }
}

/// Atomically cancel an unpublished command whenever the caller drops its
/// future, including the race between the session's closed-reply check and
/// its queue-admission claim.
struct PublishCancellationGuard(Arc<AtomicU8>);

impl Drop for PublishCancellationGuard {
    fn drop(&mut self) {
        let _ = self.0.compare_exchange(
            COMMAND_PENDING,
            COMMAND_CANCELLED,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
}

fn classify_publish_stage(stage: u8, message: &str) -> PecronError {
    if matches!(
        stage,
        COMMAND_PENDING | COMMAND_CANCELLED | COMMAND_NOT_SENT
    ) {
        PecronError::MqttPublishNotSent {
            message: message.to_owned(),
        }
    } else {
        PecronError::MqttPublishIndeterminate {
            message: message.to_owned(),
        }
    }
}

struct PublishCommand {
    credentials: Option<watch::Receiver<SessionCredentials>>,
    topic: String,
    payload: Vec<u8>,
    deadline: Instant,
    stage: Arc<AtomicU8>,
    result: oneshot::Sender<PublishCompletion>,
}

#[derive(Debug)]
struct PublishCompletion {
    result: Result<()>,
    completed_at: Instant,
}

impl PublishCompletion {
    fn now(result: Result<()>) -> Self {
        Self {
            result,
            completed_at: Instant::now(),
        }
    }

    fn at(result: Result<()>, completed_at: Instant) -> Self {
        Self {
            result,
            completed_at,
        }
    }
}

fn resolve_publish_completion(completion: PublishCompletion, deadline: Instant) -> Result<()> {
    let definitely_not_sent = matches!(
        &completion.result,
        Err(PecronError::MqttPublishNotSent { .. })
    );
    if completion.completed_at <= deadline || definitely_not_sent {
        completion.result
    } else {
        Err(PecronError::MqttPublishIndeterminate {
            message: "the MQTT publish completed after its command deadline".into(),
        })
    }
}

enum LegacyPublishFirstPoll {
    NotStarted,
    Completed(Result<()>, Instant),
}

fn normalize_legacy_publish_result(result: Result<()>) -> Result<()> {
    match result {
        Ok(()) => Ok(()),
        Err(PecronError::MqttPublishNotSent { message }) => {
            Err(PecronError::MqttPublishNotSent { message })
        }
        Err(_) => Err(PecronError::MqttPublishIndeterminate {
            message: "the MQTT publish failed after it may have been accepted".into(),
        }),
    }
}

fn stage_for_publish_result(result: &Result<()>) -> u8 {
    match result {
        Ok(()) => COMMAND_ADMITTED,
        Err(PecronError::MqttPublishNotSent { .. }) => COMMAND_NOT_SENT,
        Err(_) => COMMAND_PUBLISHING,
    }
}

#[cfg(test)]
#[derive(Clone)]
pub(crate) struct PublishTestGate {
    reached: Arc<tokio::sync::Notify>,
    resume: Arc<tokio::sync::Notify>,
}

#[cfg(test)]
impl PublishTestGate {
    pub(crate) fn new() -> Self {
        Self {
            reached: Arc::new(tokio::sync::Notify::new()),
            resume: Arc::new(tokio::sync::Notify::new()),
        }
    }

    pub(crate) async fn wait_until_reached(&self) {
        self.reached.notified().await;
    }

    pub(crate) fn resume(&self) {
        self.resume.notify_one();
    }

    async fn pause(&self) {
        self.reached.notify_one();
        self.resume.notified().await;
    }
}

/// Cancellation-friendly MQTT session runner.
pub struct CloudMqttSession {
    config: CloudMqttConfig,
    connector: Arc<dyn MqttConnector>,
    commands: mpsc::Receiver<PublishCommand>,
    credentials: watch::Receiver<SessionCredentials>,
    suspended: watch::Sender<bool>,
    events: broadcast::Sender<CloudMqttEvent>,
    ingress_events: broadcast::Sender<CloudMqttIngressEvent>,
    latest_ingress_arrival: Arc<AtomicU64>,
    published_arrival_ids: Arc<StdMutex<VecDeque<u64>>>,
    published_arrival_floor: Arc<AtomicU64>,
    #[cfg(test)]
    before_publish_claim_test_gate: Option<PublishTestGate>,
    #[cfg(test)]
    before_admission_stamp_test_gate: Option<PublishTestGate>,
    #[cfg(test)]
    after_sync_admission_test_gate: Option<PublishTestGate>,
    #[cfg(test)]
    after_publish_result_test_notify: Option<Arc<tokio::sync::Notify>>,
    #[cfg(test)]
    after_unsupported_test_gate: Option<PublishTestGate>,
    #[cfg(test)]
    after_legacy_claim_test_gate: Option<PublishTestGate>,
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
        let (ingress_events, _) = broadcast::channel(MQTT_EVENT_CAPACITY);
        let latest_ingress_arrival = Arc::new(AtomicU64::new(0));
        let published_arrival_ids = Arc::new(StdMutex::new(VecDeque::new()));
        let published_arrival_floor = Arc::new(AtomicU64::new(0));
        let initial_routes = Arc::new(SessionRoutes {
            devices: config.devices.clone(),
            tsl: config.device_tsl.clone(),
        });
        let (credential_updates, credentials) = watch::channel(SessionCredentials {
            token: Some(config.access_token.clone()),
            routes: initial_routes.clone(),
        });
        let (suspended_tx, suspended) = watch::channel(false);
        let handle = CloudMqttHandle {
            commands: commands_tx,
            credentials: credential_updates,
            suspended,
            account_id: Arc::from(config.user_id.as_str()),
            events: events.clone(),
            ingress_events: ingress_events.clone(),
            latest_ingress_arrival: latest_ingress_arrival.clone(),
            published_arrival_ids: published_arrival_ids.clone(),
            published_arrival_floor: published_arrival_floor.clone(),
            initial_routes,
            command_timeout: config.command_timeout,
            packet_id: Arc::new(AtomicU16::new(0)),
        };
        (
            Self {
                config,
                connector,
                commands,
                credentials,
                suspended: suspended_tx,
                events,
                ingress_events,
                latest_ingress_arrival,
                published_arrival_ids,
                published_arrival_floor,
                #[cfg(test)]
                before_publish_claim_test_gate: None,
                #[cfg(test)]
                before_admission_stamp_test_gate: None,
                #[cfg(test)]
                after_sync_admission_test_gate: None,
                #[cfg(test)]
                after_publish_result_test_notify: None,
                #[cfg(test)]
                after_unsupported_test_gate: None,
                #[cfg(test)]
                after_legacy_claim_test_gate: None,
            },
            handle,
        )
    }

    fn emit_event(&self, event: CloudMqttEvent) {
        crate::transport::selection::with_ingress_stamp(|stamp| {
            self.emit_event_with_stamp(event, stamp, HashMap::new());
        });
    }

    fn emit_event_with_stamp(
        &self,
        event: CloudMqttEvent,
        stamp: crate::transport::selection::IngressStamp,
        mqtt_field_versions: HashMap<String, crate::transport::selection::MqttFieldVersion>,
    ) {
        {
            let mut published = self
                .published_arrival_ids
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            published.push_back(stamp.arrival_id);
            // This mirrors the bounded event fan-out while retaining enough
            // identities for snapshot cuts to locate the last callback at or
            // before their cutoff. Readers treat an overflowed, ambiguous cut
            // as a provenance gap instead of waiting on newer callbacks.
            while published.len() > MQTT_EVENT_CAPACITY * 2 {
                if let Some(pruned) = published.pop_front() {
                    self.published_arrival_floor
                        .store(pruned, Ordering::Release);
                }
            }
        }
        let _ = self.events.send(event.clone());
        let _ = self.ingress_events.send(CloudMqttIngressEvent {
            event,
            observed_at: stamp.observed_at,
            observed_at_unix_nanos: stamp.unix_nanos,
            observed_at_unix_ms: stamp.unix_nanos / 1_000_000,
            local_time: stamp.local_time,
            arrival_id: stamp.arrival_id,
            mqtt_field_versions,
        });
        self.latest_ingress_arrival
            .store(stamp.arrival_id, Ordering::Release);
    }

    #[cfg(test)]
    pub(crate) fn pause_before_publish_claim_for_test(&mut self, gate: PublishTestGate) {
        self.before_publish_claim_test_gate = Some(gate);
    }

    #[cfg(test)]
    pub(crate) fn pause_before_admission_stamp_for_test(&mut self, gate: PublishTestGate) {
        self.before_admission_stamp_test_gate = Some(gate);
    }

    #[cfg(test)]
    pub(crate) fn pause_after_sync_admission_for_test(&mut self, gate: PublishTestGate) {
        self.after_sync_admission_test_gate = Some(gate);
    }

    #[cfg(test)]
    pub(crate) fn notify_after_publish_result_for_test(
        &mut self,
        notify: Arc<tokio::sync::Notify>,
    ) {
        self.after_publish_result_test_notify = Some(notify);
    }

    #[cfg(test)]
    pub(crate) fn pause_after_unsupported_for_test(&mut self, gate: PublishTestGate) {
        self.after_unsupported_test_gate = Some(gate);
    }

    #[cfg(test)]
    pub(crate) fn pause_after_legacy_claim_for_test(&mut self, gate: PublishTestGate) {
        self.after_legacy_claim_test_gate = Some(gate);
    }

    /// Run until `shutdown` becomes true or all shutdown senders are dropped.
    ///
    /// The method owns the MQTT loop but starts no runtime or background task.
    /// On every broker recovery it re-subscribes each configured channel once.
    pub async fn run(mut self, mut shutdown: watch::Receiver<bool>) -> Result<()> {
        let mut retry_delay = self.config.reconnect.initial_delay;
        let mut rejection_pending = false;
        let mut last_attempt_started = Instant::now();
        let mut telemetry = TelemetryAccumulator::default();

        'sessions: loop {
            if *shutdown.borrow() {
                return Ok(());
            }
            let credentials = self.credentials.borrow_and_update().clone();
            let Some(token) = credentials.token else {
                self.suspended.send_replace(true);
                tokio::select! {
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() || shutdown.has_changed().is_err() {
                            return Ok(());
                        }
                    }
                    updated = self.credentials.changed() => {
                        if updated.is_err() {
                            return Ok(());
                        }
                        retry_delay = self.config.reconnect.initial_delay;
                    }
                    command = self.commands.recv() => {
                        let Some(command) = command else { return Ok(()) };
                        command.stage.store(COMMAND_NOT_SENT, Ordering::Release);
                        let _ = command.result.send(PublishCompletion::now(Err(
                            PecronError::MqttPublishNotSent {
                                message: "Pecron MQTT is awaiting refreshed credentials".into(),
                            },
                        )));
                    }
                }
                continue;
            };
            self.suspended.send_replace(false);
            if self.config.access_token != token {
                rejection_pending = false;
                retry_delay = self.config.reconnect.initial_delay;
            }
            self.config.access_token = token;
            let rejection_remaining = self
                .config
                .broker_rejection_delay
                .saturating_sub(last_attempt_started.elapsed());
            if rejection_pending && !rejection_remaining.is_zero() {
                // A route update can cancel an in-flight replacement before
                // CONNACK. Recheck the same-token boundary before opening the
                // next connection, even when no transport error was emitted.
                if wait_for_retry(
                    &mut shutdown,
                    &mut self.credentials,
                    rejection_remaining,
                    Some(&self.config.access_token),
                )
                .await
                {
                    return Ok(());
                }
                continue;
            }
            for previous in &self.config.devices {
                if !credentials.routes.devices.contains(previous) {
                    telemetry.values.remove(&previous.device_key);
                    telemetry.field_versions.remove(&previous.device_key);
                }
            }
            self.config.devices.clone_from(&credentials.routes.devices);
            self.config.device_tsl.clone_from(&credentials.routes.tsl);
            let attempt_started = Instant::now();
            last_attempt_started = attempt_started;
            let connection_result = tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        return Ok(());
                    }
                    continue;
                }
                _ = self.credentials.changed(), if self.credentials.has_changed().is_ok() => {
                    retry_delay = self.config.reconnect.initial_delay;
                    continue;
                }
                connection = self.connector.connect(&self.config) => connection,
            };
            let mut connection = match connection_result {
                Ok(connection) => connection,
                Err(error) => {
                    self.emit_event(CloudMqttEvent::Disconnected {
                        reason: error.to_string(),
                    });
                    let delay = self.config.retry_delay(
                        retry_delay,
                        rejection_pending,
                        attempt_started.elapsed(),
                    );
                    if wait_for_retry(
                        &mut shutdown,
                        &mut self.credentials,
                        delay,
                        rejection_pending.then_some(&self.config.access_token),
                    )
                    .await
                    {
                        return Ok(());
                    }
                    retry_delay = next_delay(retry_delay, self.config.reconnect.maximum_delay);
                    continue;
                }
            };

            let mut connected = false;
            let mut pending_subscriptions: VecDeque<String> = VecDeque::new();
            #[cfg(test)]
            let before_publish_claim_test_gate = self.before_publish_claim_test_gate.clone();
            #[cfg(test)]
            let before_admission_stamp_test_gate = self.before_admission_stamp_test_gate.clone();
            #[cfg(test)]
            let after_sync_admission_test_gate = self.after_sync_admission_test_gate.clone();
            #[cfg(test)]
            let after_publish_result_test_notify = self.after_publish_result_test_notify.clone();
            #[cfg(test)]
            let after_unsupported_test_gate = self.after_unsupported_test_gate.clone();
            #[cfg(test)]
            let after_legacy_claim_test_gate = self.after_legacy_claim_test_gate.clone();
            let mut reconnect_with_credentials = false;
            let mut connection_rejected = false;
            'connected: loop {
                if matches!(self.credentials.has_changed(), Ok(true)) {
                    reconnect_with_credentials = true;
                    break;
                }
                let mut subscription_rejection = None;
                if connected {
                    while let Some(topic) = pending_subscriptions.front().cloned() {
                        let subscription = match connection.try_subscribe(&topic, 1) {
                            MqttSubscribeAdmission::Accepted => Ok(true),
                            MqttSubscribeAdmission::QueueFull => Ok(false),
                            MqttSubscribeAdmission::Rejected => {
                                Err("MQTT subscription was rejected before queue admission"
                                    .to_owned())
                            }
                            MqttSubscribeAdmission::Unsupported => connection
                                .subscribe(&topic, 1)
                                .await
                                .map(|()| true)
                                .map_err(|error| error.to_string()),
                        };
                        match subscription {
                            Ok(true) => {
                                pending_subscriptions.pop_front();
                                if pending_subscriptions.is_empty() {
                                    self.emit_event(CloudMqttEvent::Connected);
                                    break;
                                }
                            }
                            Ok(false) => break,
                            Err(reason) => {
                                subscription_rejection = Some(reason);
                                break;
                            }
                        }
                    }
                }
                if let Some(reason) = subscription_rejection {
                    self.emit_event(CloudMqttEvent::Disconnected { reason });
                    break;
                }
                if connected && !pending_subscriptions.is_empty() {
                    let incoming = {
                        let mut incoming_event = Box::pin(connection.poll_next_event());
                        loop {
                            tokio::select! {
                                changed = shutdown.changed() => {
                                    if changed.is_err() || *shutdown.borrow() {
                                        // Drop the in-flight poll and connection rather
                                        // than wait on a potentially saturated queue.
                                        return Ok(());
                                    }
                                }
                                _ = self.credentials.changed(), if self.credentials.has_changed().is_ok() => {
                                    reconnect_with_credentials = true;
                                    break 'connected;
                                }
                                command = self.commands.recv() => {
                                    let Some(command) = command else {
                                        return Ok(());
                                    };
                                    command.stage.store(COMMAND_NOT_SENT, Ordering::Release);
                                    let _ = command.result.send(PublishCompletion::now(Err(
                                        PecronError::MqttPublishNotSent {
                                            message: "the MQTT session is still queuing device subscriptions".into(),
                                        },
                                    )));
                                }
                                event = &mut incoming_event => break event,
                            }
                        }
                    };
                    match incoming {
                        Ok(Some(MqttConnectionEvent::Connected)) => {
                            retry_delay = self.config.reconnect.initial_delay;
                            rejection_pending = false;
                            pending_subscriptions =
                                self.config.subscriptions().into_iter().collect();
                        }
                        Ok(Some(MqttConnectionEvent::Message { topic, payload })) => {
                            crate::transport::selection::with_ingress_stamp(|stamp| {
                                if let Some(event) = decode_message_with_stamp(
                                    &topic,
                                    &payload,
                                    &self.config,
                                    &mut telemetry,
                                    &stamp,
                                ) {
                                    let field_versions = telemetry.field_versions_for_event(&event);
                                    self.emit_event_with_stamp(event, stamp, field_versions);
                                }
                            });
                        }
                        Ok(Some(MqttConnectionEvent::Disconnected { reason })) => {
                            self.emit_event(CloudMqttEvent::Disconnected { reason });
                            break;
                        }
                        Ok(Some(MqttConnectionEvent::BrokerRejected { reason })) => {
                            connection_rejected = true;
                            self.emit_event(CloudMqttEvent::Disconnected { reason });
                            break;
                        }
                        Ok(None) => {}
                        Err(error) => {
                            self.emit_event(CloudMqttEvent::Disconnected {
                                reason: error.to_string(),
                            });
                            break;
                        }
                    }
                    continue;
                }
                tokio::select! {
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() {
                            let _ = connection.disconnect().await;
                            return Ok(());
                        }
                    }
                    _ = self.credentials.changed(), if self.credentials.has_changed().is_ok() => {
                        reconnect_with_credentials = true;
                        break 'connected;
                    }
                    command = self.commands.recv(), if connected => {
                        let Some(command) = command else {
                            let _ = connection.disconnect().await;
                            return Ok(());
                        };
                        let completion = if !matches!(self.credentials.has_changed(), Ok(false)) || command.credentials.as_ref().is_some_and(
                            |credentials| !matches!(credentials.has_changed(), Ok(false)),
                        ) {
                            command.stage.store(COMMAND_NOT_SENT, Ordering::Release);
                            PublishCompletion::now(Err(PecronError::MqttPublishNotSent {
                                message: "Pecron MQTT credentials changed before publish began".into(),
                            }))
                        } else if command.result.is_closed()
                            || Instant::now() >= command.deadline
                        {
                            let _ = command.stage.compare_exchange(
                                COMMAND_PENDING,
                                COMMAND_CANCELLED,
                                Ordering::AcqRel,
                                Ordering::Acquire,
                            );
                            PublishCompletion::now(Err(PecronError::MqttPublishNotSent {
                                message: "the command expired or was cancelled before publish began".into(),
                            }))
                        } else {
                            #[cfg(test)]
                            if let Some(gate) = &before_publish_claim_test_gate {
                                gate.pause().await;
                            }
                            if command
                                .stage
                                .compare_exchange(
                                    COMMAND_PENDING,
                                    COMMAND_ADMITTING,
                                    Ordering::AcqRel,
                                    Ordering::Acquire,
                                )
                                .is_err()
                            {
                                PublishCompletion::now(Err(PecronError::MqttPublishNotSent {
                                    message: "the command was cancelled before publish began".into(),
                                }))
                            } else if !matches!(self.credentials.has_changed(), Ok(false)) || command.credentials.as_ref().is_some_and(
                                |credentials| !matches!(credentials.has_changed(), Ok(false)),
                            ) {
                                command.stage.store(COMMAND_NOT_SENT, Ordering::Release);
                                PublishCompletion::now(Err(PecronError::MqttPublishNotSent {
                                    message: "Pecron MQTT credentials changed before publish admission".into(),
                                }))
                            } else if Instant::now() >= command.deadline {
                                command.stage.store(COMMAND_NOT_SENT, Ordering::Release);
                                PublishCompletion::now(Err(PecronError::MqttPublishNotSent {
                                    message: "the command expired before publish admission".into(),
                                }))
                            } else {
                                let admission = connection.try_publish(
                                    &command.topic,
                                    &command.payload,
                                    1,
                                );
                                #[cfg(test)]
                                if !matches!(admission, MqttPublishAdmission::Unsupported) {
                                    if let Some(gate) = &before_admission_stamp_test_gate {
                                        gate.pause().await;
                                    }
                                }
                                let admission_at = Instant::now();
                                #[cfg(test)]
                                if !matches!(admission, MqttPublishAdmission::Unsupported) {
                                    if let Some(gate) = &after_sync_admission_test_gate {
                                        gate.pause().await;
                                    }
                                }
                                match admission {
                                    MqttPublishAdmission::Accepted => {
                                        command.stage.store(COMMAND_ADMITTED, Ordering::Release);
                                        PublishCompletion::at(Ok(()), admission_at)
                                    }
                                    MqttPublishAdmission::DefinitelyNotSent => {
                                        command.stage.store(COMMAND_NOT_SENT, Ordering::Release);
                                        PublishCompletion::at(
                                            Err(PecronError::MqttPublishNotSent {
                                                message: "the MQTT client rejected the request before queue admission".into(),
                                            }),
                                            admission_at,
                                        )
                                    }
                                    MqttPublishAdmission::Unsupported => {
                                        #[cfg(test)]
                                        if let Some(gate) = &after_unsupported_test_gate {
                                            gate.pause().await;
                                        }
                                        let reset = command.stage.compare_exchange(
                                            COMMAND_ADMITTING,
                                            COMMAND_PENDING,
                                            Ordering::AcqRel,
                                            Ordering::Acquire,
                                        );
                                        if reset.is_err() {
                                            PublishCompletion::now(Err(
                                                PecronError::MqttPublishNotSent {
                                                    message: "the command was cancelled before legacy publish".into(),
                                                },
                                            ))
                                        } else if command.result.is_closed()
                                            || Instant::now() >= command.deadline
                                        {
                                            let _ = command.stage.compare_exchange(
                                                COMMAND_PENDING,
                                                COMMAND_CANCELLED,
                                                Ordering::AcqRel,
                                                Ordering::Acquire,
                                            );
                                            PublishCompletion::now(Err(
                                                PecronError::MqttPublishNotSent {
                                                    message: "the command expired before legacy publish".into(),
                                                },
                                            ))
                                        } else {
                                            if command
                                                .stage
                                                .compare_exchange(
                                                    COMMAND_PENDING,
                                                    COMMAND_PUBLISHING,
                                                    Ordering::AcqRel,
                                                    Ordering::Acquire,
                                                )
                                                .is_err()
                                            {
                                                PublishCompletion::now(Err(
                                                    PecronError::MqttPublishNotSent {
                                                        message: "the command was cancelled before legacy publish began".into(),
                                                    },
                                                ))
                                            } else {
                                                #[cfg(test)]
                                                if let Some(gate) = &after_legacy_claim_test_gate {
                                                    gate.pause().await;
                                                }
                                                let mut publish_future = Box::pin(
                                                    connection.publish(
                                                        &command.topic,
                                                        command.payload,
                                                        1,
                                                    ),
                                                );
                                                let mut first_poll_started = false;
                                                let guarded_publish = std::future::poll_fn(|cx| {
                                                    // Tokio's timeout polls the wrapped future
                                                    // before its timer. Check the deadline on
                                                    // every adapter poll so a legacy future that
                                                    // becomes ready late cannot enqueue on that
                                                    // post-deadline poll.
                                                    if command.result.is_closed()
                                                        || Instant::now() >= command.deadline
                                                    {
                                                        if first_poll_started {
                                                            return Poll::Ready(
                                                                LegacyPublishFirstPoll::Completed(
                                                                    Err(PecronError::MqttPublishIndeterminate {
                                                                        message: "the command deadline expired after legacy publish began".into(),
                                                                    }),
                                                                    Instant::now(),
                                                                ),
                                                            );
                                                        }
                                                        command.stage.store(
                                                            COMMAND_NOT_SENT,
                                                            Ordering::Release,
                                                        );
                                                        return Poll::Ready(
                                                            LegacyPublishFirstPoll::NotStarted,
                                                        );
                                                    }
                                                    if !first_poll_started {
                                                        // Recheck after claiming PUBLISHING and
                                                        // immediately before the first adapter
                                                        // poll. This closes the preemption window
                                                        // between the claim and future execution.
                                                        if Instant::now() >= command.deadline
                                                            || !matches!(self.credentials.has_changed(), Ok(false))
                                                            || command.credentials.as_ref().is_some_and(
                                                                |credentials| !matches!(credentials.has_changed(), Ok(false)),
                                                            )
                                                        {
                                                            command.stage.store(
                                                                COMMAND_NOT_SENT,
                                                                Ordering::Release,
                                                            );
                                                            return Poll::Ready(
                                                                LegacyPublishFirstPoll::NotStarted,
                                                            );
                                                        }
                                                        first_poll_started = true;
                                                    }
                                                    match publish_future.as_mut().poll(cx) {
                                                        Poll::Ready(result) => Poll::Ready(
                                                            LegacyPublishFirstPoll::Completed(
                                                                result,
                                                                Instant::now(),
                                                            ),
                                                        ),
                                                        Poll::Pending => Poll::Pending,
                                                    }
                                                });
                                                match timeout_at(command.deadline, guarded_publish)
                                                    .await
                                                {
                                                    Ok(LegacyPublishFirstPoll::NotStarted) => {
                                                        PublishCompletion::now(Err(
                                                            PecronError::MqttPublishNotSent {
                                                                message: "the command expired, was cancelled, or changed routes before legacy publish began".into(),
                                                            },
                                                        ))
                                                    }
                                                    Ok(LegacyPublishFirstPoll::Completed(
                                                        result,
                                                        at,
                                                    )) => {
                                                        let result =
                                                            normalize_legacy_publish_result(result);
                                                        command.stage.store(
                                                            stage_for_publish_result(&result),
                                                            Ordering::Release,
                                                        );
                                                        PublishCompletion::at(result, at)
                                                    }
                                                    Err(_) => {
                                                        PublishCompletion::now(Err(
                                                            PecronError::MqttPublishIndeterminate {
                                                                message: "the command deadline expired after legacy publish began".into(),
                                                            },
                                                        ))
                                                    }
                                                }
                                            }
                                    }
                                }
                            }
                        }
                    };
                        let _ = command.result.send(completion);
                        #[cfg(test)]
                        if let Some(notify) = &after_publish_result_test_notify {
                            notify.notify_one();
                        }
                    }
                    incoming = connection.next_event() => {
                        match incoming {
                            Ok(MqttConnectionEvent::Connected) => {
                                connected = true;
                                retry_delay = self.config.reconnect.initial_delay;
                                rejection_pending = false;
                                pending_subscriptions =
                                    self.config.subscriptions().into_iter().collect();
                            }
                            Ok(MqttConnectionEvent::Message { topic, payload }) => {
                                crate::transport::selection::with_ingress_stamp(|stamp| {
                                    if let Some(event) = decode_message_with_stamp(
                                        &topic,
                                        &payload,
                                        &self.config,
                                        &mut telemetry,
                                        &stamp,
                                    ) {
                                        let field_versions =
                                            telemetry.field_versions_for_event(&event);
                                        self.emit_event_with_stamp(event, stamp, field_versions);
                                    }
                                });
                            }
                            Ok(MqttConnectionEvent::Disconnected { reason }) => {
                                self.emit_event(CloudMqttEvent::Disconnected { reason });
                                break;
                            }
                            Ok(MqttConnectionEvent::BrokerRejected { reason }) => {
                                connection_rejected = true;
                                self.emit_event(CloudMqttEvent::Disconnected { reason });
                                break;
                            }
                            Err(error) => {
                                self.emit_event(CloudMqttEvent::Disconnected {
                                    reason: error.to_string(),
                                });
                                break;
                            }
                        }
                    }
                }
            }
            rejection_pending |= connection_rejected;
            if rejection_pending {
                // There is no accepted session to disconnect. Driving the
                // rumqttc loop here could dial again before the cooldown.
                drop(connection);
            } else {
                let _ = connection.disconnect().await;
            }
            if reconnect_with_credentials {
                retry_delay = self.config.reconnect.initial_delay;
                self.emit_event(CloudMqttEvent::Disconnected {
                    reason: "Pecron MQTT credentials changed".into(),
                });
                continue 'sessions;
            }
            let delay =
                self.config
                    .retry_delay(retry_delay, rejection_pending, attempt_started.elapsed());
            if wait_for_retry(
                &mut shutdown,
                &mut self.credentials,
                delay,
                rejection_pending.then_some(&self.config.access_token),
            )
            .await
            {
                return Ok(());
            }
            retry_delay = next_delay(retry_delay, self.config.reconnect.maximum_delay);
        }
    }
}

async fn wait_for_retry(
    shutdown: &mut watch::Receiver<bool>,
    credentials: &mut watch::Receiver<SessionCredentials>,
    delay: Duration,
    rejected_token: Option<&SecretString>,
) -> bool {
    let timer = tokio::time::sleep(delay);
    tokio::pin!(timer);
    loop {
        tokio::select! {
            _ = &mut timer => return false,
            changed = credentials.changed(), if credentials.has_changed().is_ok() => {
                if changed.is_err() || rejected_token.is_none() || credentials.borrow().token.as_ref() != rejected_token {
                    return false;
                }
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return true;
                }
                if rejected_token.is_none() {
                    return false;
                }
            }
        }
    }
}

fn next_delay(current: Duration, maximum: Duration) -> Duration {
    current.saturating_mul(2).min(maximum)
}

#[derive(Default)]
struct TelemetryAccumulator {
    values: HashMap<String, Map<String, Value>>,
    field_versions: HashMap<String, HashMap<String, crate::transport::selection::MqttFieldVersion>>,
}

impl TelemetryAccumulator {
    fn field_versions_for_event(
        &self,
        event: &CloudMqttEvent,
    ) -> HashMap<String, crate::transport::selection::MqttFieldVersion> {
        let CloudMqttEvent::Telemetry { device_key, .. } = event else {
            return HashMap::new();
        };
        self.field_versions
            .get(device_key)
            .cloned()
            .unwrap_or_default()
    }
}

#[cfg(test)]
fn decode_message(
    topic: &str,
    payload: &[u8],
    config: &CloudMqttConfig,
    accumulator: &mut TelemetryAccumulator,
) -> Option<CloudMqttEvent> {
    let stamp = crate::transport::selection::capture_ingress_stamp();
    decode_message_with_stamp(topic, payload, config, accumulator, &stamp)
}

#[derive(Deserialize)]
struct CloudMqttMessage {
    // A derived field also detects duplicate identities before JSON object
    // parsing could collapse them to a single value.
    #[serde(rename = "deviceKey", default, deserialize_with = "present_device_key")]
    device_key: Option<String>,
    #[serde(flatten)]
    fields: Map<String, Value>,
}

fn present_device_key<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<String>, D::Error> {
    String::deserialize(deserializer).map(Some)
}

fn decode_message_with_stamp(
    topic: &str,
    payload: &[u8],
    config: &CloudMqttConfig,
    accumulator: &mut TelemetryAccumulator,
    stamp: &crate::transport::selection::IngressStamp,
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
    let CloudMqttMessage {
        device_key: body_key,
        fields: mut message,
    } = match serde_json::from_slice(payload) {
        Ok(message) => message,
        Err(_) => {
            return Some(CloudMqttEvent::MalformedMessage {
                topic: topic.to_owned(),
                byte_len: payload.len(),
            });
        }
    };
    if let Some(key) = body_key.as_deref().filter(|key| *key != device_key) {
        // Keep compatibility with casing differences only when the folded
        // name identifies a single configured device.
        if !device_key.eq_ignore_ascii_case(key)
            || config.devices.iter().any(|other| {
                other.device_key != device_key && other.device_key.eq_ignore_ascii_case(key)
            })
        {
            return None;
        }
    }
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
            *accumulated = previous
                .merge_partial_with_tsl(&update, config.device_tsl(&device_key))
                .raw;
            crate::transport::selection::record_matching_mqtt_field_versions(
                delta,
                accumulated,
                crate::transport::selection::MqttFieldVersion {
                    observed_at_unix_nanos: stamp.unix_nanos,
                    arrival_id: stamp.arrival_id,
                },
                accumulator
                    .field_versions
                    .entry(device_key.clone())
                    .or_default(),
            );
            Some(CloudMqttEvent::Telemetry {
                device_key,
                delta: delta.clone(),
                accumulated: accumulated.clone(),
            })
        }
        "onl_" => {
            let data = message.get("data")?.as_object()?;
            // Python's equality with 1 accepts true and numeric 1.0, and
            // defaults an omitted value inside a valid object to offline.
            let online = data
                .get("value")
                .is_some_and(|value| value.as_bool() == Some(true) || value.as_f64() == Some(1.0));
            Some(CloudMqttEvent::Online { device_key, online })
        }
        "ack_" => {
            if let Some(key) = body_key {
                message.insert("deviceKey".into(), Value::String(key));
            }
            Some(CloudMqttEvent::Acknowledgement {
                device_key,
                payload: Value::Object(message),
            })
        }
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
            if let Some(event) = self.poll_event_loop_step().await? {
                return Ok(event);
            }
        }
    }

    async fn poll_next_event(&mut self) -> Result<Option<MqttConnectionEvent>> {
        self.poll_event_loop_step().await
    }

    async fn subscribe(&mut self, topic: &str, qos: u8) -> Result<()> {
        let qos = if qos == 0 { QoS::AtMostOnce } else { MQTT_QOS };
        self.client
            .subscribe(topic.to_owned(), qos)
            .await
            .map_err(|error| PecronError::Transport(format!("MQTT subscribe: {error}")))
    }

    fn try_subscribe(&mut self, topic: &str, qos: u8) -> MqttSubscribeAdmission {
        if !rumqttc::valid_filter(topic) {
            return MqttSubscribeAdmission::Rejected;
        }
        let qos = if qos == 0 { QoS::AtMostOnce } else { MQTT_QOS };
        match self.client.try_subscribe(topic.to_owned(), qos) {
            Ok(()) => MqttSubscribeAdmission::Accepted,
            Err(rumqttc::ClientError::TryRequest(_)) => MqttSubscribeAdmission::QueueFull,
            Err(rumqttc::ClientError::Request(_)) => MqttSubscribeAdmission::Rejected,
        }
    }

    fn try_publish(&mut self, topic: &str, payload: &[u8], qos: u8) -> MqttPublishAdmission {
        let qos = if qos == 0 { QoS::AtMostOnce } else { MQTT_QOS };
        match self
            .client
            .try_publish(topic.to_owned(), qos, false, payload.to_vec())
        {
            Ok(()) => MqttPublishAdmission::Accepted,
            Err(_) => MqttPublishAdmission::DefinitelyNotSent,
        }
    }

    async fn publish(&mut self, topic: &str, payload: Vec<u8>, qos: u8) -> Result<()> {
        match self.try_publish(topic, &payload, qos) {
            MqttPublishAdmission::Accepted => Ok(()),
            MqttPublishAdmission::DefinitelyNotSent => Err(PecronError::MqttPublishNotSent {
                message: "the MQTT EventLoop request queue is full or closed".into(),
            }),
            MqttPublishAdmission::Unsupported => unreachable!("rumqtt adapter has sync admission"),
        }
    }

    async fn disconnect(&mut self) -> Result<()> {
        self.client
            .try_disconnect()
            .map_err(|error| PecronError::Transport(format!("MQTT disconnect: {error}")))?;
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            match timeout_at(deadline, self.eventloop.poll()).await {
                Ok(Ok(Event::Outgoing(rumqttc::Outgoing::Disconnect))) | Err(_) => break,
                Ok(Ok(_)) => continue,
                Ok(Err(error)) => {
                    return Err(PecronError::Transport(format!("MQTT disconnect: {error}")));
                }
            }
        }
        Ok(())
    }
}

impl RumqttConnection {
    async fn poll_event_loop_step(&mut self) -> Result<Option<MqttConnectionEvent>> {
        match self.eventloop.poll().await {
            Ok(Event::Incoming(Incoming::ConnAck(ack))) => {
                if ack.code == rumqttc::mqttbytes::v4::ConnectReturnCode::Success {
                    Ok(Some(MqttConnectionEvent::Connected))
                } else {
                    Ok(Some(MqttConnectionEvent::BrokerRejected {
                        reason: format!("broker rejected MQTT connection: {:?}", ack.code),
                    }))
                }
            }
            Ok(Event::Incoming(Incoming::Publish(message))) => {
                Ok(Some(MqttConnectionEvent::Message {
                    topic: message.topic,
                    payload: message.payload.to_vec(),
                }))
            }
            Ok(_) => Ok(None),
            Err(rumqttc::ConnectionError::ConnectionRefused(code)) => {
                Ok(Some(MqttConnectionEvent::BrokerRejected {
                    reason: format!("broker rejected MQTT connection: {code:?}"),
                }))
            }
            Err(error) => Err(PecronError::Transport(format!("MQTT connection: {error}"))),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::VecDeque,
        io,
        sync::{
            Mutex as StdMutex,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use serde_json::json;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
        sync::{Mutex, Notify, oneshot},
    };

    use super::*;

    async fn poll_once<F>(mut future: std::pin::Pin<&mut F>) -> Poll<F::Output>
    where
        F: Future,
    {
        std::future::poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
    }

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
    fn protocol_packet_ids_match_upstream_modulo_wrap() {
        let (_session, handle) =
            CloudMqttSession::with_connector(test_config(), Arc::new(ScriptedConnector::new([])));
        assert_eq!(handle.next_packet_id(), 1);
        assert_eq!(handle.next_packet_id(), 2);

        handle.packet_id.store(65_533, Ordering::Relaxed);
        assert_eq!(handle.next_packet_id(), 65_534);
        assert_eq!(handle.next_packet_id(), 0);
        assert_eq!(handle.next_packet_id(), 1);
    }

    async fn read_test_mqtt_packet(stream: &mut TcpStream) -> io::Result<(u8, Vec<u8>)> {
        let mut first = [0_u8; 1];
        stream.read_exact(&mut first).await?;
        let mut remaining = 0_usize;
        let mut multiplier = 1_usize;
        loop {
            let mut encoded = [0_u8; 1];
            stream.read_exact(&mut encoded).await?;
            remaining += usize::from(encoded[0] & 0x7f) * multiplier;
            if encoded[0] & 0x80 == 0 {
                break;
            }
            multiplier = multiplier.checked_mul(128).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "MQTT packet size overflow")
            })?;
            if multiplier > 128 * 128 * 128 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "MQTT remaining length is too large",
                ));
            }
        }
        let mut body = vec![0_u8; remaining];
        stream.read_exact(&mut body).await?;
        Ok((first[0], body))
    }

    async fn write_test_mqtt_packet(
        stream: &mut TcpStream,
        header: u8,
        body: &[u8],
    ) -> io::Result<()> {
        let mut packet = vec![header];
        let mut remaining = body.len();
        loop {
            let mut encoded = (remaining % 128) as u8;
            remaining /= 128;
            if remaining > 0 {
                encoded |= 0x80;
            }
            packet.push(encoded);
            if remaining == 0 {
                break;
            }
        }
        packet.extend_from_slice(body);
        stream.write_all(&packet).await
    }

    async fn serve_quiet_mqtt_broker(
        listener: TcpListener,
        expected_subscriptions: usize,
        all_subscribed: oneshot::Sender<()>,
    ) -> io::Result<usize> {
        let mut all_subscribed = Some(all_subscribed);
        let (mut stream, _) = listener.accept().await?;
        let (header, _) = read_test_mqtt_packet(&mut stream).await?;
        if header >> 4 != 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "client did not begin with CONNECT",
            ));
        }
        write_test_mqtt_packet(&mut stream, 0x20, &[0, 0]).await?;

        let mut accepted = 0_usize;
        loop {
            let (header, body) = match read_test_mqtt_packet(&mut stream).await {
                Ok(packet) => packet,
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::ConnectionReset | io::ErrorKind::UnexpectedEof
                    ) =>
                {
                    return Err(io::Error::new(
                        error.kind(),
                        "MQTT client closed before sending DISCONNECT",
                    ));
                }
                Err(error) => return Err(error),
            };
            match header >> 4 {
                8 => {
                    if body.len() < 5 {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "short MQTT SUBSCRIBE packet",
                        ));
                    }
                    let packet_id = [body[0], body[1]];
                    let mut index = 2;
                    let mut grants = Vec::new();
                    while index < body.len() {
                        if index + 2 > body.len() {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                "short MQTT topic length",
                            ));
                        }
                        let length =
                            usize::from(u16::from_be_bytes([body[index], body[index + 1]]));
                        index += 2;
                        if index + length + 1 > body.len() {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                "short MQTT subscription topic",
                            ));
                        }
                        index += length + 1; // topic UTF-8 and requested QoS
                        grants.push(0_u8);
                    }
                    accepted += grants.len();
                    let mut suback = packet_id.to_vec();
                    suback.extend(grants);
                    write_test_mqtt_packet(&mut stream, 0x90, &suback).await?;
                    if accepted == expected_subscriptions {
                        if let Some(sender) = all_subscribed.take() {
                            let _ = sender.send(());
                        }
                    }
                }
                14 => return Ok(accepted),
                12 => write_test_mqtt_packet(&mut stream, 0xd0, &[]).await?,
                packet_type => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("unexpected MQTT packet type {packet_type}"),
                    ));
                }
            }
            if accepted > expected_subscriptions {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "received more subscriptions than configured",
                ));
            }
        }
    }

    struct PlainRumqttConnector;

    #[async_trait]
    impl MqttConnector for PlainRumqttConnector {
        async fn connect(&self, config: &CloudMqttConfig) -> Result<Box<dyn MqttConnection>> {
            let host = config
                .endpoint
                .host_str()
                .ok_or_else(|| PecronError::InvalidInput("loopback MQTT URL has no host".into()))?;
            let port = config.endpoint.port().unwrap_or(1883);
            let mut options = MqttOptions::new(config.client_id(1_700_000_000_000), host, port);
            options
                .set_keep_alive(MQTT_KEEP_ALIVE)
                .set_clean_session(true);
            let (client, eventloop) = AsyncClient::new(options, MQTT_COMMAND_CAPACITY);
            Ok(Box::new(RumqttConnection { client, eventloop }))
        }
    }

    #[tokio::test]
    async fn mqtt_connack_rebuild_honors_configured_boundary_with_a_wire_rejection() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let broker = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let (header, _) = read_test_mqtt_packet(&mut stream).await.unwrap();
            assert_eq!(header >> 4, 1);
            write_test_mqtt_packet(&mut stream, 0x20, &[0, 5])
                .await
                .unwrap();
            assert!(
                tokio::time::timeout(Duration::from_millis(100), listener.accept())
                    .await
                    .is_err()
            );
        });
        let mut config = test_config();
        config.endpoint = Url::parse(&format!("mqtt://{address}")).unwrap();
        let (session, handle) =
            CloudMqttSession::with_connector(config, Arc::new(PlainRumqttConnector));
        let mut events = handle.subscribe();
        let (shutdown, stop) = watch::channel(false);
        let runner = tokio::spawn(session.run(stop));
        let event = tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(event, CloudMqttEvent::Disconnected { reason } if reason.contains("broker rejected MQTT connection"))
        );
        broker.await.unwrap();
        shutdown.send(true).unwrap();
        runner.await.unwrap().unwrap();
    }

    #[test]
    fn mqtt_control_publish_completion_deadline_stamp_preserves_safe_outcomes() {
        let deadline = Instant::now() + Duration::from_secs(1);
        assert!(
            resolve_publish_completion(PublishCompletion::at(Ok(()), deadline), deadline,).is_ok()
        );
        assert!(matches!(
            resolve_publish_completion(
                PublishCompletion::at(Ok(()), deadline + Duration::from_nanos(1)),
                deadline,
            ),
            Err(PecronError::MqttPublishIndeterminate { .. })
        ));
        assert!(matches!(
            resolve_publish_completion(
                PublishCompletion::at(
                    Err(PecronError::MqttPublishNotSent {
                        message: "queue full".into(),
                    }),
                    deadline + Duration::from_nanos(1),
                ),
                deadline,
            ),
            Err(PecronError::MqttPublishNotSent { .. })
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn mqtt_control_publish_handle_completion_is_stable_in_both_poll_orders() {
        for admission_is_early in [true, false] {
            for caller_polls_timeout_first in [true, false] {
                let connector = Arc::new(AdmissionProbeConnector::new());
                let mut config = test_config();
                config
                    .set_command_timeout(Duration::from_millis(100))
                    .unwrap();
                let (mut session, handle) =
                    CloudMqttSession::with_connector(config, connector.clone());
                let admission_gate = PublishTestGate::new();
                if admission_is_early {
                    // The native adapter has accepted the packet and stamped
                    // its completion; pause only before it can reach the real
                    // handle's oneshot.
                    session.pause_after_sync_admission_for_test(admission_gate.clone());
                } else {
                    // The adapter accepts the packet, then the session pauses
                    // before recording the admission timestamp. Advancing the
                    // clock here produces a genuine late session result.
                    session.pause_before_admission_stamp_for_test(admission_gate.clone());
                }
                let result_sent = Arc::new(tokio::sync::Notify::new());
                session.notify_after_publish_result_for_test(result_sent.clone());

                let mut events = handle.subscribe();
                let (shutdown_tx, shutdown_rx) = watch::channel(false);
                let runner = tokio::spawn(session.run(shutdown_rx));
                assert_eq!(events.recv().await.unwrap(), CloudMqttEvent::Connected);

                let mut caller = std::pin::pin!(handle.publish_device_packet_with_timeout(
                    "DK1",
                    vec![0xaa, 0xbb],
                    Duration::from_millis(100),
                ));
                assert!(poll_once(caller.as_mut()).await.is_pending());
                admission_gate.wait_until_reached().await;
                assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);

                tokio::time::advance(Duration::from_millis(101)).await;
                if caller_polls_timeout_first {
                    assert!(
                        poll_once(caller.as_mut()).await.is_pending(),
                        "after possible admission, caller timeout must await the session stamp"
                    );
                }

                // When false, the handle future has not been polled since it
                // submitted the command, so the runner sends its terminal
                // result before the caller observes timeout.
                admission_gate.resume();
                result_sent.notified().await;

                let result = poll_once(caller.as_mut()).await;
                if admission_is_early {
                    assert!(matches!(result, Poll::Ready(Ok(()))));
                } else {
                    assert!(matches!(
                        result,
                        Poll::Ready(Err(PecronError::MqttPublishIndeterminate { .. }))
                    ));
                }

                shutdown_tx.send(true).unwrap();
                runner.await.unwrap().unwrap();
            }
        }
    }

    #[tokio::test]
    async fn mqtt_subscription_queue_capacity_drains_all_topics_and_resubscribes_after_reconnect() {
        let devices = (0..22)
            .map(|index| MqttDevice::new(format!("PK{index}"), format!("DK{index}")).unwrap())
            .collect::<Vec<_>>();
        let mut config =
            CloudMqttConfig::new(Region::US, "user-42", "cloud-token", devices).unwrap();
        config.set_reconnect_policy(
            MqttReconnectPolicy::new(Duration::from_millis(1), Duration::from_millis(2)).unwrap(),
        );
        let expected_topics = config.subscriptions();
        assert_eq!(expected_topics.len(), 66);
        let connector = Arc::new(SaturationProbeConnector::new(3, 66, true, false));
        let (session, handle) = CloudMqttSession::with_connector(config, connector.clone());
        let mut events = handle.subscribe();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let runner = tokio::spawn(session.run(shutdown_rx));

        let mut connected = 0;
        let mut telemetry_seen = false;
        tokio::time::timeout(Duration::from_secs(3), async {
            while connected < 2 {
                match events.recv().await.unwrap() {
                    CloudMqttEvent::Connected => connected += 1,
                    CloudMqttEvent::Telemetry {
                        device_key,
                        accumulated,
                        ..
                    } if device_key == "DK0" => {
                        telemetry_seen = accumulated["battery_percentage"] == 77;
                    }
                    CloudMqttEvent::Disconnected { reason }
                        if reason == "synthetic reconnect after subscription drain" => {}
                    other => panic!("unexpected saturation probe event: {other:?}"),
                }
            }
        })
        .await
        .expect("both bounded subscription batches and reconnect should finish");
        assert!(
            telemetry_seen,
            "incoming data remains serviceable during bootstrap"
        );
        shutdown_tx.send(true).unwrap();
        runner.await.unwrap().unwrap();

        let state = connector.state.lock().unwrap();
        assert_eq!(state.subscriptions.len(), 2);
        assert_eq!(state.subscriptions[0].len(), 66);
        assert_eq!(state.subscriptions[1].len(), 66);
        for subscriptions in &state.subscriptions {
            assert_eq!(
                subscriptions,
                &expected_topics
                    .iter()
                    .map(|topic| (topic.clone(), 1))
                    .collect::<Vec<_>>()
            );
        }
        assert!(state.maximum_pending <= 3);
        assert_eq!(state.disconnects, 2);
    }

    #[tokio::test]
    async fn mqtt_subscription_queue_capacity_keeps_commands_and_shutdown_live() {
        let connector = Arc::new(SaturationProbeConnector::new(2, 6, false, true));
        let (session, handle) = CloudMqttSession::with_connector(test_config(), connector.clone());
        let mut events = handle.subscribe();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let runner = tokio::spawn(session.run(shutdown_rx));

        tokio::time::timeout(Duration::from_secs(1), connector.queue_full.notified())
            .await
            .expect("bounded queue should reach capacity");
        let polls_while_held = connector.state.lock().unwrap().polls_started;
        assert!(matches!(
            tokio::time::timeout(
                Duration::from_secs(1),
                handle.publish_device_packet("DK1", vec![0xaa, 0xbb]),
            )
            .await
            .expect("command rejection remains prompt under subscription backpressure"),
            Err(PecronError::MqttPublishNotSent { .. })
        ));
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        {
            let state = connector.state.lock().unwrap();
            assert_eq!(
                state.polls_started, polls_while_held,
                "a command arrival must not cancel and recreate the pinned EventLoop poll"
            );
            assert_eq!(state.current_pending, 2);
            assert_eq!(state.subscriptions[0].len(), 2);
        }

        connector.resume_poll.notify_one();
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if events.recv().await.unwrap() == CloudMqttEvent::Connected {
                    break;
                }
            }
        })
        .await
        .expect("subscriptions should finish after the EventLoop drains the bounded queue");
        tokio::time::timeout(
            Duration::from_secs(1),
            connector.queue_full_after_bootstrap.notified(),
        )
        .await
        .expect("final queued subscriptions should also exercise command admission at capacity");
        assert!(matches!(
            tokio::time::timeout(
                Duration::from_secs(1),
                handle.publish_device_packet("DK1", vec![0xdd]),
            )
            .await
            .expect("full client queue must reject a command promptly"),
            Err(PecronError::MqttPublishNotSent { .. })
        ));
        connector.resume_poll.notify_one();
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                match handle.publish_device_packet("DK1", vec![0xcc]).await {
                    Ok(()) => break,
                    Err(PecronError::MqttPublishNotSent { .. }) => {
                        tokio::task::yield_now().await;
                    }
                    Err(error) => panic!("unexpected retried control result: {error}"),
                }
            }
        })
        .await
        .expect("control admission should recover once request-queue capacity returns");

        shutdown_tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(1), runner)
            .await
            .expect("shutdown remains serviceable while the EventLoop poll is waiting")
            .unwrap()
            .unwrap();
        let state = connector.state.lock().unwrap();
        assert_eq!(state.published, 1);
        assert!(state.rejected_publishes >= 1);
        assert_eq!(state.disconnects, 1);
    }

    #[tokio::test]
    async fn mqtt_subscription_queue_capacity_rumqtt_admission_and_disconnect_are_nonblocking() {
        let options = MqttOptions::new("queue-probe", "127.0.0.1", 1883);
        let (client, eventloop) = AsyncClient::new(options, 2);
        let mut connection = RumqttConnection { client, eventloop };
        assert_eq!(
            connection.try_subscribe("q/2/d/qdPK1DK1/bus_", 1),
            MqttSubscribeAdmission::Accepted
        );
        assert_eq!(
            connection.try_subscribe("q/2/d/qdPK1DK1/ack_", 1),
            MqttSubscribeAdmission::Accepted
        );
        assert_eq!(
            connection.try_subscribe("q/2/d/qdPK1DK1/onl_", 1),
            MqttSubscribeAdmission::QueueFull
        );
        let result = tokio::time::timeout(Duration::from_millis(100), connection.disconnect())
            .await
            .expect("disconnect admission must not await request queue capacity");
        assert!(matches!(result, Err(PecronError::Transport(_))));
    }

    #[tokio::test]
    async fn mqtt_subscription_queue_capacity_finishes_with_quiet_native_broker() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let devices = (0..22)
            .map(|index| MqttDevice::new(format!("PK{index}"), format!("DK{index}")).unwrap())
            .collect::<Vec<_>>();
        let mut config =
            CloudMqttConfig::new(Region::US, "user-42", "cloud-token", devices).unwrap();
        config.endpoint = Url::parse(&format!("mqtt://127.0.0.1:{}", address.port())).unwrap();

        let (all_subscribed_sender, all_subscribed_receiver) = oneshot::channel();
        let broker = tokio::spawn(serve_quiet_mqtt_broker(listener, 66, all_subscribed_sender));
        let (session, handle) =
            CloudMqttSession::with_connector(config, Arc::new(PlainRumqttConnector));
        let mut events = handle.subscribe();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let runner = tokio::spawn(session.run(shutdown_rx));

        tokio::time::timeout(Duration::from_secs(5), async {
            match events.recv().await.unwrap() {
                CloudMqttEvent::Connected => {}
                CloudMqttEvent::Disconnected { reason } => {
                    panic!("quiet loopback broker disconnected: {reason}")
                }
                other => panic!("unexpected quiet-broker event: {other:?}"),
            }
        })
        .await
        .expect("CONNACK and SUBACK progress alone must complete all subscriptions");

        tokio::time::timeout(Duration::from_secs(5), all_subscribed_receiver)
            .await
            .expect("the quiet broker should receive all 66 subscriptions")
            .expect("the broker should report its subscription count");

        shutdown_tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(3), runner)
            .await
            .expect("session shutdown should complete after the quiet-broker bootstrap")
            .unwrap()
            .unwrap();
        let accepted = tokio::time::timeout(Duration::from_secs(3), broker)
            .await
            .expect("the broker should receive DISCONNECT")
            .unwrap()
            .unwrap();
        assert_eq!(accepted, 66);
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

    #[tokio::test]
    async fn mqtt_control_publish_rumqtt_adapter_full_queue_is_definitely_unsent() {
        let config = test_config();
        let options = build_mqtt_options(&config, 1_700_000_000_000).unwrap();
        let (client, eventloop) = AsyncClient::new(options, 1);
        client
            .try_publish("q/1/d/preexisting/bus", MQTT_QOS, false, vec![1])
            .expect("the first request fills the one-slot fake EventLoop queue");
        let mut connection = RumqttConnection { client, eventloop };

        assert!(matches!(
            connection.publish("q/1/d/qdPK1DK1/bus", vec![2], 1).await,
            Err(PecronError::MqttPublishNotSent { .. })
        ));
    }

    #[test]
    fn bus_messages_merge_partial_state_and_empty_payloads_are_ignored() {
        let mut config = test_config();
        config
            .set_device_tsl(
                "DK1",
                vec![TslProperty {
                    datapoint_id: None,
                    code: "custom_switch".into(),
                    name: "Custom switch".into(),
                    data_type: "BOOL".into(),
                    sub_type: "RW".into(),
                    writable: true,
                    specs: None,
                    enum_values: Vec::new(),
                    int_spec: None,
                }],
            )
            .unwrap();
        let mut accumulator = TelemetryAccumulator::default();
        let first = decode_message(
            "q/2/d/qdPK1DK1/bus_",
            br#"{"deviceKey":"DK1","data":{"kv":{"battery_percentage":78,"output_power":100,"ac_switch_hm":1,"custom_switch":1}}}"#,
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
                    ("ac_switch_hm".into(), json!(1)),
                    ("custom_switch".into(), json!(1)),
                ]),
                accumulated: Map::from_iter([
                    ("battery_percentage".into(), json!(78)),
                    ("output_power".into(), json!(100)),
                    ("ac_switch_hm".into(), json!(1)),
                    ("custom_switch".into(), json!(1)),
                ]),
            }
        );
        let second = decode_message(
            "q/2/d/qdPK1DK1/bus_",
            br#"{"deviceKey":"DK1","data":{"kv":{"battery_percentage":79,"output_power":0,"ac_switch_hm":0,"custom_switch":0}}}"#,
            &config,
            &mut accumulator,
        )
        .unwrap();
        assert_eq!(
            second,
            CloudMqttEvent::Telemetry {
                device_key: "DK1".into(),
                delta: Map::from_iter([
                    ("battery_percentage".into(), json!(79)),
                    ("output_power".into(), json!(0)),
                    ("ac_switch_hm".into(), json!(0)),
                    ("custom_switch".into(), json!(0)),
                ]),
                accumulated: Map::from_iter([
                    ("battery_percentage".into(), json!(79)),
                    ("output_power".into(), json!(100)),
                    ("ac_switch_hm".into(), json!(0)),
                    ("custom_switch".into(), json!(0)),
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
    fn cloud_zero_power_placeholder_preserves_prior_accumulated_power() {
        let config = test_config();
        let mut accumulator = TelemetryAccumulator::default();
        let first = decode_message(
            "q/2/d/qdPK1DK1/bus_",
            br#"{"deviceKey":"DK1","data":{"kv":{"total_output_power":42}}}"#,
            &config,
            &mut accumulator,
        )
        .unwrap();
        assert!(matches!(
            first,
            CloudMqttEvent::Telemetry { accumulated, .. }
                if accumulated.get("total_output_power") == Some(&json!(42))
        ));

        let zero_placeholder = decode_message(
            "q/2/d/qdPK1DK1/bus_",
            br#"{"deviceKey":"DK1","data":{"kv":{"total_output_power":0}}}"#,
            &config,
            &mut accumulator,
        )
        .unwrap();
        assert!(matches!(
            zero_placeholder,
            CloudMqttEvent::Telemetry { delta, accumulated, .. }
                if delta.get("total_output_power") == Some(&json!(0))
                    && accumulated.get("total_output_power") == Some(&json!(42))
        ));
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
    fn accumulated_field_versions_keep_the_callback_that_last_changed_each_field() {
        let config = test_config();
        let mut accumulator = TelemetryAccumulator::default();
        let stamp = |unix_nanos, arrival_id| crate::transport::selection::IngressStamp {
            observed_at: Instant::now(),
            unix_nanos,
            local_time: "12:00".into(),
            arrival_id,
        };

        decode_message_with_stamp(
            "q/2/d/qdPK1DK1/bus_",
            br#"{"deviceKey":"DK1","data":{"kv":{"battery_percentage":10}}}"#,
            &config,
            &mut accumulator,
            &stamp(1_000, 10),
        )
        .unwrap();
        decode_message_with_stamp(
            "q/2/d/qdPK1DK1/bus_",
            br#"{"deviceKey":"DK1","data":{"kv":{"battery_percentage":80}}}"#,
            &config,
            &mut accumulator,
            &stamp(2_000, 20),
        )
        .unwrap();
        let power_event = decode_message_with_stamp(
            "q/2/d/qdPK1DK1/bus_",
            br#"{"deviceKey":"DK1","data":{"kv":{"total_output_power":9}}}"#,
            &config,
            &mut accumulator,
            &stamp(3_000, 30),
        )
        .unwrap();

        let versions = accumulator.field_versions_for_event(&power_event);
        assert_eq!(
            versions["/battery_percentage"],
            crate::transport::selection::MqttFieldVersion {
                observed_at_unix_nanos: 2_000,
                arrival_id: 20,
            },
            "an accumulated SOC carried by a later callback must keep its own source time"
        );
        assert_eq!(
            versions["/total_output_power"],
            crate::transport::selection::MqttFieldVersion {
                observed_at_unix_nanos: 3_000,
                arrival_id: 30,
            }
        );
    }

    #[tokio::test]
    async fn mqtt_nested_object_replacement_drops_stale_fields() {
        let config = test_config();
        let mut accumulator = TelemetryAccumulator::default();
        let stamped = crate::MqttStatusCache::default();
        let synthesized = crate::MqttStatusCache::default();
        for (version, delta) in [
            (
                1,
                json!({"vendor":{"group":{"old":1,"shared":40},"group-backup":{"old":11},"power":42,"switch":true},"charging_pack_data_jdb":[{"pack_soc":75}]}),
            ),
            (
                2,
                json!({"vendor":{"group":{"shared":0,"new":2},"power":0,"switch":false},"charging_pack_data_jdb":[]}),
            ),
            (3, json!({"vendor":{"group":{}}})),
        ] {
            let stamp = crate::transport::selection::IngressStamp {
                observed_at: Instant::now(),
                unix_nanos: 1_000 + version,
                local_time: "12:00".into(),
                arrival_id: version,
            };
            let payload =
                serde_json::to_vec(&json!({"deviceKey":"DK1","data":{"kv":delta}})).unwrap();
            let event = decode_message_with_stamp(
                "q/2/d/qdPK1DK1/bus_",
                &payload,
                &config,
                &mut accumulator,
                &stamp,
            )
            .unwrap();
            let field_versions = accumulator.field_versions_for_event(&event);
            assert!(
                stamped
                    .record_event_with_guidance_field_versions_stamp(
                        &event,
                        stamp.clone(),
                        Some(field_versions.clone())
                    )
                    .await
                    .0
            );
            assert!(
                synthesized
                    .record_event_with_guidance_field_versions_stamp(&event, stamp, None)
                    .await
                    .0
            );

            let expected_group = match version {
                1 => json!({"old":1,"shared":40}),
                2 => json!({"shared":0,"new":2}),
                _ => json!({}),
            };
            for cache in [&stamped, &synthesized] {
                let read = cache.subscribe().read("DK1").await;
                let observation = read.observation.unwrap();
                assert_eq!(observation.values["vendor"]["group"], expected_group);
                assert_eq!(observation.values["vendor"]["power"], 42);
                assert_eq!(observation.values["vendor"]["switch"], version == 1);
                assert_eq!(observation.mqtt_field_versions, field_versions);
                assert_eq!(field_versions["/vendor/power"].arrival_id, 1);
                assert_eq!(field_versions["/vendor/group-backup/old"].arrival_id, 1);
                if version >= 2 {
                    assert_eq!(observation.values["charging_pack_data_jdb"], json!([]));
                    assert!(!field_versions.contains_key("/vendor/group/old"));
                }
                if version == 2 {
                    assert_eq!(field_versions["/vendor/group/shared"].arrival_id, 2);
                    assert_eq!(field_versions["/vendor/group/new"].arrival_id, 2);
                }
                if version == 3 {
                    assert_eq!(field_versions["/vendor/group"].arrival_id, 3);
                    assert!(!field_versions.contains_key("/vendor/group/shared"));
                    assert!(!field_versions.contains_key("/vendor/group/new"));
                }
            }
        }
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
    fn mqtt_online_value_semantics_and_cache_transitions_parser_matrix() {
        let config = test_config();
        let mut accumulator = TelemetryAccumulator::default();
        for (payload, expected) in [
            (r#"{"data":{"value":1}}"#, Some(true)),
            (r#"{"data":{"value":0}}"#, Some(false)),
            (r#"{"data":{"value":2}}"#, Some(false)),
            (r#"{"data":{"value":true}}"#, Some(true)),
            (r#"{"data":{"value":false}}"#, Some(false)),
            (r#"{"data":{"value":1.0}}"#, Some(true)),
            (r#"{"data":{"value":"1"}}"#, Some(false)),
            (r#"{"data":{"value":null}}"#, Some(false)),
            (r#"{"data":{"value":[]}}"#, Some(false)),
            (r#"{"data":{}}"#, Some(false)),
            (r#"{"data":null}"#, None),
            (r#"{"data":[1]}"#, None),
            (r#"{"data":"1"}"#, None),
            (r#"{"data":1}"#, None),
            (r#"{"value":1}"#, None),
            (r#"{"deviceKey":"DK2","data":{"value":1}}"#, None),
        ] {
            let event = decode_message(
                "q/2/d/qdPK1DK1/onl_",
                payload.as_bytes(),
                &config,
                &mut accumulator,
            );
            assert_eq!(
                event,
                expected.map(|online| CloudMqttEvent::Online {
                    device_key: "DK1".into(),
                    online
                }),
                "{payload}"
            );
        }
    }

    #[tokio::test]
    async fn mqtt_online_value_semantics_and_cache_transitions_through_session() {
        let cases = [
            (r#"{"data":{"value":1}}"#, Some(true), true),
            (r#"{"data":{}}"#, Some(false), false),
            (r#"{"data":{"value":true}}"#, Some(true), true),
            (r#"{"data":[]}"#, None, true),
            (r#"{}"#, None, true),
            (r#"{"deviceKey":"DK2","data":{}}"#, None, true),
            (r#"{"data":{"value":"1"}}"#, Some(false), false),
            (r#"{"data":{"value":1.0}}"#, Some(true), true),
        ];
        let mut script = vec![MqttConnectionEvent::Connected];
        for (index, (payload, _, _)) in cases.iter().enumerate() {
            script.extend([
                MqttConnectionEvent::Message {
                    topic: "q/2/d/qdPK1DK1/onl_".into(),
                    payload: payload.as_bytes().to_vec(),
                },
                MqttConnectionEvent::Message {
                    topic: "q/2/d/qdPK1DK1/ack_".into(),
                    payload: serde_json::to_vec(&json!({ "marker": index })).unwrap(),
                },
            ]);
        }
        let connector = ScriptedConnector::new([script]);
        let (session, handle) =
            CloudMqttSession::with_connector(test_config(), Arc::new(connector));
        let mut events = handle.subscribe();
        let (shutdown, stop) = watch::channel(false);
        let runner = tokio::spawn(session.run(stop));
        let cache = crate::MqttStatusCache::default();
        let mut online = None;
        let mut expected_index = 0;
        while expected_index < cases.len() {
            let event = tokio::time::timeout(Duration::from_secs(2), events.recv())
                .await
                .unwrap()
                .unwrap();
            cache.record_event(&event).await;
            match event {
                CloudMqttEvent::Online {
                    device_key,
                    online: reported,
                } => {
                    assert_eq!(device_key, "DK1");
                    assert!(
                        online.replace(reported).is_none(),
                        "one event per wire packet"
                    );
                }
                CloudMqttEvent::Acknowledgement { payload, .. } => {
                    assert_eq!(payload["marker"], expected_index);
                    let (wire, expected_event, expected_state) = cases[expected_index];
                    assert_eq!(online.take(), expected_event, "{wire}");
                    let availability = cache.cloud_availability().snapshot("DK1").await.unwrap();
                    assert_eq!(availability.online, Some(expected_state), "{wire}");
                    expected_index += 1;
                }
                CloudMqttEvent::Connected => {}
                event => panic!("unexpected scripted event: {event:?}"),
            }
        }
        shutdown.send(true).unwrap();
        runner.await.unwrap().unwrap();
    }

    #[test]
    fn mqtt_conflicting_body_device_does_not_mutate_either_device_decoder() {
        let config = test_config();
        let mut accumulator = TelemetryAccumulator::default();
        for suffix in ["bus_", "onl_", "ack_", "sys_"] {
            let topic = format!("q/2/d/qdPK1DK1/{suffix}");
            for identity in [
                r#""deviceKey":"DK2","#,
                r#""deviceKey":"","#,
                r#""deviceKey":" DK1 ","#,
                r#""deviceKey":null,"#,
                r#""deviceKey":1,"#,
                r#""deviceKey":["DK1"],"#,
                r#""deviceKey":"DK2","deviceKey":"DK1","#,
            ] {
                let payload = format!(
                    r#"{{{identity}"data":{{"kv":{{"battery_percentage":99}},"value":0}},"code":4021}}"#
                );
                let event = decode_message(&topic, payload.as_bytes(), &config, &mut accumulator);
                assert!(
                    matches!(event, None | Some(CloudMqttEvent::MalformedMessage { .. })),
                    "{suffix} with {identity} emitted {event:?}"
                );
            }
        }
        assert!(accumulator.values.is_empty());
        assert!(accumulator.field_versions.is_empty());

        let response = json!({"deviceKey": "dk1", "code": 200, "data": {"extra": 1}});
        assert_eq!(
            decode_message(
                "q/2/d/qdPK1DK1/ack_",
                &serde_json::to_vec(&response).unwrap(),
                &config,
                &mut accumulator,
            ),
            Some(CloudMqttEvent::Acknowledgement {
                device_key: "DK1".into(),
                payload: response,
            })
        );
    }

    #[test]
    fn mqtt_conflicting_body_device_does_not_mutate_either_device_when_keys_differ_only_by_case() {
        let mut config = CloudMqttConfig::new(
            Region::US,
            "user-42",
            "cloud-token",
            [
                MqttDevice::new("PK1", "DK1").unwrap(),
                MqttDevice::new("PK2", "dk1").unwrap(),
            ],
        )
        .unwrap();
        let property = |id| {
            TslProperty::from_api(&json!({
                "code":"ac_switch_hm", "id":id, "dataType":"BOOL", "subType":"RW"
            }))
            .unwrap()
        };
        config.set_device_tsl("DK1", vec![property(40)]).unwrap();
        config.set_device_tsl("dk1", vec![property(47)]).unwrap();
        assert!(config.set_device_tsl("Dk1", vec![property(99)]).is_err());
        assert_eq!(config.device_tsl("DK1")[0].datapoint_id, Some(40));
        assert_eq!(config.device_tsl("dk1")[0].datapoint_id, Some(47));
        let (_, handle) = CloudMqttSession::new(config.clone());
        assert_eq!(handle.publish_route("DK1").unwrap().product_key(), "PK1");
        assert_eq!(handle.publish_route("dk1").unwrap().product_key(), "PK2");
        assert!(handle.publish_route("Dk1").is_err());
        let mut accumulator = TelemetryAccumulator::default();
        let topic = "q/2/d/qdPK1DK1/bus_";
        for key in ["dk1", "Dk1"] {
            let bytes = serde_json::to_vec(&json!({
                "deviceKey": key,
                "data": { "kv": { "battery_percentage": 99 } },
            }))
            .unwrap();
            assert!(decode_message(topic, &bytes, &config, &mut accumulator).is_none());
        }
        assert!(accumulator.values.is_empty());
        for (topic, key) in [(topic, "DK1"), ("q/2/d/qdPK2dk1/bus_", "dk1")] {
            let bytes = serde_json::to_vec(&json!({
                "deviceKey": key,
                "data": { "kv": { "battery_percentage": 42 } },
            }))
            .unwrap();
            assert!(matches!(
                decode_message(topic, &bytes, &config, &mut accumulator),
                Some(CloudMqttEvent::Telemetry { device_key, .. }) if device_key == key
            ));
        }
    }

    #[tokio::test]
    async fn mqtt_conflicting_body_device_does_not_mutate_either_device_cache() {
        let message = |channel: &str, suffix: &str, payload: &str| MqttConnectionEvent::Message {
            topic: format!("q/2/d/{channel}/{suffix}"),
            payload: payload.as_bytes().to_vec(),
        };
        let connector = ScriptedConnector::new([vec![
            MqttConnectionEvent::Connected,
            message(
                "qdPK1DK1",
                "bus_",
                r#"{"deviceKey":"dk1","data":{"kv":{"battery_percentage":35}}}"#,
            ),
            message(
                "qdPK2DK2",
                "bus_",
                r#"{"data":{"kv":{"battery_percentage":60}}}"#,
            ),
            message(
                "qdPK1DK1",
                "onl_",
                r#"{"deviceKey":"DK1","data":{"value":1}}"#,
            ),
            message("qdPK2DK2", "onl_", r#"{"data":{"value":1}}"#),
            message(
                "qdPK1DK1",
                "bus_",
                r#"{"deviceKey":"DK2","data":{"kv":{"battery_percentage":99}}}"#,
            ),
            message(
                "qdPK2DK2",
                "onl_",
                r#"{"deviceKey":"DK1","data":{"value":0}}"#,
            ),
            message("qdPK1DK1", "sys_", r#"{"deviceKey":"DK2","code":4021}"#),
            message("qdPK2DK2", "ack_", r#"{"deviceKey":"DK1","code":200}"#),
            message("qdPK1DK1", "ack_", r#"{"code":200,"marker":"end"}"#),
        ]]);
        let (session, handle) =
            CloudMqttSession::with_connector(test_config(), Arc::new(connector));
        let mut receiver = handle.subscribe();
        let (shutdown, stop) = watch::channel(false);
        let runner = tokio::spawn(session.run(stop));
        let cache = crate::MqttStatusCache::default();
        let mut event_count = 0;
        loop {
            let event = tokio::time::timeout(Duration::from_secs(2), receiver.recv())
                .await
                .expect("scripted MQTT event")
                .unwrap();
            event_count += 1;
            let done = matches!(&event, CloudMqttEvent::Acknowledgement { payload, .. }
                if payload["marker"] == "end");
            cache.record_event(&event).await;
            if done {
                break;
            }
        }
        assert_eq!(event_count, 6, "only the valid events should be broadcast");
        let reader = cache.subscribe();
        for (key, battery) in [("DK1", 35), ("DK2", 60)] {
            let observation = reader.read(key).await.observation.unwrap();
            assert_eq!(observation.values["battery_percentage"], battery);
            let availability = cache.cloud_availability().snapshot(key).await.unwrap();
            assert_eq!(availability.online, Some(true));
            assert_eq!(availability.system_error_code, None);
        }
        shutdown.send(true).unwrap();
        runner.await.unwrap().unwrap();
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
                events: Mutex::new(events.into()),
                subscriptions: self.subscriptions.clone(),
                published: self.published.clone(),
                index: self.connect_count.load(Ordering::SeqCst) - 1,
            }))
        }
    }

    struct ScriptedConnection {
        events: Mutex<VecDeque<MqttConnectionEvent>>,
        subscriptions: SubscriptionLog,
        published: PublishLog,
        index: usize,
    }

    #[tokio::test(start_paused = true)]
    async fn mqtt_connack_rebuild_honors_configured_boundary() {
        struct FailedRebuild {
            attempts: AtomicUsize,
            peers: ScriptedConnector,
        }

        #[async_trait]
        impl MqttConnector for FailedRebuild {
            async fn connect(&self, config: &CloudMqttConfig) -> Result<Box<dyn MqttConnection>> {
                if self.attempts.fetch_add(1, Ordering::SeqCst) == 1 {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    return Err(PecronError::Transport("synthetic failed rebuild".into()));
                }
                self.peers.connect(config).await
            }
        }

        let mut config = test_config();
        let ordinary = config.reconnect.initial_delay;
        assert_eq!(
            config.retry_delay(ordinary, true, Duration::ZERO),
            Duration::from_secs(60)
        );
        config.set_broker_rejection_delay(Duration::ZERO);
        assert_eq!(config.retry_delay(ordinary, true, Duration::ZERO), ordinary);
        let interval = Duration::from_secs(7);
        config.set_broker_rejection_delay(interval);
        assert_eq!(
            config.retry_delay(ordinary, true, Duration::from_secs(2)),
            Duration::from_secs(5)
        );
        let connector = Arc::new(FailedRebuild {
            attempts: AtomicUsize::new(0),
            peers: ScriptedConnector::new([
                vec![MqttConnectionEvent::BrokerRejected {
                    reason: "synthetic CONNACK rejection".into(),
                }],
                vec![
                    MqttConnectionEvent::Connected,
                    MqttConnectionEvent::Disconnected {
                        reason: "synthetic wire loss".into(),
                    },
                ],
                vec![MqttConnectionEvent::Connected],
            ]),
        });
        let (session, handle) = CloudMqttSession::with_connector(config, connector.clone());
        let mut events = handle.subscribe();
        let (shutdown, stop) = watch::channel(false);
        let start = Instant::now();
        let runner = tokio::spawn(session.run(stop));
        assert!(
            matches!(events.recv().await.unwrap(), CloudMqttEvent::Disconnected { reason } if reason == "synthetic CONNACK rejection")
        );
        tokio::time::advance(Duration::from_secs(3)).await;
        handle.credentials.send_modify(|_| {});
        tokio::task::yield_now().await;
        assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
        for expected_attempts in [1, 2] {
            let boundary = start + interval * (expected_attempts as u32);
            tokio::time::advance(
                boundary.duration_since(Instant::now()) - Duration::from_millis(1),
            )
            .await;
            assert_eq!(connector.attempts.load(Ordering::SeqCst), expected_attempts);
            tokio::time::advance(Duration::from_millis(1)).await;
            let event = events.recv().await.unwrap();
            assert_eq!(
                Instant::now(),
                boundary
                    + if expected_attempts == 1 {
                        Duration::from_secs(2)
                    } else {
                        Duration::ZERO
                    }
            );
            if expected_attempts == 1 {
                assert!(
                    matches!(event, CloudMqttEvent::Disconnected { reason } if reason.contains("synthetic failed rebuild"))
                );
            } else {
                assert_eq!(event, CloudMqttEvent::Connected);
            }
        }
        assert!(
            matches!(events.recv().await.unwrap(), CloudMqttEvent::Disconnected { reason } if reason == "synthetic wire loss")
        );
        assert_eq!(connector.attempts.load(Ordering::SeqCst), 3);
        tokio::time::advance(ordinary - Duration::from_millis(1)).await;
        assert_eq!(connector.attempts.load(Ordering::SeqCst), 3);
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(events.recv().await.unwrap(), CloudMqttEvent::Connected);
        assert_eq!(
            Instant::now().duration_since(start),
            interval * 2 + ordinary
        );
        assert_eq!(connector.attempts.load(Ordering::SeqCst), 4);
        shutdown.send(true).unwrap();
        runner.await.unwrap().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn mqtt_connack_rebuild_honors_configured_boundary_and_stops_during_delay() {
        let connector = Arc::new(ScriptedConnector::new([vec![
            MqttConnectionEvent::BrokerRejected {
                reason: "synthetic CONNACK rejection".into(),
            },
        ]]));
        let (session, handle) = CloudMqttSession::with_connector(test_config(), connector.clone());
        let mut events = handle.subscribe();
        let (shutdown, stop) = watch::channel(false);
        let runner = tokio::spawn(session.run(stop));
        assert!(matches!(
            events.recv().await.unwrap(),
            CloudMqttEvent::Disconnected { .. }
        ));
        shutdown.send(true).unwrap();
        tokio::time::timeout(Duration::from_millis(1), runner)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(connector.connect_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn mqtt_connack_rebuild_honors_configured_boundary_during_same_token_updates() {
        struct WaitingRebuild {
            attempts: AtomicUsize,
            in_connector: bool,
            peers: ScriptedConnector,
        }

        #[async_trait]
        impl MqttConnector for WaitingRebuild {
            async fn connect(&self, config: &CloudMqttConfig) -> Result<Box<dyn MqttConnection>> {
                let attempt = self.attempts.fetch_add(1, Ordering::SeqCst);
                if attempt == 1 && self.in_connector {
                    std::future::pending().await
                } else {
                    self.peers.connect(config).await
                }
            }
        }

        for in_connector in [false, true] {
            let peers = ScriptedConnector::new([
                vec![MqttConnectionEvent::BrokerRejected {
                    reason: "synthetic rejection".into(),
                }],
                if in_connector {
                    vec![MqttConnectionEvent::Connected]
                } else {
                    Vec::new()
                },
                vec![MqttConnectionEvent::Connected],
            ]);
            let connector = Arc::new(WaitingRebuild {
                attempts: AtomicUsize::new(0),
                in_connector,
                peers,
            });
            let mut config = test_config();
            let interval = Duration::from_secs(7);
            config.set_broker_rejection_delay(interval);
            let (session, handle) = CloudMqttSession::with_connector(config, connector.clone());
            let mut events = handle.subscribe();
            let (shutdown, stop) = watch::channel(false);
            let start = Instant::now();
            let runner = tokio::spawn(session.run(stop));
            assert!(matches!(
                events.recv().await.unwrap(),
                CloudMqttEvent::Disconnected { .. }
            ));
            tokio::time::advance(interval).await;
            tokio::task::yield_now().await;
            assert_eq!(connector.attempts.load(Ordering::SeqCst), 2);
            tokio::time::advance(Duration::from_secs(1)).await;
            handle.credentials.send_modify(|_| {});
            tokio::task::yield_now().await;
            assert_eq!(connector.attempts.load(Ordering::SeqCst), 2);
            if !in_connector {
                assert!(
                    matches!(events.recv().await.unwrap(), CloudMqttEvent::Disconnected { reason } if reason.contains("credentials changed"))
                );
            }
            let boundary = start + interval * 2;
            tokio::time::advance(
                boundary.duration_since(Instant::now()) - Duration::from_millis(1),
            )
            .await;
            assert_eq!(connector.attempts.load(Ordering::SeqCst), 2);
            tokio::time::advance(Duration::from_millis(1)).await;
            assert_eq!(events.recv().await.unwrap(), CloudMqttEvent::Connected);
            assert_eq!(Instant::now(), boundary);
            assert_eq!(connector.attempts.load(Ordering::SeqCst), 3);
            shutdown.send(true).unwrap();
            runner.await.unwrap().unwrap();
        }
    }

    #[async_trait]
    impl MqttConnection for ScriptedConnection {
        async fn next_event(&mut self) -> Result<MqttConnectionEvent> {
            match self.events.lock().await.pop_front() {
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

    #[derive(Default)]
    struct SaturationProbeState {
        subscriptions: Vec<Vec<(String, u8)>>,
        polls_started: usize,
        maximum_pending: usize,
        current_pending: usize,
        published: usize,
        rejected_publishes: usize,
        disconnects: usize,
    }

    #[derive(Clone)]
    struct SaturationProbeConnector {
        capacity: usize,
        subscription_count: usize,
        reconnect_after_first: bool,
        hold_poll_when_full: bool,
        queue_full: Arc<Notify>,
        queue_full_after_bootstrap: Arc<Notify>,
        resume_poll: Arc<Notify>,
        state: Arc<StdMutex<SaturationProbeState>>,
    }

    impl SaturationProbeConnector {
        fn new(
            capacity: usize,
            subscription_count: usize,
            reconnect_after_first: bool,
            hold_poll_when_full: bool,
        ) -> Self {
            Self {
                capacity,
                subscription_count,
                reconnect_after_first,
                hold_poll_when_full,
                queue_full: Arc::new(Notify::new()),
                queue_full_after_bootstrap: Arc::new(Notify::new()),
                resume_poll: Arc::new(Notify::new()),
                state: Arc::new(StdMutex::new(SaturationProbeState::default())),
            }
        }
    }

    struct SaturationProbeConnection {
        index: usize,
        capacity: usize,
        subscription_count: usize,
        reconnect_after_first: bool,
        hold_poll_when_full: bool,
        runtime: StdMutex<SaturationProbeRuntime>,
        queue_full: Arc<Notify>,
        queue_full_after_bootstrap: Arc<Notify>,
        resume_poll: Arc<Notify>,
        state: Arc<StdMutex<SaturationProbeState>>,
    }

    #[derive(Default)]
    struct SaturationProbeRuntime {
        connected: bool,
        emitted_sample: bool,
        held_poll_once: bool,
        held_poll_after_bootstrap: bool,
        drained: usize,
        pending: VecDeque<SaturationProbeRequest>,
    }

    enum SaturationProbeRequest {
        Subscribe,
        Publish,
    }

    #[async_trait]
    impl MqttConnector for SaturationProbeConnector {
        async fn connect(&self, _config: &CloudMqttConfig) -> Result<Box<dyn MqttConnection>> {
            let mut state = self.state.lock().unwrap();
            let index = state.subscriptions.len();
            state.subscriptions.push(Vec::new());
            Ok(Box::new(SaturationProbeConnection {
                index,
                capacity: self.capacity,
                subscription_count: self.subscription_count,
                reconnect_after_first: self.reconnect_after_first,
                hold_poll_when_full: self.hold_poll_when_full,
                runtime: StdMutex::new(SaturationProbeRuntime::default()),
                queue_full: self.queue_full.clone(),
                queue_full_after_bootstrap: self.queue_full_after_bootstrap.clone(),
                resume_poll: self.resume_poll.clone(),
                state: self.state.clone(),
            }))
        }
    }

    #[async_trait]
    impl MqttConnection for SaturationProbeConnection {
        async fn next_event(&mut self) -> Result<MqttConnectionEvent> {
            loop {
                if let Some(event) = self.poll_next_event().await? {
                    return Ok(event);
                }
            }
        }

        async fn poll_next_event(&mut self) -> Result<Option<MqttConnectionEvent>> {
            self.state.lock().unwrap().polls_started += 1;
            let first = {
                let mut runtime = self.runtime.lock().unwrap();
                if !runtime.connected {
                    runtime.connected = true;
                    true
                } else {
                    false
                }
            };
            if first {
                return Ok(Some(MqttConnectionEvent::Connected));
            }
            let all_subscriptions_admitted = self
                .state
                .lock()
                .unwrap()
                .subscriptions
                .get(self.index)
                .is_some_and(|topics| topics.len() >= self.subscription_count);
            let (hold, after_bootstrap) = {
                let mut runtime = self.runtime.lock().unwrap();
                let full = runtime.pending.len() >= self.capacity;
                let after_bootstrap = self.hold_poll_when_full
                    && all_subscriptions_admitted
                    && !runtime.held_poll_after_bootstrap
                    && full;
                let before_bootstrap = self.hold_poll_when_full
                    && !all_subscriptions_admitted
                    && !runtime.held_poll_once
                    && full;
                if after_bootstrap {
                    runtime.held_poll_after_bootstrap = true;
                } else if before_bootstrap {
                    runtime.held_poll_once = true;
                }
                (after_bootstrap || before_bootstrap, after_bootstrap)
            };
            if hold {
                if after_bootstrap {
                    self.queue_full_after_bootstrap.notify_one();
                } else {
                    self.queue_full.notify_one();
                }
                self.resume_poll.notified().await;
            }
            let (request, drained, emit_sample) = {
                let mut runtime = self.runtime.lock().unwrap();
                let request = runtime.pending.pop_front();
                let subscription = request
                    .as_ref()
                    .is_some_and(|request| matches!(request, SaturationProbeRequest::Subscribe));
                if subscription {
                    runtime.drained += 1;
                }
                let emit_sample = subscription && !runtime.emitted_sample && self.index == 0;
                if emit_sample {
                    runtime.emitted_sample = true;
                }
                (request, runtime.drained, emit_sample)
            };
            if let Some(request) = request {
                let current_pending = self.runtime.lock().unwrap().pending.len();
                self.state.lock().unwrap().current_pending = current_pending;
                let subscription = matches!(request, SaturationProbeRequest::Subscribe);
                if emit_sample {
                    return Ok(Some(MqttConnectionEvent::Message {
                        topic: "q/2/d/qdPK0DK0/bus_".into(),
                        payload: br#"{"deviceKey":"DK0","data":{"kv":{"battery_percentage":77}}}"#
                            .to_vec(),
                    }));
                }
                if self.reconnect_after_first
                    && self.index == 0
                    && subscription
                    && drained == self.subscription_count
                {
                    return Ok(Some(MqttConnectionEvent::Disconnected {
                        reason: "synthetic reconnect after subscription drain".into(),
                    }));
                }
                return Ok(None);
            }
            std::future::pending().await
        }

        async fn subscribe(&mut self, _topic: &str, _qos: u8) -> Result<()> {
            unreachable!("saturation probe uses synchronous admission")
        }

        fn try_subscribe(&mut self, topic: &str, qos: u8) -> MqttSubscribeAdmission {
            let pending_len = {
                let mut runtime = self.runtime.lock().unwrap();
                if runtime.pending.len() >= self.capacity {
                    None
                } else {
                    runtime.pending.push_back(SaturationProbeRequest::Subscribe);
                    Some(runtime.pending.len())
                }
            };
            let Some(pending_len) = pending_len else {
                self.queue_full.notify_one();
                return MqttSubscribeAdmission::QueueFull;
            };
            let mut state = self.state.lock().unwrap();
            state.subscriptions[self.index].push((topic.to_owned(), qos));
            state.current_pending = pending_len;
            state.maximum_pending = state.maximum_pending.max(pending_len);
            MqttSubscribeAdmission::Accepted
        }

        fn try_publish(&mut self, _topic: &str, _payload: &[u8], _qos: u8) -> MqttPublishAdmission {
            let pending_len = {
                let mut runtime = self.runtime.lock().unwrap();
                if runtime.pending.len() >= self.capacity {
                    self.state.lock().unwrap().rejected_publishes += 1;
                    return MqttPublishAdmission::DefinitelyNotSent;
                }
                runtime.pending.push_back(SaturationProbeRequest::Publish);
                runtime.pending.len()
            };
            let mut state = self.state.lock().unwrap();
            state.current_pending = pending_len;
            state.maximum_pending = state.maximum_pending.max(pending_len);
            state.published += 1;
            MqttPublishAdmission::Accepted
        }

        async fn publish(&mut self, _topic: &str, _payload: Vec<u8>, _qos: u8) -> Result<()> {
            self.state.lock().unwrap().published += 1;
            Ok(())
        }

        async fn disconnect(&mut self) -> Result<()> {
            self.state.lock().unwrap().disconnects += 1;
            Ok(())
        }
    }

    #[derive(Clone)]
    struct AdmissionProbeConnector {
        attempts: Arc<AtomicUsize>,
    }

    impl AdmissionProbeConnector {
        fn new() -> Self {
            Self {
                attempts: Arc::new(AtomicUsize::new(0)),
            }
        }
    }

    struct AdmissionProbeConnection {
        connected: StdMutex<bool>,
        attempts: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl MqttConnector for AdmissionProbeConnector {
        async fn connect(&self, _config: &CloudMqttConfig) -> Result<Box<dyn MqttConnection>> {
            Ok(Box::new(AdmissionProbeConnection {
                connected: StdMutex::new(false),
                attempts: self.attempts.clone(),
            }))
        }
    }

    #[async_trait]
    impl MqttConnection for AdmissionProbeConnection {
        async fn next_event(&mut self) -> Result<MqttConnectionEvent> {
            let first = {
                let mut connected = self.connected.lock().unwrap();
                let first = !*connected;
                *connected = true;
                first
            };
            if first {
                Ok(MqttConnectionEvent::Connected)
            } else {
                std::future::pending().await
            }
        }

        async fn subscribe(&mut self, _topic: &str, _qos: u8) -> Result<()> {
            Ok(())
        }

        fn try_publish(&mut self, _topic: &str, _payload: &[u8], _qos: u8) -> MqttPublishAdmission {
            self.attempts.fetch_add(1, Ordering::SeqCst);
            MqttPublishAdmission::Accepted
        }

        async fn publish(&mut self, _topic: &str, _payload: Vec<u8>, _qos: u8) -> Result<()> {
            panic!("the synchronous admission path should handle this connection")
        }

        async fn disconnect(&mut self) -> Result<()> {
            Ok(())
        }
    }

    #[derive(Clone)]
    struct LegacyProbeConnector {
        publish_polls: Arc<AtomicUsize>,
    }

    impl LegacyProbeConnector {
        fn new() -> Self {
            Self {
                publish_polls: Arc::new(AtomicUsize::new(0)),
            }
        }
    }

    struct LegacyProbeConnection {
        connected: StdMutex<bool>,
        publish_polls: Arc<AtomicUsize>,
    }

    struct DelayedLegacyConnector {
        publish_polls: Arc<AtomicUsize>,
        ready: Arc<std::sync::atomic::AtomicBool>,
    }

    struct DelayedLegacyConnection {
        connected: StdMutex<bool>,
        publish_polls: Arc<AtomicUsize>,
        ready: Arc<std::sync::atomic::AtomicBool>,
    }

    #[async_trait]
    impl MqttConnector for LegacyProbeConnector {
        async fn connect(&self, _config: &CloudMqttConfig) -> Result<Box<dyn MqttConnection>> {
            Ok(Box::new(LegacyProbeConnection {
                connected: StdMutex::new(false),
                publish_polls: self.publish_polls.clone(),
            }))
        }
    }

    impl DelayedLegacyConnector {
        fn new() -> Self {
            Self {
                publish_polls: Arc::new(AtomicUsize::new(0)),
                ready: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            }
        }
    }

    #[async_trait]
    impl MqttConnector for DelayedLegacyConnector {
        async fn connect(&self, _config: &CloudMqttConfig) -> Result<Box<dyn MqttConnection>> {
            Ok(Box::new(DelayedLegacyConnection {
                connected: StdMutex::new(false),
                publish_polls: self.publish_polls.clone(),
                ready: self.ready.clone(),
            }))
        }
    }

    #[async_trait]
    impl MqttConnection for DelayedLegacyConnection {
        async fn next_event(&mut self) -> Result<MqttConnectionEvent> {
            let first = {
                let mut connected = self.connected.lock().unwrap();
                let first = !*connected;
                *connected = true;
                first
            };
            if first {
                Ok(MqttConnectionEvent::Connected)
            } else {
                std::future::pending().await
            }
        }

        async fn subscribe(&mut self, _topic: &str, _qos: u8) -> Result<()> {
            Ok(())
        }

        fn try_publish(&mut self, _topic: &str, _payload: &[u8], _qos: u8) -> MqttPublishAdmission {
            MqttPublishAdmission::Unsupported
        }

        async fn publish(&mut self, _topic: &str, _payload: Vec<u8>, _qos: u8) -> Result<()> {
            let publish_polls = self.publish_polls.clone();
            let ready = self.ready.clone();
            std::future::poll_fn(move |_cx| {
                publish_polls.fetch_add(1, Ordering::SeqCst);
                if ready.load(Ordering::Acquire) {
                    Poll::Ready(Ok(()))
                } else {
                    Poll::Pending
                }
            })
            .await
        }

        async fn disconnect(&mut self) -> Result<()> {
            Ok(())
        }
    }

    #[async_trait]
    impl MqttConnection for LegacyProbeConnection {
        async fn next_event(&mut self) -> Result<MqttConnectionEvent> {
            let first = {
                let mut connected = self.connected.lock().unwrap();
                let first = !*connected;
                *connected = true;
                first
            };
            if first {
                Ok(MqttConnectionEvent::Connected)
            } else {
                std::future::pending().await
            }
        }

        async fn subscribe(&mut self, _topic: &str, _qos: u8) -> Result<()> {
            Ok(())
        }

        fn try_publish(&mut self, _topic: &str, _payload: &[u8], _qos: u8) -> MqttPublishAdmission {
            MqttPublishAdmission::Unsupported
        }

        async fn publish(&mut self, _topic: &str, _payload: Vec<u8>, _qos: u8) -> Result<()> {
            self.publish_polls.fetch_add(1, Ordering::SeqCst);
            // This would represent an immediately accepted legacy publish if
            // the first poll were incorrectly allowed after the deadline.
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

    #[tokio::test]
    async fn cloud_token_renewal_rebinds_corrected_product_mqtt_rejects_queued_old_write() {
        let connected = MqttConnectionEvent::Connected;
        let incoming = |channel: &str, payload: &str| MqttConnectionEvent::Message {
            topic: format!("q/2/d/{channel}/bus_"),
            payload: payload.as_bytes().to_vec(),
        };
        let connector = Arc::new(ScriptedConnector::new([
            vec![
                connected.clone(),
                incoming("qdPK1DK1", r#"{"data":{"kv":{"battery_percentage":88}}}"#),
            ],
            vec![
                connected,
                incoming("qdPK1DK1", r#"{"data":{"kv":{"battery_percentage":99}}}"#),
                incoming(
                    "qdcorrecteddk1",
                    r#"{"data":{"kv":{"total_output_power":12}}}"#,
                ),
            ],
        ]));
        let mut config = test_config();
        config.devices.push(MqttDevice::new("PK3", "DK3").unwrap());
        let (mut session, handle) = CloudMqttSession::with_connector(config, connector.clone());
        let claim_gate = PublishTestGate::new();
        session.pause_before_publish_claim_for_test(claim_gate.clone());
        let mut events = handle.subscribe();
        let (shutdown, shutdown_rx) = watch::channel(false);
        let runner = tokio::spawn(session.run(shutdown_rx));
        assert_eq!(events.recv().await.unwrap(), CloudMqttEvent::Connected);
        assert!(matches!(
            events.recv().await.unwrap(),
            CloudMqttEvent::Telemetry { .. }
        ));

        let mut old_write = Box::pin(handle.publish_device_packet("DK1", vec![40]));
        assert!(poll_once(old_write.as_mut()).await.is_pending());
        claim_gate.wait_until_reached().await;
        let mut suspend = Box::pin(handle.suspend_for_reauthentication());
        assert!(poll_once(suspend.as_mut()).await.is_pending());
        claim_gate.resume();
        suspend.await.unwrap();
        assert!(matches!(
            old_write.await,
            Err(PecronError::MqttPublishNotSent { .. })
        ));
        assert!(connector.published.lock().await.is_empty());

        handle
            .resume_with_routes(
                &CloudTokens::mqtt_test_token("user-42"),
                vec![
                    (
                        MqttDevice::new("corrected", "dk1")
                            .unwrap()
                            .with_device_key_alias("DK1")
                            .unwrap(),
                        vec![],
                    ),
                    (MqttDevice::new("PK3", "DK3").unwrap(), vec![]),
                ],
            )
            .unwrap();
        assert!(matches!(
            events.recv().await.unwrap(),
            CloudMqttEvent::Disconnected { .. }
        ));
        assert_eq!(events.recv().await.unwrap(), CloudMqttEvent::Connected);
        assert!(
            matches!(events.recv().await.unwrap(), CloudMqttEvent::Telemetry { device_key, accumulated, .. }
            if device_key == "DK1" && accumulated["total_output_power"] == 12
                && !accumulated.contains_key("battery_percentage"))
        );
        assert!(matches!(
            handle.publish_device_packet("DK2", vec![1]).await,
            Err(PecronError::MqttPublishNotSent { .. })
        ));
        let mut corrected_write = Box::pin(handle.publish_device_packet("DK1", vec![47]));
        assert!(poll_once(corrected_write.as_mut()).await.is_pending());
        claim_gate.wait_until_reached().await;
        claim_gate.resume();
        corrected_write.await.unwrap();

        let subscriptions = connector.subscriptions.lock().await;
        assert_eq!(
            subscriptions[1]
                .iter()
                .map(|(topic, qos)| (topic.as_str(), *qos))
                .collect::<Vec<_>>(),
            [
                ("q/2/d/qdcorrecteddk1/bus_", 1),
                ("q/2/d/qdcorrecteddk1/ack_", 1),
                ("q/2/d/qdcorrecteddk1/onl_", 1),
                ("q/2/d/qdPK3DK3/bus_", 1),
                ("q/2/d/qdPK3DK3/ack_", 1),
                ("q/2/d/qdPK3DK3/onl_", 1),
            ]
        );
        assert_eq!(
            *connector.published.lock().await,
            [("q/1/d/qdcorrecteddk1/bus".into(), vec![47], 1)]
        );
        shutdown.send(true).unwrap();
        runner.await.unwrap().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn mqtt_control_publish_expires_while_disconnected_and_is_not_replayed() {
        let connector = Arc::new(ScriptedConnector::new([
            vec![
                MqttConnectionEvent::Connected,
                MqttConnectionEvent::Disconnected {
                    reason: "synthetic outage".into(),
                },
            ],
            vec![MqttConnectionEvent::Connected],
        ]));
        let mut config = test_config();
        config
            .set_command_timeout(Duration::from_millis(100))
            .unwrap();
        config.set_reconnect_policy(
            MqttReconnectPolicy::new(Duration::from_secs(1), Duration::from_secs(1)).unwrap(),
        );
        let (session, handle) = CloudMqttSession::with_connector(config, connector.clone());
        let mut events = handle.subscribe();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let runner = tokio::spawn(session.run(shutdown_rx));
        assert_eq!(events.recv().await.unwrap(), CloudMqttEvent::Connected);
        assert!(matches!(
            events.recv().await.unwrap(),
            CloudMqttEvent::Disconnected { .. }
        ));

        let command_handle = handle.clone();
        let command = tokio::spawn(async move {
            command_handle
                .publish_device_packet("DK1", vec![1, 2, 3])
                .await
        });
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(100)).await;
        assert!(matches!(
            command.await.unwrap(),
            Err(PecronError::MqttPublishNotSent { .. })
        ));

        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(events.recv().await.unwrap(), CloudMqttEvent::Connected);
        tokio::task::yield_now().await;
        assert!(connector.published.lock().await.is_empty());
        shutdown_tx.send(true).unwrap();
        runner.await.unwrap().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn mqtt_control_publish_rechecks_deadline_after_preclaim_pause_before_caller_poll() {
        let connector = Arc::new(AdmissionProbeConnector::new());
        let config = test_config();
        let (mut session, handle) = CloudMqttSession::with_connector(config, connector.clone());
        let claim_gate = PublishTestGate::new();
        session.pause_before_publish_claim_for_test(claim_gate.clone());
        let mut events = handle.subscribe();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let runner = tokio::spawn(session.run(shutdown_rx));
        assert_eq!(events.recv().await.unwrap(), CloudMqttEvent::Connected);

        let deadline = Instant::now() + Duration::from_millis(100);
        let stage = Arc::new(AtomicU8::new(COMMAND_PENDING));
        let (result_tx, result_rx) = oneshot::channel();
        handle
            .commands
            .send(PublishCommand {
                credentials: None,
                topic: format!(
                    "q/1/d/{}/bus",
                    handle.publish_route("DK1").unwrap().device.channel_id()
                ),
                payload: vec![1, 2, 3],
                deadline,
                stage: stage.clone(),
                result: result_tx,
            })
            .await
            .unwrap();
        claim_gate.wait_until_reached().await;
        tokio::time::advance(Duration::from_millis(100)).await;
        // Resume session processing before polling the caller's result. This
        // proves the worker's post-claim deadline check, not caller CAS cancel.
        claim_gate.resume();
        for _ in 0..10 {
            if stage.load(Ordering::Acquire) == COMMAND_NOT_SENT {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(stage.load(Ordering::Acquire), COMMAND_NOT_SENT);
        assert_eq!(connector.attempts.load(Ordering::SeqCst), 0);
        let completion = result_rx.await.unwrap();
        assert!(matches!(
            resolve_publish_completion(completion, deadline),
            Err(PecronError::MqttPublishNotSent { .. })
        ));
        shutdown_tx.send(true).unwrap();
        runner.await.unwrap().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn mqtt_control_publish_unsupported_never_polls_legacy_publish_after_expiry() {
        let connector = Arc::new(LegacyProbeConnector::new());
        let (mut session, handle) =
            CloudMqttSession::with_connector(test_config(), connector.clone());
        let unsupported_gate = PublishTestGate::new();
        session.pause_after_unsupported_for_test(unsupported_gate.clone());
        let mut events = handle.subscribe();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let runner = tokio::spawn(session.run(shutdown_rx));
        assert_eq!(events.recv().await.unwrap(), CloudMqttEvent::Connected);

        let deadline = Instant::now() + Duration::from_millis(100);
        let stage = Arc::new(AtomicU8::new(COMMAND_PENDING));
        let (result_tx, result_rx) = oneshot::channel();
        handle
            .commands
            .send(PublishCommand {
                credentials: None,
                topic: format!(
                    "q/1/d/{}/bus",
                    handle.publish_route("DK1").unwrap().device.channel_id()
                ),
                payload: vec![1, 2, 3],
                deadline,
                stage: stage.clone(),
                result: result_tx,
            })
            .await
            .unwrap();

        unsupported_gate.wait_until_reached().await;
        tokio::time::advance(Duration::from_millis(100)).await;
        unsupported_gate.resume();
        for _ in 0..10 {
            if stage.load(Ordering::Acquire) == COMMAND_CANCELLED {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(stage.load(Ordering::Acquire), COMMAND_CANCELLED);
        assert_eq!(connector.publish_polls.load(Ordering::SeqCst), 0);
        let completion = result_rx.await.unwrap();
        assert!(matches!(
            resolve_publish_completion(completion, deadline),
            Err(PecronError::MqttPublishNotSent { .. })
        ));
        shutdown_tx.send(true).unwrap();
        runner.await.unwrap().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn mqtt_control_publish_unsupported_rechecks_after_claim_before_first_poll() {
        let connector = Arc::new(LegacyProbeConnector::new());
        let (mut session, handle) =
            CloudMqttSession::with_connector(test_config(), connector.clone());
        let claim_gate = PublishTestGate::new();
        session.pause_after_legacy_claim_for_test(claim_gate.clone());
        let mut events = handle.subscribe();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let runner = tokio::spawn(session.run(shutdown_rx));
        assert_eq!(events.recv().await.unwrap(), CloudMqttEvent::Connected);

        let deadline = Instant::now() + Duration::from_millis(100);
        let stage = Arc::new(AtomicU8::new(COMMAND_PENDING));
        let (result_tx, result_rx) = oneshot::channel();
        handle
            .commands
            .send(PublishCommand {
                credentials: None,
                topic: format!(
                    "q/1/d/{}/bus",
                    handle.publish_route("DK1").unwrap().device.channel_id()
                ),
                payload: vec![1, 2, 3],
                deadline,
                stage: stage.clone(),
                result: result_tx,
            })
            .await
            .unwrap();

        claim_gate.wait_until_reached().await;
        assert_eq!(stage.load(Ordering::Acquire), COMMAND_PUBLISHING);
        tokio::time::advance(Duration::from_millis(100)).await;
        claim_gate.resume();
        for _ in 0..10 {
            if stage.load(Ordering::Acquire) == COMMAND_NOT_SENT {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(stage.load(Ordering::Acquire), COMMAND_NOT_SENT);
        assert_eq!(connector.publish_polls.load(Ordering::SeqCst), 0);
        assert!(matches!(
            resolve_publish_completion(result_rx.await.unwrap(), deadline),
            Err(PecronError::MqttPublishNotSent { .. })
        ));
        shutdown_tx.send(true).unwrap();
        runner.await.unwrap().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn mqtt_control_publish_legacy_future_is_not_repolled_after_deadline() {
        let connector = Arc::new(DelayedLegacyConnector::new());
        let mut config = test_config();
        config
            .set_command_timeout(Duration::from_millis(100))
            .unwrap();
        let (session, handle) = CloudMqttSession::with_connector(config, connector.clone());
        let mut events = handle.subscribe();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let runner = tokio::spawn(session.run(shutdown_rx));
        assert_eq!(events.recv().await.unwrap(), CloudMqttEvent::Connected);

        let command_handle = handle.clone();
        let command = tokio::spawn(async move {
            command_handle
                .publish_device_packet("DK1", vec![1, 2, 3])
                .await
        });
        for _ in 0..10 {
            if connector.publish_polls.load(Ordering::SeqCst) > 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(connector.publish_polls.load(Ordering::SeqCst), 1);

        // The adapter would return Accepted if polled again. Make it ready
        // without waking it, then let only the deadline wake the session.
        // Tokio polls timeout's inner future first, so the wrapper's own
        // deadline-first check must prevent that stale second adapter poll.
        connector.ready.store(true, Ordering::Release);
        tokio::time::advance(Duration::from_millis(100)).await;
        assert!(matches!(
            command.await.unwrap(),
            Err(PecronError::MqttPublishIndeterminate { .. })
        ));
        assert_eq!(connector.publish_polls.load(Ordering::SeqCst), 1);
        shutdown_tx.send(true).unwrap();
        runner.await.unwrap().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn mqtt_control_publish_unsupported_caller_timeout_ordering_still_rejects_before_poll() {
        let connector = Arc::new(LegacyProbeConnector::new());
        let (mut session, handle) =
            CloudMqttSession::with_connector(test_config(), connector.clone());
        let unsupported_gate = PublishTestGate::new();
        session.pause_after_unsupported_for_test(unsupported_gate.clone());
        let mut events = handle.subscribe();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let runner = tokio::spawn(session.run(shutdown_rx));
        assert_eq!(events.recv().await.unwrap(), CloudMqttEvent::Connected);

        let command_handle = handle.clone();
        let command = tokio::spawn(async move {
            command_handle
                .publish_device_packet_with_timeout(
                    "DK1",
                    vec![1, 2, 3],
                    Duration::from_millis(100),
                )
                .await
        });
        unsupported_gate.wait_until_reached().await;
        tokio::time::advance(Duration::from_millis(100)).await;
        tokio::task::yield_now().await;
        assert!(
            !command.is_finished(),
            "caller waits for the synchronous capability probe to resolve"
        );
        unsupported_gate.resume();

        assert!(matches!(
            command.await.unwrap(),
            Err(PecronError::MqttPublishNotSent { .. })
        ));
        assert_eq!(connector.publish_polls.load(Ordering::SeqCst), 0);
        shutdown_tx.send(true).unwrap();
        runner.await.unwrap().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn mqtt_control_publish_dropped_while_disconnected_is_not_replayed() {
        let connector = Arc::new(ScriptedConnector::new([
            vec![
                MqttConnectionEvent::Connected,
                MqttConnectionEvent::Disconnected {
                    reason: "synthetic outage".into(),
                },
            ],
            vec![MqttConnectionEvent::Connected],
        ]));
        let mut config = test_config();
        config.set_command_timeout(Duration::from_secs(30)).unwrap();
        config.set_reconnect_policy(
            MqttReconnectPolicy::new(Duration::from_secs(1), Duration::from_secs(1)).unwrap(),
        );
        let (session, handle) = CloudMqttSession::with_connector(config, connector.clone());
        let mut events = handle.subscribe();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let runner = tokio::spawn(session.run(shutdown_rx));
        assert_eq!(events.recv().await.unwrap(), CloudMqttEvent::Connected);
        assert!(matches!(
            events.recv().await.unwrap(),
            CloudMqttEvent::Disconnected { .. }
        ));

        let command_handle = handle.clone();
        let command = tokio::spawn(async move {
            command_handle
                .publish_device_packet("DK1", vec![9, 8, 7])
                .await
        });
        tokio::task::yield_now().await;
        command.abort();
        assert!(command.await.unwrap_err().is_cancelled());

        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(events.recv().await.unwrap(), CloudMqttEvent::Connected);
        tokio::task::yield_now().await;
        assert!(connector.published.lock().await.is_empty());
        shutdown_tx.send(true).unwrap();
        runner.await.unwrap().unwrap();
    }
}
