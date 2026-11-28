//! Transport selection, bounded local retries, and freshness-aware telemetry.
//!
//! The coordinator owns policy and aggregation while callers own concrete
//! transport objects and their runtime. Implement [`StatusSource`] for the
//! transports available to an application, then pass them to
//! [`TransportCoordinator`]. Reads are always explicit and this module never
//! starts a background task.

use std::{collections::HashMap, net::IpAddr, sync::Arc, time::Duration};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Map;
use tokio::time::{Instant, sleep, timeout};

use crate::{
    CloudClient, CloudPollMode, CloudPollPolicy, Device, PecronError, Result, SecretString,
    cloud::fallback::{CloudRetryPolicy, MIN_CLOUD_POLL_INTERVAL, should_fetch_rest},
    telemetry::DeviceTelemetry,
};

/// Available status sources in precedence order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransportKind {
    /// Bluetooth Low Energy.
    Ble,
    /// Encrypted Wi-Fi TCP on port 6607.
    Wifi,
    /// Cached cloud MQTT telemetry.
    CloudMqtt,
    /// Cloud REST status read.
    CloudRest,
}

impl TransportKind {
    fn priority(self) -> u8 {
        match self {
            Self::Ble => 0,
            Self::Wifi => 1,
            Self::CloudMqtt => 2,
            Self::CloudRest => 3,
        }
    }

    fn is_local(self) -> bool {
        matches!(self, Self::Ble | Self::Wifi)
    }

    fn is_cloud(self) -> bool {
        matches!(self, Self::CloudMqtt | Self::CloudRest)
    }
}

/// Restrict which transports the coordinator may consult.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransportMode {
    /// BLE, Wi-Fi, MQTT, then rate-limited REST fallback.
    Automatic,
    /// MQTT with REST fallback.
    CloudOnly,
    /// REST reads only.
    RestOnly,
    /// BLE and Wi-Fi, without cloud requests.
    LocalOnly,
    /// Wi-Fi only.
    WifiOnly,
    /// BLE only.
    BleOnly,
    /// MQTT cache only, without REST fallback.
    MqttOnly,
}

impl TransportMode {
    fn allows(self, kind: TransportKind) -> bool {
        match self {
            Self::Automatic => true,
            Self::CloudOnly => kind.is_cloud(),
            Self::RestOnly => kind == TransportKind::CloudRest,
            Self::LocalOnly => kind.is_local(),
            Self::WifiOnly => kind == TransportKind::Wifi,
            Self::BleOnly => kind == TransportKind::Ble,
            Self::MqttOnly => kind == TransportKind::CloudMqtt,
        }
    }

    fn rest_only(self) -> bool {
        self == Self::RestOnly
    }

    fn uses_cloud(self) -> bool {
        matches!(self, Self::Automatic | Self::CloudOnly | Self::RestOnly)
    }
}

/// Timing and fallback policy for a coordinator.
#[derive(Debug, Clone)]
pub struct TransportPolicy {
    /// Explicit source policy.
    pub mode: TransportMode,
    /// Poll cadence; the Pecron floor is enforced whenever REST is allowed.
    pub poll_interval: Duration,
    /// Maximum age at which cached MQTT data can suppress REST fallback.
    pub mqtt_freshness: Duration,
    /// Maximum age for a source observation to be considered current.
    pub stale_after: Duration,
    /// Retry window for known multi-packet Wi-Fi models, capped at 45 seconds
    /// and the configured poll interval.
    pub local_retry_window: Duration,
    /// Delay between repeated Wi-Fi reads for multi-packet models.
    pub local_retry_interval: Duration,
    /// Bound for a generic BLE status source. Built-in adapters use their
    /// configured status collection bound.
    pub ble_timeout: Duration,
    /// Bound for a generic Wi-Fi status source. Built-in adapters use the
    /// concrete TCP client's calculated whole-read bound.
    pub wifi_timeout: Duration,
    /// Bound for a cached MQTT source lookup.
    pub mqtt_timeout: Duration,
    /// Bound for one REST status read.
    pub rest_timeout: Duration,
    /// Upper bound for establishing a Wi-Fi TCP session including handshake.
    pub wifi_connect_timeout: Duration,
    /// Upper bound for BLE scan, connection, and Pecron login setup.
    pub ble_connect_timeout: Duration,
}

impl TransportPolicy {
    /// Build policy with safe defaults for the requested mode.
    pub fn new(mode: TransportMode, poll_interval: Duration) -> Result<Self> {
        let poll_mode = if mode.uses_cloud() {
            CloudPollMode::Cloud
        } else {
            CloudPollMode::LocalOnly
        };
        CloudPollPolicy::new(poll_interval, poll_mode)?;
        Ok(Self {
            mode,
            poll_interval,
            mqtt_freshness: Duration::from_secs(120),
            stale_after: Duration::from_secs(180),
            local_retry_window: Duration::from_secs(45),
            local_retry_interval: Duration::from_secs(10),
            ble_timeout: Duration::from_secs(16),
            wifi_timeout: Duration::from_secs(30),
            mqtt_timeout: Duration::from_secs(2),
            // Three HTTP attempts with 15s request timeouts and at most 1s/2s
            // backoff need up to 48s to finish under CloudRetryPolicy::default.
            rest_timeout: Duration::from_secs(50),
            wifi_connect_timeout: Duration::from_secs(25),
            ble_connect_timeout: Duration::from_secs(60),
        })
    }

    fn timeout_for(&self, kind: TransportKind) -> Duration {
        match kind {
            TransportKind::Ble => self.ble_timeout,
            TransportKind::Wifi => self.wifi_timeout,
            TransportKind::CloudMqtt => self.mqtt_timeout,
            TransportKind::CloudRest => self.rest_timeout,
        }
    }

    /// Return the upstream Wi-Fi inter-packet timeout for a model.
    pub fn wifi_packet_timeout(model: &str) -> Duration {
        if uses_slow_local_packets(model) {
            Duration::from_secs(5)
        } else {
            Duration::from_secs(3)
        }
    }

    fn connect_timeout_for(&self, kind: TransportKind) -> Duration {
        match kind {
            TransportKind::Ble => self.ble_connect_timeout,
            TransportKind::Wifi => self.wifi_connect_timeout,
            TransportKind::CloudMqtt | TransportKind::CloudRest => Duration::from_secs(1),
        }
    }

    fn local_retry_window(&self) -> Duration {
        self.local_retry_window
            .min(Duration::from_secs(45))
            .min(self.poll_interval)
    }
}

impl Default for TransportPolicy {
    fn default() -> Self {
        Self::new(TransportMode::Automatic, Duration::from_secs(70))
            .expect("the default cloud poll interval is valid")
    }
}

fn uses_slow_local_packets(model: &str) -> bool {
    matches!(
        model.trim().to_ascii_uppercase().as_str(),
        "E3600" | "E3600LFP" | "E3800" | "E3800LFP"
    )
}

/// A timestamped status response from a transport source.
#[derive(Debug, Clone)]
pub struct SourceObservation {
    /// Normalized input map. Unknown fields remain available to callers.
    pub values: Map<String, serde_json::Value>,
    /// Monotonic timestamp from `tokio::time::Instant`'s clock domain.
    pub observed_at: Instant,
}

impl SourceObservation {
    /// Create an observation from a raw transport map at the current instant.
    pub fn now(values: Map<String, serde_json::Value>) -> Self {
        Self {
            values,
            observed_at: Instant::now(),
        }
    }

    fn telemetry(&self) -> DeviceTelemetry {
        DeviceTelemetry::from_kv(&self.values)
    }
}

/// Read-only status boundary implemented by concrete transport adapters.
#[async_trait]
pub trait StatusSource: Send + Sync {
    /// The transport represented by this source.
    fn kind(&self) -> TransportKind;

    /// Establish or restore the underlying session before a status read.
    /// Cached or request based sources can use the default no-op.
    async fn ensure_connected(&self, _device_key: &str) -> Result<()> {
        Ok(())
    }

    /// Total bound for one status read. Adapter implementations can account
    /// for frame limits and inter-packet collection windows.
    fn read_timeout(&self, fallback: Duration) -> Duration {
        fallback
    }

    /// Fetch the latest status for one device. MQTT adapters should return
    /// their cached observation rather than making a new cloud request.
    /// Implementations own connection setup and reconnection before returning
    /// status; the coordinator bounds each call and decides when to fall back.
    async fn read_status(&self, device_key: &str) -> Result<Option<SourceObservation>>;
}

/// Reconnecting adapter for the existing encrypted Wi-Fi TCP client.
pub struct WifiTcpStatusSource {
    transport: tokio::sync::Mutex<super::tcp::LocalTcpTransport>,
    read_timeout: Duration,
}

impl WifiTcpStatusSource {
    /// Wrap an application-configured TCP client.
    pub fn new(transport: super::tcp::LocalTcpTransport) -> Self {
        let read_timeout = transport.status_read_timeout_bound();
        Self {
            transport: tokio::sync::Mutex::new(transport),
            read_timeout,
        }
    }

    /// Build a TCP adapter with the upstream per-model inter-packet timeout.
    pub fn for_model(host: impl Into<String>, auth_key_base64: &str, model: &str) -> Result<Self> {
        let config = super::tcp::TcpTransportConfig {
            multi_packet_timeout: TransportPolicy::wifi_packet_timeout(model),
            ..super::tcp::TcpTransportConfig::default()
        };
        Ok(Self::new(super::tcp::LocalTcpTransport::with_config(
            host,
            auth_key_base64,
            config,
        )?))
    }
}

#[async_trait]
impl StatusSource for WifiTcpStatusSource {
    fn kind(&self) -> TransportKind {
        TransportKind::Wifi
    }

    fn read_timeout(&self, _fallback: Duration) -> Duration {
        self.read_timeout
    }

    async fn ensure_connected(&self, _device_key: &str) -> Result<()> {
        let mut transport = self.transport.lock().await;
        // Pecron closes the Wi-Fi TCP session after each response. Connect
        // always starts by clearing any previous socket/session state.
        transport.connect().await
    }

    async fn read_status(&self, _device_key: &str) -> Result<Option<SourceObservation>> {
        let values = self.transport.lock().await.read_status().await?;
        Ok(Some(SourceObservation::now(values)))
    }
}

/// Resolve a device's current Wi-Fi TCP address through authenticated,
/// read-only discovery. Implementations should bound scan scope and duration.
#[async_trait]
pub trait WifiAddressDiscovery: Send + Sync {
    async fn discover_address(&self, device_key: &str) -> Result<Option<IpAddr>>;
}

/// Build a Wi-Fi status source for a verified address.
pub trait WifiStatusSourceFactory: Send + Sync {
    fn create(&self, address: IpAddr) -> Result<Arc<dyn StatusSource>>;
    fn read_timeout(&self, fallback: Duration) -> Duration;
}

/// Optional persistence boundary for addresses verified by a local handshake.
pub trait LanAddressPersister: Send + Sync {
    fn persist_verified_address(&self, device_key: &str, address: IpAddr) -> Result<()>;
}

/// Production factory for the encrypted TCP/6607 status adapter.
pub struct TcpWifiStatusSourceFactory {
    auth_key_base64: SecretString,
    model: String,
}

impl TcpWifiStatusSourceFactory {
    pub fn new(auth_key_base64: impl Into<String>, model: impl Into<String>) -> Self {
        Self {
            auth_key_base64: SecretString::new(auth_key_base64),
            model: model.into(),
        }
    }
}

impl WifiStatusSourceFactory for TcpWifiStatusSourceFactory {
    fn create(&self, address: IpAddr) -> Result<Arc<dyn StatusSource>> {
        Ok(Arc::new(WifiTcpStatusSource::for_model(
            address.to_string(),
            self.auth_key_base64.expose_secret(),
            &self.model,
        )?))
    }

    fn read_timeout(&self, fallback: Duration) -> Duration {
        // Constructing a client computes its per-model status bound but does
        // not open a socket or send anything to the device.
        WifiTcpStatusSource::for_model(
            "127.0.0.1",
            self.auth_key_base64.expose_secret(),
            &self.model,
        )
        .map(|source| source.read_timeout(fallback))
        .unwrap_or(fallback)
    }
}

const WIFI_REDISCOVERY_FAILURE_THRESHOLD: u16 = 5;
const WIFI_REDISCOVERY_COOLDOWN: Duration = Duration::from_secs(60);

/// Bounds repeated Wi-Fi address scans during monitor runtime.
#[derive(Debug, Clone, Copy)]
pub struct WifiRecoveryPolicy {
    /// Number of consecutive connection failures before rediscovery.
    pub failure_threshold: u16,
    /// Minimum delay between authenticated subnet scans.
    pub scan_cooldown: Duration,
}

impl Default for WifiRecoveryPolicy {
    fn default() -> Self {
        Self {
            failure_threshold: WIFI_REDISCOVERY_FAILURE_THRESHOLD,
            scan_cooldown: WIFI_REDISCOVERY_COOLDOWN,
        }
    }
}

struct WifiRecoveryState {
    current: Option<Arc<dyn StatusSource>>,
    address: Option<IpAddr>,
    consecutive_connect_failures: u16,
    last_discovery: Option<Instant>,
    startup_discovery_attempted: bool,
}

/// Wi-Fi status source with bounded startup discovery and recovery for
/// unpinned addresses. It remains one Wi-Fi source to the coordinator, so
/// BLE/MQTT/REST ordering and fallback behavior are unchanged.
pub struct RecoveringWifiStatusSource {
    device_key: String,
    state: tokio::sync::Mutex<WifiRecoveryState>,
    discovery: Option<Arc<dyn WifiAddressDiscovery>>,
    factory: Arc<dyn WifiStatusSourceFactory>,
    persister: Option<Arc<dyn LanAddressPersister>>,
    rediscover_after_failure: bool,
    recovery_policy: WifiRecoveryPolicy,
}

impl RecoveringWifiStatusSource {
    /// Create a runtime source. A missing address is discovered on first use;
    /// an existing address is pinned unless `auto_discover` is enabled.
    pub fn new(
        device_key: impl Into<String>,
        initial_address: Option<IpAddr>,
        auto_discover: bool,
        discovery: Option<Arc<dyn WifiAddressDiscovery>>,
        factory: Arc<dyn WifiStatusSourceFactory>,
        persister: Option<Arc<dyn LanAddressPersister>>,
    ) -> Result<Self> {
        Self::with_policy(
            device_key,
            initial_address,
            auto_discover,
            discovery,
            factory,
            persister,
            WifiRecoveryPolicy::default(),
        )
    }

    /// Create a runtime source with caller-supplied failure and cooldown
    /// bounds. Applications should keep scans bounded to a small LAN range.
    pub fn with_policy(
        device_key: impl Into<String>,
        initial_address: Option<IpAddr>,
        auto_discover: bool,
        discovery: Option<Arc<dyn WifiAddressDiscovery>>,
        factory: Arc<dyn WifiStatusSourceFactory>,
        persister: Option<Arc<dyn LanAddressPersister>>,
        recovery_policy: WifiRecoveryPolicy,
    ) -> Result<Self> {
        let device_key = device_key.into();
        if device_key.trim().is_empty() {
            return Err(PecronError::InvalidInput(
                "Wi-Fi discovery requires a device key".into(),
            ));
        }
        if recovery_policy.failure_threshold == 0
            || recovery_policy.scan_cooldown > Duration::from_secs(86_400)
        {
            return Err(PecronError::InvalidInput(
                "Wi-Fi recovery threshold must be nonzero and scan cooldown at most one day".into(),
            ));
        }
        let current = initial_address
            .map(|address| factory.create(address))
            .transpose()?;
        Ok(Self {
            device_key,
            state: tokio::sync::Mutex::new(WifiRecoveryState {
                current,
                address: initial_address,
                consecutive_connect_failures: 0,
                last_discovery: None,
                startup_discovery_attempted: false,
            }),
            discovery,
            factory,
            persister,
            rediscover_after_failure: auto_discover || initial_address.is_none(),
            recovery_policy,
        })
    }

    async fn discover_and_replace(&self, state: &mut WifiRecoveryState) -> Result<bool> {
        let Some(discovery) = &self.discovery else {
            return Ok(false);
        };
        state.last_discovery = Some(Instant::now());
        let Some(address) = discovery.discover_address(&self.device_key).await? else {
            return Ok(false);
        };
        let source = self.factory.create(address)?;
        state.address = Some(address);
        state.current = Some(source);
        if let Some(persister) = &self.persister {
            // A persistence failure must not discard a verified live source.
            // The persister owns reporting and writes through ConfigStore::save.
            let _ = persister.persist_verified_address(&self.device_key, address);
        }
        Ok(true)
    }

    async fn prepare_current(&self, state: &mut WifiRecoveryState) -> Result<()> {
        let should_scan_at_start = !state.startup_discovery_attempted
            && self.rediscover_after_failure
            && self.discovery.is_some();
        state.startup_discovery_attempted = true;
        if should_scan_at_start {
            let had_current = state.current.is_some();
            let discovered = self.discover_and_replace(state).await.unwrap_or(false);
            if !discovered && !had_current {
                return Err(PecronError::Transport(
                    "authenticated Wi-Fi discovery found no matching Pecron device".into(),
                ));
            }
        }
        if state.current.is_none() && !self.discover_and_replace(state).await.unwrap_or(false) {
            return Err(PecronError::Transport(
                "no Wi-Fi address is configured and authenticated discovery found no device".into(),
            ));
        }
        Ok(())
    }

    async fn recover_after_connect_failure(&self, state: &mut WifiRecoveryState) -> Result<bool> {
        state.consecutive_connect_failures = state.consecutive_connect_failures.saturating_add(1);
        if !self.rediscover_after_failure
            || state.consecutive_connect_failures < self.recovery_policy.failure_threshold
            || state.last_discovery.is_some_and(|last| {
                Instant::now().saturating_duration_since(last) < self.recovery_policy.scan_cooldown
            })
        {
            return Ok(false);
        }
        self.discover_and_replace(state).await
    }
}

#[async_trait]
impl StatusSource for RecoveringWifiStatusSource {
    fn kind(&self) -> TransportKind {
        TransportKind::Wifi
    }

    fn read_timeout(&self, fallback: Duration) -> Duration {
        self.factory.read_timeout(fallback)
    }

    async fn ensure_connected(&self, device_key: &str) -> Result<()> {
        if !device_key.eq_ignore_ascii_case(&self.device_key) {
            return Err(PecronError::InvalidInput(
                "Wi-Fi source was queried for a different device".into(),
            ));
        }
        let mut state = self.state.lock().await;
        self.prepare_current(&mut state).await?;
        let current = state.current.as_ref().expect("prepared Wi-Fi source");
        match current.ensure_connected(device_key).await {
            Ok(()) => {
                state.consecutive_connect_failures = 0;
                Ok(())
            }
            Err(error) => {
                if self.recover_after_connect_failure(&mut state).await? {
                    let replacement = state.current.as_ref().expect("discovered Wi-Fi source");
                    if replacement.ensure_connected(device_key).await.is_ok() {
                        state.consecutive_connect_failures = 0;
                        return Ok(());
                    }
                }
                Err(error)
            }
        }
    }

    async fn read_status(&self, device_key: &str) -> Result<Option<SourceObservation>> {
        let state = self.state.lock().await;
        let current = state
            .current
            .as_ref()
            .ok_or_else(|| PecronError::Transport("Wi-Fi source has no verified address".into()))?;
        current.read_status(device_key).await
    }
}

/// Reconnecting adapter for the existing optional BLE client.
#[cfg(feature = "ble")]
pub struct BleStatusSource {
    transport: tokio::sync::Mutex<super::ble::BleTransport>,
    read_timeout: Duration,
}

#[cfg(feature = "ble")]
impl BleStatusSource {
    /// Wrap an application-configured BLE client.
    pub fn new(transport: super::ble::BleTransport) -> Self {
        let read_timeout = transport.status_read_timeout_bound();
        Self {
            transport: tokio::sync::Mutex::new(transport),
            read_timeout,
        }
    }
}

#[cfg(feature = "ble")]
#[async_trait]
impl StatusSource for BleStatusSource {
    fn kind(&self) -> TransportKind {
        TransportKind::Ble
    }

    fn read_timeout(&self, _fallback: Duration) -> Duration {
        self.read_timeout
    }

    async fn ensure_connected(&self, _device_key: &str) -> Result<()> {
        let mut transport = self.transport.lock().await;
        if !transport.is_connected() {
            transport.connect().await?;
        }
        Ok(())
    }

    async fn read_status(&self, _device_key: &str) -> Result<Option<SourceObservation>> {
        let values = self.transport.lock().await.read_status().await?;
        Ok(Some(SourceObservation::now(values)))
    }
}

/// REST adapter bound to one account client and one listed device.
pub struct CloudRestStatusSource {
    client: Arc<tokio::sync::Mutex<CloudClient>>,
    device: tokio::sync::Mutex<Device>,
    retry_policy: CloudRetryPolicy,
}

impl CloudRestStatusSource {
    /// Bind REST polling to one device; the shared client can also be used by
    /// an embedding app for controls and catalog calls.
    pub fn new(
        client: Arc<tokio::sync::Mutex<CloudClient>>,
        device: Device,
        retry_policy: CloudRetryPolicy,
    ) -> Self {
        Self {
            client,
            device: tokio::sync::Mutex::new(device),
            retry_policy,
        }
    }
}

#[async_trait]
impl StatusSource for CloudRestStatusSource {
    fn kind(&self) -> TransportKind {
        TransportKind::CloudRest
    }

    async fn read_status(&self, device_key: &str) -> Result<Option<SourceObservation>> {
        let mut device = self.device.lock().await;
        if device.device_key != device_key {
            return Err(PecronError::InvalidInput(
                "REST source is bound to a different device key".into(),
            ));
        }
        let telemetry = self
            .client
            .lock()
            .await
            .get_device_telemetry_with_retry(&mut device, self.retry_policy)
            .await?;
        Ok(Some(SourceObservation::now(telemetry.raw)))
    }
}

/// Thread-safe latest-value cache populated by the cloud MQTT event stream.
pub struct MqttStatusCache {
    devices: tokio::sync::RwLock<HashMap<String, SourceObservation>>,
    cloud_availability: Arc<CloudAvailabilityCache>,
}

impl Default for MqttStatusCache {
    fn default() -> Self {
        Self {
            devices: tokio::sync::RwLock::new(HashMap::new()),
            cloud_availability: Arc::new(CloudAvailabilityCache::default()),
        }
    }
}

/// Sanitized cloud reachability state reported separately from device data.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct CloudAvailabilitySnapshot {
    /// Most recent account, REST-status, or MQTT device-online value.
    pub online: Option<bool>,
    /// Whether the shared Pecron MQTT session is connected.
    pub mqtt_connected: Option<bool>,
    /// Latest cloud system error code, without vendor-supplied message text.
    pub system_error_code: Option<i64>,
}

/// Shared, redacted cloud state populated from the account API and MQTT.
#[derive(Default)]
pub struct CloudAvailabilityCache {
    devices: tokio::sync::RwLock<HashMap<String, CloudAvailabilitySnapshot>>,
    mqtt_connected: tokio::sync::RwLock<Option<bool>>,
}

impl CloudAvailabilityCache {
    /// Return the latest shared MQTT connection state, if the session has
    /// emitted a connection event.
    pub async fn mqtt_connected(&self) -> Option<bool> {
        *self.mqtt_connected.read().await
    }

    /// Seed cloud availability from the account's bound-device record.
    pub async fn record_account_status(&self, device_key: &str, online: bool) {
        self.record_online(device_key, online).await;
    }

    /// Record the typed `getDeviceOnlineStatus` result when the endpoint
    /// returns a recognized value.
    pub async fn record_rest_status(&self, device_key: &str, online: Option<bool>) {
        if let Some(online) = online {
            self.record_online(device_key, online).await;
        }
    }

    async fn record_online(&self, device_key: &str, online: bool) {
        let mut devices = self.devices.write().await;
        let state = devices.entry(device_key.to_ascii_lowercase()).or_default();
        state.online = Some(online);
        if online {
            state.system_error_code = None;
        }
    }

    /// Return a snapshot for one device, including the current shared MQTT
    /// connection state when that session has reported it.
    pub async fn snapshot(&self, device_key: &str) -> Option<CloudAvailabilitySnapshot> {
        let mut snapshot = self
            .devices
            .read()
            .await
            .get(&device_key.to_ascii_lowercase())
            .cloned()
            .unwrap_or_default();
        snapshot.mqtt_connected = *self.mqtt_connected.read().await;
        (snapshot.online.is_some()
            || snapshot.mqtt_connected.is_some()
            || snapshot.system_error_code.is_some())
        .then_some(snapshot)
    }

    #[cfg(feature = "cloud-mqtt")]
    async fn record_mqtt_event(&self, event: &crate::cloud::mqtt::CloudMqttEvent) {
        use crate::cloud::mqtt::CloudMqttEvent;
        match event {
            CloudMqttEvent::Connected => *self.mqtt_connected.write().await = Some(true),
            CloudMqttEvent::Disconnected { .. } => *self.mqtt_connected.write().await = Some(false),
            CloudMqttEvent::Online { device_key, online } => {
                self.record_online(device_key, *online).await
            }
            CloudMqttEvent::System {
                device_key,
                code,
                message,
                message_type,
            } => {
                let mut devices = self.devices.write().await;
                let state = devices.entry(device_key.to_ascii_lowercase()).or_default();
                state.system_error_code = *code;
                let offline = *code == Some(4021)
                    || (message_type
                        .as_deref()
                        .is_some_and(|kind| kind.eq_ignore_ascii_case("BUSI-ERROR"))
                        && message
                            .as_deref()
                            .is_some_and(|text| text.eq_ignore_ascii_case("device offline")));
                if offline {
                    state.online = Some(false);
                }
            }
            CloudMqttEvent::Telemetry { .. }
            | CloudMqttEvent::Acknowledgement { .. }
            | CloudMqttEvent::MalformedMessage { .. } => {}
        }
    }
}

impl MqttStatusCache {
    /// Availability cache shared by monitor status, CLI output, TUI, and
    /// diagnostics.
    pub fn cloud_availability(&self) -> Arc<CloudAvailabilityCache> {
        self.cloud_availability.clone()
    }

    /// Store a device's accumulated MQTT property map at its receive time.
    pub async fn record(
        &self,
        device_key: impl Into<String>,
        values: Map<String, serde_json::Value>,
    ) {
        self.devices
            .write()
            .await
            .insert(device_key.into(), SourceObservation::now(values));
    }

    /// Store an accumulated telemetry event from the public MQTT session.
    #[cfg(feature = "cloud-mqtt")]
    pub async fn record_event(&self, event: &crate::cloud::mqtt::CloudMqttEvent) -> bool {
        self.cloud_availability.record_mqtt_event(event).await;
        if let crate::cloud::mqtt::CloudMqttEvent::Telemetry {
            device_key,
            accumulated,
            ..
        } = event
        {
            self.record(device_key.clone(), accumulated.clone()).await;
            true
        } else {
            false
        }
    }
}

#[async_trait]
impl StatusSource for MqttStatusCache {
    fn kind(&self) -> TransportKind {
        TransportKind::CloudMqtt
    }

    async fn read_status(&self, device_key: &str) -> Result<Option<SourceObservation>> {
        Ok(self.devices.read().await.get(device_key).cloned())
    }
}

/// Quality of the selected/merged status response.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TelemetryQuality {
    /// At least one source returned usable operating telemetry in this poll.
    Telemetry,
    /// New data arrived, but it only contained settings or identifying fields.
    Partial,
    /// The coordinator is returning its last known response after its age limit.
    Stale,
}

/// Per-source outcome for diagnostics without leaking transport error strings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceOutcome {
    /// Source inspected.
    pub source: TransportKind,
    /// Whether an attempt was made.
    pub attempted: bool,
    /// Whether the source returned an observation.
    pub returned_data: bool,
    /// Whether an individual read timed out.
    pub timed_out: bool,
    /// Whether at least one connection or read attempt returned an error.
    pub failed: bool,
    /// Number of source attempts, including a failed connection preflight.
    pub attempts: u16,
}

/// Result of one coordinator poll.
#[derive(Debug, Clone)]
pub struct CoordinatedStatus {
    /// Best merged telemetry available, including the last known response.
    pub telemetry: Option<DeviceTelemetry>,
    /// Highest-priority source that supplied usable telemetry in this poll, or
    /// the source associated with cached state when returning stale data.
    pub primary_source: Option<TransportKind>,
    /// Current, partial, or stale classification.
    pub quality: Option<TelemetryQuality>,
    /// Timestamp of the selected observation.
    pub observed_at: Option<Instant>,
    /// Outcomes for the sources considered in this poll.
    pub outcomes: Vec<SourceOutcome>,
    /// Cloud account and MQTT availability independent of telemetry source.
    pub cloud_availability: Option<CloudAvailabilitySnapshot>,
}

#[derive(Debug, Clone)]
struct CachedStatus {
    telemetry: DeviceTelemetry,
    source: TransportKind,
    observed_at: Instant,
}

/// Selects allowed transports, applies bounded local retries, and merges data
/// without letting a lower-priority source overwrite a higher-priority value.
pub struct TransportCoordinator {
    policy: TransportPolicy,
    model: String,
    sources: Vec<Arc<dyn StatusSource>>,
    cloud_availability: Option<Arc<CloudAvailabilityCache>>,
    poll_lock: tokio::sync::Mutex<()>,
    last_good: tokio::sync::Mutex<HashMap<String, CachedStatus>>,
    last_rest_poll: tokio::sync::Mutex<HashMap<String, Instant>>,
}

impl TransportCoordinator {
    /// Construct a coordinator from application-owned source adapters.
    pub fn new(
        policy: TransportPolicy,
        model: impl Into<String>,
        sources: Vec<Arc<dyn StatusSource>>,
    ) -> Result<Self> {
        let cloud_poll_mode = if policy.mode.uses_cloud() {
            CloudPollMode::Cloud
        } else {
            CloudPollMode::LocalOnly
        };
        CloudPollPolicy::new(policy.poll_interval, cloud_poll_mode)?;
        if policy.poll_interval.is_zero()
            || policy.local_retry_interval.is_zero()
            || policy.stale_after.is_zero()
            || policy.mqtt_freshness.is_zero()
            || policy.ble_timeout.is_zero()
            || policy.wifi_timeout.is_zero()
            || policy.mqtt_timeout.is_zero()
            || policy.rest_timeout.is_zero()
            || policy.ble_connect_timeout.is_zero()
            || policy.wifi_connect_timeout.is_zero()
        {
            return Err(PecronError::InvalidInput(
                "transport timing policy values must be greater than zero".into(),
            ));
        }
        let mut seen = std::collections::HashSet::new();
        if sources.iter().any(|source| !seen.insert(source.kind())) {
            return Err(PecronError::InvalidInput(
                "only one source per transport kind may be configured".into(),
            ));
        }
        let mut sources = sources;
        sources.sort_by_key(|source| source.kind().priority());
        Ok(Self {
            policy,
            model: model.into(),
            sources,
            cloud_availability: None,
            poll_lock: tokio::sync::Mutex::new(()),
            last_good: tokio::sync::Mutex::new(HashMap::new()),
            last_rest_poll: tokio::sync::Mutex::new(HashMap::new()),
        })
    }

    /// Attach account and MQTT availability state for operator-facing status.
    pub fn with_cloud_availability(mut self, cache: Arc<CloudAvailabilityCache>) -> Self {
        self.cloud_availability = Some(cache);
        self
    }

    async fn cloud_availability(&self, device_key: &str) -> Option<CloudAvailabilitySnapshot> {
        match &self.cloud_availability {
            Some(cache) => cache.snapshot(device_key).await,
            None => None,
        }
    }

    /// Query enabled sources for one device and return merged, freshness-aware
    /// status. The call is synchronous in policy: it does not spawn work.
    pub async fn poll(&self, device_key: &str) -> CoordinatedStatus {
        let _poll = self.poll_lock.lock().await;
        let mut outcomes = Vec::new();
        let mut merged: Option<DeviceTelemetry> = None;
        let mut primary_source = None;
        let mut primary_time = None;
        let mut local_has_telemetry = false;
        let mut mqtt_observed_at = None;
        let mut mqtt_has_telemetry = false;
        let mut rest_source = None;

        for source in &self.sources {
            let kind = source.kind();
            if !self.policy.mode.allows(kind) {
                continue;
            }
            if kind == TransportKind::CloudRest {
                rest_source = Some(source);
                continue;
            }
            if kind == TransportKind::Wifi && local_has_telemetry {
                // BLE has higher priority; a valid BLE cycle makes another
                // local network read unnecessary for this poll.
                continue;
            }

            // REST fallback is gated until local and cached MQTT opportunities
            // have been evaluated. In cloud-only mode this preserves MQTT's
            // freshness window before consuming a REST request.
            if kind == TransportKind::CloudMqtt && !self.policy.mode.uses_cloud() {
                continue;
            }

            let outcome = self.read_source(source.as_ref(), device_key).await;
            outcomes.push(outcome.1);
            if let Some(observation) = outcome.0 {
                let now = Instant::now();
                let age = now.saturating_duration_since(observation.observed_at);
                let fresh = age <= self.policy.stale_after
                    && (kind != TransportKind::CloudMqtt || age <= self.policy.mqtt_freshness);
                let telemetry = observation.telemetry();
                if kind == TransportKind::CloudMqtt {
                    mqtt_observed_at = Some(observation.observed_at);
                    mqtt_has_telemetry = telemetry.has_telemetry_fields();
                }
                if fresh {
                    let useful = telemetry.has_telemetry_fields();
                    if kind.is_local() && useful {
                        local_has_telemetry = true;
                    }
                    if useful && primary_source.is_none() {
                        primary_source = Some(kind);
                        primary_time = Some(observation.observed_at);
                    }
                    merged = Some(match merged {
                        Some(ref current) => current.fill_missing_from(&telemetry),
                        None => telemetry,
                    });
                }
            }
        }

        // REST is a request source, and is deliberately considered only after
        // local results and MQTT cache freshness are known.
        if let Some(source) = rest_source {
            let now = Instant::now();
            let mqtt_needs_rest = mqtt_observed_at.is_none_or(|last_update| {
                let age = now.saturating_duration_since(last_update);
                !mqtt_has_telemetry
                    || should_fetch_rest(
                        Some(Duration::ZERO),
                        age,
                        self.policy.mqtt_freshness,
                        false,
                    )
            });
            let need_rest =
                self.policy.mode.rest_only() || (!local_has_telemetry && mqtt_needs_rest);
            if need_rest && self.rest_poll_ready(device_key, now).await {
                let result = self.read_source(source.as_ref(), device_key).await;
                outcomes.push(result.1);
                if let Some(observation) = result.0 {
                    let age = Instant::now().saturating_duration_since(observation.observed_at);
                    if age <= self.policy.stale_after {
                        let telemetry = observation.telemetry();
                        if telemetry.has_telemetry_fields() && primary_source.is_none() {
                            primary_source = Some(TransportKind::CloudRest);
                            primary_time = Some(observation.observed_at);
                        }
                        merged = Some(match merged {
                            Some(ref current) => current.fill_missing_from(&telemetry),
                            None => telemetry,
                        });
                    }
                }
            }
        }

        if let (Some(source), Some(observed_at)) = (primary_source, primary_time) {
            if let Some(telemetry) = merged.take() {
                let mut cache = self.last_good.lock().await;
                cache.insert(
                    device_key.to_owned(),
                    CachedStatus {
                        telemetry: telemetry.clone(),
                        source,
                        observed_at,
                    },
                );
                return CoordinatedStatus {
                    telemetry: Some(telemetry),
                    primary_source: Some(source),
                    quality: Some(TelemetryQuality::Telemetry),
                    observed_at: Some(observed_at),
                    outcomes,
                    cloud_availability: self.cloud_availability(device_key).await,
                };
            }
        }

        if let Some(telemetry) = merged.take() {
            if let Some(cached) = self.last_good.lock().await.get(device_key).cloned() {
                let age = Instant::now().saturating_duration_since(cached.observed_at);
                let combined = cached.telemetry.fill_missing_from(&telemetry);
                return CoordinatedStatus {
                    telemetry: Some(combined),
                    primary_source: Some(cached.source),
                    quality: Some(if age <= self.policy.stale_after {
                        TelemetryQuality::Partial
                    } else {
                        TelemetryQuality::Stale
                    }),
                    observed_at: Some(cached.observed_at),
                    outcomes,
                    cloud_availability: self.cloud_availability(device_key).await,
                };
            }
            return CoordinatedStatus {
                telemetry: Some(telemetry),
                primary_source: None,
                quality: Some(TelemetryQuality::Partial),
                observed_at: None,
                outcomes,
                cloud_availability: self.cloud_availability(device_key).await,
            };
        }

        let cached = self.last_good.lock().await.get(device_key).cloned();
        if let Some(cached) = cached {
            let age = Instant::now().saturating_duration_since(cached.observed_at);
            return CoordinatedStatus {
                telemetry: Some(cached.telemetry),
                primary_source: Some(cached.source),
                quality: Some(if age <= self.policy.stale_after {
                    TelemetryQuality::Telemetry
                } else {
                    TelemetryQuality::Stale
                }),
                observed_at: Some(cached.observed_at),
                outcomes,
                cloud_availability: self.cloud_availability(device_key).await,
            };
        }

        CoordinatedStatus {
            telemetry: None,
            primary_source: None,
            quality: None,
            observed_at: None,
            outcomes,
            cloud_availability: self.cloud_availability(device_key).await,
        }
    }

    async fn rest_poll_ready(&self, device_key: &str, now: Instant) -> bool {
        let mut last_polls = self.last_rest_poll.lock().await;
        let ready = last_polls.get(device_key).is_none_or(|last| {
            now.duration_since(*last) >= self.policy.poll_interval.max(MIN_CLOUD_POLL_INTERVAL)
        });
        if ready {
            last_polls.insert(device_key.to_owned(), now);
        }
        ready
    }

    async fn read_source(
        &self,
        source: &dyn StatusSource,
        device_key: &str,
    ) -> (Option<SourceObservation>, SourceOutcome) {
        let kind = source.kind();
        let mqtt_enabled = self.policy.mode.allows(TransportKind::CloudMqtt)
            && self
                .sources
                .iter()
                .any(|candidate| candidate.kind() == TransportKind::CloudMqtt);
        let multi_packet_wifi =
            kind == TransportKind::Wifi && is_multi_packet_model(&self.model) && !mqtt_enabled;
        let retry_window = if multi_packet_wifi {
            self.policy.local_retry_window()
        } else {
            Duration::ZERO
        };
        let deadline = Instant::now() + retry_window;
        let mut attempts = 0_u16;
        let mut timed_out = false;
        let mut failed = false;
        let mut accumulated: Option<DeviceTelemetry> = None;
        let mut best_observation = None;
        loop {
            attempts = attempts.saturating_add(1);
            match timeout(
                self.policy.connect_timeout_for(kind),
                source.ensure_connected(device_key),
            )
            .await
            {
                Ok(Ok(())) => {}
                Ok(Err(_)) => {
                    failed = true;
                    if !multi_packet_wifi || Instant::now() >= deadline {
                        break;
                    }
                    sleep(
                        self.policy
                            .local_retry_interval
                            .min(deadline.saturating_duration_since(Instant::now())),
                    )
                    .await;
                    continue;
                }
                Err(_) => {
                    timed_out = true;
                    if !multi_packet_wifi || Instant::now() >= deadline {
                        break;
                    }
                    sleep(
                        self.policy
                            .local_retry_interval
                            .min(deadline.saturating_duration_since(Instant::now())),
                    )
                    .await;
                    continue;
                }
            }
            let timeout_duration = source
                .read_timeout(self.policy.timeout_for(kind))
                .max(Duration::from_millis(1));
            let response = timeout(timeout_duration, source.read_status(device_key)).await;
            let mut useful = false;
            match response {
                Ok(Ok(Some(observation))) => {
                    let telemetry = observation.telemetry();
                    useful = telemetry.has_telemetry_fields();
                    accumulated = Some(match accumulated {
                        Some(ref old) => old.merge_partial(&telemetry),
                        None => telemetry,
                    });
                    best_observation = Some(observation);
                }
                Ok(Ok(None)) => {}
                Ok(Err(_)) => failed = true,
                Err(_) => timed_out = true,
            }
            if useful || !multi_packet_wifi || Instant::now() >= deadline {
                break;
            }
            sleep(
                self.policy
                    .local_retry_interval
                    .min(deadline.saturating_duration_since(Instant::now())),
            )
            .await;
        }
        if let (Some(observation), Some(telemetry)) = (&mut best_observation, accumulated) {
            observation.values = telemetry.raw;
        }
        let returned_data = best_observation.is_some();
        (
            best_observation,
            SourceOutcome {
                source: kind,
                attempted: true,
                returned_data,
                timed_out,
                failed,
                attempts,
            },
        )
    }
}

fn is_multi_packet_model(model: &str) -> bool {
    uses_slow_local_packets(model)
}

#[cfg(test)]
#[path = "selection_tests.rs"]
mod tests;
