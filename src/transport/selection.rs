//! Transport selection, bounded local retries, and freshness-aware telemetry.
//!
//! The coordinator owns policy and aggregation while callers own concrete
//! transport objects and their runtime. Implement [`StatusSource`] for the
//! transports available to an application, then pass them to
//! [`TransportCoordinator`]. Reads are always explicit and this module never
//! starts a background task.

use std::{
    collections::{HashMap, VecDeque},
    net::IpAddr,
    sync::{
        Arc, Mutex as StdMutex, RwLock as StdRwLock, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Map;
use thiserror::Error;
use tokio::sync::watch;
#[cfg(feature = "cloud-mqtt")]
use tokio::sync::{broadcast, mpsc};
use tokio::time::{Instant, sleep, timeout};

/// One device's status decoding and merge metadata. A managed coordinator
/// replaces it between polls, so local reads and cloud merges agree.
#[derive(Clone, Default)]
pub struct StatusTsl(Arc<StdRwLock<Arc<StatusTslSnapshot>>>);

#[derive(Default)]
pub(crate) struct StatusTslSnapshot {
    properties: Vec<TslProperty>,
    pub(crate) controls: HashMap<u16, String>,
}

impl StatusTsl {
    /// Create a catalog shared by a device's local sources and coordinator.
    pub fn new(properties: Vec<TslProperty>) -> Self {
        let tsl = Self::default();
        tsl.replace(properties);
        tsl
    }

    pub(crate) fn snapshot(&self) -> Arc<StatusTslSnapshot> {
        self.0
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn replace(&self, properties: Vec<TslProperty>) {
        let snapshot = Arc::new(StatusTslSnapshot {
            controls: TslProperty::datapoint_map(&properties),
            properties,
        });
        *self
            .0
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = snapshot;
    }
}

type WifiStatusTransport = tokio::sync::Mutex<super::tcp::LocalTcpTransport>;

pub(crate) const WIFI_SESSION_REUSE_INTERVAL: Duration = Duration::from_secs(25);

/// Coordinates local TCP sessions for one Pecron device across status reads
/// and control writes. The lock is held across connect, request, read-back and
/// disconnect; the address can be updated after authenticated rediscovery.
#[derive(Clone)]
pub struct WifiSessionCoordinator {
    gate: Arc<tokio::sync::Mutex<()>>,
    address: Arc<StdMutex<Option<IpAddr>>>,
    retained_status: Arc<StdMutex<Weak<WifiStatusTransport>>>,
}

impl Default for WifiSessionCoordinator {
    fn default() -> Self {
        Self::new(None)
    }
}

impl WifiSessionCoordinator {
    /// Create a per-device coordinator with an optional verified address.
    pub fn new(address: Option<IpAddr>) -> Self {
        Self {
            gate: Arc::new(tokio::sync::Mutex::new(())),
            address: Arc::new(StdMutex::new(address)),
            retained_status: Arc::new(StdMutex::new(Weak::new())),
        }
    }

    /// Return the current address, if one has been configured or discovered.
    pub fn address(&self) -> Option<IpAddr> {
        *self
            .address
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Replace the address after authenticated local discovery.
    pub fn set_address(&self, address: IpAddr) {
        *self
            .address
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(address);
    }

    /// Acquire exclusive ownership of this device's local TCP session.
    pub async fn lock(&self) -> tokio::sync::OwnedMutexGuard<()> {
        self.lock_status(None).await
    }

    async fn lock_status(
        &self,
        keep: Option<&Arc<WifiStatusTransport>>,
    ) -> tokio::sync::OwnedMutexGuard<()> {
        let gate = self.gate.clone().lock_owned().await;
        let status = self
            .retained_status
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .upgrade();
        if let Some(status) =
            status.filter(|status| keep.is_none_or(|keep| !Arc::ptr_eq(status, keep)))
        {
            status.lock().await.disconnect();
        }
        gate
    }

    fn retain_status(&self, status: &Arc<WifiStatusTransport>) {
        *self
            .retained_status
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Arc::downgrade(status);
    }
}

use crate::{
    CloudClient, CloudPollMode, CloudPollPolicy, Device, PecronError, Result, SecretString,
    TslProperty,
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
    /// Wall-clock timestamp captured when the source callback produced this
    /// observation. Nanoseconds are retained so cooldown boundaries do not
    /// collapse distinct events into the same millisecond.
    pub observed_at_unix_nanos: u64,
    /// Local wall-clock minute captured with the source event. This is kept
    /// with the event rather than reconstructed when a monitor dequeues it.
    pub local_time: String,
    /// Process-wide callback-arrival identity. It is independent of MQTT's
    /// per-device sequence and of cache ingress-gap generations.
    pub arrival_id: u64,
    /// Optional pre-normalized telemetry from sources that need to preserve
    /// source metadata such as REST TSL value types.
    pub normalized_telemetry: Option<DeviceTelemetry>,
    /// Last callback-ingress stamp for every raw field in the associated
    /// accumulated MQTT snapshot. Keys are RFC 6901 JSON pointers. Local and
    /// REST observations leave this empty.
    pub mqtt_field_versions: HashMap<String, MqttFieldVersion>,
}

/// Ingress time at which one raw field in an accumulated MQTT view last
/// changed. The arrival ID breaks ties when callbacks share a wall timestamp.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MqttFieldVersion {
    pub observed_at_unix_nanos: u64,
    pub arrival_id: u64,
}

impl SourceObservation {
    /// Create an observation from a raw transport map at the current instant.
    pub fn now(values: Map<String, serde_json::Value>) -> Self {
        Self::from_values_at(values, capture_ingress_stamp())
    }

    /// Create an observation from telemetry while retaining source-specific
    /// normalization metadata alongside its original raw values.
    pub fn from_telemetry(telemetry: DeviceTelemetry) -> Self {
        Self::from_telemetry_ingress(telemetry, capture_ingress_stamp())
    }

    fn from_telemetry_ingress(telemetry: DeviceTelemetry, stamp: IngressStamp) -> Self {
        Self {
            values: telemetry.raw.clone(),
            observed_at: stamp.observed_at,
            observed_at_unix_nanos: stamp.unix_nanos,
            local_time: stamp.local_time,
            arrival_id: stamp.arrival_id,
            normalized_telemetry: Some(telemetry),
            mqtt_field_versions: HashMap::new(),
        }
    }

    fn from_values_at(values: Map<String, serde_json::Value>, stamp: IngressStamp) -> Self {
        Self {
            values,
            observed_at: stamp.observed_at,
            observed_at_unix_nanos: stamp.unix_nanos,
            local_time: stamp.local_time,
            arrival_id: stamp.arrival_id,
            normalized_telemetry: None,
            mqtt_field_versions: HashMap::new(),
        }
    }

    fn from_values_with_ingress(
        values: Map<String, serde_json::Value>,
        stamp: IngressStamp,
    ) -> Self {
        Self {
            values,
            observed_at: stamp.observed_at,
            observed_at_unix_nanos: stamp.unix_nanos,
            local_time: stamp.local_time,
            arrival_id: stamp.arrival_id,
            normalized_telemetry: None,
            mqtt_field_versions: HashMap::new(),
        }
    }

    pub(crate) fn telemetry(&self) -> DeviceTelemetry {
        self.normalized_telemetry
            .as_ref()
            .filter(|telemetry| telemetry.raw == self.values)
            .cloned()
            .unwrap_or_else(|| DeviceTelemetry::from_kv(&self.values))
    }
}

/// A source callback's event-time metadata. The wall-clock value and arrival
/// identity are captured together, before a packet can be queued or decoded.
#[derive(Debug, Clone)]
pub(crate) struct IngressStamp {
    pub(crate) observed_at: Instant,
    pub(crate) unix_nanos: u64,
    pub(crate) local_time: String,
    pub(crate) arrival_id: u64,
}

static NEXT_SOURCE_ARRIVAL_ID: AtomicU64 = AtomicU64::new(1);
static SOURCE_ARRIVAL_BARRIER: StdMutex<()> = StdMutex::new(());

pub(crate) fn next_source_arrival_id() -> u64 {
    loop {
        let current = NEXT_SOURCE_ARRIVAL_ID.load(Ordering::Relaxed);
        let next = current.saturating_add(1);
        if NEXT_SOURCE_ARRIVAL_ID
            .compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            return current;
        }
    }
}

/// Highest source-arrival identity assigned so far. Monitor snapshots capture
/// this at collection completion so managed MQTT readers do not consume events
/// that arrived after that snapshot's local/REST observations were produced.
pub(crate) fn source_arrival_watermark() -> u64 {
    let _guard = SOURCE_ARRIVAL_BARRIER
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    NEXT_SOURCE_ARRIVAL_ID
        .load(Ordering::Acquire)
        .saturating_sub(1)
}

/// Fixed one-shot input boundary. The monotonic deadline filters callback
/// event time; the arrival watermark lets managed ordered readers consume only
/// the same cut after waiting for the cache pump.
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub struct SourceEventCutoff {
    pub(crate) observed_at: Instant,
    pub(crate) arrival_id: u64,
    pub(crate) wait_for_ingress: bool,
}

/// Maximum time a one-shot MQTT consumer waits for callback-pump work at a
/// fixed terminal cutoff. The monitor and ordered rule cursor share this
/// budget; the latter does not start a second drain after terminal sampling.
pub(crate) const ONE_SHOT_MQTT_INGRESS_BUDGET: Duration = Duration::from_secs(1);

pub(crate) fn source_event_cutoff(deadline: Instant) -> SourceEventCutoff {
    SourceEventCutoff {
        observed_at: deadline,
        arrival_id: source_arrival_watermark(),
        wait_for_ingress: true,
    }
}

pub(crate) fn source_event_time_cutoff(deadline: Instant) -> SourceEventCutoff {
    SourceEventCutoff {
        observed_at: deadline,
        arrival_id: u64::MAX,
        wait_for_ingress: false,
    }
}

pub(crate) fn capture_ingress_stamp() -> IngressStamp {
    let _guard = SOURCE_ARRIVAL_BARRIER
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    capture_ingress_stamp_unlocked()
}

/// Capture and publish one source event while holding the same short
/// synchronous barrier used by monitor snapshot cuts. MQTT decodes and emits
/// inside this closure, so a cut cannot observe its allocated ID before the
/// callback event has reached the broadcast channel.
pub(crate) fn with_ingress_stamp<T>(operation: impl FnOnce(IngressStamp) -> T) -> T {
    let _guard = SOURCE_ARRIVAL_BARRIER
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    operation(capture_ingress_stamp_unlocked())
}

fn capture_ingress_stamp_unlocked() -> IngressStamp {
    let now = SystemTime::now();
    let unix_nanos = now
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .min(u64::MAX as u128) as u64;
    IngressStamp {
        observed_at: Instant::now(),
        unix_nanos,
        local_time: local_hhmm_from_unix_nanos(unix_nanos),
        arrival_id: next_source_arrival_id(),
    }
}

#[cfg(feature = "cloud-mqtt")]
pub(crate) fn ingress_stamp_from_unix_nanos(unix_nanos: u64) -> IngressStamp {
    let _guard = SOURCE_ARRIVAL_BARRIER
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    IngressStamp {
        observed_at: Instant::now(),
        unix_nanos,
        local_time: local_hhmm_from_unix_nanos(unix_nanos),
        arrival_id: next_source_arrival_id(),
    }
}

#[cfg(any(feature = "cli", feature = "ha-addon"))]
fn local_hhmm_from_unix_nanos(unix_nanos: u64) -> String {
    let seconds = (unix_nanos / 1_000_000_000).min(i64::MAX as u64) as libc::time_t;
    #[cfg(unix)]
    {
        let mut local = std::mem::MaybeUninit::<libc::tm>::uninit();
        // SAFETY: both pointers are valid for libc's reentrant conversion.
        let result = unsafe { libc::localtime_r(&seconds, local.as_mut_ptr()) };
        if result.is_null() {
            return "00:00".into();
        }
        // SAFETY: localtime_r returned the same non-null pointer.
        let local = unsafe { local.assume_init() };
        format!("{:02}:{:02}", local.tm_hour, local.tm_min)
    }
    #[cfg(windows)]
    {
        let mut local = std::mem::MaybeUninit::<libc::tm>::uninit();
        // SAFETY: both pointers are valid for Windows' thread-safe conversion.
        let result = unsafe { libc::localtime_s(local.as_mut_ptr(), &seconds) };
        if result != 0 {
            return "00:00".into();
        }
        // SAFETY: localtime_s returned success and initialized the value.
        let local = unsafe { local.assume_init() };
        return format!("{:02}:{:02}", local.tm_hour, local.tm_min);
    }
    #[cfg(not(any(unix, windows)))]
    {
        let seconds = seconds as u64 % 86_400;
        format!("{:02}:{:02}", seconds / 3_600, (seconds % 3_600) / 60)
    }
}

#[cfg(not(any(feature = "cli", feature = "ha-addon")))]
fn local_hhmm_from_unix_nanos(_unix_nanos: u64) -> String {
    // An embeddable library build has no portable timezone source. Leave this
    // unset so ManagedRuleRuntime can use its caller-supplied local clock.
    String::new()
}

/// A fresh, unmerged packet returned by one source during a coordinator poll.
///
/// Coordinated telemetry merges missing fields across transports, but packet
/// shape is significant for fields such as battery SOC. Keep each accepted
/// source packet so consumers can distinguish current local fields from values
/// filled in by a lower-priority MQTT or REST observation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FreshTelemetryObservation {
    /// Transport that returned this packet.
    pub source: TransportKind,
    /// Normalized telemetry before cross-source merging.
    pub telemetry: DeviceTelemetry,
    /// Accumulated cloud state after this MQTT packet. Local and REST sources
    /// leave this unset because they report the packet itself.
    pub accumulated_telemetry: Option<DeviceTelemetry>,
    /// Per-raw-field callback stamps from the MQTT cache's accumulated view.
    /// Empty for local/REST packets and older serialized snapshots.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mqtt_field_versions: Option<HashMap<String, MqttFieldVersion>>,
    /// Monotonic cache identity for a cloud MQTT packet. This lets a managed
    /// rule runtime catch up before initialization without re-running the same
    /// packet when the monitor's independent subscription starts polling.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mqtt_sequence: Option<u64>,
    /// Monotonic timestamp supplied by the source.
    /// Monotonic timestamp used during this process only. A serialized status
    /// preserves packet order and values but reconstructs the local timestamp
    /// when deserialized, because Tokio instants have no portable epoch.
    #[serde(skip, default = "fresh_observation_instant")]
    pub observed_at: Instant,
    /// Wall-clock event timestamp retained at source ingress.
    #[serde(default)]
    pub observed_at_unix_nanos: u64,
    /// Local HH:MM captured with the source event.
    #[serde(default)]
    pub local_time: String,
    /// Stable process-wide callback-arrival identity.
    #[serde(default)]
    pub arrival_id: u64,
    /// A delayed source event that is valid for managed alert evaluation but
    /// older than a previously selected local/REST sample. Other consumers
    /// must not use it to regress display, Home Assistant, or rule state.
    #[serde(default)]
    pub alert_only: bool,
}

impl Default for FreshTelemetryObservation {
    fn default() -> Self {
        Self {
            source: TransportKind::CloudRest,
            telemetry: DeviceTelemetry::default(),
            accumulated_telemetry: None,
            mqtt_field_versions: None,
            mqtt_sequence: None,
            observed_at: Instant::now(),
            observed_at_unix_nanos: 0,
            local_time: String::new(),
            arrival_id: 0,
            alert_only: false,
        }
    }
}

fn fresh_observation_instant() -> Instant {
    Instant::now()
}

/// Identifies which part of an atomic local status operation failed. Recovery
/// may rediscover an address after connect failures, while read failures must
/// not count toward the connect-failure threshold.
#[derive(Debug, Error)]
pub enum StatusReadError {
    #[error("status connection timed out")]
    ConnectionTimeout,
    #[error("timed out waiting for Wi-Fi session coordination")]
    CoordinationTimeout,
    #[error("status read timed out")]
    ReadTimeout,
    #[error("status connection failed: {0}")]
    Connection(#[source] PecronError),
    #[error("status read failed: {0}")]
    Read(#[source] PecronError),
}

impl StatusReadError {
    fn is_connection_failure(&self) -> bool {
        matches!(self, Self::ConnectionTimeout | Self::Connection(_))
    }

    fn is_timeout(&self) -> bool {
        matches!(
            self,
            Self::ConnectionTimeout | Self::CoordinationTimeout | Self::ReadTimeout
        )
    }

    fn into_pecron_error(self) -> PecronError {
        match self {
            Self::ConnectionTimeout => PecronError::Transport("Wi-Fi connect timed out".into()),
            Self::CoordinationTimeout => {
                PecronError::Transport("timed out waiting for Wi-Fi session coordination".into())
            }
            Self::ReadTimeout => PecronError::Transport("Wi-Fi status read timed out".into()),
            Self::Connection(error) | Self::Read(error) => error,
        }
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

    /// Issue a protocol-level status request before reading the latest
    /// observation. Cached sources are passive by default; the managed Pecron
    /// cloud MQTT adapter overrides this to publish a TTLV read packet.
    async fn request_status(&self, _device_key: &str) -> Result<()> {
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

    /// Establish and consume a status session as one bounded operation. Local
    /// Wi-Fi sources override this so their device-wide session lock covers
    /// connect, request, response, and close without a gap between separate
    /// trait calls. The phases retain independent budgets so a slow handshake
    /// cannot consume the status collection window.
    async fn read_status_with_connection(
        &self,
        device_key: &str,
        connect_timeout: Duration,
        read_timeout: Duration,
    ) -> std::result::Result<Option<MqttStatusRead>, StatusReadError> {
        timeout(
            connect_timeout.max(Duration::from_millis(1)),
            self.ensure_connected(device_key),
        )
        .await
        .map_err(|_| StatusReadError::ConnectionTimeout)?
        .map_err(StatusReadError::Connection)?;
        timeout(
            read_timeout.max(Duration::from_millis(1)),
            self.read_status_with_packets(device_key),
        )
        .await
        .map_err(|_| StatusReadError::ReadTimeout)?
        .map_err(StatusReadError::Read)
    }

    /// Read a scheduled status cycle, optionally retaining a compatible link.
    async fn read_scheduled_status(
        &self,
        device_key: &str,
        connect_timeout: Duration,
        read_timeout: Duration,
        _keep_session: bool,
    ) -> std::result::Result<Option<MqttStatusRead>, StatusReadError> {
        self.read_status_with_connection(device_key, connect_timeout, read_timeout)
            .await
    }

    /// Release a link retained between scheduled polls.
    async fn close_scheduled_status(&self) {}

    /// Release an idle scheduled link during synchronous cancellation.
    /// Return false when a running operation still owns the link.
    fn close_idle_scheduled_status(&self) -> bool {
        true
    }

    /// Read the latest status with the packets available to this source.
    /// Most sources return one response; MQTT subscriptions return unread
    /// deltas and preserve overflow/resynchronization metadata for the
    /// coordinator.
    async fn read_status_with_packets(&self, device_key: &str) -> Result<Option<MqttStatusRead>> {
        Ok(self
            .read_status(device_key)
            .await?
            .map(|observation| MqttStatusRead {
                observation: Some(observation.clone()),
                packets: vec![observation],
                accumulated_packets: Vec::new(),
                packet_sequences: Vec::new(),
                resync: None,
                ingress_resync: None,
                ingress_resync_arrival_id: None,
                ingress_resync_observed_at: None,
                ingress_skipped_events_total: None,
            }))
    }

    /// Wait briefly until MQTT callback work published through this arrival
    /// watermark is either cached or represented by an ingress gap.
    async fn wait_for_ingress_through(&self, _arrival_id_cutoff: u64) {}

    /// Highest callback arrival the source has fully committed to its cache.
    /// One-shot terminal collection freezes this boundary before reading
    /// display and managed-rule views.
    fn processed_arrival_stream_id(&self) -> Option<usize> {
        None
    }

    async fn processed_arrival_watermark(&self) -> Option<u64> {
        None
    }

    /// Read an MQTT cache after published callbacks through the supplied
    /// cut have completed. The default preserves ordinary source behavior;
    /// event-time filtering remains the coordinator's responsibility.
    async fn read_status_with_packets_at_cutoff(
        &self,
        device_key: &str,
        cutoff: SourceEventCutoff,
    ) -> Result<Option<MqttStatusRead>> {
        if cutoff.wait_for_ingress {
            self.wait_for_ingress_through(cutoff.arrival_id).await;
        }
        self.read_status_with_packets(device_key).await
    }
}

/// Reconnecting adapter for the existing encrypted Wi-Fi TCP client.
pub struct WifiTcpStatusSource {
    transport: Arc<WifiStatusTransport>,
    session: WifiSessionCoordinator,
    status_tsl: Option<StatusTsl>,
    read_timeout: Duration,
    retry_fresh_on_empty: bool,
}

impl WifiTcpStatusSource {
    /// Wrap an application-configured TCP client.
    pub fn new(transport: super::tcp::LocalTcpTransport) -> Self {
        let read_timeout = transport.status_read_timeout_bound();
        Self {
            transport: Arc::new(tokio::sync::Mutex::new(transport)),
            session: WifiSessionCoordinator::default(),
            status_tsl: None,
            read_timeout,
            retry_fresh_on_empty: false,
        }
    }

    /// Share per-device session ownership and the current rediscovered address
    /// with the managed control backend.
    pub fn with_session_coordinator(mut self, session: WifiSessionCoordinator) -> Self {
        self.session = session;
        self
    }

    /// Enable the F5000LFP fresh-session retry from the bound product key.
    pub fn with_product_key(mut self, product_key: &str) -> Self {
        self.retry_fresh_on_empty |= product_key == "p11vwW";
        self
    }

    /// Build a TCP adapter with the upstream per-model inter-packet timeout.
    pub fn for_model(host: impl Into<String>, auth_key_base64: &str, model: &str) -> Result<Self> {
        Self::for_model_with_controls(host, auth_key_base64, model, HashMap::new())
    }

    /// Build a TCP status adapter with product-specific top-level TSL IDs.
    pub fn for_model_with_controls(
        host: impl Into<String>,
        auth_key_base64: &str,
        model: &str,
        controls: HashMap<u16, String>,
    ) -> Result<Self> {
        Self::for_model_with_controls_and_config(
            host,
            auth_key_base64,
            model,
            controls,
            super::tcp::TcpTransportConfig::default(),
        )
    }

    /// Build a TCP adapter with product IDs and caller-supplied transport
    /// limits. The model-specific multi-packet window always wins.
    pub fn for_model_with_controls_and_config(
        host: impl Into<String>,
        auth_key_base64: &str,
        model: &str,
        controls: HashMap<u16, String>,
        mut config: super::tcp::TcpTransportConfig,
    ) -> Result<Self> {
        config.multi_packet_timeout = TransportPolicy::wifi_packet_timeout(model);
        let mut transport =
            super::tcp::LocalTcpTransport::with_config(host, auth_key_base64, config)?;
        transport.set_controls(controls);
        let mut source = Self::new(transport);
        source.retry_fresh_on_empty = model
            .chars()
            .filter(char::is_ascii_alphanumeric)
            .collect::<String>()
            .eq_ignore_ascii_case("F5000LFP");
        Ok(source)
    }

    /// Use the device's managed catalog for status decoding on the next read.
    pub fn with_status_tsl(mut self, status_tsl: StatusTsl) -> Self {
        self.status_tsl = Some(status_tsl);
        self
    }

    fn apply_status_tsl(&self, transport: &mut super::tcp::LocalTcpTransport) {
        if let Some(tsl) = &self.status_tsl {
            transport.set_controls(tsl.snapshot().controls.clone());
        }
    }
}

#[async_trait]
impl StatusSource for WifiTcpStatusSource {
    fn kind(&self) -> TransportKind {
        TransportKind::Wifi
    }

    fn read_timeout(&self, _fallback: Duration) -> Duration {
        self.read_timeout
            .saturating_mul(if self.retry_fresh_on_empty { 2 } else { 1 })
    }

    async fn ensure_connected(&self, _device_key: &str) -> Result<()> {
        let _session = self.session.lock().await;
        let mut transport = self.transport.lock().await;
        if let Some(address) = self.session.address() {
            transport.set_host(address.to_string())?;
        }
        // Pecron closes the Wi-Fi TCP session after each response. Connect
        // always starts by clearing any previous socket/session state. Keep
        // this compatibility probe short-lived; callers that need an atomic
        // request must use read_status_with_connection.
        let mut cleanup = super::tcp::LocalTcpDisconnectGuard::new(&mut transport);
        cleanup.connect().await
    }

    async fn read_status(&self, device_key: &str) -> Result<Option<SourceObservation>> {
        if self.retry_fresh_on_empty {
            return self
                .read_status_with_connection(
                    device_key,
                    Duration::from_secs(25),
                    self.read_timeout(Duration::ZERO),
                )
                .await
                .map(|read| read.and_then(|read| read.observation))
                .map_err(StatusReadError::into_pecron_error);
        }
        let _session = self.session.lock().await;
        let mut transport = self.transport.lock().await;
        if let Some(address) = self.session.address() {
            transport.set_host(address.to_string())?;
        }
        self.apply_status_tsl(&mut transport);
        transport.disconnect();
        let mut cleanup = super::tcp::LocalTcpDisconnectGuard::new(&mut transport);
        cleanup.connect().await?;
        let values = cleanup.read_status().await?;
        Ok(Some(SourceObservation::now(values)))
    }

    async fn read_status_with_connection(
        &self,
        device_key: &str,
        connect_timeout: Duration,
        read_timeout: Duration,
    ) -> std::result::Result<Option<MqttStatusRead>, StatusReadError> {
        self.read_scheduled_status(device_key, connect_timeout, read_timeout, false)
            .await
    }

    async fn close_scheduled_status(&self) {
        let _session = self.session.lock().await;
    }

    fn close_idle_scheduled_status(&self) -> bool {
        if let Ok(_gate) = self.session.gate.try_lock() {
            if let Ok(mut transport) = self.transport.try_lock() {
                transport.disconnect();
                return true;
            }
        }
        false
    }

    async fn read_scheduled_status(
        &self,
        device_key: &str,
        connect_timeout: Duration,
        read_timeout: Duration,
        keep_session: bool,
    ) -> std::result::Result<Option<MqttStatusRead>, StatusReadError> {
        let connect_budget = connect_timeout.max(Duration::from_millis(1));
        let connect_started = Instant::now();
        let _session = timeout(
            connect_budget,
            self.session
                .lock_status(keep_session.then_some(&self.transport)),
        )
        .await
        .map_err(|_| StatusReadError::CoordinationTimeout)?;
        let remaining = connect_budget.saturating_sub(connect_started.elapsed());
        if remaining.is_zero() {
            return Err(StatusReadError::CoordinationTimeout);
        }
        let mut transport = timeout(remaining, self.transport.lock())
            .await
            .map_err(|_| StatusReadError::CoordinationTimeout)?;
        if let Some(address) = self.session.address() {
            transport
                .use_host(address.to_string())
                .map_err(StatusReadError::Connection)?;
        }
        self.apply_status_tsl(&mut transport);
        let had_retained_session = keep_session && transport.is_connected();
        let reused = had_retained_session && transport.reusable_status_socket();
        let mut cleanup = super::tcp::LocalTcpDisconnectGuard::new(&mut transport);
        let mut use_existing = reused;
        let mut retried_on_fresh_session = had_retained_session && !reused;
        let mut remaining_connect = connect_budget.saturating_sub(connect_started.elapsed());
        let mut read_remaining = read_timeout.max(Duration::from_millis(1));
        let values = loop {
            if !use_existing {
                if remaining_connect.is_zero() {
                    return Err(StatusReadError::CoordinationTimeout);
                }
                let handshake_started = Instant::now();
                let connected = timeout(remaining_connect, cleanup.connect()).await;
                remaining_connect = remaining_connect.saturating_sub(handshake_started.elapsed());
                if retried_on_fresh_session {
                    // A stale retained socket gets one fresh attempt. Do not
                    // turn its failure into an additional discovery attempt.
                    connected
                        .map_err(|_| StatusReadError::ReadTimeout)?
                        .map_err(StatusReadError::Read)?;
                } else {
                    connected
                        .map_err(|_| StatusReadError::ConnectionTimeout)?
                        .map_err(StatusReadError::Connection)?;
                }
            }
            let read_started = Instant::now();
            let result = timeout(
                read_remaining,
                cleanup.read_status_for_cycle(!use_existing, device_key),
            )
            .await
            .map_err(|_| StatusReadError::ReadTimeout)?;
            let stale = use_existing && !cleanup.is_connected();
            let empty = result.as_ref().is_ok_and(Map::is_empty);
            let unusable_f5000 = self.retry_fresh_on_empty
                && result
                    .as_ref()
                    .map_or(true, |values| !cleanup.has_named_status(values));
            if !retried_on_fresh_session
                && ((stale && (empty || result.is_err())) || unusable_f5000)
            {
                crate::diagnostics::debug_local_read(format_args!(
                    "Empty local TCP read; retrying on a fresh authenticated connection"
                ));
                read_remaining = read_remaining.saturating_sub(read_started.elapsed());
                if read_remaining.is_zero() {
                    return Err(StatusReadError::ReadTimeout);
                }
                use_existing = false;
                retried_on_fresh_session = true;
                continue;
            }
            break result.map_err(StatusReadError::Read)?;
        };
        if values.is_empty() && (keep_session || self.retry_fresh_on_empty) {
            return Ok(None);
        }
        if keep_session && cleanup.is_connected() && cleanup.has_named_status(&values) {
            self.session.retain_status(&self.transport);
            cleanup.keep_open();
        }
        let observation = SourceObservation::now(values);
        Ok(Some(MqttStatusRead {
            observation: Some(observation.clone()),
            packets: vec![observation],
            accumulated_packets: Vec::new(),
            packet_sequences: Vec::new(),
            resync: None,
            ingress_resync: None,
            ingress_resync_arrival_id: None,
            ingress_resync_observed_at: None,
            ingress_skipped_events_total: None,
        }))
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

    /// The per-device gate shared by generated status sources and managed
    /// controls. Legacy factories can leave this unavailable.
    fn session_coordinator(&self) -> Option<WifiSessionCoordinator> {
        None
    }
}

/// Optional persistence boundary for addresses verified by a local handshake.
pub trait LanAddressPersister: Send + Sync {
    fn persist_verified_address(&self, device_key: &str, address: IpAddr) -> Result<()>;
}

/// Production factory for the encrypted TCP/6607 status adapter.
pub struct TcpWifiStatusSourceFactory {
    auth_key_base64: SecretString,
    model: String,
    product_key: String,
    status_tsl: StatusTsl,
    transport_config: super::tcp::TcpTransportConfig,
    session: WifiSessionCoordinator,
}

impl TcpWifiStatusSourceFactory {
    pub fn new(auth_key_base64: impl Into<String>, model: impl Into<String>) -> Self {
        Self {
            auth_key_base64: SecretString::new(auth_key_base64),
            model: model.into(),
            product_key: String::new(),
            status_tsl: StatusTsl::default(),
            transport_config: super::tcp::TcpTransportConfig::default(),
            session: WifiSessionCoordinator::default(),
        }
    }

    /// Use a bound product identity when the station has a custom model label.
    pub fn with_product_key(mut self, product_key: &str) -> Self {
        self.product_key = product_key.to_owned();
        self
    }

    /// Attach the coordinator shared with the control backend. The optional
    /// initial address is updated later if authenticated rediscovery succeeds.
    pub fn with_session_coordinator(mut self, session: WifiSessionCoordinator) -> Self {
        self.session = session;
        self
    }

    /// Set the starting address on the shared coordinator.
    pub fn with_initial_address(self, address: Option<IpAddr>) -> Self {
        if let Some(address) = address {
            self.session.set_address(address);
        }
        self
    }

    /// Return the coordinator used by sources from this factory so a managed
    /// control backend can share it.
    pub fn session_coordinator(&self) -> WifiSessionCoordinator {
        self.session.clone()
    }

    /// Attach validated product TSL IDs to every source, including sources
    /// created later after authenticated Wi-Fi rediscovery.
    pub fn with_tsl(self, properties: &[TslProperty]) -> Self {
        self.with_status_tsl(StatusTsl::new(properties.to_vec()))
    }

    pub(crate) fn with_status_tsl(mut self, status_tsl: StatusTsl) -> Self {
        self.status_tsl = status_tsl;
        self
    }

    /// Override TCP limits for embedding callers and deterministic tests.
    pub fn with_transport_config(mut self, config: super::tcp::TcpTransportConfig) -> Self {
        self.transport_config = config;
        self
    }
}

impl WifiStatusSourceFactory for TcpWifiStatusSourceFactory {
    fn create(&self, address: IpAddr) -> Result<Arc<dyn StatusSource>> {
        self.session.set_address(address);
        let source = WifiTcpStatusSource::for_model_with_controls_and_config(
            address.to_string(),
            self.auth_key_base64.expose_secret(),
            &self.model,
            HashMap::new(),
            self.transport_config.clone(),
        )?
        .with_product_key(&self.product_key)
        .with_session_coordinator(self.session.clone())
        .with_status_tsl(self.status_tsl.clone());
        Ok(Arc::new(source))
    }

    fn read_timeout(&self, fallback: Duration) -> Duration {
        // Constructing a client computes its per-model status bound but does
        // not open a socket or send anything to the device.
        WifiTcpStatusSource::for_model_with_controls_and_config(
            "127.0.0.1",
            self.auth_key_base64.expose_secret(),
            &self.model,
            HashMap::new(),
            self.transport_config.clone(),
        )
        .map(|source| {
            source
                .with_product_key(&self.product_key)
                .read_timeout(fallback)
        })
        .unwrap_or(fallback)
    }

    fn session_coordinator(&self) -> Option<WifiSessionCoordinator> {
        Some(self.session.clone())
    }
}

const WIFI_REDISCOVERY_FAILURE_THRESHOLD: u16 = 5;
const WIFI_REDISCOVERY_COOLDOWN: Duration = Duration::from_secs(60);
const WIFI_CONNECT_COOLDOWN: Duration = Duration::from_secs(1);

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
    last_failed_connect_started: Option<Instant>,
    last_discovery: Option<Instant>,
}

impl WifiRecoveryState {
    fn check_connect_cooldown(&self, now: Instant) -> Result<()> {
        if self
            .last_failed_connect_started
            .is_some_and(|started| now.saturating_duration_since(started) < WIFI_CONNECT_COOLDOWN)
        {
            return Err(PecronError::Transport(
                "Wi-Fi connect cooldown is active after a failed handshake".into(),
            ));
        }
        Ok(())
    }

    fn record_failed_connect(&mut self, started: Instant) {
        self.consecutive_connect_failures = self.consecutive_connect_failures.saturating_add(1);
        self.last_failed_connect_started = Some(started);
    }

    fn record_successful_connect(&mut self) {
        self.consecutive_connect_failures = 0;
        self.last_failed_connect_started = None;
    }
}

/// Wi-Fi status source with bounded startup discovery and recovery for
/// unpinned addresses. It remains one Wi-Fi source to the coordinator, so
/// BLE/MQTT/REST ordering and fallback behavior are unchanged.
pub struct RecoveringWifiStatusSource {
    device_key: String,
    state: tokio::sync::Mutex<WifiRecoveryState>,
    discovery: Option<Arc<dyn WifiAddressDiscovery>>,
    factory: Arc<dyn WifiStatusSourceFactory>,
    session: Option<WifiSessionCoordinator>,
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
        let session = factory.session_coordinator();
        Ok(Self {
            device_key,
            state: tokio::sync::Mutex::new(WifiRecoveryState {
                current,
                address: initial_address,
                consecutive_connect_failures: 0,
                last_failed_connect_started: None,
                last_discovery: None,
            }),
            discovery,
            factory,
            session,
            persister,
            rediscover_after_failure: auto_discover || initial_address.is_none(),
            recovery_policy,
        })
    }

    async fn discover_and_replace(&self, state: &mut WifiRecoveryState) -> Result<bool> {
        let Some(discovery) = &self.discovery else {
            return Ok(false);
        };
        // Candidate authentication uses the same local TCP session as reads
        // and writes. Do not probe while a control owns this device's gate.
        let _session = match &self.session {
            Some(session) => Some(session.lock().await),
            None => None,
        };
        // Start scan cooldown only after this operation owns the device
        // session. A timeout waiting for a control must not consume it, while
        // a scan that starts and then times out must not monopolize every
        // subsequent poll.
        state.last_discovery = Some(Instant::now());
        let Some(address) = discovery.discover_address(&self.device_key).await? else {
            return Ok(false);
        };
        if state.address == Some(address) && state.current.is_some() {
            return Ok(false);
        }
        let source = self.factory.create(address)?;
        state.address = Some(address);
        state.current = Some(source);
        // The failed endpoint's cooldown must not delay a verified new one.
        state.last_failed_connect_started = None;
        if let Some(persister) = &self.persister {
            // A persistence failure must not discard a verified live source.
            // The persister owns reporting and writes through ConfigStore::save.
            let _ = persister.persist_verified_address(&self.device_key, address);
        }
        Ok(true)
    }

    async fn prepare_current(&self, state: &mut WifiRecoveryState) -> Result<()> {
        let should_scan_at_start = state.last_discovery.is_none()
            && self.rediscover_after_failure
            && self.discovery.is_some();
        // A previous connection failure may have reached the recovery
        // threshold after exhausting its connect budget, leaving no time to
        // scan in that poll. Recheck before trying the stale address on the
        // next poll so such a failure cannot starve rediscovery forever.
        let missing_address_due = state.current.is_none() && self.scan_due(state);
        if should_scan_at_start || missing_address_due || self.rediscovery_due(state) {
            let _ = self.discover_and_replace(state).await;
        }
        if state.current.is_none() {
            return Err(PecronError::Transport(
                "no Wi-Fi address is configured and authenticated discovery found no device".into(),
            ));
        }
        Ok(())
    }

    async fn recover_after_connect_failure(&self, state: &mut WifiRecoveryState) -> Result<bool> {
        if !self.rediscovery_due(state) {
            return Ok(false);
        }
        self.discover_and_replace(state).await
    }

    async fn recover_after_connect_failure_with_timeout(
        &self,
        state: &mut WifiRecoveryState,
        remaining: Duration,
    ) -> std::result::Result<bool, StatusReadError> {
        if !self.rediscovery_due(state) || remaining.is_zero() {
            return Ok(false);
        }
        timeout(remaining, self.discover_and_replace(state))
            .await
            .map_err(|_| StatusReadError::ConnectionTimeout)?
            .map_err(StatusReadError::Connection)
    }

    fn rediscovery_due(&self, state: &WifiRecoveryState) -> bool {
        self.rediscover_after_failure
            && state.current.is_some()
            && state.consecutive_connect_failures >= self.recovery_policy.failure_threshold
            && self.scan_due(state)
    }

    fn scan_due(&self, state: &WifiRecoveryState) -> bool {
        state.last_discovery.is_none_or(|last| {
            Instant::now().saturating_duration_since(last) >= self.recovery_policy.scan_cooldown
        })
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
        let attempt_started = Instant::now();
        state.check_connect_cooldown(attempt_started)?;
        let current = state.current.as_ref().expect("prepared Wi-Fi source");
        match current.ensure_connected(device_key).await {
            Ok(()) => {
                state.record_successful_connect();
                Ok(())
            }
            Err(error) => {
                state.record_failed_connect(attempt_started);
                if self.recover_after_connect_failure(&mut state).await? {
                    let replacement = state.current.as_ref().expect("discovered Wi-Fi source");
                    let replacement_started = Instant::now();
                    if replacement.ensure_connected(device_key).await.is_ok() {
                        state.record_successful_connect();
                        return Ok(());
                    }
                    state.record_failed_connect(replacement_started);
                }
                Err(error)
            }
        }
    }

    async fn read_status(&self, device_key: &str) -> Result<Option<SourceObservation>> {
        let read = self
            .read_status_with_connection(
                device_key,
                Duration::from_secs(25),
                self.read_timeout(Duration::from_secs(30)),
            )
            .await
            .map_err(StatusReadError::into_pecron_error)?;
        Ok(read.and_then(|read| read.observation))
    }

    async fn read_status_with_connection(
        &self,
        device_key: &str,
        connect_timeout: Duration,
        read_timeout: Duration,
    ) -> std::result::Result<Option<MqttStatusRead>, StatusReadError> {
        self.read_scheduled_status(device_key, connect_timeout, read_timeout, false)
            .await
    }

    async fn close_scheduled_status(&self) {
        let current = self.state.lock().await.current.clone();
        if let Some(current) = current {
            current.close_scheduled_status().await;
        }
    }

    fn close_idle_scheduled_status(&self) -> bool {
        self.state.try_lock().is_ok_and(|state| {
            state
                .current
                .as_ref()
                .is_none_or(|source| source.close_idle_scheduled_status())
        })
    }

    async fn read_scheduled_status(
        &self,
        device_key: &str,
        connect_timeout: Duration,
        read_timeout: Duration,
        keep_session: bool,
    ) -> std::result::Result<Option<MqttStatusRead>, StatusReadError> {
        if !device_key.eq_ignore_ascii_case(&self.device_key) {
            return Err(StatusReadError::Connection(PecronError::InvalidInput(
                "Wi-Fi source was queried for a different device".into(),
            )));
        }
        let connect_budget = connect_timeout.max(Duration::from_millis(1));
        let connect_started = Instant::now();
        let mut state = timeout(connect_budget, self.state.lock())
            .await
            .map_err(|_| StatusReadError::CoordinationTimeout)?;
        let remaining = connect_budget.saturating_sub(connect_started.elapsed());
        if remaining.is_zero() {
            return Err(StatusReadError::CoordinationTimeout);
        }
        timeout(remaining, self.prepare_current(&mut state))
            .await
            .map_err(|_| StatusReadError::CoordinationTimeout)?
            .map_err(StatusReadError::Connection)?;
        let current = state
            .current
            .as_ref()
            .expect("prepared Wi-Fi source")
            .clone();
        let remaining = connect_budget.saturating_sub(connect_started.elapsed());
        if remaining.is_zero() {
            return Err(StatusReadError::CoordinationTimeout);
        }
        let attempt_started = Instant::now();
        state
            .check_connect_cooldown(attempt_started)
            .map_err(StatusReadError::Connection)?;
        match current
            .read_scheduled_status(device_key, remaining, read_timeout, keep_session)
            .await
        {
            Ok(read) => {
                state.record_successful_connect();
                Ok(read)
            }
            Err(error) if error.is_connection_failure() => {
                state.record_failed_connect(attempt_started);
                let remaining = connect_budget.saturating_sub(connect_started.elapsed());
                let discovered = self
                    .recover_after_connect_failure_with_timeout(&mut state, remaining)
                    .await?;
                if discovered {
                    let replacement = state.current.as_ref().expect("discovered Wi-Fi source");
                    let remaining = connect_budget.saturating_sub(connect_started.elapsed());
                    if remaining.is_zero() {
                        return Err(StatusReadError::ConnectionTimeout);
                    }
                    let replacement_started = Instant::now();
                    match replacement
                        .read_scheduled_status(device_key, remaining, read_timeout, keep_session)
                        .await
                    {
                        Ok(read) => {
                            state.record_successful_connect();
                            return Ok(read);
                        }
                        Err(error @ StatusReadError::CoordinationTimeout) => {
                            return Err(error);
                        }
                        Err(replacement_error) if !replacement_error.is_connection_failure() => {
                            // A successful replacement handshake followed by
                            // a read failure resets only the connect streak.
                            state.record_successful_connect();
                            return Err(replacement_error);
                        }
                        Err(_) => state.record_failed_connect(replacement_started),
                    }
                }
                Err(error)
            }
            Err(StatusReadError::CoordinationTimeout) => {
                // No connection attempt occurred. Preserve prior genuine
                // connect failures so a busy control session does not erase
                // an already reached recovery threshold.
                Err(StatusReadError::CoordinationTimeout)
            }
            Err(error) => {
                // Connect succeeded; malformed or timed-out status frames do
                // not contribute to address rediscovery thresholds.
                state.record_successful_connect();
                Err(error)
            }
        }
    }
}

/// Reconnecting adapter for the existing optional BLE client.
#[cfg(feature = "ble")]
pub struct BleStatusSource {
    session: super::ble::BleDeviceSession,
    status_tsl: Option<StatusTsl>,
}

#[cfg(feature = "ble")]
impl BleStatusSource {
    /// Wrap an application-configured BLE client.
    pub fn new(transport: super::ble::BleTransport) -> Self {
        // Preserve mappings already installed by an embedding caller. The
        // explicit `new_with_controls` constructor is the opt-in replacement
        // used by managed CLI/add-on paths when product TSL is available.
        Self {
            session: super::ble::BleDeviceSession::new(transport),
            status_tsl: None,
        }
    }

    /// Read status through a session also used by managed controls.
    pub fn for_session(session: super::ble::BleDeviceSession, status_tsl: StatusTsl) -> Self {
        Self {
            session,
            status_tsl: Some(status_tsl),
        }
    }

    /// Wrap a BLE adapter with product-specific top-level TSL IDs.
    pub fn new_with_controls(
        mut transport: super::ble::BleTransport,
        controls: HashMap<u16, String>,
    ) -> Self {
        transport.set_controls(controls);
        Self::new(transport)
    }

    /// Use the device's managed catalog on the next read without reconnecting.
    pub fn with_status_tsl(mut self, status_tsl: StatusTsl) -> Self {
        self.status_tsl = Some(status_tsl);
        self
    }
}

#[cfg(feature = "ble")]
#[async_trait]
impl StatusSource for BleStatusSource {
    fn kind(&self) -> TransportKind {
        TransportKind::Ble
    }

    fn read_timeout(&self, _fallback: Duration) -> Duration {
        self.session.status_timeout
    }

    async fn ensure_connected(&self, _device_key: &str) -> Result<()> {
        let mut transport = self.session.operation().await;
        if !transport.is_connected() {
            transport.connect().await?;
        }
        transport.complete();
        Ok(())
    }

    async fn read_status(&self, _device_key: &str) -> Result<Option<SourceObservation>> {
        let mut transport = self.session.operation().await;
        if !transport.is_connected() {
            transport.connect().await?;
        }
        if let Some(tsl) = &self.status_tsl {
            transport.set_controls(tsl.snapshot().controls.clone());
        }
        let values = transport.read_status().await?;
        transport.complete();
        Ok((!values.is_empty()).then(|| SourceObservation::now(values)))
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
        if !device.device_key.eq_ignore_ascii_case(device_key) {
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
        Ok(Some(SourceObservation::from_telemetry(telemetry)))
    }
}

/// Thread-safe latest-value cache populated by the cloud MQTT event stream.
///
/// Its compatibility [`StatusSource::read_status`] method exposes accumulated
/// state only. Packet-aware reads expose the latest delta only when it follows
/// the latest ingress-gap baseline, and repeat that global gap generation for
/// the coordinator to deduplicate. For complete incremental reads with
/// independent cursors and explicit cache-overflow and session-ingress
/// resynchronization results, create one [`MqttStatusSubscription`] per
/// consumer with [`Self::subscribe`].
pub struct MqttStatusCache {
    #[cfg(feature = "cloud-mqtt")]
    output_restore: Option<crate::restore::OutputRestoreEvents>,
    state: Arc<tokio::sync::RwLock<MqttCacheState>>,
    cloud_availability: Arc<CloudAvailabilityCache>,
    processed_arrival: tokio::sync::watch::Sender<u64>,
    published_arrival: StdMutex<Option<Arc<AtomicU64>>>,
    published_arrival_ids: StdMutex<Option<Arc<StdMutex<VecDeque<u64>>>>>,
    published_arrival_floor: StdMutex<Option<Arc<AtomicU64>>>,
    ordered_shared: Arc<MqttOrderedShared>,
}

#[cfg(feature = "cloud-mqtt")]
const MAX_PENDING_MQTT_PACKETS_PER_DEVICE: usize = 256;
#[cfg(feature = "cloud-mqtt")]
const MAX_MQTT_INGRESS_GAP_HISTORY: usize = 256;

#[derive(Debug, Clone)]
struct MqttCachedObservation {
    accumulated: SourceObservation,
    pending: VecDeque<MqttPendingPacket>,
    next_sequence: u64,
}

#[derive(Debug, Clone, Default)]
struct MqttIngressState {
    generation: u64,
    total_skipped_events: u64,
    baseline_sequences: HashMap<String, u64>,
    baseline_arrival_id: u64,
    baseline_observed_at: Option<Instant>,
}

#[derive(Debug, Clone)]
struct MqttIngressGapBaseline {
    resync: MqttIngressResync,
    arrival_id: u64,
    observed_at: Instant,
    total_skipped_events: u64,
    baseline_sequences: HashMap<String, u64>,
}

#[derive(Debug, Default)]
struct OrderedCursorProgress {
    packet_sequence: AtomicU64,
    ingress_generation: AtomicU64,
    compacted_history_gap: StdMutex<Option<MqttCompactedHistoryGap>>,
}

#[derive(Debug, Clone, Copy)]
pub struct MqttOrderedIngressGap {
    pub resync: MqttIngressResync,
    pub arrival_id: u64,
    pub observed_at: Instant,
}

#[derive(Debug, Clone, Copy)]
pub struct MqttOrderedHistoryGap {
    pub resync: MqttStatusResync,
    pub arrival_id: u64,
    pub observed_at: Instant,
}

#[derive(Debug, Default)]
struct MqttOrderedShared {
    history_start_sequence: AtomicU64,
    history_start_arrival_id: AtomicU64,
    total_evicted: AtomicU64,
    bootstrap_ingress_gap: StdMutex<Option<MqttOrderedIngressGap>>,
    cursors: StdMutex<Vec<Weak<OrderedCursorProgress>>>,
}

#[derive(Debug, Default)]
struct CloudAvailabilityState {
    devices: HashMap<String, CloudAvailabilitySnapshot>,
    mqtt_connected: Option<bool>,
    mqtt_ingress_resync: Option<MqttIngressResync>,
}

/// One lock provides a consistent view across cached telemetry, ingress
/// generations/baselines, and cloud availability. In particular, a subscriber
/// cannot combine pre-gap ingress state with post-gap packets.
#[derive(Debug, Default)]
struct MqttCacheState {
    devices: HashMap<String, MqttCachedObservation>,
    route_floors: HashMap<String, (u64, u64)>,
    /// All telemetry callbacks in arrival order.  This is deliberately
    /// separate from each device's bounded cursor history: managed rules need
    /// one atomic multi-device cut while monitor and HA consumers retain their
    /// independent per-device cursors.
    ordered: VecDeque<MqttOrderedPendingPacket>,
    ordered_evicted: VecDeque<MqttEvictedPacket>,
    ordered_ingress_gaps: VecDeque<MqttOrderedIngressGap>,
    ingress_gap_history: VecDeque<MqttIngressGapBaseline>,
    next_ordered_sequence: u64,
    ordered_total_evicted: u64,
    last_global_arrival_id: u64,
    ingress: MqttIngressState,
    availability: CloudAvailabilityState,
}

#[derive(Debug, Clone)]
struct MqttPendingPacket {
    sequence: u64,
    global_arrival_id: u64,
    observed_at_unix_ms: u64,
    observation: SourceObservation,
    accumulated: SourceObservation,
}

#[derive(Debug, Clone)]
struct MqttOrderedPendingPacket {
    device_key: String,
    sequence: u64,
    ordered_sequence: u64,
    global_arrival_id: u64,
    observed_at_unix_ms: u64,
    observed_at_unix_nanos: u64,
    local_time: String,
    observation: SourceObservation,
    accumulated: SourceObservation,
}

#[derive(Debug, Clone, Copy)]
struct MqttEvictedPacket {
    ordered_sequence: u64,
    global_arrival_id: u64,
    observed_at: Instant,
}

#[derive(Debug, Clone, Copy)]
struct MqttCompactedHistoryGap {
    gap: MqttOrderedHistoryGap,
    through_sequence: u64,
    through_arrival_id: u64,
    reported_first: bool,
}

const MAX_ORDERED_MQTT_PACKETS: usize = 4_096;
const MAX_ORDERED_EVICTION_METADATA: usize = 4_096;

fn trim_ordered_history(state: &mut MqttCacheState, shared: &MqttOrderedShared) {
    while state.ordered.len() > MAX_ORDERED_MQTT_PACKETS {
        if let Some(packet) = state.ordered.pop_front() {
            state.ordered_evicted.push_back(MqttEvictedPacket {
                ordered_sequence: packet.ordered_sequence,
                global_arrival_id: packet.global_arrival_id,
                observed_at: packet.observation.observed_at,
            });
            state.ordered_total_evicted = state.ordered_total_evicted.saturating_add(1);
        }
    }
    let first_available = state
        .ordered
        .front()
        .map_or(state.next_ordered_sequence, |packet| {
            packet.ordered_sequence
        });
    let first_arrival = state
        .ordered
        .front()
        .map_or(0, |packet| packet.global_arrival_id);
    // Keep precise overflow provenance only while an ordered reader may still
    // need it. Locking before publishing the bootstrap counters makes the
    // start-sequence/count pair atomic with subscriber registration.
    let mut registered = shared
        .cursors
        .lock()
        .expect("ordered cursor registry poisoned");
    shared
        .history_start_sequence
        .store(first_available, Ordering::Release);
    shared
        .history_start_arrival_id
        .store(first_arrival, Ordering::Release);
    shared
        .total_evicted
        .store(state.ordered_total_evicted, Ordering::Release);
    registered.retain(|cursor| cursor.strong_count() != 0);
    let min_cursor = registered
        .iter()
        .filter_map(Weak::upgrade)
        .map(|cursor| cursor.packet_sequence.load(Ordering::Acquire))
        .min();
    if let Some(min_cursor) = min_cursor {
        while state
            .ordered_evicted
            .front()
            .is_some_and(|packet| packet.ordered_sequence <= min_cursor)
        {
            state.ordered_evicted.pop_front();
        }
    } else {
        state.ordered_evicted.clear();
    }
    while state.ordered_evicted.len() > MAX_ORDERED_EVICTION_METADATA {
        let Some(packet) = state.ordered_evicted.pop_front() else {
            break;
        };
        for cursor in registered.iter().filter_map(Weak::upgrade) {
            if cursor.packet_sequence.load(Ordering::Acquire) >= packet.ordered_sequence {
                continue;
            }
            let mut compacted = cursor
                .compacted_history_gap
                .lock()
                .expect("compacted ordered-history gap lock poisoned");
            match compacted.as_mut() {
                Some(gap) => {
                    gap.gap.resync.skipped_packets =
                        gap.gap.resync.skipped_packets.saturating_add(1);
                    gap.through_sequence = packet.ordered_sequence;
                    gap.through_arrival_id = packet.global_arrival_id;
                }
                None => {
                    *compacted = Some(MqttCompactedHistoryGap {
                        gap: MqttOrderedHistoryGap {
                            resync: MqttStatusResync {
                                skipped_packets: 1,
                                sequence: None,
                            },
                            arrival_id: packet.global_arrival_id,
                            observed_at: packet.observed_at,
                        },
                        through_sequence: packet.ordered_sequence,
                        through_arrival_id: packet.global_arrival_id,
                        reported_first: false,
                    });
                }
            }
        }
    }
    let min_ingress_generation = registered
        .iter()
        .filter_map(Weak::upgrade)
        .map(|cursor| cursor.ingress_generation.load(Ordering::Acquire))
        .min();
    if let Some(first_retained) = state.ordered.front() {
        let boundary = first_retained.global_arrival_id;
        let crossed = state
            .ordered_ingress_gaps
            .iter()
            .take_while(|gap| gap.arrival_id <= boundary)
            .copied()
            .collect::<Vec<_>>();
        if !crossed.is_empty() {
            let mut bootstrap = shared
                .bootstrap_ingress_gap
                .lock()
                .expect("bootstrap ingress gap lock poisoned");
            let previous_generation = bootstrap.as_ref().map_or(0, |gap| gap.resync.generation);
            let newly_crossed = crossed
                .into_iter()
                .filter(|gap| gap.resync.generation > previous_generation)
                .collect::<Vec<_>>();
            if let Some(last) = newly_crossed.last() {
                let skipped_events = newly_crossed.iter().fold(0_u64, |total, gap| {
                    total.saturating_add(gap.resync.skipped_events)
                });
                let previous_skipped = bootstrap
                    .as_ref()
                    .map_or(0, |gap| gap.resync.skipped_events);
                *bootstrap = Some(MqttOrderedIngressGap {
                    resync: MqttIngressResync {
                        generation: last.resync.generation,
                        skipped_events: previous_skipped.saturating_add(skipped_events),
                    },
                    arrival_id: boundary,
                    observed_at: last.observed_at,
                });
            }
        }
    }

    // Keep markers within retained history even after current readers pass
    // them: a later subscriber needs the same provenance chronology. Markers
    // that precede the retained window are represented by the bootstrap gap.
    if let Some(first_retained_arrival) =
        state.ordered.front().map(|packet| packet.global_arrival_id)
    {
        while state.ordered_ingress_gaps.front().is_some_and(|gap| {
            gap.arrival_id <= first_retained_arrival
                && min_ingress_generation.is_none_or(|minimum| gap.resync.generation <= minimum)
        }) {
            state.ordered_ingress_gaps.pop_front();
        }
    }
}

fn push_ordered_packet(
    state: &mut MqttCacheState,
    mut packet: MqttOrderedPendingPacket,
    shared: &MqttOrderedShared,
) {
    state.next_ordered_sequence = state.next_ordered_sequence.saturating_add(1);
    packet.ordered_sequence = state.next_ordered_sequence;
    state.ordered.push_back(packet);
    trim_ordered_history(state, shared);
}

/// A cache read for one MQTT consumer.
///
/// `packets` contains deltas since that consumer's previous read. When the
/// bounded history no longer contains the consumer's cursor, the cache returns
/// the current accumulated observation as a resynchronization packet and sets
/// `resync` to describe the gap. Each [`MqttStatusSubscription`] owns its own
/// cursor, so one consumer cannot drain another consumer's packets.
#[derive(Debug, Clone)]
pub struct MqttStatusRead {
    /// Latest accumulated device state at the time of this read.
    pub observation: Option<SourceObservation>,
    /// New MQTT deltas, or one accumulated snapshot when resynchronizing.
    pub packets: Vec<SourceObservation>,
    /// Accumulated cloud state immediately after each MQTT packet, aligned
    /// one-for-one with `packets`. Empty for non-MQTT status sources.
    pub accumulated_packets: Vec<SourceObservation>,
    /// Monotonic cache sequence for each packet when supplied by an MQTT
    /// cache. This identity distinguishes events with identical timestamps
    /// and payloads. Empty for other status sources.
    pub packet_sequences: Vec<u64>,
    /// Present when packets were missed and `packets` starts with a full-state
    /// resynchronization snapshot.
    pub resync: Option<MqttStatusResync>,
    /// Present when the session-to-cache event receiver lost broadcast
    /// events. The gap may include multiple devices and event kinds, so every
    /// known device is untrusted until it reports an authoritative state.
    pub ingress_resync: Option<MqttIngressResync>,
    /// Callback boundary for `ingress_resync`, retained across delayed cache
    /// processing so one-shot collection can apply its original event cutoff.
    pub ingress_resync_arrival_id: Option<u64>,
    pub ingress_resync_observed_at: Option<Instant>,
    /// Cumulative dropped-event total at the time of a raw
    /// [`MqttStatusCache`] packet-aware read. Subscriptions already calculate
    /// consumer-relative counts and leave this unset; the coordinator uses
    /// this total to normalize stateless raw reads per consumer.
    pub ingress_skipped_events_total: Option<u64>,
}

/// Details about a subscriber falling behind the bounded MQTT event history.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct MqttStatusResync {
    /// Number of unavailable event packets known at this boundary. This is a
    /// lower bound when compacted history overlaps an abandoned read cut.
    pub skipped_packets: u64,
    /// Latest cache sequence represented by this recovery snapshot, when the
    /// source can provide one. Independent readers use it to deduplicate the
    /// same overflow marker while preserving their own packet cursors.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sequence: Option<u64>,
}

/// A discontinuity in the shared CloudMqttSession → MqttStatusCache event
/// stream. Unlike [`MqttStatusResync`], this is not a per-device cache queue
/// overflow and its skipped-event count can include telemetry, availability,
/// and control events for any device.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct MqttIngressResync {
    /// Monotonic session-ingress gap generation within this cache lifetime.
    pub generation: u64,
    /// Number of broadcast events dropped for this resync marker. A
    /// subscription reports all events since its last read; a raw cache read
    /// reports its cumulative lifetime total because it has no cursor.
    /// Coordinated status normalizes raw totals to events since that
    /// coordinator last observed a generation. This is not necessarily a
    /// telemetry-packet count.
    pub skipped_events: u64,
}

/// Independent incremental reader over a shared [`MqttStatusCache`].
///
/// Subscriptions start at the beginning of retained history. If they are
/// created after older packets have already rolled out of the bounded history,
/// their first read reports a resync and supplies current accumulated state.
pub struct MqttStatusSubscription {
    state: Arc<tokio::sync::RwLock<MqttCacheState>>,
    cursors: tokio::sync::Mutex<HashMap<String, u64>>,
    ingress_cursors: tokio::sync::Mutex<HashMap<String, (u64, u64)>>,
    processed_arrival: tokio::sync::watch::Receiver<u64>,
    published_arrival_ids: Option<Arc<StdMutex<VecDeque<u64>>>>,
    published_arrival_floor: Option<Arc<AtomicU64>>,
}

/// One globally ordered MQTT packet for managed-rule evaluation.
#[derive(Debug, Clone)]
pub struct MqttOrderedPacket {
    pub device_key: String,
    pub sequence: u64,
    /// Dense callback sequence across telemetry packets in this cache.
    pub ordered_sequence: u64,
    /// Stable process-wide callback identity in arrival order, including ties
    /// in wall-clock timestamps and events from different devices.
    pub arrival_id: u64,
    /// Wall-clock timestamp captured at observation ingress, in Unix ms.
    pub observed_at_unix_ms: u64,
    pub observed_at_unix_nanos: u64,
    pub local_time: String,
    pub observation: SourceObservation,
    pub accumulated: SourceObservation,
}

/// One atomic cut of the managed MQTT cursor across all configured devices.
#[derive(Debug, Clone, Default)]
pub struct MqttOrderedRead {
    /// A snapshot cut whose cache processing timed out or whose publication
    /// history was pruned before it could be classified exactly. The managed
    /// consumer treats this boundary as a provenance gap and suppresses any
    /// callbacks from this interval that arrive later.
    pub processing_gap: Option<u64>,
    pub packets: Vec<MqttOrderedPacket>,
    pub latest_by_device: HashMap<String, SourceObservation>,
    pub resync: Option<MqttStatusResync>,
    /// Individual history-loss boundaries in callback order.
    pub history_gaps: Vec<MqttOrderedHistoryGap>,
    pub ingress_resync: Option<MqttIngressResync>,
    /// Individual event-pump gaps in callback order. A later gap must not
    /// overwrite an earlier marker when both fall in one monitor cut.
    pub ingress_gaps: Vec<MqttOrderedIngressGap>,
    /// Arrival boundary for ordered-history loss, when present.
    pub resync_arrival_id: Option<u64>,
    pub resync_observed_at: Option<Instant>,
    /// Arrival boundary for event-pump loss, when present.
    pub ingress_resync_arrival_id: Option<u64>,
    pub ingress_resync_observed_at: Option<Instant>,
}

/// Independent, process-owned cursor that drains MQTT packets in callback
/// arrival order across devices.  It never advances monitor or HA cursors.
pub struct MqttOrderedSubscription {
    state: Arc<tokio::sync::RwLock<MqttCacheState>>,
    cursor: tokio::sync::Mutex<u64>,
    published_cursor: Arc<OrderedCursorProgress>,
    ordered_shared: Arc<MqttOrderedShared>,
    initial_history_gap: StdMutex<Option<MqttOrderedHistoryGap>>,
    initial_ingress_gap: StdMutex<Option<MqttOrderedIngressGap>>,
    ingress_cursor: tokio::sync::Mutex<(u64, u64)>,
    published_arrival: Arc<AtomicU64>,
    published_arrival_ids: Option<Arc<StdMutex<VecDeque<u64>>>>,
    published_arrival_floor: Option<Arc<AtomicU64>>,
    abandoned_arrival_through: AtomicU64,
    processed_arrival: tokio::sync::watch::Receiver<u64>,
}

impl Default for MqttStatusCache {
    fn default() -> Self {
        let state = Arc::new(tokio::sync::RwLock::new(MqttCacheState::default()));
        let (processed_arrival, _) = tokio::sync::watch::channel(0);
        let ordered_shared = Arc::new(MqttOrderedShared {
            history_start_sequence: AtomicU64::new(1),
            ..MqttOrderedShared::default()
        });
        Self {
            #[cfg(feature = "cloud-mqtt")]
            output_restore: None,
            state: state.clone(),
            cloud_availability: Arc::new(CloudAvailabilityCache::with_state(state)),
            processed_arrival,
            published_arrival: StdMutex::new(None),
            published_arrival_ids: StdMutex::new(None),
            published_arrival_floor: StdMutex::new(None),
            ordered_shared,
        }
    }
}

impl MqttStatusCache {
    /// Withdraw one suspended cloud route's telemetry before a binding with
    /// the same monitor key can publish. Preserve other devices' histories.
    pub async fn invalidate_device_route(&self, device_key: &str) -> u64 {
        let mut state = self.state.write().await;
        let baseline = state
            .route_floors
            .get(device_key)
            .map_or(1, |(_, next)| *next);
        let next = state
            .devices
            .remove(device_key)
            .map_or(baseline, |entry| entry.next_sequence);
        let floor = source_arrival_watermark();
        state
            .route_floors
            .insert(device_key.to_owned(), (floor, next));
        state
            .ordered
            .retain(|packet| packet.device_key != device_key);
        state
            .availability
            .devices
            .remove(&device_key.to_ascii_lowercase());
        floor
    }

    /// Forward timestamped Pecron MQTT observations to the managed restore
    /// runtime. Configure the sink before starting the MQTT event pump.
    #[cfg(feature = "cloud-mqtt")]
    pub fn with_output_restore(mut self, events: crate::restore::OutputRestoreEvents) -> Self {
        self.output_restore = Some(events);
        self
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
    /// Most recent known discontinuity in the shared MQTT event ingress.
    /// Online state is invalidated at a gap until an account/REST/online event
    /// establishes it again.
    pub mqtt_ingress_resync: Option<MqttIngressResync>,
}

/// Shared, redacted cloud state populated from the account API and MQTT.
pub struct CloudAvailabilityCache {
    state: Arc<tokio::sync::RwLock<MqttCacheState>>,
    #[cfg(feature = "cloud-mqtt")]
    warned_4007: tokio::sync::RwLock<bool>,
    #[cfg(feature = "cloud-mqtt")]
    warned_4026: tokio::sync::RwLock<bool>,
    poll_interval_seconds: tokio::sync::RwLock<Option<u64>>,
    poll_interval_target: tokio::sync::RwLock<PollIntervalGuidanceTarget>,
}

/// Host-specific setting named in Pecron quota guidance.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum PollIntervalGuidanceTarget {
    /// The standalone CLI's `poll_interval` value in its configuration file.
    ConfigFile,
    /// The TUI's temporary `--refresh-seconds` override and saved CLI value.
    TuiRefreshOverride,
    /// The Home Assistant Supervisor app option for poll interval.
    HomeAssistantSupervisor,
    /// A host-owned or embedding application's poll interval setting.
    #[default]
    HostSetting,
}

impl Default for CloudAvailabilityCache {
    fn default() -> Self {
        Self::with_state(Arc::new(
            tokio::sync::RwLock::new(MqttCacheState::default()),
        ))
    }
}

impl CloudAvailabilityCache {
    pub(crate) async fn cloud_route_floor(&self, device_key: &str) -> Option<u64> {
        self.state
            .read()
            .await
            .route_floors
            .get(device_key)
            .map(|(floor, _)| *floor)
    }

    fn with_state(state: Arc<tokio::sync::RwLock<MqttCacheState>>) -> Self {
        Self {
            state,
            #[cfg(feature = "cloud-mqtt")]
            warned_4007: tokio::sync::RwLock::new(false),
            #[cfg(feature = "cloud-mqtt")]
            warned_4026: tokio::sync::RwLock::new(false),
            poll_interval_seconds: tokio::sync::RwLock::new(None),
            poll_interval_target: tokio::sync::RwLock::new(PollIntervalGuidanceTarget::HostSetting),
        }
    }
    /// Set the configured poll interval used in sanitized cloud quota guidance.
    pub async fn set_poll_interval(&self, seconds: u64) {
        *self.poll_interval_seconds.write().await = Some(seconds);
    }

    /// Select the host setting named when explaining how to change the poll
    /// interval after a cloud quota response.
    pub async fn set_poll_interval_guidance_target(&self, target: PollIntervalGuidanceTarget) {
        *self.poll_interval_target.write().await = target;
    }

    /// Return the latest shared MQTT connection state, if the session has
    /// emitted a connection event.
    pub async fn mqtt_connected(&self) -> Option<bool> {
        self.state.read().await.availability.mqtt_connected
    }

    /// Return the most recent session-ingress discontinuity, if any.
    pub async fn mqtt_ingress_resync(&self) -> Option<MqttIngressResync> {
        self.state.read().await.availability.mqtt_ingress_resync
    }

    /// Seed cloud availability from the account's bound-device record.
    pub async fn record_account_status(&self, device_key: &str, online: bool) {
        let mut state = self.state.write().await;
        Self::record_online(&mut state, device_key, online);
    }

    /// Record an explicit availability result from a cloud account listing.
    pub async fn record_rest_status(&self, device_key: &str, online: Option<bool>) {
        if let Some(online) = online {
            let mut state = self.state.write().await;
            Self::record_online(&mut state, device_key, online);
        }
    }

    /// Seed a verified device from a fresh listing before starting MQTT.
    /// Callers with several devices can reuse a single account snapshot.
    pub async fn seed_bound_device_status(&self, client: &crate::CloudClient, device: &Device) {
        if let Ok(online) = client.is_device_online(device).await {
            self.record_rest_status(&device.device_key, online).await;
        }
    }

    fn record_online(state: &mut MqttCacheState, device_key: &str, online: bool) {
        let state = state
            .availability
            .devices
            .entry(device_key.to_ascii_lowercase())
            .or_default();
        state.online = Some(online);
        if online {
            state.system_error_code = None;
        }
    }

    /// Return a snapshot for one device, including the current shared MQTT
    /// connection state when that session has reported it.
    pub async fn snapshot(&self, device_key: &str) -> Option<CloudAvailabilitySnapshot> {
        let state = self.state.read().await;
        let mut snapshot = state
            .availability
            .devices
            .get(&device_key.to_ascii_lowercase())
            .cloned()
            .unwrap_or_default();
        snapshot.mqtt_connected = state.availability.mqtt_connected;
        snapshot.mqtt_ingress_resync = state.availability.mqtt_ingress_resync;
        (snapshot.online.is_some()
            || snapshot.mqtt_connected.is_some()
            || snapshot.system_error_code.is_some()
            || snapshot.mqtt_ingress_resync.is_some())
        .then_some(snapshot)
    }

    #[cfg(feature = "cloud-mqtt")]
    async fn record_mqtt_event(
        &self,
        event: &crate::cloud::mqtt::CloudMqttEvent,
        arrival_id: u64,
    ) -> Vec<String> {
        use crate::cloud::mqtt::CloudMqttEvent;
        match event {
            CloudMqttEvent::Connected => {
                self.state.write().await.availability.mqtt_connected = Some(true);
                Vec::new()
            }
            CloudMqttEvent::Disconnected { .. } => {
                self.state.write().await.availability.mqtt_connected = Some(false);
                Vec::new()
            }
            CloudMqttEvent::Online { device_key, online } => {
                let mut state = self.state.write().await;
                if !state
                    .route_floors
                    .get(device_key)
                    .is_some_and(|(floor, _)| arrival_id <= *floor)
                {
                    Self::record_online(&mut state, device_key, *online);
                }
                Vec::new()
            }
            CloudMqttEvent::System {
                device_key,
                code,
                message,
                message_type,
            } => {
                let mut shared = self.state.write().await;
                if shared
                    .route_floors
                    .get(device_key)
                    .is_some_and(|(floor, _)| arrival_id <= *floor)
                {
                    return Vec::new();
                }
                let state = shared
                    .availability
                    .devices
                    .entry(device_key.to_ascii_lowercase())
                    .or_default();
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
                drop(shared);
                let target = *self.poll_interval_target.read().await;
                match *code {
                    Some(4007) => {
                        let mut warned = self.warned_4007.write().await;
                        if *warned {
                            Vec::new()
                        } else {
                            *warned = true;
                            let next_step = match target {
                                PollIntervalGuidanceTarget::HomeAssistantSupervisor => {
                                    "Check the app's Pecron stations options in Home Assistant Supervisor and verify the Product key and Device key. This image contains the add-on service, not the CLI; if needed, run `pecron diagnose --verbose` or `pecron setup` on a host where the standalone CLI is installed."
                                }
                                PollIntervalGuidanceTarget::ConfigFile
                                | PollIntervalGuidanceTarget::TuiRefreshOverride => {
                                    "Run `pecron diagnose --verbose` or `pecron setup` to verify the product_key/device_key pair."
                                }
                                PollIntervalGuidanceTarget::HostSetting => {
                                    "Verify the product and device keys in your host's device configuration."
                                }
                            };
                            vec![format!(
                                "Pecron cloud reported system code 4007 (device is not bound) during startup/control traffic. This can mean the configured product key is wrong, but it can also be transient or noisy; if device verification succeeds or telemetry continues through MQTT, local, or REST, it is usually safe to ignore. Treat it as actionable only if it persists and the device never produces telemetry. {next_step}"
                            )]
                        }
                    }
                    Some(4026) => {
                        let mut guidance = vec![
                            "Pecron cloud system code 4026 (Insufficient resources) indicates the per-account polling rate limit, not a Pecron outage.".into(),
                        ];
                        let mut warned = self.warned_4026.write().await;
                        if !*warned {
                            *warned = true;
                            let poll = *self.poll_interval_seconds.read().await;
                            let setting = match target {
                                PollIntervalGuidanceTarget::ConfigFile => {
                                    "the CLI `poll_interval` in config.yaml"
                                }
                                PollIntervalGuidanceTarget::TuiRefreshOverride => {
                                    "the CLI `poll_interval` in config.yaml and increase or remove the active `--refresh-seconds` override"
                                }
                                PollIntervalGuidanceTarget::HomeAssistantSupervisor => {
                                    "the Home Assistant app's `Poll interval` option in Supervisor"
                                }
                                PollIntervalGuidanceTarget::HostSetting => {
                                    "your host's poll interval setting"
                                }
                            };
                            let current = poll.map_or_else(
                                || "Current poll interval is not available; ".to_owned(),
                                |seconds| format!("Current poll interval={seconds}s; "),
                            );
                            guidance.push(format!(
                                "{current}raise it to at least 70s (the recommended setting) using {setting}, then restart. The account quota resets at 00:00 UTC."
                            ));
                        }
                        guidance
                    }
                    _ => Vec::new(),
                }
            }
            CloudMqttEvent::Telemetry { .. }
            | CloudMqttEvent::Acknowledgement { .. }
            | CloudMqttEvent::MalformedMessage { .. } => Vec::new(),
        }
    }
}

impl MqttStatusCache {
    /// Bind globally ordered managed-rule reads to the callback watermark of
    /// this Pecron cloud MQTT session. This lets a snapshot cut wait for the
    /// cache's event pump without exposing the session's atomic internals.
    #[cfg(feature = "cloud-mqtt")]
    pub fn bind_cloud_mqtt_session(&self, handle: &crate::CloudMqttHandle) {
        self.attach_published_arrival(
            handle.latest_ingress_arrival(),
            handle.published_arrival_ids(),
            handle.published_arrival_floor(),
        );
    }

    pub(crate) fn attach_published_arrival(
        &self,
        watermark: Arc<AtomicU64>,
        arrival_ids: Arc<StdMutex<VecDeque<u64>>>,
        arrival_floor: Arc<AtomicU64>,
    ) {
        *self
            .published_arrival
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(watermark);
        *self
            .published_arrival_ids
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(arrival_ids);
        *self
            .published_arrival_floor
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(arrival_floor);
    }

    fn published_arrival_watermark(&self) -> Arc<AtomicU64> {
        self.published_arrival
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
            .unwrap_or_else(|| Arc::new(AtomicU64::new(0)))
    }

    fn published_arrival_history(&self) -> Option<Arc<StdMutex<VecDeque<u64>>>> {
        self.published_arrival_ids
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    fn published_arrival_floor(&self) -> Option<Arc<AtomicU64>> {
        self.published_arrival_floor
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    fn mark_processed_arrival(&self, arrival_id: u64) {
        self.processed_arrival.send_replace(arrival_id);
        if let Some(arrivals) = self.published_arrival_history() {
            let mut arrivals = arrivals
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            while arrivals
                .front()
                .is_some_and(|published| *published <= arrival_id)
            {
                arrivals.pop_front();
            }
        }
    }

    #[cfg(feature = "cloud-mqtt")]
    async fn mark_ingress_lag(&self, skipped_events: u64, baseline: IngressStamp) {
        let mut state = self.state.write().await;
        mark_ingress_lag_in_state(
            &mut state,
            skipped_events,
            baseline.arrival_id,
            baseline.observed_at,
        );
        trim_ordered_history(&mut state, &self.ordered_shared);
        drop(state);
        self.mark_processed_arrival(baseline.arrival_id);
    }

    /// Availability cache shared by monitor status, CLI output, TUI, and
    /// diagnostics.
    pub fn cloud_availability(&self) -> Arc<CloudAvailabilityCache> {
        self.cloud_availability.clone()
    }

    /// Create an independent incremental reader for MQTT packet deltas.
    ///
    /// The cache's [`StatusSource`] implementation is a non-consuming snapshot
    /// read and can be shared by multiple readers. Call this method when a
    /// consumer needs only packets received since its own previous read.
    pub fn subscribe(&self) -> MqttStatusSubscription {
        MqttStatusSubscription {
            state: self.state.clone(),
            cursors: tokio::sync::Mutex::new(HashMap::new()),
            ingress_cursors: tokio::sync::Mutex::new(HashMap::new()),
            processed_arrival: self.processed_arrival.subscribe(),
            published_arrival_ids: self.published_arrival_history(),
            published_arrival_floor: self.published_arrival_floor(),
        }
    }

    /// Create the independent globally ordered cursor used by managed rules.
    pub fn subscribe_ordered(&self) -> MqttOrderedSubscription {
        self.subscribe_ordered_with_watermark(
            self.published_arrival_watermark(),
            self.published_arrival_history(),
            self.published_arrival_floor(),
        )
    }

    /// Create an ordered cursor synchronized with the MQTT session's callback
    /// publisher. Reads wait briefly for callbacks at the monitor snapshot cut;
    /// a timeout becomes an explicit provenance gap so local and REST rules
    /// continue to run without replaying late callbacks from that cut.
    pub(crate) fn subscribe_ordered_with_watermark(
        &self,
        published_arrival: Arc<AtomicU64>,
        published_arrival_ids: Option<Arc<StdMutex<VecDeque<u64>>>>,
        published_arrival_floor: Option<Arc<AtomicU64>>,
    ) -> MqttOrderedSubscription {
        let mut registered = self
            .ordered_shared
            .cursors
            .lock()
            .expect("ordered cursor registry poisoned");
        let history_start = self
            .ordered_shared
            .history_start_sequence
            .load(Ordering::Acquire);
        let initial_cursor = history_start.saturating_sub(1);
        let initial_ingress_gap = *self
            .ordered_shared
            .bootstrap_ingress_gap
            .lock()
            .expect("bootstrap ingress gap lock poisoned");
        let initial_ingress_generation = initial_ingress_gap.map_or(0, |gap| gap.resync.generation);
        let published_cursor = Arc::new(OrderedCursorProgress {
            packet_sequence: AtomicU64::new(initial_cursor),
            ingress_generation: AtomicU64::new(initial_ingress_generation),
            compacted_history_gap: StdMutex::new(None),
        });
        registered.push(Arc::downgrade(&published_cursor));
        let total_evicted = self.ordered_shared.total_evicted.load(Ordering::Acquire);
        let first_retained_arrival_id = self
            .ordered_shared
            .history_start_arrival_id
            .load(Ordering::Acquire);
        let initial_history_gap = (total_evicted != 0).then_some(MqttOrderedHistoryGap {
            resync: MqttStatusResync {
                skipped_packets: total_evicted,
                sequence: None,
            },
            arrival_id: first_retained_arrival_id,
            observed_at: Instant::now(),
        });
        MqttOrderedSubscription {
            state: self.state.clone(),
            cursor: tokio::sync::Mutex::new(initial_cursor),
            published_cursor,
            ordered_shared: self.ordered_shared.clone(),
            initial_history_gap: StdMutex::new(initial_history_gap),
            initial_ingress_gap: StdMutex::new(initial_ingress_gap),
            ingress_cursor: tokio::sync::Mutex::new((initial_ingress_generation, 0)),
            published_arrival,
            published_arrival_ids,
            published_arrival_floor,
            abandoned_arrival_through: AtomicU64::new(0),
            processed_arrival: self.processed_arrival.subscribe(),
        }
    }

    /// Observe a cloud MQTT session's event stream, update cached telemetry and
    /// availability, and forward sanitized operator guidance to a host-owned
    /// channel. Broadcast lag produces a typed global ingress marker and
    /// invalidates uncertain cloud availability before retained events resume.
    /// The caller owns and schedules this future alongside
    /// [`crate::CloudMqttSession::run`].
    #[cfg(feature = "cloud-mqtt")]
    pub async fn run_cloud_mqtt_events(
        self: Arc<Self>,
        mut events: broadcast::Receiver<crate::CloudMqttEvent>,
        mut shutdown: watch::Receiver<bool>,
        guidance: mpsc::UnboundedSender<String>,
    ) {
        let mut pending_gap = 0_u64;
        loop {
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        return;
                    }
                }
                event = events.recv() => match event {
                    Ok(event) => {
                        if pending_gap != 0 {
                            let stamp = capture_ingress_stamp();
                            let mut baseline = stamp.clone();
                            baseline.arrival_id = stamp.arrival_id.saturating_sub(1);
                            self.mark_ingress_lag(pending_gap, baseline).await;
                            let (_, messages) = self
                                .record_event_with_guidance_stamp(&event, stamp)
                                .await;
                            pending_gap = 0;
                            for message in messages {
                                let _ = guidance.send(message);
                            }
                            continue;
                        }
                        let (_, messages) = self.record_event_with_guidance(&event).await;
                        for message in messages {
                            let _ = guidance.send(message);
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(skipped_events)) => {
                        pending_gap = pending_gap.saturating_add(skipped_events);
                        let message = format!(
                            "Pecron MQTT event receiver fell behind by {skipped_events} events; cloud availability and cached SOC/pack provenance may be incomplete until fresh events arrive."
                        );
                        let _ = guidance.send(message);
                    }
                    Err(broadcast::error::RecvError::Closed) => {
                        if pending_gap != 0 {
                            let mut baseline = capture_ingress_stamp();
                            baseline.arrival_id = self
                                .published_arrival_watermark()
                                .load(Ordering::Acquire);
                            self.mark_ingress_lag(pending_gap, baseline).await;
                        }
                        return;
                    }
                }
            }
        }
    }

    /// Timestamped variant used by managed runtimes.  The session captured
    /// `observed_at_unix_ms` before publishing to its event fan-out, so a
    /// delayed cache task cannot move rule schedules to dequeue time.
    #[cfg(feature = "cloud-mqtt")]
    pub async fn run_cloud_mqtt_arrivals(
        self: Arc<Self>,
        mut events: broadcast::Receiver<crate::cloud::mqtt::CloudMqttIngressEvent>,
        mut shutdown: watch::Receiver<bool>,
        guidance: mpsc::UnboundedSender<String>,
    ) {
        let mut pending_gap = 0_u64;
        loop {
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() { return; }
                }
                event = events.recv() => match event {
                    Ok(event) => {
                        if let Some(restore) = &self.output_restore {
                            restore.observe_mqtt(&event);
                        }
                        if pending_gap != 0 {
                            self.mark_ingress_lag(
                                pending_gap,
                                IngressStamp {
                                    observed_at: event.observed_at,
                                    unix_nanos: event.observed_at_unix_nanos,
                                    local_time: event.local_time.clone(),
                                    arrival_id: event.arrival_id.saturating_sub(1),
                                },
                            )
                            .await;
                            pending_gap = 0;
                        }
                        let (_, messages) = self
                            .record_event_with_guidance_field_versions_stamp(
                                &event.event,
                                IngressStamp {
                                    observed_at: event.observed_at,
                                    unix_nanos: event.observed_at_unix_nanos,
                                    local_time: event.local_time.clone(),
                                    arrival_id: event.arrival_id,
                                },
                                Some(event.mqtt_field_versions.clone()),
                            )
                            .await;
                        for message in messages {
                            let _ = guidance.send(message);
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(skipped_events)) => {
                        if let Some(restore) = &self.output_restore {
                            restore.note_mqtt_gap();
                        }
                        pending_gap = pending_gap.saturating_add(skipped_events);
                        let message = format!(
                            "Pecron MQTT event receiver fell behind by {skipped_events} events; cloud availability and cached SOC/pack provenance may be incomplete until fresh events arrive."
                        );
                        let _ = guidance.send(message);
                    }
                    Err(broadcast::error::RecvError::Closed) => {
                        if let Some(restore) = &self.output_restore {
                            restore.note_mqtt_gap();
                        }
                        if pending_gap != 0 {
                            let mut baseline = capture_ingress_stamp();
                            baseline.arrival_id = self
                                .published_arrival_watermark()
                                .load(Ordering::Acquire);
                            self.mark_ingress_lag(pending_gap, baseline).await;
                        }
                        return;
                    }
                }
            }
        }
    }

    /// Store a device's accumulated MQTT property map at its receive time.
    pub async fn record(
        &self,
        device_key: impl Into<String>,
        values: Map<String, serde_json::Value>,
    ) {
        let device_key = device_key.into();
        let stamp = capture_ingress_stamp();
        let mut observation = SourceObservation::from_values_with_ingress(values, stamp.clone());
        observation.mqtt_field_versions = mqtt_versions_for_all_values(
            &observation.values,
            MqttFieldVersion {
                observed_at_unix_nanos: stamp.unix_nanos,
                arrival_id: stamp.arrival_id,
            },
        );
        let mut state = self.state.write().await;
        state.last_global_arrival_id = stamp.arrival_id;
        let next_sequence = state
            .route_floors
            .get(&device_key)
            .map_or(1, |(_, next)| *next);
        let (sequence, pending) =
            {
                let cached = state.devices.entry(device_key.clone()).or_insert_with(|| {
                    MqttCachedObservation {
                        accumulated: observation.clone(),
                        pending: VecDeque::new(),
                        next_sequence,
                    }
                });
                let sequence = cached.next_sequence;
                cached.next_sequence = cached.next_sequence.saturating_add(1);
                cached.accumulated = observation.clone();
                // `record` replaces state with a full snapshot, so older packet
                // deltas no longer describe how to reach the current state.
                cached.pending.clear();
                cached.pending.push_back(MqttPendingPacket {
                    sequence,
                    global_arrival_id: stamp.arrival_id,
                    observed_at_unix_ms: stamp.unix_nanos / 1_000_000,
                    observation: observation.clone(),
                    accumulated: observation.clone(),
                });
                (
                    sequence,
                    cached
                        .pending
                        .back()
                        .cloned()
                        .expect("just-pushed MQTT packet"),
                )
            };
        // `record` replaces state with a full snapshot, so older packet deltas
        // no longer describe how to reach the current state.
        push_ordered_packet(
            &mut state,
            MqttOrderedPendingPacket {
                device_key,
                sequence,
                ordered_sequence: 0,
                global_arrival_id: pending.global_arrival_id,
                observed_at_unix_ms: pending.observed_at_unix_ms,
                observed_at_unix_nanos: pending.observation.observed_at_unix_nanos,
                local_time: pending.observation.local_time.clone(),
                observation: pending.observation.clone(),
                accumulated: pending.accumulated.clone(),
            },
            &self.ordered_shared,
        );
        drop(state);
        self.mark_processed_arrival(stamp.arrival_id);
    }

    #[cfg(feature = "cloud-mqtt")]
    async fn record_telemetry_event(
        &self,
        device_key: &str,
        delta: Map<String, serde_json::Value>,
        accumulated: Map<String, serde_json::Value>,
        stamp: IngressStamp,
        source_field_versions: Option<HashMap<String, MqttFieldVersion>>,
    ) -> bool {
        let mut state = self.state.write().await;
        record_telemetry_event_in_state(
            &mut state,
            device_key,
            delta,
            accumulated,
            stamp,
            source_field_versions,
            &self.ordered_shared,
        )
    }

    /// Store an accumulated telemetry event from the public MQTT session.
    #[cfg(feature = "cloud-mqtt")]
    pub async fn record_event(&self, event: &crate::cloud::mqtt::CloudMqttEvent) -> bool {
        self.record_event_with_stamp(event, capture_ingress_stamp())
            .await
    }

    /// Record an event with its callback-ingress wall-clock timestamp.
    #[cfg(feature = "cloud-mqtt")]
    pub async fn record_event_at(
        &self,
        event: &crate::cloud::mqtt::CloudMqttEvent,
        observed_at_unix_ms: u64,
    ) -> bool {
        self.record_event_with_stamp(
            event,
            ingress_stamp_from_unix_nanos(observed_at_unix_ms.saturating_mul(1_000_000)),
        )
        .await
    }

    #[cfg(feature = "cloud-mqtt")]
    pub(crate) async fn record_event_with_stamp(
        &self,
        event: &crate::cloud::mqtt::CloudMqttEvent,
        stamp: IngressStamp,
    ) -> bool {
        let arrival_id = stamp.arrival_id;
        let _ = self
            .cloud_availability
            .record_mqtt_event(event, arrival_id)
            .await;
        if !matches!(event, crate::cloud::mqtt::CloudMqttEvent::Telemetry { .. }) {
            self.state.write().await.last_global_arrival_id = stamp.arrival_id;
        }
        if let crate::cloud::mqtt::CloudMqttEvent::Telemetry {
            device_key,
            delta,
            accumulated,
        } = event
        {
            let recorded = self
                .record_telemetry_event(device_key, delta.clone(), accumulated.clone(), stamp, None)
                .await;
            self.mark_processed_arrival(arrival_id);
            recorded
        } else {
            self.mark_processed_arrival(arrival_id);
            false
        }
    }

    /// Record an event and return sanitized operator guidance for system codes.
    ///
    /// The returned strings never include vendor-supplied message text,
    /// credentials, or device identifiers. Code 4007 guidance is emitted once
    /// per cache lifetime; code 4026 emits a warning for each occurrence and
    /// quota-remediation context only once.
    #[cfg(feature = "cloud-mqtt")]
    pub async fn record_event_with_guidance(
        &self,
        event: &crate::cloud::mqtt::CloudMqttEvent,
    ) -> (bool, Vec<String>) {
        self.record_event_with_guidance_stamp(event, capture_ingress_stamp())
            .await
    }

    /// Record a callback-stamped event and return sanitized operator guidance.
    #[cfg(feature = "cloud-mqtt")]
    pub async fn record_event_with_guidance_at(
        &self,
        event: &crate::cloud::mqtt::CloudMqttEvent,
        observed_at_unix_ms: u64,
    ) -> (bool, Vec<String>) {
        self.record_event_with_guidance_stamp(
            event,
            ingress_stamp_from_unix_nanos(observed_at_unix_ms.saturating_mul(1_000_000)),
        )
        .await
    }

    #[cfg(feature = "cloud-mqtt")]
    pub(crate) async fn record_event_with_guidance_stamp(
        &self,
        event: &crate::cloud::mqtt::CloudMqttEvent,
        stamp: IngressStamp,
    ) -> (bool, Vec<String>) {
        self.record_event_with_guidance_field_versions_stamp(event, stamp, None)
            .await
    }

    #[cfg(feature = "cloud-mqtt")]
    pub(crate) async fn record_event_with_guidance_field_versions_stamp(
        &self,
        event: &crate::cloud::mqtt::CloudMqttEvent,
        stamp: IngressStamp,
        source_field_versions: Option<HashMap<String, MqttFieldVersion>>,
    ) -> (bool, Vec<String>) {
        let arrival_id = stamp.arrival_id;
        let guidance = self
            .cloud_availability
            .record_mqtt_event(event, arrival_id)
            .await;
        if !matches!(event, crate::cloud::mqtt::CloudMqttEvent::Telemetry { .. }) {
            self.state.write().await.last_global_arrival_id = stamp.arrival_id;
        }
        let recorded = if let crate::cloud::mqtt::CloudMqttEvent::Telemetry {
            device_key,
            delta,
            accumulated,
        } = event
        {
            let recorded = self
                .record_telemetry_event(
                    device_key,
                    delta.clone(),
                    accumulated.clone(),
                    stamp,
                    source_field_versions,
                )
                .await;
            self.mark_processed_arrival(arrival_id);
            recorded
        } else {
            self.mark_processed_arrival(arrival_id);
            false
        };
        (recorded, guidance)
    }
}

#[cfg(feature = "cloud-mqtt")]
fn mark_ingress_lag_in_state(
    state: &mut MqttCacheState,
    skipped_events: u64,
    baseline_arrival_id: u64,
    baseline_observed_at: Instant,
) {
    let baseline_sequences = state
        .devices
        .iter()
        .map(|(device_key, cached)| (device_key.clone(), cached.next_sequence.saturating_sub(1)))
        .collect();
    state.ingress.baseline_arrival_id = baseline_arrival_id;
    state.ingress.baseline_observed_at = Some(baseline_observed_at);
    state.last_global_arrival_id = state.last_global_arrival_id.max(baseline_arrival_id);
    state.ingress.generation = state.ingress.generation.saturating_add(1);
    state.ingress.total_skipped_events = state
        .ingress
        .total_skipped_events
        .saturating_add(skipped_events);
    state.ingress.baseline_sequences = baseline_sequences;
    let gap = MqttIngressResync {
        generation: state.ingress.generation,
        skipped_events,
    };
    state.ingress_gap_history.push_back(MqttIngressGapBaseline {
        resync: gap,
        arrival_id: baseline_arrival_id,
        observed_at: baseline_observed_at,
        total_skipped_events: state.ingress.total_skipped_events,
        baseline_sequences: state.ingress.baseline_sequences.clone(),
    });
    while state.ingress_gap_history.len() > MAX_MQTT_INGRESS_GAP_HISTORY {
        state.ingress_gap_history.pop_front();
    }
    state.ordered_ingress_gaps.push_back(MqttOrderedIngressGap {
        resync: gap,
        arrival_id: baseline_arrival_id,
        observed_at: baseline_observed_at,
    });
    state.availability.mqtt_ingress_resync = Some(gap);
    state.availability.mqtt_connected = None;
    for availability in state.availability.devices.values_mut() {
        availability.online = None;
        availability.system_error_code = None;
    }
}

#[cfg(feature = "cloud-mqtt")]
fn record_telemetry_event_in_state(
    state: &mut MqttCacheState,
    device_key: &str,
    delta: Map<String, serde_json::Value>,
    accumulated: Map<String, serde_json::Value>,
    stamp: IngressStamp,
    source_field_versions: Option<HashMap<String, MqttFieldVersion>>,
    ordered_shared: &MqttOrderedShared,
) -> bool {
    let next_sequence = if let Some(&(floor, next)) = state.route_floors.get(device_key) {
        if stamp.arrival_id <= floor {
            return false;
        }
        next
    } else {
        1
    };
    state.last_global_arrival_id = stamp.arrival_id;
    let previous_field_versions = state
        .devices
        .get(device_key)
        .map(|cached| cached.accumulated.mqtt_field_versions.clone())
        .unwrap_or_default();
    let version = MqttFieldVersion {
        observed_at_unix_nanos: stamp.unix_nanos,
        arrival_id: stamp.arrival_id,
    };
    let mut accumulated_observation =
        SourceObservation::from_values_with_ingress(accumulated, stamp.clone());
    let has_source_field_versions = source_field_versions
        .as_ref()
        .is_some_and(|field_versions| !field_versions.is_empty());
    let mut field_versions = source_field_versions
        .filter(|field_versions| !field_versions.is_empty())
        .unwrap_or(previous_field_versions);
    if !has_source_field_versions {
        record_matching_mqtt_field_versions(
            &delta,
            &accumulated_observation.values,
            version,
            &mut field_versions,
        );
    }
    accumulated_observation.mqtt_field_versions = field_versions;
    let pending = {
        let cached = state
            .devices
            .entry(device_key.to_owned())
            .or_insert_with(|| MqttCachedObservation {
                accumulated: SourceObservation::from_values_with_ingress(Map::new(), stamp.clone()),
                pending: VecDeque::new(),
                next_sequence,
            });
        cached.accumulated = accumulated_observation.clone();
        let sequence = cached.next_sequence;
        cached.next_sequence = cached.next_sequence.saturating_add(1);
        cached.pending.push_back(MqttPendingPacket {
            sequence,
            global_arrival_id: stamp.arrival_id,
            observed_at_unix_ms: stamp.unix_nanos / 1_000_000,
            observation: SourceObservation::from_values_with_ingress(delta, stamp.clone()),
            accumulated: accumulated_observation,
        });
        cached
            .pending
            .back()
            .cloned()
            .expect("just-pushed MQTT packet")
    };
    push_ordered_packet(
        state,
        MqttOrderedPendingPacket {
            device_key: device_key.to_owned(),
            sequence: pending.sequence,
            ordered_sequence: 0,
            global_arrival_id: pending.global_arrival_id,
            observed_at_unix_ms: pending.observed_at_unix_ms,
            observed_at_unix_nanos: pending.observation.observed_at_unix_nanos,
            local_time: pending.observation.local_time.clone(),
            observation: pending.observation.clone(),
            accumulated: pending.accumulated.clone(),
        },
        ordered_shared,
    );
    if let Some(cached) = state.devices.get_mut(device_key) {
        while cached.pending.len() > MAX_PENDING_MQTT_PACKETS_PER_DEVICE {
            cached.pending.pop_front();
        }
    }
    true
}

fn mqtt_versions_for_all_values(
    values: &Map<String, serde_json::Value>,
    version: MqttFieldVersion,
) -> HashMap<String, MqttFieldVersion> {
    let mut result = HashMap::new();
    record_matching_mqtt_field_versions(values, values, version, &mut result);
    result
}

pub(crate) fn record_matching_mqtt_field_versions(
    delta: &Map<String, serde_json::Value>,
    accumulated: &Map<String, serde_json::Value>,
    version: MqttFieldVersion,
    output: &mut HashMap<String, MqttFieldVersion>,
) {
    let mut versions = HashMap::new();
    collect_mqtt_field_versions(Some(delta), accumulated, "", version, output, &mut versions);
    *output = versions;
}

fn collect_mqtt_field_versions(
    delta: Option<&Map<String, serde_json::Value>>,
    accumulated: &Map<String, serde_json::Value>,
    prefix: &str,
    version: MqttFieldVersion,
    previous: &HashMap<String, MqttFieldVersion>,
    output: &mut HashMap<String, MqttFieldVersion>,
) {
    for (key, accumulated_value) in accumulated {
        let escaped = key.replace('~', "~0").replace('/', "~1");
        let path = format!("{prefix}/{escaped}");
        let incoming = delta.and_then(|delta| delta.get(key));
        if let Some(children) = accumulated_value
            .as_object()
            .filter(|children| !children.is_empty())
        {
            collect_mqtt_field_versions(
                incoming.and_then(serde_json::Value::as_object),
                children,
                &path,
                version,
                previous,
                output,
            );
        } else if incoming == Some(accumulated_value) {
            output.insert(path, version);
        } else if let Some(previous) = previous.get(&path) {
            output.insert(path, *previous);
        }
    }
}

impl MqttStatusSubscription {
    async fn wait_for_ingress_through(&self, arrival_id_cutoff: u64) {
        let mut processed = self.processed_arrival.clone();
        wait_for_published_arrivals_through(
            &mut processed,
            self.published_arrival_ids.as_ref(),
            self.published_arrival_floor.as_ref(),
            arrival_id_cutoff,
        )
        .await;
    }

    async fn read_through_cutoff(
        &self,
        device_key: &str,
        cutoff: SourceEventCutoff,
    ) -> MqttStatusRead {
        if cutoff.wait_for_ingress {
            self.wait_for_ingress_through(cutoff.arrival_id).await;
        }
        let mut cursors = self.cursors.lock().await;
        let mut ingress_cursors = self.ingress_cursors.lock().await;
        let state = self.state.read().await;
        let route_sequence = state
            .route_floors
            .get(device_key)
            .filter(|(floor, _)| *floor <= cutoff.arrival_id)
            .map_or(0, |(_, next)| next.saturating_sub(1));
        let previous_sequence = cursors
            .get(device_key)
            .copied()
            .unwrap_or(0)
            .max(route_sequence);
        let previous_ingress = ingress_cursors.get(device_key).copied().unwrap_or_default();
        let eligible_gaps = state
            .ingress_gap_history
            .iter()
            .filter(|gap| {
                gap.resync.generation > previous_ingress.0
                    && gap.arrival_id <= cutoff.arrival_id
                    && gap.observed_at <= cutoff.observed_at
            })
            .collect::<Vec<_>>();
        let latest_gap = eligible_gaps.last().copied();
        let mut sequence_cut = previous_sequence;
        if let Some(gap) = latest_gap {
            sequence_cut =
                sequence_cut.max(gap.baseline_sequences.get(device_key).copied().unwrap_or(0));
            ingress_cursors.insert(
                device_key.to_owned(),
                (gap.resync.generation, gap.total_skipped_events),
            );
        }

        let Some(cached) = state.devices.get(device_key) else {
            let Some(gap) = latest_gap else {
                return MqttStatusRead {
                    observation: None,
                    packets: Vec::new(),
                    accumulated_packets: Vec::new(),
                    packet_sequences: Vec::new(),
                    resync: None,
                    ingress_resync: None,
                    ingress_resync_arrival_id: None,
                    ingress_resync_observed_at: None,
                    ingress_skipped_events_total: None,
                };
            };
            return MqttStatusRead {
                observation: None,
                packets: Vec::new(),
                accumulated_packets: Vec::new(),
                packet_sequences: Vec::new(),
                resync: None,
                ingress_resync: Some(MqttIngressResync {
                    generation: gap.resync.generation,
                    skipped_events: eligible_gaps.iter().fold(0_u64, |total, gap| {
                        total.saturating_add(gap.resync.skipped_events)
                    }),
                }),
                ingress_resync_arrival_id: Some(gap.arrival_id),
                ingress_resync_observed_at: Some(gap.observed_at),
                ingress_skipped_events_total: Some(gap.total_skipped_events),
            };
        };

        let eligible_packets = cached
            .pending
            .iter()
            .filter(|packet| {
                packet.sequence > sequence_cut
                    && packet.observation.observed_at <= cutoff.observed_at
                    && packet.global_arrival_id <= cutoff.arrival_id
            })
            .collect::<Vec<_>>();
        let current_sequence = cached.next_sequence.saturating_sub(1);
        let accumulated_is_eligible = cached.accumulated.observed_at <= cutoff.observed_at
            && cached.accumulated.arrival_id <= cutoff.arrival_id
            && current_sequence >= sequence_cut;
        let latest_eligible_packet = eligible_packets.last().copied();
        let latest_eligible_sequence = latest_eligible_packet
            .map(|packet| packet.sequence)
            .or_else(|| accumulated_is_eligible.then_some(current_sequence));
        let skipped_packets = eligible_packets.first().map_or_else(
            || {
                if latest_eligible_packet.is_none() {
                    latest_eligible_sequence
                        .unwrap_or(sequence_cut)
                        .saturating_sub(sequence_cut)
                } else {
                    0
                }
            },
            |packet| {
                packet
                    .sequence
                    .saturating_sub(sequence_cut.saturating_add(1))
            },
        );
        let resync = (skipped_packets > 0).then_some(MqttStatusResync {
            skipped_packets,
            sequence: latest_eligible_sequence,
        });
        let (packets, accumulated_packets, packet_sequences) = if resync.is_some() {
            match latest_eligible_packet {
                Some(packet) => (
                    vec![packet.accumulated.clone()],
                    vec![packet.accumulated.clone()],
                    vec![packet.sequence],
                ),
                None => (Vec::new(), Vec::new(), Vec::new()),
            }
        } else {
            (
                eligible_packets
                    .iter()
                    .map(|packet| packet.observation.clone())
                    .collect(),
                eligible_packets
                    .iter()
                    .map(|packet| packet.accumulated.clone())
                    .collect(),
                eligible_packets
                    .iter()
                    .map(|packet| packet.sequence)
                    .collect(),
            )
        };
        let observation = latest_eligible_packet
            .map(|packet| packet.accumulated.clone())
            .or_else(|| accumulated_is_eligible.then(|| cached.accumulated.clone()));
        if let Some(sequence) = latest_eligible_sequence
            .or_else(|| (sequence_cut > previous_sequence).then_some(sequence_cut))
        {
            cursors.insert(device_key.to_owned(), sequence);
        }
        let ingress_resync = latest_gap.map(|gap| MqttIngressResync {
            generation: gap.resync.generation,
            skipped_events: eligible_gaps.iter().fold(0_u64, |total, gap| {
                total.saturating_add(gap.resync.skipped_events)
            }),
        });
        MqttStatusRead {
            observation,
            packets,
            accumulated_packets,
            packet_sequences,
            resync,
            ingress_resync,
            ingress_resync_arrival_id: latest_gap.map(|gap| gap.arrival_id),
            ingress_resync_observed_at: latest_gap.map(|gap| gap.observed_at),
            ingress_skipped_events_total: ingress_resync.map(|_| {
                latest_gap
                    .expect("ingress marker has matching baseline")
                    .total_skipped_events
            }),
        }
    }

    /// Read this consumer's unread packet deltas for one device.
    ///
    /// A lagged consumer receives current accumulated state as one snapshot
    /// packet and a [`MqttStatusResync`] count. Its cursor advances to the
    /// current sequence, so later reads resume with new deltas.
    pub async fn read(&self, device_key: &str) -> MqttStatusRead {
        // Reserve the cursor before taking the state snapshot. If multiple
        // reads overlap, this makes the observation and cursor advancement one
        // ordered operation rather than returning an older snapshot later.
        let mut cursors = self.cursors.lock().await;
        let mut ingress_cursors = self.ingress_cursors.lock().await;
        let state = self.state.read().await;
        let ingress = state.ingress.clone();
        let cached = state.devices.get(device_key).cloned();
        drop(state);
        let previous_ingress = ingress_cursors.get(device_key).copied().unwrap_or_default();
        let ingress_resync = if ingress.generation > previous_ingress.0 {
            let skipped_events = ingress
                .total_skipped_events
                .saturating_sub(previous_ingress.1);
            ingress_cursors.insert(
                device_key.to_owned(),
                (ingress.generation, ingress.total_skipped_events),
            );
            Some(MqttIngressResync {
                generation: ingress.generation,
                skipped_events,
            })
        } else {
            None
        };
        let ingress_resync_arrival_id = ingress_resync.map(|_| ingress.baseline_arrival_id);
        let ingress_resync_observed_at = ingress_resync.and(ingress.baseline_observed_at);
        let Some(cached) = cached else {
            return MqttStatusRead {
                observation: None,
                packets: Vec::new(),
                accumulated_packets: Vec::new(),
                packet_sequences: Vec::new(),
                resync: None,
                ingress_resync,
                ingress_resync_arrival_id,
                ingress_resync_observed_at,
                ingress_skipped_events_total: None,
            };
        };

        let latest_sequence = cached.next_sequence.saturating_sub(1);
        let mut cursor = cursors.get(device_key).copied().unwrap_or(0);
        if ingress_resync.is_some() {
            cursor = cursor.max(
                ingress
                    .baseline_sequences
                    .get(device_key)
                    .copied()
                    .unwrap_or(0),
            );
        }
        let oldest_sequence = cached
            .pending
            .front()
            .map_or(latest_sequence.saturating_add(1), |packet| packet.sequence);
        let skipped_packets = oldest_sequence.saturating_sub(cursor.saturating_add(1));
        let (packets, accumulated_packets, packet_sequences, resync) = if skipped_packets > 0 {
            (
                vec![cached.accumulated.clone()],
                vec![cached.accumulated.clone()],
                vec![latest_sequence],
                Some(MqttStatusResync {
                    skipped_packets,
                    sequence: Some(latest_sequence),
                }),
            )
        } else {
            let unread = cached
                .pending
                .iter()
                .filter(|packet| packet.sequence > cursor);
            (
                unread
                    .clone()
                    .map(|packet| packet.observation.clone())
                    .collect(),
                unread.map(|packet| packet.accumulated.clone()).collect(),
                cached
                    .pending
                    .iter()
                    .filter(|packet| packet.sequence > cursor)
                    .map(|packet| packet.sequence)
                    .collect(),
                None,
            )
        };
        cursors.insert(device_key.to_owned(), latest_sequence);
        MqttStatusRead {
            observation: Some(cached.accumulated),
            packets,
            accumulated_packets,
            packet_sequences,
            resync,
            ingress_resync,
            ingress_resync_arrival_id,
            ingress_resync_observed_at,
            ingress_skipped_events_total: None,
        }
    }
}

/// Active cloud MQTT status source backed by a device-scoped cache cursor.
///
/// Each coordinator poll publishes a Pecron TTLV read request before reading
/// unread telemetry. Callers should construct one source per monitored device
/// from the shared cache and session handle.
#[cfg(feature = "cloud-mqtt")]
pub struct CloudMqttStatusSource {
    handle: crate::CloudMqttHandle,
    subscription: MqttStatusSubscription,
}

#[cfg(feature = "cloud-mqtt")]
const CLOUD_MQTT_STATUS_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

#[cfg(feature = "cloud-mqtt")]
impl CloudMqttStatusSource {
    /// Create an active request source with an independent incremental cursor.
    pub fn new(cache: &MqttStatusCache, handle: crate::CloudMqttHandle) -> Self {
        Self {
            handle,
            subscription: cache.subscribe(),
        }
    }
}

#[cfg(feature = "cloud-mqtt")]
#[async_trait]
impl StatusSource for CloudMqttStatusSource {
    fn kind(&self) -> TransportKind {
        TransportKind::CloudMqtt
    }

    fn read_timeout(&self, fallback: Duration) -> Duration {
        // CloudMqttHandle's default bounded publish admission deadline is five
        // seconds. The coordinator uses this bound for request and cache read.
        fallback.max(CLOUD_MQTT_STATUS_REQUEST_TIMEOUT)
    }

    async fn request_status(&self, device_key: &str) -> Result<()> {
        let packet = crate::protocol::build_read_request(self.handle.next_packet_id())?;
        self.handle
            .publish_device_packet_with_timeout(
                device_key,
                packet,
                CLOUD_MQTT_STATUS_REQUEST_TIMEOUT,
            )
            .await
    }

    async fn read_status(&self, device_key: &str) -> Result<Option<SourceObservation>> {
        Ok(self.subscription.read(device_key).await.observation)
    }

    async fn read_status_with_packets(&self, device_key: &str) -> Result<Option<MqttStatusRead>> {
        let read = self.subscription.read(device_key).await;
        Ok(
            (read.observation.is_some() || read.resync.is_some() || read.ingress_resync.is_some())
                .then_some(read),
        )
    }

    async fn wait_for_ingress_through(&self, arrival_id_cutoff: u64) {
        self.subscription
            .wait_for_ingress_through(arrival_id_cutoff)
            .await;
    }

    fn processed_arrival_stream_id(&self) -> Option<usize> {
        Some(Arc::as_ptr(&self.subscription.state) as usize)
    }

    async fn processed_arrival_watermark(&self) -> Option<u64> {
        self.subscription.processed_arrival_watermark().await
    }

    async fn read_status_with_packets_at_cutoff(
        &self,
        device_key: &str,
        cutoff: SourceEventCutoff,
    ) -> Result<Option<MqttStatusRead>> {
        let read = self
            .subscription
            .read_through_cutoff(device_key, cutoff)
            .await;
        Ok(
            (read.observation.is_some() || read.resync.is_some() || read.ingress_resync.is_some())
                .then_some(read),
        )
    }
}

impl MqttOrderedSubscription {
    /// Atomically cut all packets received since this cursor's last read.
    /// Ordering is by stable callback arrival identity, never by configured
    /// device order or by wall-clock timestamp (which may tie).
    pub async fn read(&self) -> MqttOrderedRead {
        self.read_through(u64::MAX).await
    }

    /// Wait briefly for callbacks through this cut, then consume only packets
    /// at or below `arrival_id_cutoff`. Packets received after a monitor
    /// snapshot was assembled remain queued for the next snapshot. If the
    /// callback pump misses the deadline, the read includes a processing gap
    /// and later suppresses callbacks from the abandoned interval.
    pub async fn read_through(&self, arrival_id_cutoff: u64) -> MqttOrderedRead {
        let arrival_id_cutoff = if arrival_id_cutoff == u64::MAX {
            let cached_through = self.state.read().await.last_global_arrival_id;
            source_arrival_watermark()
                .max(self.published_arrival.load(Ordering::Acquire))
                .max(cached_through)
        } else {
            arrival_id_cutoff
        };
        // Serialize a cursor's full read lifecycle. Abandonment boundaries and
        // sequence advancement must be observed in the same order by every
        // concurrent reader of this subscription.
        let mut cursor = self.cursor.lock().await;
        let previously_abandoned = self.abandoned_arrival_through.load(Ordering::Acquire);
        let published_through = self.published_arrival.load(Ordering::Acquire);
        let mut processed = self.processed_arrival.clone();
        let processed_through = *processed.borrow();
        let (wait_through, publication_history_uncertain) =
            if processed_through >= arrival_id_cutoff {
                // A monotonic processed watermark at or past the cut proves every
                // MQTT callback in it has either been cached or recorded as loss.
                (processed_through, false)
            } else if let Some(published_ids) = &self.published_arrival_ids {
                let published_ids = published_ids
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                let last_published_in_cut = published_ids
                    .iter()
                    .copied()
                    .filter(|arrival_id| {
                        *arrival_id > previously_abandoned && *arrival_id <= arrival_id_cutoff
                    })
                    .max()
                    .unwrap_or(processed_through);
                let pruned_through = self
                    .published_arrival_floor
                    .as_ref()
                    .map_or(0, |floor| floor.load(Ordering::Acquire));
                drop(published_ids);
                let pending_pruned =
                    pruned_through > processed_through && pruned_through > previously_abandoned;
                if pending_pruned && pruned_through <= arrival_id_cutoff {
                    (last_published_in_cut.max(pruned_through), false)
                } else if pending_pruned {
                    // The bounded identity queue overflowed beyond this cut. Its
                    // pruned prefix may contain an in-cut callback, but waiting
                    // for the newer floor would make this old cut depend on
                    // unrelated future MQTT traffic.
                    (processed_through, true)
                } else {
                    (last_published_in_cut, false)
                }
            } else {
                let pending_published = if published_through > previously_abandoned {
                    published_through.min(arrival_id_cutoff)
                } else {
                    processed_through
                };
                (processed_through.max(pending_published), false)
            };
        let processing_complete =
            if publication_history_uncertain || *processed.borrow() >= wait_through {
                true
            } else {
                timeout(ONE_SHOT_MQTT_INGRESS_BUDGET, async {
                    while *processed.borrow() < wait_through {
                        if processed.changed().await.is_err() {
                            return false;
                        }
                    }
                    true
                })
                .await
                .unwrap_or(false)
            };
        let processing_complete = processing_complete || *processed.borrow() >= wait_through;
        let processing_gap = ((!processing_complete || publication_history_uncertain)
            && *processed.borrow() < arrival_id_cutoff)
            .then_some(arrival_id_cutoff);
        if processing_gap.is_some() {
            self.abandoned_arrival_through
                .fetch_max(arrival_id_cutoff, Ordering::AcqRel);
        }

        let mut ingress_cursor = self.ingress_cursor.lock().await;
        let mut state = self.state.write().await;
        let previous_ingress = *ingress_cursor;
        let mut all_ingress_gaps = Vec::new();
        {
            let mut initial_gap = self
                .initial_ingress_gap
                .lock()
                .expect("initial ingress gap lock poisoned");
            if initial_gap.is_some_and(|gap| gap.arrival_id <= arrival_id_cutoff) {
                all_ingress_gaps.push(initial_gap.take().expect("checked above"));
            }
        }
        all_ingress_gaps.extend(
            state
                .ordered_ingress_gaps
                .iter()
                .filter(|gap| {
                    gap.resync.generation > previous_ingress.0
                        && gap.arrival_id <= arrival_id_cutoff
                })
                .copied(),
        );
        all_ingress_gaps.sort_by_key(|gap| (gap.arrival_id, gap.resync.generation));
        let ingress_gaps = all_ingress_gaps
            .iter()
            .filter(|gap| gap.arrival_id > previously_abandoned)
            .copied()
            .collect::<Vec<_>>();
        let ingress_resync = (!ingress_gaps.is_empty()).then(|| MqttIngressResync {
            generation: ingress_gaps
                .last()
                .expect("nonempty ingress gaps")
                .resync
                .generation,
            skipped_events: ingress_gaps.iter().fold(0_u64, |total, gap| {
                total.saturating_add(gap.resync.skipped_events)
            }),
        });

        let mut history_gaps = Vec::new();
        {
            let mut initial_gap = self
                .initial_history_gap
                .lock()
                .expect("initial history gap lock poisoned");
            if initial_gap.is_some_and(|gap| gap.arrival_id <= arrival_id_cutoff) {
                history_gaps.push(initial_gap.take().expect("checked above"));
            }
        }
        let compacted_history_gap = {
            let mut pending = self
                .published_cursor
                .compacted_history_gap
                .lock()
                .expect("compacted ordered-history gap lock poisoned");
            match pending.as_mut() {
                None => None,
                Some(gap) if gap.through_arrival_id <= previously_abandoned => {
                    let completed = pending.take().expect("checked above");
                    *cursor = (*cursor).max(completed.through_sequence);
                    None
                }
                Some(gap) if gap.gap.arrival_id > arrival_id_cutoff => None,
                Some(gap) if arrival_id_cutoff >= gap.through_arrival_id => {
                    let first_was_abandoned = gap.gap.arrival_id <= previously_abandoned;
                    let mut marker = gap.gap;
                    if first_was_abandoned {
                        // The first boundary fell inside a timed-out cut. The
                        // compacted IDs between that cut and the known final
                        // boundary are unavailable, so only the final lost
                        // callback is a provable lower bound.
                        marker.arrival_id = gap.through_arrival_id;
                        marker.resync.skipped_packets = 1;
                    } else if gap.reported_first {
                        marker.arrival_id = gap.through_arrival_id;
                        marker.resync.skipped_packets = if previously_abandoned > gap.gap.arrival_id
                        {
                            1
                        } else {
                            gap.gap.resync.skipped_packets.saturating_sub(1)
                        };
                    }
                    let completed = pending.take().expect("checked above");
                    *cursor = (*cursor).max(completed.through_sequence);
                    Some(marker)
                }
                Some(gap)
                    if !gap.reported_first
                        && gap.gap.arrival_id <= arrival_id_cutoff
                        && gap.gap.arrival_id > previously_abandoned =>
                {
                    // Report only the known first loss at a partial cut. The
                    // compacted count's remaining portion stays pending until
                    // its actual final arrival boundary, avoiding fabricated
                    // loss counts at unrelated Wi-Fi or REST event IDs.
                    let mut marker = gap.gap;
                    marker.resync.skipped_packets = 1;
                    gap.reported_first = true;
                    Some(marker)
                }
                Some(_) => None,
            }
        };
        if let Some(compacted_gap) = compacted_history_gap {
            history_gaps.push(compacted_gap);
        }
        // Retain one metadata record per evicted telemetry callback until all
        // active cursors pass it or it is collapsed into a per-cursor marker.
        // Exact records make cut-boundary counts independent of unrelated IDs;
        // the compacted prefix is an explicit conservative resync.
        let evicted_for_cursor = state
            .ordered_evicted
            .iter()
            .filter(|packet| {
                packet.ordered_sequence > *cursor && packet.global_arrival_id <= arrival_id_cutoff
            })
            .copied()
            .collect::<Vec<_>>();
        let evicted_in_cut = evicted_for_cursor
            .iter()
            .filter(|packet| packet.global_arrival_id > previously_abandoned)
            .copied()
            .collect::<Vec<_>>();
        history_gaps.extend(evicted_in_cut.iter().map(|packet| MqttOrderedHistoryGap {
            resync: MqttStatusResync {
                skipped_packets: 1,
                sequence: None,
            },
            arrival_id: packet.global_arrival_id,
            observed_at: packet.observed_at,
        }));
        history_gaps.retain(|gap| gap.arrival_id > previously_abandoned);
        history_gaps.sort_by_key(|gap| gap.arrival_id);
        let history_resync = (!history_gaps.is_empty()).then(|| MqttStatusResync {
            skipped_packets: history_gaps.iter().fold(0_u64, |total, gap| {
                total.saturating_add(gap.resync.skipped_packets)
            }),
            sequence: None,
        });
        let history_gap_arrival_id = history_gaps.first().map(|gap| gap.arrival_id);
        let cursor_packets = state
            .ordered
            .iter()
            .filter(|packet| {
                packet.ordered_sequence > *cursor && packet.global_arrival_id <= arrival_id_cutoff
            })
            .collect::<Vec<_>>();
        let packets = cursor_packets
            .iter()
            .filter(|packet| packet.global_arrival_id > previously_abandoned)
            .map(|packet| MqttOrderedPacket {
                device_key: packet.device_key.clone(),
                sequence: packet.sequence,
                ordered_sequence: packet.ordered_sequence,
                arrival_id: packet.global_arrival_id,
                observed_at_unix_ms: packet.observed_at_unix_ms,
                observed_at_unix_nanos: packet.observed_at_unix_nanos,
                local_time: packet.local_time.clone(),
                observation: packet.observation.clone(),
                accumulated: packet.accumulated.clone(),
            })
            .collect::<Vec<_>>();
        let mut latest_by_device = state
            .devices
            .iter()
            .filter(|(_, cached)| {
                cached.accumulated.arrival_id <= arrival_id_cutoff
                    && cached.accumulated.arrival_id > previously_abandoned
            })
            .map(|(device_key, cached)| (device_key.clone(), cached.accumulated.clone()))
            .collect::<HashMap<_, _>>();
        for packet in state.ordered.iter().filter(|packet| {
            packet.global_arrival_id <= arrival_id_cutoff
                && packet.global_arrival_id > previously_abandoned
        }) {
            let replace = latest_by_device
                .get(&packet.device_key)
                .is_none_or(|current| current.arrival_id < packet.global_arrival_id);
            if replace {
                latest_by_device.insert(packet.device_key.clone(), packet.accumulated.clone());
            }
        }
        let last_packet_sequence = cursor_packets
            .iter()
            .map(|packet| packet.ordered_sequence)
            .max()
            .unwrap_or(*cursor);
        let last_evicted_sequence = evicted_for_cursor
            .last()
            .map_or(*cursor, |packet| packet.ordered_sequence);
        *cursor = last_packet_sequence.max(last_evicted_sequence).max(*cursor);
        let consumed_ingress_generation = all_ingress_gaps
            .last()
            .map_or(previous_ingress.0, |gap| gap.resync.generation);
        let consumed_ingress_skipped = all_ingress_gaps.iter().fold(0_u64, |total, gap| {
            total.saturating_add(gap.resync.skipped_events)
        });
        *ingress_cursor = (
            consumed_ingress_generation,
            previous_ingress.1.saturating_add(consumed_ingress_skipped),
        );
        self.published_cursor
            .packet_sequence
            .store(*cursor, Ordering::Release);
        self.published_cursor
            .ingress_generation
            .store(consumed_ingress_generation, Ordering::Release);
        trim_ordered_history(&mut state, &self.ordered_shared);
        let resync_observed_at = history_gaps.first().map(|gap| gap.observed_at);
        let ingress_resync_observed_at = ingress_gaps.last().map(|gap| gap.observed_at);
        MqttOrderedRead {
            packets,
            latest_by_device,
            resync: history_resync,
            history_gaps,
            ingress_resync,
            ingress_gaps: ingress_gaps.clone(),
            resync_arrival_id: history_gap_arrival_id,
            resync_observed_at,
            ingress_resync_arrival_id: ingress_gaps.last().map(|gap| gap.arrival_id),
            ingress_resync_observed_at,
            processing_gap,
        }
    }
}

#[async_trait]
impl StatusSource for MqttStatusCache {
    fn kind(&self) -> TransportKind {
        TransportKind::CloudMqtt
    }

    async fn read_status(&self, device_key: &str) -> Result<Option<SourceObservation>> {
        Ok(self
            .state
            .read()
            .await
            .devices
            .get(device_key)
            .map(|cached| cached.accumulated.clone()))
    }

    async fn read_status_with_packets(&self, device_key: &str) -> Result<Option<MqttStatusRead>> {
        let state = self.state.read().await;
        let cached = state.devices.get(device_key);
        let ingress_resync = state
            .availability
            .mqtt_ingress_resync
            .map(|gap| MqttIngressResync {
                generation: gap.generation,
                skipped_events: state.ingress.total_skipped_events,
            });
        let ingress_resync_arrival_id = ingress_resync.map(|_| state.ingress.baseline_arrival_id);
        let ingress_resync_observed_at =
            ingress_resync.and_then(|_| state.ingress.baseline_observed_at);
        let Some(cached) = cached else {
            let Some(ingress_resync) = ingress_resync else {
                return Ok(None);
            };
            return Ok(Some(MqttStatusRead {
                observation: None,
                packets: Vec::new(),
                accumulated_packets: Vec::new(),
                packet_sequences: Vec::new(),
                resync: None,
                ingress_resync: Some(ingress_resync),
                ingress_resync_arrival_id,
                ingress_resync_observed_at,
                ingress_skipped_events_total: Some(state.ingress.total_skipped_events),
            }));
        };
        let post_gap_baseline =
            ingress_resync.and_then(|_| state.ingress.baseline_sequences.get(device_key).copied());
        let latest_packet = cached
            .pending
            .back()
            .filter(|packet| post_gap_baseline.is_none_or(|baseline| packet.sequence > baseline));
        // This source has no consumer-specific cursor. Return only the most
        // recent post-gap event delta; subscriptions provide the full
        // incremental stream to callers that need every packet. The raw view
        // repeats the global gap generation statelessly, and the coordinator
        // deduplicates it for this source consumer.
        Ok(Some(MqttStatusRead {
            observation: Some(cached.accumulated.clone()),
            packets: latest_packet
                .map(|packet| vec![packet.observation.clone()])
                .unwrap_or_default(),
            accumulated_packets: latest_packet
                .map(|packet| vec![packet.accumulated.clone()])
                .unwrap_or_default(),
            packet_sequences: latest_packet
                .map(|packet| vec![packet.sequence])
                .unwrap_or_default(),
            resync: None,
            ingress_resync,
            ingress_resync_arrival_id,
            ingress_resync_observed_at,
            ingress_skipped_events_total: ingress_resync
                .map(|_| state.ingress.total_skipped_events),
        }))
    }

    async fn wait_for_ingress_through(&self, arrival_id_cutoff: u64) {
        let mut processed = self.processed_arrival.subscribe();
        wait_for_published_arrivals_through(
            &mut processed,
            self.published_arrival_history().as_ref(),
            self.published_arrival_floor().as_ref(),
            arrival_id_cutoff,
        )
        .await;
    }

    fn processed_arrival_stream_id(&self) -> Option<usize> {
        Some(Arc::as_ptr(&self.state) as usize)
    }

    async fn processed_arrival_watermark(&self) -> Option<u64> {
        Some(*self.processed_arrival.borrow())
    }

    async fn read_status_with_packets_at_cutoff(
        &self,
        device_key: &str,
        cutoff: SourceEventCutoff,
    ) -> Result<Option<MqttStatusRead>> {
        if cutoff.wait_for_ingress {
            self.wait_for_ingress_through(cutoff.arrival_id).await;
        }
        let state = self.state.read().await;
        let latest_gap = state
            .ingress_gap_history
            .iter()
            .rfind(|gap| {
                gap.arrival_id <= cutoff.arrival_id && gap.observed_at <= cutoff.observed_at
            })
            .cloned()
            .or_else(|| {
                let observed_at = state.ingress.baseline_observed_at?;
                (state.ingress.generation != 0
                    && state.ingress.baseline_arrival_id <= cutoff.arrival_id
                    && observed_at <= cutoff.observed_at)
                    .then(|| MqttIngressGapBaseline {
                        resync: MqttIngressResync {
                            generation: state.ingress.generation,
                            skipped_events: state.ingress.total_skipped_events,
                        },
                        arrival_id: state.ingress.baseline_arrival_id,
                        observed_at,
                        total_skipped_events: state.ingress.total_skipped_events,
                        baseline_sequences: state.ingress.baseline_sequences.clone(),
                    })
            });
        let ingress_resync = latest_gap.as_ref().map(|gap| MqttIngressResync {
            generation: gap.resync.generation,
            skipped_events: gap.total_skipped_events,
        });
        let ingress_resync_arrival_id = latest_gap.as_ref().map(|gap| gap.arrival_id);
        let ingress_resync_observed_at = latest_gap.as_ref().map(|gap| gap.observed_at);
        let Some(cached) = state.devices.get(device_key) else {
            return Ok(ingress_resync.map(|ingress_resync| MqttStatusRead {
                observation: None,
                packets: Vec::new(),
                accumulated_packets: Vec::new(),
                packet_sequences: Vec::new(),
                resync: None,
                ingress_resync: Some(ingress_resync),
                ingress_resync_arrival_id,
                ingress_resync_observed_at,
                ingress_skipped_events_total: latest_gap
                    .as_ref()
                    .map(|gap| gap.total_skipped_events),
            }));
        };
        let post_gap_baseline = latest_gap
            .as_ref()
            .and_then(|gap| gap.baseline_sequences.get(device_key).copied());
        let eligible = cached
            .pending
            .iter()
            .filter(|packet| {
                packet.observation.observed_at <= cutoff.observed_at
                    && packet.global_arrival_id <= cutoff.arrival_id
                    && post_gap_baseline.is_none_or(|baseline| packet.sequence > baseline)
            })
            .collect::<Vec<_>>();
        let packets = eligible
            .iter()
            .map(|packet| packet.observation.clone())
            .collect::<Vec<_>>();
        let accumulated_packets = eligible
            .iter()
            .map(|packet| packet.accumulated.clone())
            .collect::<Vec<_>>();
        let packet_sequences = eligible
            .iter()
            .map(|packet| packet.sequence)
            .collect::<Vec<_>>();
        let observation = eligible
            .last()
            .map(|packet| packet.accumulated.clone())
            .or_else(|| {
                (cached.accumulated.observed_at <= cutoff.observed_at
                    && cached.accumulated.arrival_id <= cutoff.arrival_id)
                    .then(|| cached.accumulated.clone())
            });
        let read = MqttStatusRead {
            observation,
            packets,
            accumulated_packets,
            packet_sequences,
            resync: None,
            ingress_resync,
            ingress_resync_arrival_id,
            ingress_resync_observed_at,
            ingress_skipped_events_total: ingress_resync
                .and_then(|_| latest_gap.map(|gap| gap.total_skipped_events)),
        };
        Ok((read.observation.is_some() || read.ingress_resync.is_some()).then_some(read))
    }
}

#[async_trait]
impl StatusSource for MqttStatusSubscription {
    fn kind(&self) -> TransportKind {
        TransportKind::CloudMqtt
    }

    async fn read_status(&self, device_key: &str) -> Result<Option<SourceObservation>> {
        Ok(self
            .state
            .read()
            .await
            .devices
            .get(device_key)
            .map(|cached| cached.accumulated.clone()))
    }

    async fn read_status_with_packets(&self, device_key: &str) -> Result<Option<MqttStatusRead>> {
        let read = self.read(device_key).await;
        Ok(
            (read.observation.is_some() || read.resync.is_some() || read.ingress_resync.is_some())
                .then_some(read),
        )
    }

    async fn wait_for_ingress_through(&self, arrival_id_cutoff: u64) {
        MqttStatusSubscription::wait_for_ingress_through(self, arrival_id_cutoff).await;
    }

    fn processed_arrival_stream_id(&self) -> Option<usize> {
        Some(Arc::as_ptr(&self.state) as usize)
    }

    async fn processed_arrival_watermark(&self) -> Option<u64> {
        Some(*self.processed_arrival.borrow())
    }

    async fn read_status_with_packets_at_cutoff(
        &self,
        device_key: &str,
        cutoff: SourceEventCutoff,
    ) -> Result<Option<MqttStatusRead>> {
        let read = self.read_through_cutoff(device_key, cutoff).await;
        Ok(
            (read.observation.is_some() || read.resync.is_some() || read.ingress_resync.is_some())
                .then_some(read),
        )
    }
}

async fn wait_for_published_arrivals_through(
    processed: &mut tokio::sync::watch::Receiver<u64>,
    published_ids: Option<&Arc<StdMutex<VecDeque<u64>>>>,
    published_floor: Option<&Arc<AtomicU64>>,
    arrival_id_cutoff: u64,
) -> bool {
    let processed_through = *processed.borrow();
    if processed_through >= arrival_id_cutoff || published_ids.is_none() {
        return true;
    }
    let ids = published_ids.expect("checked above");
    let mut wait_through = {
        let ids = ids.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        ids.iter()
            .copied()
            .filter(|arrival_id| *arrival_id <= arrival_id_cutoff)
            .max()
            .unwrap_or(processed_through)
    };
    let pruned_through = published_floor.map_or(0, |floor| floor.load(Ordering::Acquire));
    if pruned_through > processed_through {
        wait_through = wait_through.max(pruned_through);
    }
    if wait_through <= processed_through {
        return true;
    }
    timeout(ONE_SHOT_MQTT_INGRESS_BUDGET, async {
        while *processed.borrow() < wait_through {
            if processed.changed().await.is_err() {
                return false;
            }
        }
        true
    })
    .await
    .unwrap_or(false)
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
    /// Fresh source packets from this poll, in observation-time order.
    /// These retain field ownership and packet shape lost by `telemetry`'s
    /// cross-source merge.
    pub fresh_observations: Vec<FreshTelemetryObservation>,
    /// Indicates that the managed MQTT reader skipped telemetry deltas. The
    /// accumulated telemetry remains readable, but SOC and pack values whose
    /// updates may have been lost must not be treated as current evidence.
    pub mqtt_resync: Option<MqttStatusResync>,
    /// Indicates that the session-to-cache broadcast reader dropped mixed
    /// events. Any accumulated cloud state may predate unobserved telemetry or
    /// availability transitions.
    pub mqtt_ingress_resync: Option<MqttIngressResync>,
    /// Persistent per-device MQTT gap epoch. Unlike the one-poll resync
    /// details, this survives later snapshots so a newly started stateful
    /// consumer can still recognize that accumulated fields predate a gap.
    pub mqtt_gap_generation: Option<u64>,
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

type ObservedSourcePackets =
    HashMap<(String, TransportKind), (Instant, u64, Map<String, serde_json::Value>)>;

/// Selects allowed transports, applies bounded local retries, and merges data
/// without letting a lower-priority source overwrite a higher-priority value.
pub struct TransportCoordinator {
    policy: TransportPolicy,
    local_multi_packet: AtomicBool,
    tsl: StatusTsl,
    sources: Arc<tokio::sync::RwLock<Vec<Arc<dyn StatusSource>>>>,
    cloud_availability: Option<Arc<CloudAvailabilityCache>>,
    poll_lock: tokio::sync::Mutex<()>,
    /// MQTT callbacks already cached when this coordinator is created are
    /// status backfill, not fresh event provenance. Later callbacks remain
    /// events even when a consumer releases them several polls afterward.
    mqtt_start_arrival_id: u64,
    last_good: tokio::sync::Mutex<HashMap<String, CachedStatus>>,
    last_rest_poll: tokio::sync::Mutex<HashMap<String, Instant>>,
    last_observations: tokio::sync::Mutex<ObservedSourcePackets>,
    last_mqtt_sequences: tokio::sync::Mutex<HashMap<String, u64>>,
    last_mqtt_ingress_generations: StdMutex<HashMap<String, (u64, Option<u64>)>>,
    mqtt_gap_generations: StdMutex<HashMap<String, u64>>,
}

impl TransportCoordinator {
    pub(crate) async fn close_scheduled_status(&self) {
        let sources = self.sources.read().await.clone();
        for source in sources {
            if source.kind() == TransportKind::Wifi {
                source.close_scheduled_status().await;
            }
        }
    }

    pub(crate) fn close_idle_scheduled_status(&self) -> bool {
        self.sources.try_read().is_ok_and(|sources| {
            let mut closed = true;
            for source in sources
                .iter()
                .filter(|source| source.kind() == TransportKind::Wifi)
            {
                closed &= source.close_idle_scheduled_status();
            }
            closed
        })
    }

    pub(crate) async fn has_cloud_status_source(&self) -> bool {
        self.sources.read().await.iter().any(|source| {
            let kind = source.kind();
            kind.is_cloud() && self.policy.mode.allows(kind)
        })
    }

    /// Construct a coordinator from application-owned source adapters.
    pub fn new(
        policy: TransportPolicy,
        model: impl Into<String>,
        sources: Vec<Arc<dyn StatusSource>>,
    ) -> Result<Self> {
        Self::new_inner(policy, model, sources, true)
    }

    #[cfg(test)]
    pub(crate) fn new_for_test(
        policy: TransportPolicy,
        model: impl Into<String>,
        sources: Vec<Arc<dyn StatusSource>>,
    ) -> Result<Self> {
        Self::new_inner(policy, model, sources, false)
    }

    fn new_inner(
        policy: TransportPolicy,
        model: impl Into<String>,
        sources: Vec<Arc<dyn StatusSource>>,
        enforce_cloud_poll_floor: bool,
    ) -> Result<Self> {
        let cloud_poll_mode = if policy.mode.uses_cloud() {
            CloudPollMode::Cloud
        } else {
            CloudPollMode::LocalOnly
        };
        if enforce_cloud_poll_floor {
            CloudPollPolicy::new(policy.poll_interval, cloud_poll_mode)?;
        }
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
            local_multi_packet: AtomicBool::new(is_multi_packet_model(&model.into())),
            tsl: StatusTsl::default(),
            sources: Arc::new(tokio::sync::RwLock::new(sources)),
            cloud_availability: None,
            poll_lock: tokio::sync::Mutex::new(()),
            mqtt_start_arrival_id: source_arrival_watermark(),
            last_good: tokio::sync::Mutex::new(HashMap::new()),
            last_rest_poll: tokio::sync::Mutex::new(HashMap::new()),
            last_observations: tokio::sync::Mutex::new(HashMap::new()),
            last_mqtt_sequences: tokio::sync::Mutex::new(HashMap::new()),
            last_mqtt_ingress_generations: StdMutex::new(HashMap::new()),
            mqtt_gap_generations: StdMutex::new(HashMap::new()),
        })
    }

    /// Attach the device's product TSL so partial packets can distinguish
    /// integer-encoded BOOL zero from ordinary numeric zero placeholders.
    pub fn with_tsl(self, properties: &[TslProperty]) -> Self {
        self.with_status_tsl(StatusTsl::new(properties.to_vec()))
    }

    /// Share merge metadata with this device's managed local status sources.
    pub fn with_status_tsl(mut self, status_tsl: StatusTsl) -> Self {
        self.tsl = status_tsl;
        self
    }

    #[cfg(test)]
    pub(crate) async fn replace_status_tsl(&self, properties: Vec<TslProperty>) {
        self.attach_recovered_cloud(properties, Vec::new())
            .await
            .unwrap();
    }

    pub(crate) fn merge_retry_telemetry(
        &self,
        previous: &DeviceTelemetry,
        latest: &DeviceTelemetry,
    ) -> DeviceTelemetry {
        previous.merge_partial_with_tsl(latest, &self.tsl.snapshot().properties)
    }

    pub(crate) async fn wait_for_mqtt_ingress_through(&self, arrival_id_cutoff: u64) -> bool {
        let source = self
            .sources
            .read()
            .await
            .iter()
            .find(|source| source.kind() == TransportKind::CloudMqtt)
            .cloned();
        if let Some(source) = source {
            source.wait_for_ingress_through(arrival_id_cutoff).await;
            true
        } else {
            false
        }
    }

    pub(crate) async fn processed_mqtt_arrival_watermark(&self) -> Option<u64> {
        let source = self
            .sources
            .read()
            .await
            .iter()
            .find(|source| source.kind() == TransportKind::CloudMqtt)
            .cloned();
        match source {
            Some(source) => source.processed_arrival_watermark().await,
            None => None,
        }
    }

    pub(crate) async fn processed_mqtt_arrival_stream_id(&self) -> Option<usize> {
        self.sources
            .read()
            .await
            .iter()
            .find(|source| source.kind() == TransportKind::CloudMqtt)
            .and_then(|source| source.processed_arrival_stream_id())
    }

    pub(crate) async fn has_cloud_mqtt_source(&self) -> bool {
        self.has_status_source(TransportKind::CloudMqtt).await
    }

    /// Check whether this coordinator has an adapter for the given route.
    pub async fn has_status_source(&self, kind: TransportKind) -> bool {
        self.sources
            .read()
            .await
            .iter()
            .any(|source| source.kind() == kind)
    }

    /// Share the current TSL with a local adapter built after monitor startup.
    pub fn status_tsl(&self) -> StatusTsl {
        self.tsl.clone()
    }

    /// Update local packet-collection timing using the verified model label.
    pub fn update_local_model(&self, model: &str) {
        self.local_multi_packet
            .store(is_multi_packet_model(model), Ordering::Relaxed);
    }

    /// Install a newly available local adapter without resetting telemetry or
    /// replacing any existing adapter. Returns whether it was installed.
    pub async fn attach_missing_local_source(&self, source: Arc<dyn StatusSource>) -> Result<bool> {
        let kind = source.kind();
        if !kind.is_local() || !self.policy.mode.allows(kind) {
            return Err(PecronError::InvalidInput(format!(
                "{kind:?} is not an enabled local status source"
            )));
        }
        let _poll = self.poll_lock.lock().await;
        let mut sources = self.sources.write().await;
        if sources.iter().any(|source| source.kind() == kind) {
            return Ok(false);
        }
        sources.push(source);
        sources.sort_by_key(|source| source.kind().priority());
        Ok(true)
    }

    /// Attach account and MQTT availability state for operator-facing status.
    pub fn with_cloud_availability(mut self, cache: Arc<CloudAvailabilityCache>) -> Self {
        self.cloud_availability = Some(cache);
        self
    }

    pub(crate) async fn attach_recovered_cloud(
        &self,
        properties: Vec<TslProperty>,
        recovered: Vec<Arc<dyn StatusSource>>,
    ) -> Result<()> {
        self.install_cloud_sources(properties, recovered, None)
            .await
    }

    pub(crate) async fn replace_cloud_sources(
        &self,
        device_key: &str,
        properties: Vec<TslProperty>,
        refreshed: Vec<Arc<dyn StatusSource>>,
    ) -> Result<()> {
        self.install_cloud_sources(properties, refreshed, Some(device_key))
            .await
    }

    async fn install_cloud_sources(
        &self,
        properties: Vec<TslProperty>,
        incoming: Vec<Arc<dyn StatusSource>>,
        replace_for: Option<&str>,
    ) -> Result<()> {
        let _poll = self.poll_lock.lock().await;
        let mut sources = self.sources.write().await;
        let is_cloud = |kind| matches!(kind, TransportKind::CloudRest | TransportKind::CloudMqtt);
        let mut kinds = std::collections::HashSet::new();
        if replace_for.is_none() {
            kinds.extend(sources.iter().map(|source| source.kind()));
        }
        for source in &incoming {
            let kind = source.kind();
            if !is_cloud(kind) {
                return Err(PecronError::InvalidInput(
                    "cloud recovery may attach only cloud status sources".into(),
                ));
            }
            if !kinds.insert(kind) {
                return Err(PecronError::InvalidInput(format!(
                    "a {kind:?} status source is already configured"
                )));
            }
        }
        if let Some(device_key) = replace_for {
            sources.retain(|source| !is_cloud(source.kind()));
            self.reset_cloud_status_history(device_key).await;
        }
        self.tsl.replace(properties);
        sources.extend(incoming);
        sources.sort_by_key(|source| source.kind().priority());
        Ok(())
    }

    async fn reset_cloud_status_history(&self, device_key: &str) {
        self.last_rest_poll.lock().await.remove(device_key);
        let local = {
            let mut observations = self.last_observations.lock().await;
            observations.retain(|(key, kind), _| {
                key != device_key
                    || !matches!(kind, TransportKind::CloudRest | TransportKind::CloudMqtt)
            });
            observations
                .iter()
                .filter(|((key, _), _)| key == device_key)
                .filter_map(|((_, source), (observed_at, arrival, values))| {
                    let telemetry = DeviceTelemetry::from_kv(values);
                    telemetry.has_telemetry_fields().then_some((
                        *arrival,
                        CachedStatus {
                            telemetry,
                            source: *source,
                            observed_at: *observed_at,
                        },
                    ))
                })
                .max_by_key(|(arrival, _)| *arrival)
                .map(|(_, cached)| cached)
        };
        let mut last_good = self.last_good.lock().await;
        if let Some(local) = local {
            last_good.insert(device_key.to_owned(), local);
        } else {
            last_good.remove(device_key);
        }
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
        self.poll_with_cached_mqtt_only(device_key, false, None, None, None)
            .await
    }

    pub(crate) async fn poll_for_monitor(
        &self,
        device_key: &str,
        restore: Option<&crate::restore::OutputRestoreEvents>,
        scheduled: Option<(watch::Receiver<bool>, bool)>,
    ) -> CoordinatedStatus {
        self.poll_with_cached_mqtt_only(device_key, false, None, restore, scheduled)
            .await
    }

    pub(crate) async fn poll_through(
        &self,
        device_key: &str,
        cutoff: SourceEventCutoff,
    ) -> CoordinatedStatus {
        self.poll_with_cached_mqtt_only(device_key, false, Some(cutoff), None, None)
            .await
    }

    /// Drain currently cached MQTT telemetry without publishing a new Pecron
    /// read request or starting other transports. One-shot collection uses
    /// this between active retries so an asynchronous reply can complete the
    /// snapshot without causing an unnecessary additional cloud request.
    pub(crate) async fn poll_cached_mqtt(&self, device_key: &str) -> CoordinatedStatus {
        self.poll_with_cached_mqtt_only(device_key, true, None, None, None)
            .await
    }

    pub(crate) async fn poll_cached_mqtt_through(
        &self,
        device_key: &str,
        cutoff: SourceEventCutoff,
    ) -> CoordinatedStatus {
        self.poll_with_cached_mqtt_only(device_key, true, Some(cutoff), None, None)
            .await
    }

    async fn poll_with_cached_mqtt_only(
        &self,
        device_key: &str,
        cached_mqtt_only: bool,
        event_cutoff: Option<SourceEventCutoff>,
        restore: Option<&crate::restore::OutputRestoreEvents>,
        scheduled: Option<(watch::Receiver<bool>, bool)>,
    ) -> CoordinatedStatus {
        let keep_wifi_session = scheduled.as_ref().is_some_and(|(_, keep)| *keep);
        let mut scheduled_rest = scheduled
            .filter(|_| self.policy.mode.rest_only())
            .map(|(shutdown, _)| shutdown);
        let _poll = loop {
            let poll = self.poll_lock.lock().await;
            let Some(shutdown) = scheduled_rest.as_mut() else {
                break poll;
            };
            if *shutdown.borrow() || shutdown.has_changed().is_err() {
                break poll;
            }
            let remaining = self.rest_poll_delay(self.last_rest_poll.lock().await.get(device_key));
            if remaining.is_zero() {
                break poll;
            }
            // The outer tick can arrive before a REST-only request is due.
            // Release the poll lock while waiting so a manual poll can
            // return promptly, then recheck the budget on reacquisition.
            drop(poll);
            tokio::select! {
                _ = shutdown.wait_for(|stop| *stop) => {},
                _ = sleep(remaining) => {},
            }
        };
        let cycle_started = Instant::now();
        let tsl = self.tsl.snapshot();
        // Capture the previous-poll baseline before this pass records any
        // source responses. Delayed MQTT packets older than that baseline
        // stay alert-only even if the current release poll also receives a
        // settings-only local response.
        let prior_non_mqtt_order = self.latest_non_mqtt_observation_order(device_key).await;
        let mut outcomes: Vec<SourceOutcome> = Vec::new();
        let mut merged: Option<DeviceTelemetry> = None;
        let mut fresh_observations = Vec::new();
        // Keep unread MQTT deltas for event consumers independently of the
        // subset that is eligible to update the displayed status. A packet
        // can be newer than the last MQTT event yet arrive just before a
        // newer local response in the same poll; upstream processes that
        // MQTT event before the local response even though it must not win
        // display precedence.
        let mut mqtt_alert_packets = Vec::new();
        let mut primary_source = None;
        let mut primary_time = None;
        let mut local_has_telemetry = false;
        let mut mqtt_observed_at = None;
        let mut mqtt_has_telemetry = false;
        let mut mqtt_resync = None;
        let mut mqtt_ingress_resync = None;
        let mut mqtt_gap_generation = None;
        let mut fresh_partial_contribution = false;
        let mut rest_source = None;
        let mut ble_returned_data = false;
        let mut non_mqtt_observed_this_poll = false;
        // Keep the accumulated cloud snapshot separately from new packet
        // deltas. Upstream merges both into one shared device map; Rust needs
        // to apply this snapshot only as a last-priority fill after current
        // local/MQTT updates and the coordinator's last-good state.
        let mut mqtt_backfill: Option<SourceObservation> = None;

        let sources = self.sources.read().await.clone();
        let has_source = |kind| {
            self.policy.mode.allows(kind) && sources.iter().any(|source| source.kind() == kind)
        };
        let local_retry_window = if !cached_mqtt_only
            && self.local_multi_packet.load(Ordering::Relaxed)
            && has_source(TransportKind::Wifi)
            && !has_source(TransportKind::CloudMqtt)
        {
            self.policy.local_retry_window()
        } else {
            Duration::ZERO
        };
        // When Wi-Fi and BLE are both configured, a retry starts at BLE
        // again. With only Wi-Fi, its reader already owns the retry window.
        let retry_local_route = !local_retry_window.is_zero() && has_source(TransportKind::Ble);
        let local_retry_deadline = cycle_started + local_retry_window;
        let wifi_retry_window = if retry_local_route {
            Duration::ZERO
        } else {
            local_retry_window
        };
        let mut route = sources.iter();
        let mut is_local_retry = false;
        loop {
            let Some(source) = route.next() else {
                let remaining = local_retry_deadline.saturating_duration_since(Instant::now());
                if !retry_local_route || local_has_telemetry || remaining.is_zero() {
                    break;
                }
                sleep(self.policy.local_retry_interval.min(remaining)).await;
                route = sources.iter();
                ble_returned_data = false;
                is_local_retry = true;
                continue;
            };
            let kind = source.kind();
            if !self.policy.mode.allows(kind) {
                continue;
            }
            if cached_mqtt_only && kind != TransportKind::CloudMqtt {
                continue;
            }
            if kind == TransportKind::CloudRest {
                rest_source = Some(source);
                continue;
            }
            if ble_returned_data
                && kind != TransportKind::Ble
                && !(kind == TransportKind::CloudMqtt && !local_has_telemetry)
            {
                // Upstream treats any nonempty BLE response as a successful
                // short-circuit, including settings-only payloads. When BLE
                // has only settings, inspect the already-subscribed MQTT
                // cache to retain the shared telemetry map, but do not issue
                // a cloud read request. Any other active route is skipped.
                continue;
            }
            if kind == TransportKind::Wifi && local_has_telemetry {
                // BLE has higher priority; a valid BLE cycle makes another
                // local network read unnecessary for this poll.
                continue;
            }

            let (
                mut observation,
                mut packets,
                source_resync,
                source_ingress_resync,
                source_ingress_skipped_total,
                mut outcome,
            ) = self
                .read_source(
                    source.as_ref(),
                    device_key,
                    !cached_mqtt_only && !ble_returned_data,
                    event_cutoff,
                    (wifi_retry_window, keep_wifi_session),
                )
                .await;
            if kind == TransportKind::Ble
                && observation
                    .as_ref()
                    .is_some_and(|observation| observation.values.is_empty())
            {
                // Match upstream's truthy-map check: an empty BLE read did not
                // satisfy the local route and must fall through to Wi-Fi.
                observation = None;
                packets.clear();
                outcome.returned_data = false;
            }
            if kind == TransportKind::Ble
                && observation
                    .as_ref()
                    .is_some_and(|observation| !observation.values.is_empty())
            {
                // The upstream polling loop stops this device's route after
                // any nonempty BLE response, even when it contains settings
                // only or is too old to count as fresh telemetry. Keep this
                // decision separate from freshness and telemetry usefulness:
                // settings-only BLE may still inspect the passive MQTT cache,
                // but it must not start Wi-Fi, a Pecron MQTT read request, or
                // REST fallback.
                ble_returned_data = true;
            }
            if kind == TransportKind::CloudMqtt && source_resync.is_some() {
                mqtt_resync = source_resync;
                mqtt_gap_generation = self.observe_mqtt_gap_generation(device_key, true);
            }
            if kind == TransportKind::CloudMqtt {
                if let Some(gap) = source_ingress_resync {
                    if let Some((observed_gap, generation)) = self.observe_mqtt_ingress_generation(
                        device_key,
                        gap,
                        source_ingress_skipped_total,
                    ) {
                        mqtt_ingress_resync = Some(observed_gap);
                        mqtt_gap_generation = Some(generation);
                    }
                }
            }
            if kind == TransportKind::CloudMqtt {
                let latest_non_mqtt = self.latest_non_mqtt_observation_order(device_key).await;
                if source_resync.is_none() {
                    let unseen_packets = self.unseen_mqtt_packets(device_key, &packets, None).await;
                    // The MQTT cache exposes accumulated state, but each
                    // packet is a delta. Keep only unread deltas newer than
                    // the most recent local/REST observation, for both active
                    // reads and passive cache checks. Otherwise an active
                    // retry can promote an unchanged old cache value, or an
                    // old packet at the front of a fresh batch can overwrite
                    // a newer local field while a later partial packet makes
                    // the batch's aggregate timestamp look new.
                    // An ingress gap makes MQTT continuity uncertain, but it
                    // does not make a callback that predates a published
                    // local sample safe to display. Keep every unseen event
                    // below for alert processing, while applying the same
                    // local/REST display baseline during normal operation and
                    // after a gap. A genuinely post-gap packet newer than the
                    // local baseline remains eligible as usual.
                    let eligible_packets = self
                        .unseen_mqtt_packets(device_key, &packets, latest_non_mqtt)
                        .await;
                    for unseen in unseen_packets {
                        let arrived_after_coordinator_start = unseen.0.arrival_id == 0
                            || unseen.0.arrival_id > self.mqtt_start_arrival_id;
                        let eligible_for_display =
                            eligible_packets
                                .iter()
                                .any(|(candidate, _, candidate_sequence)| {
                                    candidate.observed_at == unseen.0.observed_at
                                        && candidate.arrival_id == unseen.0.arrival_id
                                        && candidate_sequence == &unseen.2
                                });
                        if !eligible_for_display && !arrived_after_coordinator_start {
                            // A pre-poll MQTT packet that only contributes
                            // cache backfill behind an already known local
                            // baseline is not a fresh callback for this
                            // collection. A genuinely new callback remains an
                            // event even when local telemetry wins display
                            // precedence or the consumer releases it later.
                            match unseen.2 {
                                Some(sequence) => {
                                    self.is_new_mqtt_sequence(device_key, sequence).await;
                                }
                                None => {
                                    self.is_new_observation(
                                        device_key,
                                        TransportKind::CloudMqtt,
                                        &unseen.0,
                                    )
                                    .await;
                                }
                            }
                            continue;
                        }
                        mqtt_alert_packets.push((unseen, eligible_for_display));
                    }
                    let delta_observation = self.merge_mqtt_packet_deltas(&eligible_packets);
                    if let Some(delta_observation) = delta_observation {
                        if latest_non_mqtt.is_some() {
                            // A known local/REST baseline needs packet-delta
                            // merging so fields accumulated before that
                            // baseline cannot override it. Preserve the full
                            // accumulated view separately so older MQTT
                            // fields can still fill gaps after local and new
                            // delta data have been merged.
                            mqtt_backfill = observation.clone();
                            observation = Some(delta_observation);
                        }
                        packets = eligible_packets;
                    } else if latest_non_mqtt.is_some() {
                        if non_mqtt_observed_this_poll {
                            // A fresh local settings/partial packet updates
                            // upstream's shared map without clearing other
                            // fields. Retain this accumulated MQTT view as a
                            // missing-field backfill for this poll, but never
                            // replay its packet provenance or let it replace
                            // current or previously retained local values.
                            if let Some(cached) = observation.as_ref() {
                                mqtt_observed_at = Some(cached.observed_at);
                                mqtt_has_telemetry = cached.telemetry().has_telemetry_fields();
                            }
                            mqtt_backfill = observation.take();
                            packets.clear();
                            outcome.returned_data = false;
                        } else {
                            // No local packet arrived in this pass. Do not
                            // turn an unchanged accumulated cache value into
                            // a new primary source on a later retry.
                            if let Some(cached) = observation.as_ref() {
                                mqtt_observed_at = Some(cached.observed_at);
                                mqtt_has_telemetry = cached.telemetry().has_telemetry_fields();
                            }
                            observation = None;
                            packets.clear();
                            outcome.returned_data = false;
                        }
                    } else {
                        // With no non-MQTT baseline, the source's accumulated
                        // MQTT snapshot supplies fields from earlier packets
                        // that are still part of current cloud state. Keep it
                        // for status, while deduplicating old packet
                        // provenance.
                        packets.clear();
                    }
                } else if observation.as_ref().is_some_and(|observation| {
                    latest_non_mqtt.is_some_and(|order| {
                        (observation.observed_at, observation.arrival_id) <= order
                    })
                }) {
                    // A resynchronization snapshot remains a full-state
                    // recovery boundary, so its accumulated payload cannot
                    // be reduced to deltas. Still reject it when the entire
                    // snapshot predates the last non-MQTT observation.
                    observation = None;
                    packets.clear();
                    outcome.returned_data = false;
                }
            }
            if let Some(prior) = outcomes.iter_mut().find(|prior| prior.source == kind) {
                prior.returned_data |= outcome.returned_data;
                prior.failed |= outcome.failed;
                prior.timed_out |= outcome.timed_out;
                prior.attempts = prior.attempts.saturating_add(outcome.attempts);
            } else {
                outcomes.push(outcome);
            }
            if let Some(observation) = observation {
                let now = Instant::now();
                let age = now.saturating_duration_since(observation.observed_at);
                let fresh = age <= self.policy.stale_after
                    && (kind != TransportKind::CloudMqtt || age <= self.policy.mqtt_freshness);
                let telemetry = observation.telemetry();
                if kind == TransportKind::CloudMqtt {
                    mqtt_observed_at = Some(observation.observed_at);
                    mqtt_has_telemetry = telemetry.has_telemetry_fields();
                    if let Some(backfill) = &mqtt_backfill {
                        mqtt_observed_at = Some(
                            mqtt_observed_at
                                .unwrap_or(backfill.observed_at)
                                .max(backfill.observed_at),
                        );
                        mqtt_has_telemetry |= backfill.telemetry().has_telemetry_fields();
                    }
                }
                if fresh {
                    let useful = telemetry.has_telemetry_fields();
                    if source_resync.is_none() && kind != TransportKind::CloudMqtt {
                        for (packet, accumulated, sequence) in packets {
                            let packet_age = now.saturating_duration_since(packet.observed_at);
                            let packet_fresh = packet_age <= self.policy.stale_after
                                && (kind != TransportKind::CloudMqtt
                                    || packet_age <= self.policy.mqtt_freshness);
                            let is_new = match (kind, sequence) {
                                (TransportKind::CloudMqtt, Some(sequence)) => {
                                    self.is_new_mqtt_sequence(device_key, sequence).await
                                }
                                _ => self.is_new_observation(device_key, kind, &packet).await,
                            };
                            if packet_fresh && is_new {
                                let observed = FreshTelemetryObservation {
                                    source: kind,
                                    telemetry: packet.telemetry(),
                                    accumulated_telemetry: accumulated
                                        .as_ref()
                                        .map(SourceObservation::telemetry),
                                    mqtt_field_versions: None,
                                    mqtt_sequence: sequence,
                                    observed_at: packet.observed_at,
                                    observed_at_unix_nanos: packet.observed_at_unix_nanos,
                                    local_time: packet.local_time.clone(),
                                    arrival_id: packet.arrival_id,
                                    alert_only: false,
                                };
                                if let Some(restore) = restore {
                                    restore.observe_poll_packet(device_key, &observed);
                                }
                                fresh_observations.push(observed);
                            }
                        }
                    }
                    if kind == TransportKind::CloudMqtt || kind.is_local() {
                        fresh_partial_contribution = true;
                    }
                    if kind.is_local() {
                        non_mqtt_observed_this_poll = true;
                    }
                    if kind.is_local() && useful {
                        local_has_telemetry = true;
                    }
                    if useful && primary_source.is_none() {
                        primary_source = Some(kind);
                        primary_time = Some(observation.observed_at);
                    }
                    merged = Some(match merged {
                        Some(ref current) if is_local_retry => {
                            current.merge_partial_with_tsl(&telemetry, &tsl.properties)
                        }
                        Some(ref current) => current.fill_missing_from(&telemetry),
                        None => telemetry,
                    });
                }
            }
        }

        // Record a discontinuity before a possible REST request can suspend
        // this poll. A host may cancel the public poll future while REST is
        // pending; the persistent epoch must survive that cancellation.
        mqtt_gap_generation =
            mqtt_gap_generation.or_else(|| self.current_mqtt_gap_generation(device_key));

        let mqtt_backfill = mqtt_backfill.filter(|observation| {
            let age = Instant::now().saturating_duration_since(observation.observed_at);
            age <= self.policy.stale_after && age <= self.policy.mqtt_freshness
        });

        // REST is a request source, and is deliberately considered only after
        // local results, MQTT cache freshness, and fields completed by merging
        // current deltas with fresh retained state are known.
        if let Some(source) = rest_source {
            let now = Instant::now();
            let cached = self.last_good.lock().await.get(device_key).cloned();
            let cached = cached.filter(|cached| {
                let age = now.saturating_duration_since(cached.observed_at);
                age <= self.policy.stale_after
                    && (cached.source != TransportKind::CloudMqtt
                        || age <= self.policy.mqtt_freshness)
            });
            let mut rest_candidate = match (cached, merged.as_ref()) {
                (Some(cached), Some(current)) => Some(
                    cached
                        .telemetry
                        .merge_partial_with_tsl(current, &tsl.properties),
                ),
                (Some(cached), None) => Some(cached.telemetry),
                (None, Some(current)) => Some(current.clone()),
                (None, None) => None,
            };
            if let Some(backfill) = mqtt_backfill.as_ref() {
                rest_candidate = Some(match rest_candidate.take() {
                    Some(candidate) => {
                        candidate.fill_missing_from_with_tsl(&backfill.telemetry(), &tsl.properties)
                    }
                    None => backfill.telemetry(),
                });
            }
            let retained_status_is_usable = rest_candidate
                .as_ref()
                .is_some_and(DeviceTelemetry::has_telemetry_fields);
            let mqtt_needs_rest = !retained_status_is_usable
                && mqtt_observed_at.is_none_or(|last_update| {
                    let age = now.saturating_duration_since(last_update);
                    !mqtt_has_telemetry
                        || should_fetch_rest(
                            Some(Duration::ZERO),
                            age,
                            self.policy.mqtt_freshness,
                            false,
                        )
                });
            let need_rest = self.policy.mode.rest_only()
                || (!ble_returned_data && !local_has_telemetry && mqtt_needs_rest);
            let shutting_down = scheduled_rest
                .as_ref()
                .is_some_and(|shutdown| *shutdown.borrow() || shutdown.has_changed().is_err());
            if need_rest && !shutting_down && self.rest_poll_ready(device_key).await {
                let (observation, packets, _resync, _ingress_resync, _ingress_total, outcome) =
                    self.read_source(
                        source.as_ref(),
                        device_key,
                        !cached_mqtt_only,
                        None,
                        (Duration::ZERO, false),
                    )
                    .await;
                outcomes.push(outcome);
                if let Some(observation) = observation {
                    let age = Instant::now().saturating_duration_since(observation.observed_at);
                    if age <= self.policy.stale_after {
                        let telemetry = observation.telemetry();
                        let now = Instant::now();
                        for (packet, accumulated, _sequence) in packets {
                            let is_new = self
                                .is_new_observation(device_key, TransportKind::CloudRest, &packet)
                                .await;
                            if now.saturating_duration_since(packet.observed_at)
                                <= self.policy.stale_after
                                && is_new
                            {
                                let observed = FreshTelemetryObservation {
                                    source: TransportKind::CloudRest,
                                    telemetry: packet.telemetry(),
                                    accumulated_telemetry: accumulated
                                        .as_ref()
                                        .map(SourceObservation::telemetry),
                                    mqtt_field_versions: None,
                                    mqtt_sequence: None,
                                    observed_at: packet.observed_at,
                                    observed_at_unix_nanos: packet.observed_at_unix_nanos,
                                    local_time: packet.local_time.clone(),
                                    arrival_id: packet.arrival_id,
                                    alert_only: false,
                                };
                                if let Some(restore) = restore {
                                    restore.observe_poll_packet(device_key, &observed);
                                }
                                fresh_observations.push(observed);
                            }
                        }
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

        // MQTT event delivery and display selection intentionally have
        // different freshness rules. In particular, do not lose an unread
        // event merely because a local response later in this poll is the
        // better display sample. Sequence identity still advances for stale
        // packets, matching the existing source packet cursor behavior, but
        // only fresh packet events enter managed provenance.
        for ((packet, accumulated, sequence), eligible_for_display) in mqtt_alert_packets {
            let now = Instant::now();
            let packet_age = now.saturating_duration_since(packet.observed_at);
            let packet_fresh =
                packet_age <= self.policy.stale_after && packet_age <= self.policy.mqtt_freshness;
            let is_new = match sequence {
                Some(sequence) => self.is_new_mqtt_sequence(device_key, sequence).await,
                None => {
                    self.is_new_observation(device_key, TransportKind::CloudMqtt, &packet)
                        .await
                }
            };
            if packet_fresh && is_new {
                fresh_observations.push(FreshTelemetryObservation {
                    source: TransportKind::CloudMqtt,
                    telemetry: packet.telemetry(),
                    accumulated_telemetry: accumulated.as_ref().map(SourceObservation::telemetry),
                    mqtt_field_versions: accumulated
                        .as_ref()
                        .map(|observation| observation.mqtt_field_versions.clone()),
                    mqtt_sequence: sequence,
                    observed_at: packet.observed_at,
                    observed_at_unix_nanos: packet.observed_at_unix_nanos,
                    local_time: packet.local_time.clone(),
                    arrival_id: packet.arrival_id,
                    // Delayed events behind an already published local
                    // snapshot are for alert replay only. Keeping them out of
                    // the general freshness stream protects HA and managed
                    // rule/SOC consumers from older cross-poll deltas.
                    alert_only: !eligible_for_display
                        && prior_non_mqtt_order
                            .is_some_and(|order| (packet.observed_at, packet.arrival_id) <= order),
                });
            }
        }

        // Cloud MQTT is often already cached when this poll reads it. Apply
        // its receive timestamp relative to the newer local observation so an
        // older cloud host packet cannot overwrite fresh local overall SOC.
        // `sort_by_key` is stable, preserving per-source retry order when
        // observations share a timestamp.
        fresh_observations
            .sort_by_key(|observation| (observation.observed_at, observation.arrival_id));

        if let (Some(source), Some(observed_at)) = (primary_source, primary_time) {
            if let Some(telemetry) = merged.take() {
                let mut cache = self.last_good.lock().await;
                let telemetry = if source == TransportKind::CloudMqtt || mqtt_backfill.is_some() {
                    cache
                        .get(device_key)
                        .filter(|cached| {
                            Instant::now().saturating_duration_since(cached.observed_at)
                                <= self.policy.stale_after
                        })
                        .map(|cached| {
                            cached
                                .telemetry
                                .merge_partial_with_tsl(&telemetry, &tsl.properties)
                        })
                        .unwrap_or(telemetry)
                } else {
                    telemetry
                };
                let telemetry = mqtt_backfill
                    .as_ref()
                    .map(|backfill| {
                        telemetry.fill_missing_from_with_tsl(&backfill.telemetry(), &tsl.properties)
                    })
                    .unwrap_or(telemetry);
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
                    fresh_observations,
                    primary_source: Some(source),
                    quality: Some(TelemetryQuality::Telemetry),
                    observed_at: Some(observed_at),
                    outcomes,
                    cloud_availability: self.cloud_availability(device_key).await,
                    mqtt_resync,
                    mqtt_ingress_resync,
                    mqtt_gap_generation,
                };
            }
        }

        if let Some(telemetry) = merged.take() {
            if let Some(cached) = self.last_good.lock().await.get(device_key).cloned() {
                let age = Instant::now().saturating_duration_since(cached.observed_at);
                let combined = if fresh_partial_contribution {
                    cached
                        .telemetry
                        .merge_partial_with_tsl(&telemetry, &tsl.properties)
                } else {
                    cached.telemetry.fill_missing_from(&telemetry)
                };
                let combined = mqtt_backfill
                    .as_ref()
                    .map(|backfill| {
                        combined.fill_missing_from_with_tsl(&backfill.telemetry(), &tsl.properties)
                    })
                    .unwrap_or(combined);
                return CoordinatedStatus {
                    telemetry: Some(combined),
                    fresh_observations,
                    primary_source: Some(cached.source),
                    quality: Some(if age <= self.policy.stale_after {
                        TelemetryQuality::Partial
                    } else {
                        TelemetryQuality::Stale
                    }),
                    observed_at: Some(cached.observed_at),
                    outcomes,
                    cloud_availability: self.cloud_availability(device_key).await,
                    mqtt_resync,
                    mqtt_ingress_resync,
                    mqtt_gap_generation,
                };
            }
            let telemetry = mqtt_backfill
                .as_ref()
                .map(|backfill| {
                    telemetry.fill_missing_from_with_tsl(&backfill.telemetry(), &tsl.properties)
                })
                .unwrap_or(telemetry);
            if telemetry.has_telemetry_fields() && primary_source.is_none() {
                if let Some(backfill) = &mqtt_backfill {
                    let observed_at = backfill.observed_at;
                    let mut cache = self.last_good.lock().await;
                    cache.insert(
                        device_key.to_owned(),
                        CachedStatus {
                            telemetry: telemetry.clone(),
                            source: TransportKind::CloudMqtt,
                            observed_at,
                        },
                    );
                    return CoordinatedStatus {
                        telemetry: Some(telemetry),
                        fresh_observations,
                        primary_source: Some(TransportKind::CloudMqtt),
                        quality: Some(TelemetryQuality::Telemetry),
                        observed_at: Some(observed_at),
                        outcomes,
                        cloud_availability: self.cloud_availability(device_key).await,
                        mqtt_resync,
                        mqtt_ingress_resync,
                        mqtt_gap_generation,
                    };
                }
            }
            return CoordinatedStatus {
                telemetry: Some(telemetry),
                fresh_observations,
                primary_source: None,
                quality: Some(TelemetryQuality::Partial),
                observed_at: None,
                outcomes,
                cloud_availability: self.cloud_availability(device_key).await,
                mqtt_resync,
                mqtt_ingress_resync,
                mqtt_gap_generation,
            };
        }

        let cached = self.last_good.lock().await.get(device_key).cloned();
        if let Some(cached) = cached {
            let age = Instant::now().saturating_duration_since(cached.observed_at);
            return CoordinatedStatus {
                telemetry: Some(cached.telemetry),
                fresh_observations,
                primary_source: Some(cached.source),
                quality: Some(if age <= self.policy.stale_after {
                    TelemetryQuality::Telemetry
                } else {
                    TelemetryQuality::Stale
                }),
                observed_at: Some(cached.observed_at),
                outcomes,
                cloud_availability: self.cloud_availability(device_key).await,
                mqtt_resync,
                mqtt_ingress_resync,
                mqtt_gap_generation,
            };
        }

        CoordinatedStatus {
            telemetry: None,
            fresh_observations,
            primary_source: None,
            quality: None,
            observed_at: None,
            outcomes,
            cloud_availability: self.cloud_availability(device_key).await,
            mqtt_resync,
            mqtt_ingress_resync,
            mqtt_gap_generation,
        }
    }

    async fn rest_poll_ready(&self, device_key: &str) -> bool {
        let mut last_polls = self.last_rest_poll.lock().await;
        if !self.rest_poll_delay(last_polls.get(device_key)).is_zero() {
            return false;
        }
        last_polls.insert(device_key.to_owned(), Instant::now());
        true
    }

    fn rest_poll_delay(&self, last: Option<&Instant>) -> Duration {
        last.map_or(Duration::ZERO, |last| {
            self.policy
                .poll_interval
                .max(MIN_CLOUD_POLL_INTERVAL)
                .saturating_sub(last.elapsed())
        })
    }

    async fn is_new_observation(
        &self,
        device_key: &str,
        kind: TransportKind,
        observation: &SourceObservation,
    ) -> bool {
        let key = (device_key.to_owned(), kind);
        let mut last_observations = self.last_observations.lock().await;
        let unchanged =
            last_observations
                .get(&key)
                .is_some_and(|(observed_at, arrival_id, values)| {
                    *observed_at == observation.observed_at
                        && *arrival_id == observation.arrival_id
                        && values == &observation.values
                });
        if unchanged {
            return false;
        }
        last_observations.insert(
            key,
            (
                observation.observed_at,
                observation.arrival_id,
                observation.values.clone(),
            ),
        );
        true
    }

    async fn unseen_mqtt_packets(
        &self,
        device_key: &str,
        packets: &[(SourceObservation, Option<SourceObservation>, Option<u64>)],
        newer_than: Option<(Instant, u64)>,
    ) -> Vec<(SourceObservation, Option<SourceObservation>, Option<u64>)> {
        let last_sequence = self
            .last_mqtt_sequences
            .lock()
            .await
            .get(device_key)
            .copied();
        let key = (device_key.to_owned(), TransportKind::CloudMqtt);
        let last_observation = self.last_observations.lock().await.get(&key).cloned();
        packets
            .iter()
            .filter(|(packet, _, sequence)| {
                newer_than.is_none_or(|order| (packet.observed_at, packet.arrival_id) > order)
                    && match sequence {
                        Some(sequence) => last_sequence.is_none_or(|last| *sequence > last),
                        None => last_observation.as_ref().is_none_or(
                            |(observed_at, arrival_id, values)| {
                                *observed_at != packet.observed_at
                                    || *arrival_id != packet.arrival_id
                                    || values != &packet.values
                            },
                        ),
                    }
            })
            .cloned()
            .collect()
    }

    fn merge_mqtt_packet_deltas(
        &self,
        packets: &[(SourceObservation, Option<SourceObservation>, Option<u64>)],
    ) -> Option<SourceObservation> {
        let mut latest = None;
        let tsl = self.tsl.snapshot();
        let mut merged: Option<DeviceTelemetry> = None;
        for (packet, _, _) in packets {
            let update = packet.telemetry();
            merged = Some(match merged {
                Some(current) => current.merge_partial_with_tsl(&update, &tsl.properties),
                None => update,
            });
            latest = Some(packet.clone());
        }
        let mut observation = latest?;
        let telemetry = merged?;
        observation.values = telemetry.raw.clone();
        observation.normalized_telemetry = Some(telemetry);
        Some(observation)
    }

    async fn latest_non_mqtt_observation_order(&self, device_key: &str) -> Option<(Instant, u64)> {
        self.last_observations
            .lock()
            .await
            .iter()
            .filter(|((key, kind), _)| key == device_key && *kind != TransportKind::CloudMqtt)
            .map(|(_, (observed_at, arrival_id, _))| (*observed_at, *arrival_id))
            .max()
    }

    async fn is_new_mqtt_sequence(&self, device_key: &str, sequence: u64) -> bool {
        let mut last_sequences = self.last_mqtt_sequences.lock().await;
        if last_sequences
            .get(device_key)
            .is_some_and(|last| sequence <= *last)
        {
            return false;
        }
        last_sequences.insert(device_key.to_owned(), sequence);
        true
    }

    fn observe_mqtt_ingress_generation(
        &self,
        device_key: &str,
        gap: MqttIngressResync,
        cumulative_total: Option<u64>,
    ) -> Option<(MqttIngressResync, u64)> {
        let mut generations = self
            .last_mqtt_ingress_generations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let previous = generations.get(device_key).copied();
        if previous.is_some_and(|(last_generation, _)| gap.generation <= last_generation) {
            return None;
        }
        let skipped_events = cumulative_total.map_or(gap.skipped_events, |total| {
            total.saturating_sub(previous.and_then(|(_, last_total)| last_total).unwrap_or(0))
        });
        // Commit the durable gap epoch before advancing the one-shot source
        // cursor. Cancellation after this method returns can never consume a
        // marker without leaving the epoch available to later polls.
        let gap_generation = self
            .observe_mqtt_gap_generation(device_key, true)
            .unwrap_or_default();
        generations.insert(device_key.to_owned(), (gap.generation, cumulative_total));
        Some((
            MqttIngressResync {
                generation: gap.generation,
                skipped_events,
            },
            gap_generation,
        ))
    }

    fn observe_mqtt_gap_generation(&self, device_key: &str, new_gap: bool) -> Option<u64> {
        let mut generations = self
            .mqtt_gap_generations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let generation = generations.entry(device_key.to_owned()).or_default();
        if new_gap {
            *generation = generation.saturating_add(1);
        }
        (*generation > 0).then_some(*generation)
    }

    fn current_mqtt_gap_generation(&self, device_key: &str) -> Option<u64> {
        self.mqtt_gap_generations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(device_key)
            .copied()
            .filter(|generation| *generation > 0)
    }

    async fn read_source(
        &self,
        source: &dyn StatusSource,
        device_key: &str,
        request_mqtt: bool,
        event_cutoff: Option<SourceEventCutoff>,
        (wifi_retry_window, keep_wifi_session): (Duration, bool),
    ) -> (
        Option<SourceObservation>,
        Vec<(SourceObservation, Option<SourceObservation>, Option<u64>)>,
        Option<MqttStatusResync>,
        Option<MqttIngressResync>,
        Option<u64>,
        SourceOutcome,
    ) {
        let kind = source.kind();
        let tsl = self.tsl.snapshot();
        let multi_packet_wifi = kind == TransportKind::Wifi && !wifi_retry_window.is_zero();
        let retry_window = if multi_packet_wifi {
            wifi_retry_window
        } else {
            Duration::ZERO
        };
        let deadline = Instant::now() + retry_window;
        let mut attempts = 0_u16;
        let mut timed_out = false;
        let mut failed = false;
        let mut accumulated: Option<DeviceTelemetry> = None;
        let mut best_observation = None;
        let mut packets = Vec::new();
        let mut resync = None;
        let mut ingress_resync = None;
        let mut ingress_skipped_events_total = None;
        loop {
            attempts = attempts.saturating_add(1);
            let timeout_duration = source
                .read_timeout(self.policy.timeout_for(kind))
                .max(Duration::from_millis(1));
            let response = if kind == TransportKind::Wifi {
                // Wi-Fi must own the whole connect/request/read/close window.
                // Splitting these calls permits a control write (or another
                // poll) to enter the same device session between connect and
                // the status command. The inner method retains independent
                // connect and read budgets; this outer deadline also bounds
                // waiting for the device session gate and discovery.
                let connect_timeout = self.policy.connect_timeout_for(kind);
                let operation_timeout = connect_timeout
                    .saturating_add(timeout_duration)
                    .max(Duration::from_millis(1));
                timeout(
                    operation_timeout,
                    source.read_scheduled_status(
                        device_key,
                        connect_timeout,
                        timeout_duration,
                        keep_wifi_session,
                    ),
                )
                .await
            } else {
                match timeout(
                    self.policy.connect_timeout_for(kind),
                    source.ensure_connected(device_key),
                )
                .await
                {
                    Ok(Ok(())) => {
                        if kind == TransportKind::CloudMqtt && request_mqtt {
                            match timeout(timeout_duration, source.request_status(device_key)).await
                            {
                                Ok(Ok(())) => {}
                                Ok(Err(_)) => failed = true,
                                Err(_) => timed_out = true,
                            }
                        }
                        timeout(timeout_duration, async {
                            match event_cutoff {
                                Some(cutoff) if kind == TransportKind::CloudMqtt => {
                                    source
                                        .read_status_with_packets_at_cutoff(device_key, cutoff)
                                        .await
                                }
                                _ => source.read_status_with_packets(device_key).await,
                            }
                        })
                        .await
                        .map(|response| response.map_err(StatusReadError::Read))
                    }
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
            };
            let mut useful = false;
            match response {
                Ok(Ok(Some(read))) => {
                    let MqttStatusRead {
                        mut observation,
                        packets: source_packets,
                        accumulated_packets,
                        packet_sequences,
                        resync: mut source_resync,
                        ingress_resync: mut source_ingress_resync,
                        ingress_resync_arrival_id,
                        ingress_resync_observed_at,
                        ingress_skipped_events_total: mut source_ingress_skipped_events_total,
                    } = read;
                    let mut source_packets = source_packets
                        .into_iter()
                        .enumerate()
                        .filter_map(|(index, packet)| {
                            let eligible = event_cutoff.is_none_or(|cutoff| {
                                packet.observed_at <= cutoff.observed_at
                                    && packet.arrival_id <= cutoff.arrival_id
                            });
                            eligible.then(|| {
                                (
                                    packet,
                                    accumulated_packets.get(index).cloned(),
                                    packet_sequences.get(index).copied(),
                                )
                            })
                        })
                        .collect::<Vec<_>>();
                    if let Some(cutoff) = event_cutoff {
                        let ingress_is_late = source_ingress_resync.is_some()
                            && (ingress_resync_observed_at
                                .is_some_and(|observed_at| observed_at > cutoff.observed_at)
                                || ingress_resync_arrival_id
                                    .is_some_and(|arrival_id| arrival_id > cutoff.arrival_id));
                        if ingress_is_late {
                            source_ingress_resync = None;
                            source_ingress_skipped_events_total = None;
                        }
                        if source_resync.is_some() && source_packets.is_empty() {
                            source_resync = None;
                        }
                        if observation.as_ref().is_some_and(|observation| {
                            observation.observed_at > cutoff.observed_at
                                || observation.arrival_id > cutoff.arrival_id
                        }) {
                            observation = source_packets
                                .last()
                                .and_then(|(_, accumulated, _)| accumulated.clone())
                                .or_else(|| {
                                    source_packets.last().map(|(packet, _, _)| packet.clone())
                                });
                        }
                        if observation.is_none() && source_resync.is_some() {
                            source_resync = None;
                        }
                    }
                    resync = source_resync;
                    ingress_resync = source_ingress_resync;
                    ingress_skipped_events_total = source_ingress_skipped_events_total;
                    packets.append(&mut source_packets);
                    if let Some(observation) = observation {
                        let telemetry = observation.telemetry();
                        useful = telemetry.has_telemetry_fields();
                        accumulated = Some(match accumulated {
                            Some(ref old) => {
                                old.merge_partial_with_tsl(&telemetry, &tsl.properties)
                            }
                            None => telemetry,
                        });
                        best_observation = Some(observation);
                    }
                }
                Ok(Ok(None)) => {}
                Ok(Err(error)) if error.is_timeout() => timed_out = true,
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
            observation.values = telemetry.raw.clone();
            observation.normalized_telemetry = Some(telemetry);
        }
        let returned_data = best_observation.is_some();
        (
            best_observation,
            packets,
            resync,
            ingress_resync,
            ingress_skipped_events_total,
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
