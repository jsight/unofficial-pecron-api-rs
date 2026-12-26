//! Encrypted Pecron BLE transport.
//!
//! The protocol client is separated from GATT I/O through [`BleBackend`] and
//! [`BleGattConnection`]. This keeps discovery, TTLV, encryption, retry and
//! control behavior testable without a Bluetooth adapter. The default backend
//! uses `btleplug`; the operating system owns ATT MTU negotiation because
//! `btleplug` does not expose a cross-platform MTU request API.

use std::{
    collections::{BTreeSet, HashMap},
    fmt,
    future::Future,
    ops::{Deref, DerefMut},
    pin::Pin,
    sync::{Arc, Weak},
    time::Duration,
};

use aes::Aes128;
use async_trait::async_trait;
use cbc::{Decryptor, Encryptor};
use cipher::{BlockDecryptMut, BlockEncryptMut, KeyIvInit, block_padding::Pkcs7};
use futures_util::StreamExt;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use tokio::{
    runtime::Handle,
    sync::{Mutex, MutexGuard, OwnedMutexGuard},
    task::JoinHandle,
    time::{Instant, timeout},
};
use uuid::Uuid;

use crate::{
    PecronError, Result, TslProperty,
    protocol::{self, TtlvField, TtlvValue},
};

use super::tcp::{
    AuthKey, ControlValue, LOCAL_WRITE_RESULT_COMMAND, LOCAL_WRITE_RESULT_TIMEOUT,
    validate_local_control,
};

/// One encrypted connection shared by a managed device's status and controls.
#[derive(Clone)]
pub struct BleDeviceSession {
    state: Arc<Mutex<BleSessionState>>,
    pub(crate) status_timeout: Duration,
}

struct BleSessionState {
    transport: BleTransport,
    interrupted: bool,
}

impl BleDeviceSession {
    pub fn new(transport: BleTransport) -> Self {
        let status_timeout = transport.status_read_timeout_bound();
        Self {
            state: Arc::new(Mutex::new(BleSessionState {
                transport,
                interrupted: false,
            })),
            status_timeout,
        }
    }

    pub(crate) async fn operation(&self) -> BleOperation<'_> {
        let mut state = self.state.lock().await;
        if state.interrupted {
            // Never interpret an indication left behind by a cancelled read
            // or write as the response to the next operation.
            state.transport.disconnect().await;
        }
        state.interrupted = true;
        BleOperation(state)
    }
}

pub(crate) struct BleOperation<'a>(MutexGuard<'a, BleSessionState>);

impl BleOperation<'_> {
    pub(crate) fn complete(mut self) {
        self.0.interrupted = false;
    }
}

impl Deref for BleOperation<'_> {
    type Target = BleTransport;

    fn deref(&self) -> &Self::Target {
        &self.0.transport
    }
}

impl DerefMut for BleOperation<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0.transport
    }
}

/// BLE advertisement names used by the upstream Pecron monitor.
pub const BLE_DEVICE_PREFIX: &str = "QUEC_BLE";
const DEFAULT_DISCOVERY_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_CONNECTION_TIMEOUT: Duration = Duration::from_secs(15);
const DEFAULT_GATT_TIMEOUT: Duration = Duration::from_secs(5);
const BLE_LINK_CLEANUP_TIMEOUT: Duration = DEFAULT_GATT_TIMEOUT.saturating_mul(2);
const DEFAULT_CHALLENGE_TIMEOUT: Duration = Duration::from_secs(3);
const DEFAULT_STATUS_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_CONTROL_INDICATION_TIMEOUT: Duration = LOCAL_WRITE_RESULT_TIMEOUT;
const DEFAULT_REQUESTED_MTU: u16 = 256;
const MINIMUM_LOGIN_MTU: u16 = 80;
const MAX_INDICATION_BYTES: usize = 256 * 1024;
const MAX_STATUS_PACKETS: usize = 32;

/// A discovered BLE device.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BleAdvertisement {
    pub address: String,
    pub name: String,
    pub rssi: Option<i16>,
}

impl BleAdvertisement {
    fn is_pecron(&self) -> bool {
        self.name
            .get(..BLE_DEVICE_PREFIX.len())
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(BLE_DEVICE_PREFIX))
    }
}

/// Characteristics to use when a device exposes multiple candidate GATT
/// endpoints. UUIDs are optional; automatic selection prefers a write
/// characteristic paired with an indicated characteristic in the same service.
#[derive(Debug, Clone, Default)]
pub struct BleGattSelection {
    pub write_characteristic_uuid: Option<String>,
    pub indication_characteristic_uuid: Option<String>,
}

/// BLE connection timings and collection bounds.
#[derive(Debug, Clone)]
pub struct BleTransportConfig {
    pub discovery_timeout: Duration,
    pub connection_timeout: Duration,
    pub gatt_timeout: Duration,
    pub requested_mtu: u16,
    pub challenge_timeout: Duration,
    pub challenge_quiet_timeout: Duration,
    pub status_timeout: Duration,
    pub status_quiet_timeout: Duration,
    pub control_indication_timeout: Duration,
    pub retry_delay: Duration,
    pub control_settle_delay: Duration,
    pub max_indication_bytes: usize,
    pub max_status_packets: usize,
    pub gatt: BleGattSelection,
}

impl Default for BleTransportConfig {
    fn default() -> Self {
        Self {
            discovery_timeout: DEFAULT_DISCOVERY_TIMEOUT,
            connection_timeout: DEFAULT_CONNECTION_TIMEOUT,
            gatt_timeout: DEFAULT_GATT_TIMEOUT,
            requested_mtu: DEFAULT_REQUESTED_MTU,
            challenge_timeout: DEFAULT_CHALLENGE_TIMEOUT,
            challenge_quiet_timeout: DEFAULT_CHALLENGE_TIMEOUT,
            status_timeout: DEFAULT_STATUS_TIMEOUT,
            status_quiet_timeout: DEFAULT_STATUS_TIMEOUT,
            control_indication_timeout: DEFAULT_CONTROL_INDICATION_TIMEOUT,
            retry_delay: Duration::from_millis(250),
            control_settle_delay: Duration::from_millis(500),
            max_indication_bytes: MAX_INDICATION_BYTES,
            max_status_packets: MAX_STATUS_PACKETS,
            gatt: BleGattSelection::default(),
        }
    }
}

/// Injectable BLE adapter boundary for deterministic tests and alternate
/// platform backends.
#[async_trait]
pub trait BleBackend: Send + Sync {
    async fn scan(&self, duration: Duration) -> Result<Vec<BleAdvertisement>>;

    async fn connect(
        &self,
        address: &str,
        selection: &BleGattSelection,
    ) -> Result<Box<dyn BleGattConnection>>;
}

/// Connected GATT session used by the protocol client.
#[async_trait]
pub trait BleGattConnection: Send {
    /// Ask the platform to use a larger ATT MTU when supported. `None` means
    /// the platform manages negotiation and does not report its result.
    async fn request_mtu(&mut self, mtu: u16) -> Result<Option<u16>>;
    async fn enable_indications(&mut self) -> Result<()>;
    async fn write(&mut self, value: &[u8]) -> Result<()>;
    async fn next_indication(&mut self) -> Result<Option<Vec<u8>>>;
    async fn disconnect(&mut self) -> Result<()>;
}

struct BleSessionGuard<'a>(&'a mut BleTransport, bool);

impl Drop for BleSessionGuard<'_> {
    fn drop(&mut self) {
        if !self.1 {
            self.0.start_disconnect();
        }
    }
}

/// Scan using the system `btleplug` adapter and return Pecron advertisements.
pub async fn scan_ble_devices(timeout: Duration) -> Result<Vec<BleAdvertisement>> {
    let backend = BtleplugBackend::new().await?;
    let found = backend.scan(timeout).await?;
    Ok(filter_pecron_devices(found, None))
}

/// Filter Pecron advertisements, preserving the first result for each address.
pub fn filter_pecron_devices(
    devices: impl IntoIterator<Item = BleAdvertisement>,
    key_suffix: Option<&str>,
) -> Vec<BleAdvertisement> {
    let suffix = key_suffix.map(|suffix| suffix.to_ascii_uppercase());
    let mut seen = BTreeSet::new();
    devices
        .into_iter()
        .filter(|device| device.is_pecron())
        .filter(|device| {
            suffix.as_ref().is_none_or(|suffix| {
                device.name.to_ascii_uppercase().ends_with(suffix)
                    || device
                        .address
                        .chars()
                        .filter(|character| character.is_ascii_hexdigit())
                        .collect::<String>()
                        .to_ascii_uppercase()
                        .ends_with(suffix)
            })
        })
        .filter(|device| seen.insert(normalize_address(&device.address)))
        .collect()
}

/// Stateful BLE client using an injected GATT backend.
pub struct BleTransport {
    auth_key: AuthKey,
    device_address: Option<String>,
    device_key: Option<String>,
    config: BleTransportConfig,
    controls: HashMap<u16, String>,
    control_catalog: Option<HashMap<u16, TslProperty>>,
    backend: Arc<dyn BleBackend>,
    connection: Option<Box<dyn BleGattConnection>>,
    disconnect_task: Option<JoinHandle<()>>,
    indications_truncated: bool,
    iv: Option<[u8; 16]>,
    packet_id: u16,
}

impl fmt::Debug for BleTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BleTransport")
            .field("device_address", &self.device_address)
            .field(
                "device_key",
                &self.device_key.as_ref().map(|_| "[REDACTED]"),
            )
            .field("auth_key", &"[REDACTED]")
            .field("connected", &self.is_connected())
            .finish()
    }
}

impl BleTransport {
    /// Create a client using the system BLE adapter.
    pub async fn new(
        auth_key_base64: &str,
        device_address: Option<String>,
        device_key: Option<String>,
    ) -> Result<Self> {
        Self::with_system_config(
            auth_key_base64,
            device_address,
            device_key,
            BleTransportConfig::default(),
        )
        .await
    }

    /// Create a client using the system BLE adapter and custom timeouts.
    pub async fn with_system_config(
        auth_key_base64: &str,
        device_address: Option<String>,
        device_key: Option<String>,
        config: BleTransportConfig,
    ) -> Result<Self> {
        let backend = Arc::new(BtleplugBackend::new().await?);
        Self::with_backend(auth_key_base64, device_address, device_key, config, backend)
    }

    /// Create a client with a fake or alternate BLE backend.
    pub fn with_backend(
        auth_key_base64: &str,
        device_address: Option<String>,
        device_key: Option<String>,
        config: BleTransportConfig,
        backend: Arc<dyn BleBackend>,
    ) -> Result<Self> {
        if config.requested_mtu < MINIMUM_LOGIN_MTU
            || config.max_indication_bytes < 16
            || config.max_status_packets == 0
            || config.discovery_timeout.is_zero()
            || config.gatt_timeout.is_zero()
        {
            return Err(PecronError::InvalidInput(
                "BLE MTU, timeout, or collection limit is invalid".to_owned(),
            ));
        }
        Ok(Self {
            auth_key: AuthKey::from_base64(auth_key_base64)?,
            device_address,
            device_key,
            config,
            controls: HashMap::new(),
            control_catalog: None,
            backend,
            connection: None,
            disconnect_task: None,
            indications_truncated: false,
            iv: None,
            packet_id: 0,
        })
    }

    /// Replace the optional datapoint-to-TSL mapping used by control read-back.
    pub fn set_controls(&mut self, controls: HashMap<u16, String>) {
        self.controls = controls;
    }

    /// Require direct writes to match an explicitly supplied TSL catalog.
    /// An empty catalog disables all writes. Read-back mappings are configured separately.
    pub fn set_control_catalog(&mut self, properties: HashMap<u16, TslProperty>) {
        self.control_catalog = Some(properties);
    }

    /// Whether a GATT connection and encrypted session are both active.
    pub fn is_connected(&self) -> bool {
        self.connection.is_some() && self.iv.is_some() && !self.indications_truncated
    }

    /// Conservative upper bound for the two possible GATT writes, indication
    /// collection, and the delay before an empty-response retry.
    pub fn status_read_timeout_bound(&self) -> Duration {
        self.config
            .gatt_timeout
            .saturating_mul(2)
            .saturating_add(self.config.status_timeout)
            .saturating_add(self.config.retry_delay)
            .saturating_add(self.config.status_timeout)
            .saturating_add(self.config.retry_delay)
            .saturating_add(self.config.status_quiet_timeout)
    }

    /// Discover nearby Pecron advertisements through this client's backend.
    pub async fn discover_devices(&self) -> Result<Vec<BleAdvertisement>> {
        let devices = self.backend.scan(self.config.discovery_timeout).await?;
        Ok(filter_pecron_devices(devices, None))
    }

    /// Connect to the selected device and establish the encrypted TTLV session.
    ///
    /// An explicit address takes precedence. Without one, a configured
    /// device-key suffix must identify a unique advertisement. When the
    /// caller supplies no device key, a sole Pecron advertisement is accepted.
    pub async fn connect(&mut self) -> Result<()> {
        self.disconnect().await;
        let mut attempt = BleSessionGuard(self, false);
        let result = attempt.0.connect_inner().await;
        if result.is_err() {
            attempt.0.disconnect().await;
        }
        attempt.1 = true;
        result
    }

    async fn connect_inner(&mut self) -> Result<()> {
        let found = self.backend.scan(self.config.discovery_timeout).await?;
        let selected = self.select_device(found)?;
        let connection = timeout(
            self.config.connection_timeout,
            self.backend.connect(&selected.address, &self.config.gatt),
        )
        .await
        .map_err(|_| PecronError::Transport("BLE connection timed out".to_owned()))??;
        self.connection = Some(connection);

        let negotiated = timeout(
            self.config.gatt_timeout,
            self.connection
                .as_mut()
                .expect("connection installed")
                .request_mtu(self.config.requested_mtu),
        )
        .await
        .map_err(|_| PecronError::Transport("BLE MTU negotiation timed out".to_owned()))??;
        if negotiated.is_some_and(|mtu| mtu < MINIMUM_LOGIN_MTU) {
            return Err(PecronError::Transport(format!(
                "BLE ATT MTU is too small for Pecron login ({} bytes required)",
                MINIMUM_LOGIN_MTU
            )));
        }
        timeout(
            self.config.gatt_timeout,
            self.connection
                .as_mut()
                .expect("connection installed")
                .enable_indications(),
        )
        .await
        .map_err(|_| PecronError::Transport("BLE indication setup timed out".to_owned()))??;

        let challenge = match self.fetch_challenge(false).await {
            Ok(Some(challenge)) => Some(challenge),
            Ok(None) => self.fetch_challenge(true).await?,
            Err(error) => return Err(error),
        }
        .ok_or_else(|| PecronError::Authentication {
            message: "BLE device did not provide a valid challenge".to_owned(),
            code: None,
        })?;

        let mut iv = [0_u8; 16];
        let iv_len = challenge.len().min(iv.len());
        iv[..iv_len].copy_from_slice(&challenge[..iv_len]);
        let challenge_text =
            std::str::from_utf8(&challenge).map_err(|_| PecronError::Authentication {
                message: "BLE challenge value was not UTF-8".to_owned(),
                code: None,
            })?;
        let hash_source = format!("{};{challenge_text}", hex::encode(self.auth_key.expose()));
        let login_hash = hex::encode(Sha256::digest(hash_source.as_bytes()));
        let login_field = protocol::encode_bytes_field(2, login_hash.as_bytes())?;
        let login = protocol::build_local_packet(self.next_id(), 0x7034, &login_field)?;
        self.write(&login).await?;
        let login_response = self
            .collect_indications(
                self.config.challenge_timeout,
                self.config.challenge_quiet_timeout,
            )
            .await?;
        if self.indications_truncated {
            return Err(PecronError::Transport(
                "BLE login indication stream reached its collection deadline".into(),
            ));
        }
        let login_packet = parse_indication_packets(&login_response, 4)?
            .into_iter()
            .find(|packet| packet.command == 0x7035)
            .ok_or_else(|| PecronError::Authentication {
                message: "BLE login response was not received".to_owned(),
                code: None,
            })?;
        let login_fields = protocol::parse_fields(&login_packet.payload)?;
        match login_fields
            .iter()
            .find(|field| field.id == 3)
            .map(|field| &field.value)
        {
            Some(TtlvValue::Integer(0)) => {}
            Some(TtlvValue::Number(result)) if *result == 0.0 => {}
            _ => {
                return Err(PecronError::Authentication {
                    message: "BLE device rejected authentication".to_owned(),
                    code: None,
                });
            }
        }
        self.iv = Some(iv);
        Ok(())
    }

    async fn fetch_challenge(&mut self, retry: bool) -> Result<Option<Vec<u8>>> {
        let request = protocol::build_local_packet(self.next_id(), 0x7032, &[])?;
        self.write(&request).await?;
        let initial_timeout = if retry {
            self.config
                .challenge_timeout
                .saturating_add(self.config.retry_delay)
        } else {
            self.config.challenge_timeout
        };
        let response = self
            .collect_indications(initial_timeout, self.config.challenge_quiet_timeout)
            .await?;
        for packet in parse_indication_packets(&response, 4)? {
            if packet.command != 0x7033 {
                continue;
            }
            // A device may emit a truncated or otherwise malformed challenge
            // indication during the BLE timing race. Treat that indication as
            // unusable so connect_inner performs its one bounded retry. GATT
            // errors from write/collection still propagate and are not retried.
            let Ok(fields) = protocol::parse_fields(&packet.payload) else {
                continue;
            };
            if let Some(bytes) = fields
                .iter()
                .find_map(|field| match (&field.id, &field.value) {
                    (1, TtlvValue::Bytes(bytes)) if Self::usable_challenge(bytes) => {
                        Some(bytes.clone())
                    }
                    _ => None,
                })
            {
                return Ok(Some(bytes));
            }
        }
        Ok(None)
    }

    fn usable_challenge(bytes: &[u8]) -> bool {
        bytes.len() <= 64
            && std::str::from_utf8(bytes)
                .is_ok_and(|challenge| (16..=64).contains(&challenge.chars().count()))
    }

    fn select_device(&self, devices: Vec<BleAdvertisement>) -> Result<BleAdvertisement> {
        if let Some(address) = self.device_address.as_deref() {
            return devices
                .into_iter()
                .find(|device| normalize_address(&device.address) == normalize_address(address))
                .ok_or_else(|| PecronError::DeviceNotFound(address.to_owned()));
        }
        let devices = filter_pecron_devices(devices, None);
        if devices.is_empty() {
            return Err(PecronError::DeviceNotFound(BLE_DEVICE_PREFIX.to_owned()));
        }
        let suffix = self
            .device_key
            .as_deref()
            .map(device_key_suffix)
            .filter(|suffix| !suffix.is_empty());
        if let Some(suffix) = suffix {
            let matches = filter_pecron_devices(devices, Some(&suffix));
            return match matches.len() {
                0 => Err(PecronError::DeviceNotFound(
                    "BLE advertisement matching the configured device key".to_owned(),
                )),
                1 => Ok(matches.into_iter().next().expect("one match")),
                _ => Err(PecronError::InvalidInput(
                    "BLE device-key suffix matches multiple advertisements".to_owned(),
                )),
            };
        }
        if devices.len() == 1 {
            return Ok(devices.into_iter().next().expect("one device"));
        }
        Err(PecronError::InvalidInput(
            "multiple Pecron BLE devices found; configure an address or unique device-key suffix"
                .to_owned(),
        ))
    }

    async fn write(&mut self, packet: &[u8]) -> Result<()> {
        if self.indications_truncated {
            return Err(PecronError::Transport(
                "BLE indication stream requires a fresh connection".into(),
            ));
        }
        let connection = self
            .connection
            .as_mut()
            .ok_or_else(|| PecronError::Transport("BLE device is not connected".to_owned()))?;
        timeout(self.config.gatt_timeout, connection.write(packet))
            .await
            .map_err(|_| PecronError::Transport("BLE GATT write timed out".to_owned()))??;
        Ok(())
    }

    async fn collect_indications(
        &mut self,
        first_wait: Duration,
        quiet_wait: Duration,
    ) -> Result<Vec<u8>> {
        let connection = self
            .connection
            .as_mut()
            .ok_or_else(|| PecronError::Transport("BLE device is not connected".to_owned()))?;
        let started = Instant::now();
        let total_wait = first_wait.saturating_add(quiet_wait);
        let mut last_progress = started;
        let mut phase_wait = first_wait;
        let mut output = Vec::new();
        let truncated = loop {
            let total_remaining = total_wait.saturating_sub(started.elapsed());
            let idle_remaining = phase_wait.saturating_sub(last_progress.elapsed());
            let remaining = total_remaining.min(idle_remaining);
            let ends_at_collection_deadline =
                total_wait < (last_progress - started).saturating_add(phase_wait);
            if remaining.is_zero() {
                break ends_at_collection_deadline;
            }
            match timeout(remaining, connection.next_indication()).await {
                Ok(Ok(Some(chunk))) => {
                    if started.elapsed() > total_wait || last_progress.elapsed() > phase_wait {
                        break ends_at_collection_deadline;
                    }
                    if !chunk.is_empty() {
                        append_indication(&mut output, &chunk, self.config.max_indication_bytes)?;
                        last_progress = Instant::now();
                        phase_wait = quiet_wait;
                    }
                    // An always-ready backend must yield. Empty indications
                    // count toward neither progress nor collected bytes.
                    tokio::task::consume_budget().await;
                }
                Ok(Ok(None)) => break false,
                Err(_) => break ends_at_collection_deadline,
                Ok(Err(error)) => return Err(error),
            }
        };
        // Retain the complete frames already collected for this operation,
        // but never send a later command into an actively truncated stream.
        self.indications_truncated |= truncated;
        Ok(output)
    }

    /// Disconnect and clear the encryption session. Safe to call repeatedly.
    pub async fn disconnect(&mut self) {
        self.start_disconnect();
        if let Some(cleanup) = self.disconnect_task.as_mut() {
            let _ = cleanup.await;
            self.disconnect_task = None;
        }
    }

    fn start_disconnect(&mut self) {
        self.iv = None;
        self.indications_truncated = false;
        if let Some(mut connection) = self.connection.take() {
            self.disconnect_task = Some(tokio::spawn(async move {
                let _ = timeout(BLE_LINK_CLEANUP_TIMEOUT, connection.disconnect()).await;
            }));
        }
    }

    /// Request telemetry, merge encrypted and unencrypted TTLV field payloads,
    /// and retry once when no response indication arrives.
    pub async fn read_status(&mut self) -> Result<Map<String, Value>> {
        let fields = self.read_status_fields().await?;
        protocol::fields_to_map(&fields, Some(&self.controls)).map_err(Into::into)
    }

    async fn read_status_fields(&mut self) -> Result<Vec<TtlvField>> {
        let result = self.read_status_fields_inner().await;
        if result.is_err() {
            self.disconnect().await;
        }
        result
    }

    async fn read_status_fields_inner(&mut self) -> Result<Vec<TtlvField>> {
        if !self.is_connected() {
            return Err(PecronError::Transport(
                "BLE transport is not connected".to_owned(),
            ));
        }
        let request = protocol::build_local_packet(self.next_id(), 0x0011, &[])?;
        self.write(&request).await?;
        let mut response = self
            .collect_indications(self.config.status_timeout, self.config.status_quiet_timeout)
            .await?;
        if response.is_empty() {
            tokio::time::sleep(self.config.retry_delay).await;
            let retry = protocol::build_local_packet(self.next_id(), 0x0011, &[])?;
            self.write(&retry).await?;
            response = self
                .collect_indications(
                    self.config
                        .status_timeout
                        .saturating_add(self.config.retry_delay),
                    self.config.status_quiet_timeout,
                )
                .await?;
        }
        let packets = parse_indication_packets(&response, self.config.max_status_packets)?;
        let mut fields = Vec::<TtlvField>::new();
        for packet in packets {
            // 0x0014 may carry short plaintext settings. A short ACK may
            // also decode as TTLV, but cannot be a status observation.
            if packet.command == 0x7036
                || packet.payload.is_empty()
                || (packet.payload.len() < 16 && packet.command != 0x0014)
            {
                continue;
            }
            let parsed = self
                .decrypt(&packet.payload)
                .and_then(|plain| protocol::parse_fields(&plain).map_err(Into::into));
            match parsed {
                Ok(mut packet_fields) => fields.append(&mut packet_fields),
                Err(_) => {
                    if let Ok(mut packet_fields) = protocol::parse_fields(&packet.payload) {
                        fields.append(&mut packet_fields);
                    }
                }
            }
        }
        Ok(fields)
    }

    /// Explicitly write a control and confirm it by reading state when its TSL
    /// code is available. Unmapped points use best-effort GATT write success.
    pub async fn send_control(&mut self, id: u16, value: ControlValue) -> Result<bool> {
        let sent = self.write_control(id, value).await?;
        if !sent {
            return Ok(false);
        }
        let Some(code) = self.controls.get(&id).cloned() else {
            return Ok(true);
        };
        tokio::time::sleep(self.config.control_settle_delay).await;
        let fields = match self.read_status_fields().await {
            Ok(fields) => fields,
            Err(_) => return Ok(false),
        };
        let Some(field) = protocol::find_top_level_field(&fields, id) else {
            return Ok(false);
        };
        let state = protocol::fields_to_map(std::slice::from_ref(field), Some(&self.controls))?;
        Ok(state.get(&code).is_some_and(|actual| value.matches(actual)))
    }

    /// Explicitly write a transient control without read-back verification.
    pub async fn send_control_without_verification(
        &mut self,
        id: u16,
        value: ControlValue,
    ) -> Result<bool> {
        self.write_control(id, value).await
    }

    async fn write_control(&mut self, id: u16, value: ControlValue) -> Result<bool> {
        validate_local_control(self.control_catalog.as_ref(), id, value)?;
        if !self.is_connected() {
            return Ok(false);
        }
        if id > 0x1fff {
            return Err(PecronError::InvalidInput(
                "BLE control datapoint ID must be between 0 and 8191".to_owned(),
            ));
        }
        let encrypted = self.encrypt(&value.encode(id)?)?;
        let packet = protocol::build_local_packet(self.next_id(), 0x0013, &encrypted)?;
        let mut operation = BleSessionGuard(self, false);
        let result = async {
            operation
                .0
                .write(&packet)
                .await
                .map_err(|_| PecronError::LocalControlIndeterminate)?;
            operation
                .0
                .wait_for_write_result()
                .await
                .ok_or(PecronError::LocalControlIndeterminate)
        }
        .await;
        if result.is_err() {
            operation.0.disconnect().await;
        }
        operation.1 = true;
        result
    }

    async fn wait_for_write_result(&mut self) -> Option<bool> {
        let deadline = Instant::now()
            + self
                .config
                .control_indication_timeout
                .min(LOCAL_WRITE_RESULT_TIMEOUT);
        let mut response = Vec::new();
        let mut cursor = 0;
        let mut packets = 0;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return None;
            }
            let chunk = timeout(remaining, self.connection.as_mut()?.next_indication())
                .await
                .ok()?
                .ok()??;
            if Instant::now() >= deadline {
                return None;
            }
            append_indication(&mut response, &chunk, self.config.max_indication_bytes).ok()?;
            while let Some(packet) = next_indication_packet(&response, &mut cursor) {
                packets += 1;
                if packets > self.config.max_status_packets {
                    return None;
                }
                if packet.command == LOCAL_WRITE_RESULT_COMMAND {
                    return protocol::decode_local_write_result(&packet.payload, |payload| {
                        self.decrypt(payload)
                    });
                }
            }
            tokio::task::consume_budget().await;
        }
    }

    fn next_id(&mut self) -> u16 {
        self.packet_id = self.packet_id.wrapping_add(1);
        if self.packet_id == 0 {
            self.packet_id = 1;
        }
        self.packet_id
    }

    fn encrypt(&self, plain: &[u8]) -> Result<Vec<u8>> {
        let iv = self.iv.as_ref().ok_or_else(|| {
            PecronError::Transport("BLE encryption session is not active".to_owned())
        })?;
        Ok(
            Encryptor::<Aes128>::new(self.auth_key.expose().into(), iv.into())
                .encrypt_padded_vec_mut::<Pkcs7>(plain),
        )
    }

    fn decrypt(&self, encrypted: &[u8]) -> Result<Vec<u8>> {
        let iv = self.iv.as_ref().ok_or_else(|| {
            PecronError::Transport("BLE encryption session is not active".to_owned())
        })?;
        Decryptor::<Aes128>::new(self.auth_key.expose().into(), iv.into())
            .decrypt_padded_vec_mut::<Pkcs7>(encrypted)
            .map_err(|_| PecronError::Crypto)
    }
}

fn append_indication(output: &mut Vec<u8>, chunk: &[u8], limit: usize) -> Result<()> {
    let new_len = output
        .len()
        .checked_add(chunk.len())
        .ok_or_else(|| PecronError::InvalidResponse("BLE data size overflow".to_owned()))?;
    if new_len > limit {
        return Err(PecronError::InvalidResponse(
            "BLE indication data exceeded configured size limit".to_owned(),
        ));
    }
    output.extend_from_slice(chunk);
    Ok(())
}

fn parse_indication_packets(raw: &[u8], max_packets: usize) -> Result<Vec<protocol::TtlvPacket>> {
    let mut cursor = 0;
    let mut packets = Vec::new();
    while let Some(packet) = next_indication_packet(raw, &mut cursor) {
        packets.push(packet);
        if packets.len() > max_packets {
            return Err(PecronError::InvalidResponse(
                "BLE indication packet count exceeded configured limit".to_owned(),
            ));
        }
    }
    Ok(packets)
}

fn next_indication_packet(raw: &[u8], cursor: &mut usize) -> Option<protocol::TtlvPacket> {
    while *cursor + 1 < raw.len() {
        let Some(offset) = raw[*cursor..]
            .windows(2)
            .position(|window| window == [0xaa, 0xaa])
        else {
            // An AA byte at the end can begin the next split frame.
            *cursor = raw.len() - 1;
            return None;
        };
        let start = *cursor + offset;
        match protocol::parse_stuffed_frame_at(raw, start) {
            Ok((packet, end)) => {
                *cursor = end;
                return Some(packet);
            }
            Err(crate::protocol::TtlvError::TruncatedFrame { .. }) => {
                *cursor = start;
                return None;
            }
            Err(_) => *cursor = start + 1,
        }
    }
    None
}

pub(crate) fn normalize_address(address: &str) -> String {
    address
        .chars()
        .filter(|character| character.is_ascii_hexdigit())
        .map(|character| character.to_ascii_uppercase())
        .collect()
}

fn device_key_suffix(key: &str) -> String {
    let key = key.trim();
    key.chars()
        .rev()
        .take(4)
        .collect::<String>()
        .chars()
        .rev()
        .collect::<String>()
        .to_ascii_uppercase()
}

/// Default cross-platform GATT backend backed by `btleplug`.
pub struct BtleplugBackend {
    adapter: btleplug::platform::Adapter,
    scan_lock: Arc<Mutex<()>>,
    link_locks: std::sync::Mutex<HashMap<String, Weak<Mutex<()>>>>,
}

impl fmt::Debug for BtleplugBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BtleplugBackend").finish_non_exhaustive()
    }
}

impl BtleplugBackend {
    /// Initialize the first available system BLE adapter.
    pub async fn new() -> Result<Self> {
        use btleplug::api::Manager as _;

        let manager = btleplug::platform::Manager::new()
            .await
            .map_err(ble_backend_error)?;
        let mut adapters = manager.adapters().await.map_err(ble_backend_error)?;
        if adapters.is_empty() {
            return Err(PecronError::Transport(
                "no system BLE adapter was found".to_owned(),
            ));
        }
        Ok(Self {
            adapter: adapters.remove(0),
            scan_lock: Arc::new(Mutex::new(())),
            link_locks: std::sync::Mutex::new(HashMap::new()),
        })
    }

    fn link_lock(&self, address: String) -> Arc<Mutex<()>> {
        let mut locks = self.link_locks.lock().expect("BLE link lock registry");
        locks.retain(|_, lock| lock.strong_count() != 0);
        let slot = locks.entry(address).or_default();
        slot.upgrade().unwrap_or_else(|| {
            let lock = Arc::new(Mutex::new(()));
            *slot = Arc::downgrade(&lock);
            lock
        })
    }
}

type BleCleanup = Pin<Box<dyn Future<Output = Result<()>> + Send>>;

/// Holds the scan or link lock through the bounded platform cleanup,
/// even if the caller drops its operation.
struct BleResource {
    cleanup: Option<(OwnedMutexGuard<()>, BleCleanup)>,
    runtime: Handle,
}

impl BleResource {
    fn start_cleanup(&mut self) -> Option<JoinHandle<Result<()>>> {
        let (lock, cleanup) = self.cleanup.take()?;
        Some(self.runtime.spawn(async move {
            let _lock = lock;
            timeout(DEFAULT_GATT_TIMEOUT, cleanup)
                .await
                .map_err(|_| PecronError::Transport("BLE resource cleanup timed out".to_owned()))?
        }))
    }

    async fn close(mut self) -> Result<()> {
        self.start_cleanup()
            .expect("BLE resource owns cleanup")
            .await
            .map_err(ble_backend_error)?
    }
}

impl Drop for BleResource {
    fn drop(&mut self) {
        self.start_cleanup();
    }
}

async fn open_ble_resource<T>(
    lock: Arc<Mutex<()>>,
    cleanup: impl Future<Output = Result<()>> + Send + 'static,
    open: impl Future<Output = Result<T>>,
) -> Result<(BleResource, T)> {
    let resource = BleResource {
        cleanup: Some((lock.lock_owned().await, Box::pin(cleanup))),
        runtime: Handle::current(),
    };
    match open.await {
        Ok(value) => Ok((resource, value)),
        Err(error) => {
            let _ = resource.close().await;
            Err(error)
        }
    }
}

async fn scan_ble_window(
    lock: Arc<Mutex<()>>,
    duration: Duration,
    start: impl Future<Output = Result<()>>,
    stop: impl Future<Output = Result<()>> + Send + 'static,
) -> Result<()> {
    let (scan, ()) = open_ble_resource(lock, stop, start).await?;
    tokio::time::sleep(duration).await;
    scan.close().await
}

#[async_trait]
impl BleBackend for BtleplugBackend {
    async fn scan(&self, duration: Duration) -> Result<Vec<BleAdvertisement>> {
        use btleplug::api::{Central as _, Peripheral as _, ScanFilter};

        let adapter = self.adapter.clone();
        scan_ble_window(
            self.scan_lock.clone(),
            duration,
            async {
                timeout(
                    DEFAULT_GATT_TIMEOUT,
                    self.adapter.start_scan(ScanFilter::default()),
                )
                .await
                .map_err(|_| PecronError::Transport("BLE scan start timed out".to_owned()))?
                .map_err(ble_backend_error)
            },
            async move { adapter.stop_scan().await.map_err(ble_backend_error) },
        )
        .await?;
        let peripherals = self
            .adapter
            .peripherals()
            .await
            .map_err(ble_backend_error)?;
        let mut devices = Vec::new();
        let mut seen = BTreeSet::new();
        for peripheral in peripherals {
            let address = peripheral.address().to_string();
            if !seen.insert(normalize_address(&address)) {
                continue;
            }
            let properties = peripheral.properties().await.map_err(ble_backend_error)?;
            if let Some(properties) = properties {
                devices.push(BleAdvertisement {
                    address,
                    name: properties.local_name.unwrap_or_default(),
                    rssi: properties.rssi,
                });
            }
        }
        Ok(devices)
    }

    async fn connect(
        &self,
        address: &str,
        selection: &BleGattSelection,
    ) -> Result<Box<dyn BleGattConnection>> {
        use btleplug::api::{Central as _, Peripheral as _};

        let peripherals = self
            .adapter
            .peripherals()
            .await
            .map_err(ble_backend_error)?;
        let peripheral = peripherals
            .into_iter()
            .find(|peripheral| {
                normalize_address(&peripheral.address().to_string()) == normalize_address(address)
            })
            .ok_or_else(|| PecronError::DeviceNotFound(address.to_owned()))?;
        let cleanup_peripheral = peripheral.clone();
        let (link, (write_characteristic, indicate_characteristic, write_type, notifications)) =
            open_ble_resource(
                self.link_lock(normalize_address(address)),
                async move {
                    cleanup_peripheral
                        .disconnect()
                        .await
                        .map_err(ble_backend_error)
                },
                async {
                    timeout(DEFAULT_CONNECTION_TIMEOUT, async {
                        peripheral.connect().await.map_err(ble_backend_error)?;
                        peripheral
                            .discover_services()
                            .await
                            .map_err(ble_backend_error)?;
                        let (writer, indicator, write_type) =
                            select_characteristics(&peripheral.characteristics(), selection)?;
                        let notifications = peripheral
                            .notifications()
                            .await
                            .map_err(ble_backend_error)?;
                        Ok((writer, indicator, write_type, notifications))
                    })
                    .await
                    .map_err(|_| {
                        PecronError::Transport("BLE backend connection timed out".to_owned())
                    })?
                },
            )
            .await?;
        Ok(Box::new(BtleplugGattConnection {
            peripheral,
            write_characteristic,
            indicate_characteristic,
            write_type,
            notifications,
            link: Some(link),
        }))
    }
}

fn select_characteristics(
    characteristics: &BTreeSet<btleplug::api::Characteristic>,
    selection: &BleGattSelection,
) -> Result<(
    btleplug::api::Characteristic,
    btleplug::api::Characteristic,
    btleplug::api::WriteType,
)> {
    use btleplug::api::CharPropFlags;

    let requested_write = parse_optional_uuid(selection.write_characteristic_uuid.as_deref())?;
    let requested_indicate =
        parse_optional_uuid(selection.indication_characteristic_uuid.as_deref())?;
    let writers = characteristics
        .iter()
        .filter(|characteristic| {
            requested_write.is_none_or(|uuid| characteristic.uuid == uuid)
                && characteristic
                    .properties
                    .intersects(CharPropFlags::WRITE | CharPropFlags::WRITE_WITHOUT_RESPONSE)
        })
        .collect::<Vec<_>>();
    let indicators = characteristics
        .iter()
        .filter(|characteristic| {
            requested_indicate.is_none_or(|uuid| characteristic.uuid == uuid)
                && characteristic
                    .properties
                    .intersects(CharPropFlags::INDICATE | CharPropFlags::NOTIFY)
        })
        .collect::<Vec<_>>();
    let mut candidates = Vec::new();
    for writer in writers {
        for indicator in &indicators {
            if writer.service_uuid != indicator.service_uuid {
                continue;
            }
            let cccd = indicator.descriptors.iter().any(|descriptor| {
                descriptor.uuid == Uuid::from_u128(0x0000290200001000800000805F9B34FB)
            });
            let indicating = indicator.properties.contains(CharPropFlags::INDICATE);
            let same_characteristic = writer.uuid == indicator.uuid;
            let score =
                u8::from(same_characteristic) * 8 + u8::from(indicating) * 4 + u8::from(cccd);
            candidates.push((score, (*writer).clone(), (*indicator).clone()));
        }
    }
    candidates.sort_by_key(|candidate| std::cmp::Reverse(candidate.0));
    let Some((best_score, writer, indicator)) = candidates.first().cloned() else {
        return Err(PecronError::InvalidResponse(
            "Pecron BLE write/indication characteristics were not found in one GATT service; configure UUIDs when needed".to_owned(),
        ));
    };
    if candidates
        .get(1)
        .is_some_and(|candidate| candidate.0 == best_score)
    {
        return Err(PecronError::InvalidResponse(
            "multiple BLE characteristic pairs are equally likely; configure their UUIDs explicitly".to_owned(),
        ));
    }
    let write_type = if writer.properties.contains(CharPropFlags::WRITE) {
        btleplug::api::WriteType::WithResponse
    } else {
        btleplug::api::WriteType::WithoutResponse
    };
    Ok((writer, indicator, write_type))
}

fn parse_optional_uuid(value: Option<&str>) -> Result<Option<Uuid>> {
    value
        .map(|value| {
            Uuid::parse_str(value).map_err(|_| {
                PecronError::InvalidInput("BLE characteristic UUID is invalid".to_owned())
            })
        })
        .transpose()
}

struct BtleplugGattConnection {
    peripheral: btleplug::platform::Peripheral,
    write_characteristic: btleplug::api::Characteristic,
    indicate_characteristic: btleplug::api::Characteristic,
    write_type: btleplug::api::WriteType,
    notifications:
        Pin<Box<dyn futures_util::Stream<Item = btleplug::api::ValueNotification> + Send>>,
    link: Option<BleResource>,
}

#[async_trait]
impl BleGattConnection for BtleplugGattConnection {
    async fn request_mtu(&mut self, _mtu: u16) -> Result<Option<u16>> {
        // The btleplug API delegates ATT MTU exchange to the OS and exposes no
        // portable request or negotiated-MTU getter. Writes are attempted as
        // one GATT value; backend errors are returned to the caller.
        Ok(None)
    }

    async fn enable_indications(&mut self) -> Result<()> {
        use btleplug::api::Peripheral as _;
        self.peripheral
            .subscribe(&self.indicate_characteristic)
            .await
            .map_err(ble_backend_error)
    }

    async fn write(&mut self, value: &[u8]) -> Result<()> {
        use btleplug::api::Peripheral as _;
        self.peripheral
            .write(&self.write_characteristic, value, self.write_type)
            .await
            .map_err(ble_backend_error)
    }

    async fn next_indication(&mut self) -> Result<Option<Vec<u8>>> {
        while let Some(notification) = self.notifications.next().await {
            if notification.uuid == self.indicate_characteristic.uuid {
                return Ok(Some(notification.value));
            }
        }
        Ok(None)
    }

    async fn disconnect(&mut self) -> Result<()> {
        use btleplug::api::Peripheral as _;
        if let Some(link) = self.link.take() {
            let _ = timeout(
                DEFAULT_GATT_TIMEOUT,
                self.peripheral.unsubscribe(&self.indicate_characteristic),
            )
            .await;
            link.close().await?;
        }
        Ok(())
    }
}

fn ble_backend_error(error: impl fmt::Display) -> PecronError {
    PecronError::Transport(format!("BLE adapter operation failed: {error}"))
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{HashMap, VecDeque},
        sync::{Arc, Mutex},
        time::Duration,
    };

    use aes::Aes128;
    use async_trait::async_trait;
    use cbc::{Decryptor, Encryptor};
    use cipher::{BlockDecryptMut, BlockEncryptMut, KeyIvInit, block_padding::Pkcs7};
    use serde_json::json;

    use crate::protocol;
    use crate::transport::selection::{BleStatusSource, StatusSource};

    use super::{
        BLE_DEVICE_PREFIX, BleAdvertisement, BleBackend, BleGattConnection, BleGattSelection,
        BleTransport, BleTransportConfig, append_indication, filter_pecron_devices,
        parse_indication_packets,
    };
    use crate::transport::ControlValue;

    const KEY: [u8; 16] = *b"0123456789abcdef";
    const KEY_BASE64: &str = "MDEyMzQ1Njc4OWFiY2RlZg==";
    const CHALLENGE: &str = "0123456789abcdef";
    const SESSION_IV: [u8; 16] = *b"0123456789abcdef";
    const HASH: &str = "06a4fa065f370e1d07636798c56904f114e67e28657391f20a535f78697e0462";

    #[derive(Debug, Clone)]
    struct FakeState {
        devices: Vec<BleAdvertisement>,
        commands: Vec<u16>,
        writes: Vec<Vec<u8>>,
        selected_addresses: Vec<String>,
        indications: VecDeque<Vec<u8>>,
        requested_mtus: Vec<u16>,
        negotiated_mtu: Option<u16>,
        indications_enabled: bool,
        indication_setup_delay: Duration,
        fail_indication_setup: bool,
        disconnects: usize,
        challenge_requests: usize,
        challenge_payloads: Vec<Option<Vec<u8>>>,
        fail_challenge_write: bool,
        status_requests: usize,
        omit_first_challenge: bool,
        omit_first_status: bool,
        reject_login: bool,
        control_result: Option<Vec<u8>>,
        apply_control: bool,
        dc_enabled: bool,
        status_extra: Vec<u8>,
        status_ack: Option<[u8; 2]>,
        status_ack_only: bool,
    }

    impl Default for FakeState {
        fn default() -> Self {
            Self {
                devices: vec![BleAdvertisement {
                    address: "AA:BB:CC:DD:EE:01".to_owned(),
                    name: "QUEC_BLE_E1500_0001".to_owned(),
                    rssi: Some(-49),
                }],
                commands: Vec::new(),
                writes: Vec::new(),
                selected_addresses: Vec::new(),
                indications: VecDeque::new(),
                requested_mtus: Vec::new(),
                negotiated_mtu: Some(256),
                indications_enabled: false,
                indication_setup_delay: Duration::ZERO,
                fail_indication_setup: false,
                disconnects: 0,
                challenge_requests: 0,
                challenge_payloads: Vec::new(),
                fail_challenge_write: false,
                status_requests: 0,
                omit_first_challenge: false,
                omit_first_status: false,
                reject_login: false,
                control_result: Some(vec![0x00, 0x0a, 0x00, 0x00]),
                apply_control: true,
                dc_enabled: false,
                status_extra: Vec::new(),
                status_ack: None,
                status_ack_only: false,
            }
        }
    }

    #[derive(Clone, Debug, Default)]
    struct FakeBackend {
        state: std::sync::Arc<Mutex<FakeState>>,
    }

    impl FakeBackend {
        fn with_state(state: FakeState) -> Self {
            Self {
                state: std::sync::Arc::new(Mutex::new(state)),
            }
        }
    }

    #[async_trait]
    impl BleBackend for FakeBackend {
        async fn scan(&self, _duration: Duration) -> crate::Result<Vec<BleAdvertisement>> {
            Ok(self.state.lock().unwrap().devices.clone())
        }

        async fn connect(
            &self,
            address: &str,
            _selection: &BleGattSelection,
        ) -> crate::Result<Box<dyn BleGattConnection>> {
            self.state
                .lock()
                .unwrap()
                .selected_addresses
                .push(address.to_owned());
            Ok(Box::new(FakeConnection {
                state: self.state.clone(),
            }))
        }
    }

    struct FakeConnection {
        state: std::sync::Arc<Mutex<FakeState>>,
    }

    #[async_trait]
    impl BleGattConnection for FakeConnection {
        async fn request_mtu(&mut self, mtu: u16) -> crate::Result<Option<u16>> {
            let mut state = self.state.lock().unwrap();
            state.requested_mtus.push(mtu);
            Ok(state.negotiated_mtu)
        }

        async fn enable_indications(&mut self) -> crate::Result<()> {
            let delay = self.state.lock().unwrap().indication_setup_delay;
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            let mut state = self.state.lock().unwrap();
            if state.fail_indication_setup {
                return Err(crate::PecronError::Transport(
                    "synthetic BLE indication setup failure".into(),
                ));
            }
            state.indications_enabled = true;
            Ok(())
        }

        async fn write(&mut self, value: &[u8]) -> crate::Result<()> {
            let packet = protocol::parse_stuffed_packet(value)?;
            let mut state = self.state.lock().unwrap();
            state.commands.push(packet.command);
            state.writes.push(value.to_vec());
            match packet.command {
                0x7032 => {
                    let request_index = state.challenge_requests;
                    state.challenge_requests += 1;
                    if state.fail_challenge_write {
                        return Err(crate::PecronError::Transport(
                            "synthetic BLE challenge write failure".into(),
                        ));
                    }
                    let response = if state.challenge_payloads.is_empty() {
                        if state.omit_first_challenge && request_index == 0 {
                            None
                        } else {
                            Some(protocol::encode_bytes_field(1, CHALLENGE.as_bytes())?)
                        }
                    } else {
                        state
                            .challenge_payloads
                            .get(request_index)
                            .cloned()
                            .flatten()
                    };
                    if let Some(payload) = response {
                        enqueue_packet(&mut state, 0x7033, &payload, 4)?;
                    }
                }
                0x7034 => {
                    let fields = protocol::parse_fields(&packet.payload)?;
                    let login = fields
                        .iter()
                        .find_map(|field| match (&field.id, &field.value) {
                            (2, protocol::TtlvValue::Bytes(value)) => Some(value.as_slice()),
                            _ => None,
                        })
                        .ok_or_else(|| {
                            crate::PecronError::InvalidResponse("missing login hash".into())
                        })?;
                    assert_eq!(login, HASH.as_bytes());
                    let result = if state.reject_login { 1 } else { 0 };
                    enqueue_packet(&mut state, 0x7035, &[0x00, 0x1a, 0x00, result], 5)?;
                }
                0x0011 => {
                    state.status_requests += 1;
                    if !(state.omit_first_status && state.status_requests == 1) {
                        if let Some(ack) = state.status_ack {
                            enqueue_packet(&mut state, 0x7036, &ack, 3)?;
                        }
                        if state.status_ack_only {
                            return Ok(());
                        }
                        let battery = encrypted(&[0x00, 0x0a, 0x00, 0x50]);
                        enqueue_packet(&mut state, 0x0012, &battery, 5)?;
                        let dc = if state.dc_enabled {
                            [0x01, 0x31]
                        } else {
                            [0x01, 0x30]
                        };
                        enqueue_packet(&mut state, 0x0014, &dc, 3)?;
                        if !state.status_extra.is_empty() {
                            let extra = state.status_extra.clone();
                            enqueue_packet(&mut state, 0x0014, &extra, 3)?;
                        }
                        if let Some(ack) = state.status_ack {
                            enqueue_packet(&mut state, 0x7036, &ack, 3)?;
                        }
                    }
                }
                0x0013 => {
                    let plain = Decryptor::<Aes128>::new((&KEY).into(), (&SESSION_IV).into())
                        .decrypt_padded_vec_mut::<Pkcs7>(&packet.payload)
                        .map_err(|_| crate::PecronError::Crypto)?;
                    let fields = protocol::parse_fields(&plain)?;
                    if state.apply_control {
                        if let Some(field) = fields.iter().find(|field| field.id == 38) {
                            state.dc_enabled = match field.value {
                                protocol::TtlvValue::Bool(value) => value,
                                _ => state.dc_enabled,
                            };
                        }
                    }
                    if let Some(payload) = state.control_result.clone() {
                        enqueue_packet(&mut state, 0x0012, &[], 4)?;
                        enqueue_packet(&mut state, 0x7036, &payload, 4)?;
                    }
                }
                _ => {}
            }
            Ok(())
        }

        async fn next_indication(&mut self) -> crate::Result<Option<Vec<u8>>> {
            Ok(self.state.lock().unwrap().indications.pop_front())
        }

        async fn disconnect(&mut self) -> crate::Result<()> {
            self.state.lock().unwrap().disconnects += 1;
            Ok(())
        }
    }

    fn quick_config() -> BleTransportConfig {
        BleTransportConfig {
            discovery_timeout: Duration::from_millis(1),
            connection_timeout: Duration::from_secs(1),
            gatt_timeout: Duration::from_secs(1),
            challenge_timeout: Duration::from_millis(5),
            challenge_quiet_timeout: Duration::from_millis(1),
            status_timeout: Duration::from_millis(5),
            status_quiet_timeout: Duration::from_millis(1),
            control_indication_timeout: Duration::from_millis(1),
            retry_delay: Duration::ZERO,
            control_settle_delay: Duration::ZERO,
            ..BleTransportConfig::default()
        }
    }

    fn make_transport(state: FakeState) -> (BleTransport, std::sync::Arc<Mutex<FakeState>>) {
        make_transport_for(state, None, Some("DEVICE-0001".to_owned()))
    }

    fn make_transport_for(
        state: FakeState,
        address: Option<String>,
        device_key: Option<String>,
    ) -> (BleTransport, std::sync::Arc<Mutex<FakeState>>) {
        let backend = FakeBackend::with_state(state);
        let shared = backend.state.clone();
        let transport = BleTransport::with_backend(
            KEY_BASE64,
            address,
            device_key,
            quick_config(),
            std::sync::Arc::new(backend),
        )
        .unwrap();
        (transport, shared)
    }

    fn encrypted(plain: &[u8]) -> Vec<u8> {
        Encryptor::<Aes128>::new((&KEY).into(), (&SESSION_IV).into())
            .encrypt_padded_vec_mut::<Pkcs7>(plain)
    }

    #[tokio::test(start_paused = true)]
    async fn ble_backend_cancellation_releases_scan_and_link_after_scan_start() {
        use tokio::time::{Instant, sleep, timeout};

        let lock = Arc::new(tokio::sync::Mutex::new(()));
        let events = Arc::new(Mutex::new(Vec::new()));
        let scan = |duration| {
            let started = events.clone();
            let stopped = events.clone();
            super::scan_ble_window(
                lock.clone(),
                duration,
                async move {
                    started.lock().unwrap().push("start");
                    Ok(())
                },
                async move {
                    sleep(Duration::from_millis(3)).await;
                    stopped.lock().unwrap().push("stop");
                    Ok(())
                },
            )
        };
        let started = Instant::now();
        assert!(
            timeout(Duration::from_millis(1), scan(Duration::from_secs(10)))
                .await
                .is_err()
        );
        assert_eq!(*events.lock().unwrap(), ["start"]);
        scan(Duration::from_millis(1)).await.unwrap();
        assert_eq!(*events.lock().unwrap(), ["start", "stop", "start", "stop"]);
        assert_eq!(started.elapsed(), Duration::from_millis(8));
    }

    #[tokio::test(start_paused = true)]
    async fn ble_backend_cancellation_releases_scan_and_link_during_service_discovery() {
        use tokio::time::{sleep, timeout};

        let lock = Arc::new(tokio::sync::Mutex::new(()));
        let events = Arc::new(Mutex::new(Vec::new()));
        let connect = |stall| {
            let opened = events.clone();
            let closed = events.clone();
            super::open_ble_resource(
                lock.clone(),
                async move {
                    sleep(Duration::from_millis(3)).await;
                    closed.lock().unwrap().push("disconnect");
                    Ok(())
                },
                async move {
                    opened.lock().unwrap().push("connect");
                    opened.lock().unwrap().push("discover");
                    if stall {
                        std::future::pending::<()>().await;
                    }
                    opened.lock().unwrap().push("notifications");
                    Ok(())
                },
            )
        };
        assert!(
            timeout(Duration::from_millis(1), connect(true))
                .await
                .is_err()
        );
        assert_eq!(*events.lock().unwrap(), ["connect", "discover"]);
        let (link, ()) = connect(false).await.unwrap();
        link.close().await.unwrap();
        assert_eq!(
            *events.lock().unwrap(),
            [
                "connect",
                "discover",
                "disconnect",
                "connect",
                "discover",
                "notifications",
                "disconnect"
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn ble_backend_cancellation_releases_scan_and_link_on_setup_errors_and_cleanup_timeout() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::time::Instant;

        let lock = Arc::new(tokio::sync::Mutex::new(()));
        let cleanups = Arc::new(AtomicUsize::new(0));
        let started = Instant::now();
        for stage in ["link", "services", "notifications"] {
            let attempts = cleanups.clone();
            let result = super::open_ble_resource(
                lock.clone(),
                async move {
                    attempts.fetch_add(1, Ordering::Relaxed);
                    if stage == "services" {
                        std::future::pending::<()>().await;
                    }
                    Ok(())
                },
                async { Err::<(), _>(crate::PecronError::Transport(stage.to_owned())) },
            )
            .await;
            assert!(
                matches!(result, Err(crate::PecronError::Transport(message)) if message == stage)
            );
        }
        assert_eq!(cleanups.load(Ordering::Relaxed), 3);
        assert_eq!(started.elapsed(), super::DEFAULT_GATT_TIMEOUT);
        assert!(lock.try_lock().is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn ble_backend_cancellation_releases_scan_and_link_after_gatt_handoff() {
        use tokio::time::timeout;

        let (mut transport, shared) = make_transport(FakeState {
            indication_setup_delay: Duration::from_secs(2),
            ..FakeState::default()
        });
        assert!(
            timeout(Duration::from_millis(1), transport.connect())
                .await
                .is_err()
        );
        assert!(!transport.is_connected());
        assert!(transport.connection.is_none());
        {
            let mut state = shared.lock().unwrap();
            assert_eq!(state.requested_mtus.len(), 1);
            assert!(state.commands.is_empty());
            state.indication_setup_delay = Duration::ZERO;
            state.fail_indication_setup = true;
        }
        assert!(transport.connect().await.is_err());
        assert_eq!(shared.lock().unwrap().disconnects, 2);
        assert!(!transport.is_connected());
        shared.lock().unwrap().fail_indication_setup = false;
        transport.connect().await.unwrap();
        assert_eq!(
            transport.read_status().await.unwrap()["battery_percentage"],
            80
        );
        transport.disconnect().await;
        transport.disconnect().await;
        assert_eq!(shared.lock().unwrap().disconnects, 3);
    }

    fn enqueue_packet(
        state: &mut FakeState,
        command: u16,
        payload: &[u8],
        chunk_size: usize,
    ) -> crate::Result<()> {
        let frame = protocol::build_local_packet(7, command, payload)?;
        for chunk in frame.chunks(chunk_size) {
            state.indications.push_back(chunk.to_vec());
        }
        Ok(())
    }

    struct TimedIndications {
        steps: VecDeque<(tokio::time::Instant, Vec<u8>)>,
        repeat: Option<(Duration, Vec<u8>)>,
        write_delay: Duration,
        written_commands: std::sync::Arc<Mutex<Vec<u16>>>,
    }

    #[async_trait]
    impl BleGattConnection for TimedIndications {
        async fn request_mtu(&mut self, _requested: u16) -> crate::Result<Option<u16>> {
            Ok(Some(256))
        }

        async fn enable_indications(&mut self) -> crate::Result<()> {
            Ok(())
        }

        async fn write(&mut self, bytes: &[u8]) -> crate::Result<()> {
            tokio::time::sleep(self.write_delay).await;
            self.written_commands
                .lock()
                .unwrap()
                .push(protocol::parse_stuffed_packet(bytes)?.command);
            Ok(())
        }

        async fn next_indication(&mut self) -> crate::Result<Option<Vec<u8>>> {
            if let Some((when, _)) = self.steps.front() {
                tokio::time::sleep_until(*when).await;
                return Ok(self.steps.pop_front().map(|(_, bytes)| bytes));
            }
            if let Some((period, bytes)) = self.repeat.as_ref() {
                tokio::time::sleep(*period).await;
                return Ok(Some(bytes.clone()));
            }
            std::future::pending().await
        }

        async fn disconnect(&mut self) -> crate::Result<()> {
            Ok(())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn ble_indication_collection_respects_absolute_deadline_with_fragmented_frames() {
        use tokio::time::Instant;

        let first =
            protocol::build_local_packet(7, 0x0012, &encrypted(&[0x00, 0x0a, 0, 75])).unwrap();
        let second = protocol::build_local_packet(8, 0x0014, &[0x01, 0x31]).unwrap();
        let late =
            protocol::build_local_packet(9, 0x0012, &encrypted(&[0x00, 0x0a, 0, 1])).unwrap();
        let started = Instant::now();
        let steps = [
            (5, first[..3].to_vec()),
            (12, first[3..].to_vec()),
            (19, vec![0]),
            (26, vec![0]),
            (33, vec![0]),
            (40, vec![0]),
            (45, second[..4].to_vec()),
            (49, second[4..].to_vec()),
            (51, late),
        ]
        .into_iter()
        .map(|(ms, bytes)| (started + Duration::from_millis(ms), bytes))
        .collect();
        let (mut transport, fresh_link) = make_transport(FakeState::default());
        transport.set_controls(HashMap::from([(38, "dc_switch_hm".to_owned())]));
        transport.config.status_timeout = Duration::from_millis(40);
        transport.config.status_quiet_timeout = Duration::from_millis(10);
        transport.iv = Some(SESSION_IV);
        let written_commands = std::sync::Arc::new(Mutex::new(Vec::new()));
        transport.connection = Some(Box::new(TimedIndications {
            steps,
            repeat: None,
            write_delay: Duration::ZERO,
            written_commands: written_commands.clone(),
        }));
        let source = BleStatusSource::new(transport);
        let status = source.read_status("DEVICE-0001").await.unwrap().unwrap();
        assert_eq!(status.values["battery_percentage"], 75);
        assert_eq!(status.values["dc_switch_hm"], true);
        assert_eq!(started.elapsed(), Duration::from_millis(50));
        assert!(fresh_link.lock().unwrap().commands.is_empty());

        let recovered = source.read_status("DEVICE-0001").await.unwrap().unwrap();
        assert_eq!(recovered.values["battery_percentage"], 80);
        assert_eq!(*written_commands.lock().unwrap(), [0x0011]);
        assert_eq!(
            fresh_link.lock().unwrap().commands,
            [0x7032, 0x7034, 0x0011]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn ble_indication_collection_respects_absolute_deadline_without_empty_progress() {
        use tokio::time::Instant;

        for (bytes, elapsed) in [(vec![0], 50), (Vec::new(), 40)] {
            let (mut transport, _) = make_transport(FakeState::default());
            transport.connection = Some(Box::new(TimedIndications {
                steps: VecDeque::new(),
                repeat: Some((Duration::from_millis(3), bytes.clone())),
                write_delay: Duration::ZERO,
                written_commands: Default::default(),
            }));
            let started = Instant::now();
            let result = transport
                .collect_indications(Duration::from_millis(40), Duration::from_millis(10))
                .await
                .unwrap();
            assert_eq!(started.elapsed(), Duration::from_millis(elapsed));
            assert_eq!(result.is_empty(), bytes.is_empty());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn ble_indication_collection_respects_absolute_deadline_and_preserves_empty_retry() {
        use tokio::time::{Instant, timeout};

        let (mut transport, _) = make_transport(FakeState::default());
        transport.config.gatt_timeout = Duration::from_millis(4);
        transport.config.status_timeout = Duration::from_millis(40);
        transport.config.status_quiet_timeout = Duration::from_millis(10);
        transport.config.retry_delay = Duration::from_millis(2);
        transport.iv = Some(SESSION_IV);
        let started = Instant::now();
        let response = |percent| {
            protocol::build_local_packet(7, 0x0014, &encrypted(&[0x00, 0x0a, 0, percent])).unwrap()
        };
        let first = response(75);
        let steps = [
            (5, Vec::new()),
            (20, Vec::new()),
            (40, Vec::new()),
            (49, first[..4].to_vec()),
            (54, first[4..].to_vec()),
            (77, response(72)),
        ]
        .into_iter()
        .map(|(ms, bytes)| (started + Duration::from_millis(ms), bytes))
        .collect();
        let written_commands = std::sync::Arc::new(Mutex::new(Vec::new()));
        transport.connection = Some(Box::new(TimedIndications {
            steps,
            repeat: None,
            write_delay: Duration::from_millis(3),
            written_commands: written_commands.clone(),
        }));
        let bound = transport.status_read_timeout_bound();
        assert_eq!(bound, Duration::from_millis(102));
        let status = timeout(bound, transport.read_status())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(status["battery_percentage"], 75);
        assert_eq!(*written_commands.lock().unwrap(), [0x0011, 0x0011]);
        assert_eq!(started.elapsed(), Duration::from_millis(64));
        let recovered = timeout(bound, transport.read_status())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(recovered["battery_percentage"], 72);
        assert_eq!(*written_commands.lock().unwrap(), [0x0011, 0x0011, 0x0011]);
        transport.disconnect().await;
    }

    #[tokio::test]
    async fn filters_and_deduplicates_pecron_advertisements_with_optional_suffix() {
        let devices = vec![
            BleAdvertisement {
                address: "AA:BB:CC:DD:EE:01".into(),
                name: "QUEC_BLE_E1500_0001".into(),
                rssi: Some(-49),
            },
            BleAdvertisement {
                address: "AA:BB:CC:DD:EE:01".into(),
                name: "QUEC_BLE_E1500_0001_DUPLICATE".into(),
                rssi: None,
            },
            BleAdvertisement {
                address: "AA:BB:CC:DD:EE:02".into(),
                name: "ordinary device".into(),
                rssi: None,
            },
        ];
        assert_eq!(filter_pecron_devices(devices.clone(), None).len(), 1);
        assert_eq!(filter_pecron_devices(devices, Some("0001")).len(), 1);
        assert_eq!(BLE_DEVICE_PREFIX, "QUEC_BLE");
    }

    #[tokio::test]
    async fn connects_requests_large_mtu_enables_indications_and_checks_login_vector() {
        let (mut transport, shared) = make_transport(FakeState::default());
        transport.connect().await.unwrap();
        assert!(transport.is_connected());
        {
            let state = shared.lock().unwrap();
            assert_eq!(state.requested_mtus, [256]);
            assert_eq!(state.selected_addresses, ["AA:BB:CC:DD:EE:01"]);
            assert!(state.indications_enabled);
            assert_eq!(state.commands, [0x7032, 0x7034]);
            assert_eq!(
                protocol::parse_stuffed_packet(&state.writes[1])
                    .unwrap()
                    .payload
                    .get(4..)
                    .unwrap(),
                HASH.as_bytes()
            );
        }
        assert!(!format!("{transport:?}").contains(KEY_BASE64));
        transport.disconnect().await;
        assert!(!transport.is_connected());
        assert_eq!(shared.lock().unwrap().disconnects, 1);
    }

    #[test]
    fn selects_device_by_suffix_and_rejects_ambiguous_scan_results() {
        let mut state = FakeState::default();
        state.devices.push(BleAdvertisement {
            address: "AA:BB:CC:DD:EE:02".to_owned(),
            name: "QUEC_BLE_E1500_0002".to_owned(),
            rssi: Some(-60),
        });
        let (transport, _) = make_transport(state.clone());
        assert_eq!(
            transport
                .select_device(state.devices.clone())
                .unwrap()
                .address,
            "AA:BB:CC:DD:EE:01"
        );
        let (unselected, _) = make_transport_for(state.clone(), None, None);
        assert!(unselected.select_device(state.devices).is_err());
    }

    #[test]
    fn explicit_address_selects_requested_advertisement_even_if_key_suffix_differs() {
        let mut state = FakeState::default();
        state.devices.push(BleAdvertisement {
            address: "AA:BB:CC:DD:EE:02".to_owned(),
            name: "QUEC_BLE_E1500_0002".to_owned(),
            rssi: Some(-60),
        });
        let (transport, _) = make_transport_for(
            state.clone(),
            Some("aa-bb-cc-dd-ee-02".to_owned()),
            Some("DEVICE-0001".to_owned()),
        );
        assert_eq!(
            transport.select_device(state.devices).unwrap().address,
            "AA:BB:CC:DD:EE:02"
        );
    }

    #[tokio::test]
    async fn ble_configured_key_does_not_select_unrelated_singleton() {
        let advertisement = |address: &str, name: &str| BleAdvertisement {
            address: address.to_owned(),
            name: name.to_owned(),
            rssi: Some(-42),
        };
        let right = advertisement("AA:BB:CC:DD:EE:01", "quec_ble_e1500_0001");
        let wrong = advertisement("AA:BB:CC:DD:EE:02", "QUEC_BLE_E1500_0002");
        let duplicate = advertisement("AA:BB:CC:DD:EE:03", "QUEC_BLE_E1500_0001");
        for (devices, ambiguous) in [
            (vec![wrong.clone()], false),
            (vec![right.clone(), duplicate], true),
        ] {
            let (mut transport, state) = make_transport(FakeState {
                devices,
                ..FakeState::default()
            });
            let error = transport.connect().await.unwrap_err();
            if ambiguous {
                assert!(matches!(error, crate::PecronError::InvalidInput(_)));
            } else {
                assert!(matches!(error, crate::PecronError::DeviceNotFound(_)));
            }
            let state = state.lock().unwrap();
            assert!(state.selected_addresses.is_empty());
            assert!(state.writes.is_empty());
        }

        for (devices, address, key, expected) in [
            (
                vec![wrong.clone(), right.clone()],
                None,
                Some("device-0001"),
                &right.address,
            ),
            (vec![wrong.clone()], None, None, &wrong.address),
            (vec![wrong.clone()], None, Some(" "), &wrong.address),
            (
                vec![right.clone(), wrong.clone()],
                Some("aa-bb-cc-dd-ee-02"),
                Some("DEVICE-0001"),
                &wrong.address,
            ),
        ] {
            let (mut transport, state) = make_transport_for(
                FakeState {
                    devices,
                    ..FakeState::default()
                },
                address.map(str::to_owned),
                key.map(str::to_owned),
            );
            transport.connect().await.unwrap();
            {
                let state = state.lock().unwrap();
                assert_eq!(state.selected_addresses, std::slice::from_ref(expected));
                assert_eq!(state.commands, [0x7032, 0x7034]);
            }
            transport.disconnect().await;
        }
    }

    #[tokio::test]
    async fn retries_a_missing_challenge_once_then_completes_login() {
        let state = FakeState {
            omit_first_challenge: true,
            ..FakeState::default()
        };
        let (mut transport, shared) = make_transport(state);
        transport.connect().await.unwrap();
        assert_eq!(shared.lock().unwrap().challenge_requests, 2);
    }

    #[tokio::test]
    async fn retries_a_malformed_challenge_indication_once_then_completes_login() {
        // The length claims 16 bytes but the payload contains only one. This
        // leaves a one-byte challenge; upstream's parser yields that short
        // value, and `connect` retries because the extracted IV is too short.
        let malformed_field = vec![0x00, 0x0d, 0x00, 0x10, b'x'];
        let valid_field = protocol::encode_bytes_field(1, CHALLENGE.as_bytes()).unwrap();
        let state = FakeState {
            challenge_payloads: vec![Some(malformed_field), Some(valid_field)],
            ..FakeState::default()
        };
        let (mut transport, shared) = make_transport(state);

        transport.connect().await.unwrap();

        let state = shared.lock().unwrap();
        assert_eq!(state.challenge_requests, 2);
        assert_eq!(state.commands, [0x7032, 0x7032, 0x7034]);
        assert!(transport.is_connected());
    }

    #[tokio::test]
    async fn retries_an_invalid_utf8_challenge_once_then_completes_login() {
        let invalid_utf8 = protocol::encode_bytes_field(1, &[0xff; 16]).unwrap();
        let valid_field = protocol::encode_bytes_field(1, CHALLENGE.as_bytes()).unwrap();
        let state = FakeState {
            challenge_payloads: vec![Some(invalid_utf8), Some(valid_field)],
            ..FakeState::default()
        };
        let (mut transport, shared) = make_transport(state);

        transport.connect().await.unwrap();

        let state = shared.lock().unwrap();
        assert_eq!(state.challenge_requests, 2);
        assert_eq!(state.commands, [0x7032, 0x7032, 0x7034]);
        assert!(transport.is_connected());
    }

    #[tokio::test]
    async fn retries_a_too_short_challenge_once_then_completes_login() {
        let too_short = protocol::encode_bytes_field(1, b"short").unwrap();
        let valid_field = protocol::encode_bytes_field(1, CHALLENGE.as_bytes()).unwrap();
        let state = FakeState {
            challenge_payloads: vec![Some(too_short), Some(valid_field)],
            ..FakeState::default()
        };
        let (mut transport, shared) = make_transport(state);

        transport.connect().await.unwrap();

        let state = shared.lock().unwrap();
        assert_eq!(state.challenge_requests, 2);
        assert_eq!(state.commands, [0x7032, 0x7032, 0x7034]);
        assert!(transport.is_connected());
    }

    #[tokio::test]
    async fn two_unusable_challenges_fail_cleanly_without_a_third_request() {
        let malformed_field = vec![0x00, 0x0d, 0x00, 0x10, b'x'];
        let too_short = protocol::encode_bytes_field(1, b"short").unwrap();
        let state = FakeState {
            challenge_payloads: vec![Some(malformed_field), Some(too_short)],
            ..FakeState::default()
        };
        let (mut transport, shared) = make_transport(state);

        assert!(matches!(
            transport.connect().await,
            Err(crate::PecronError::Authentication { ref message, .. })
                if message == "BLE device did not provide a valid challenge"
        ));

        let state = shared.lock().unwrap();
        assert_eq!(state.challenge_requests, 2);
        assert_eq!(state.commands, [0x7032, 0x7032]);
        assert_eq!(state.disconnects, 1);
        assert!(!transport.is_connected());
    }

    #[tokio::test]
    async fn challenge_gatt_write_error_does_not_retry() {
        let state = FakeState {
            fail_challenge_write: true,
            ..FakeState::default()
        };
        let (mut transport, shared) = make_transport(state);

        assert!(matches!(
            transport.connect().await,
            Err(crate::PecronError::Transport(_))
        ));

        let state = shared.lock().unwrap();
        assert_eq!(state.challenge_requests, 1);
        assert_eq!(state.commands, [0x7032]);
        assert_eq!(state.disconnects, 1);
        assert!(!transport.is_connected());
    }

    #[tokio::test]
    async fn rejected_authentication_disconnects_and_clears_iv() {
        let state = FakeState {
            reject_login: true,
            ..FakeState::default()
        };
        let (mut transport, shared) = make_transport(state);
        assert!(matches!(
            transport.connect().await,
            Err(crate::PecronError::Authentication { .. })
        ));
        assert!(!transport.is_connected());
        assert_eq!(shared.lock().unwrap().disconnects, 1);
    }

    #[tokio::test]
    async fn rejects_an_att_mtu_too_small_for_the_login_packet() {
        let state = FakeState {
            negotiated_mtu: Some(23),
            ..FakeState::default()
        };
        let (mut transport, shared) = make_transport(state);
        assert!(transport.connect().await.is_err());
        assert_eq!(shared.lock().unwrap().disconnects, 1);
        assert!(!transport.is_connected());
    }

    #[tokio::test]
    async fn ble_status_excludes_short_control_ack_from_merged_fields_and_readback() {
        let (mut transport, shared) = make_transport(FakeState {
            apply_control: false,
            status_ack: Some([0x01, 0x31]), // DC switch true if parsed as TTLV
            ..FakeState::default()
        });
        transport.set_controls(HashMap::from([(38, "dc_switch_hm".to_owned())]));
        transport.connect().await.unwrap();

        let status = transport.read_status().await.unwrap();
        assert_eq!(status["battery_percentage"], 80);
        assert_eq!(status["dc_switch_hm"], false);
        assert!(
            !transport
                .send_control(38, ControlValue::Bool(true))
                .await
                .unwrap()
        );
        assert_eq!(
            shared.lock().unwrap().commands,
            [0x7032, 0x7034, 0x0011, 0x0013, 0x0011]
        );
    }

    #[tokio::test]
    async fn ble_status_excludes_short_control_ack_without_triggering_empty_retry() {
        let (mut transport, shared) = make_transport(FakeState {
            status_ack: Some([0x01, 0x41]), // AC switch true if parsed as TTLV
            status_ack_only: true,
            ..FakeState::default()
        });
        transport.connect().await.unwrap();
        assert!(transport.read_status().await.unwrap().is_empty());
        assert_eq!(shared.lock().unwrap().commands, [0x7032, 0x7034, 0x0011]);
    }

    #[tokio::test]
    async fn reads_split_multi_packet_and_unencrypted_status_with_one_empty_retry() {
        let state = FakeState {
            omit_first_status: true,
            ..FakeState::default()
        };
        let (mut transport, shared) = make_transport(state);
        transport.set_controls(HashMap::from([(38, "dc_switch_hm".to_owned())]));
        transport.connect().await.unwrap();
        let status = transport.read_status().await.unwrap();
        assert_eq!(status.get("battery_percentage"), Some(&json!(80)));
        assert_eq!(status.get("dc_switch_hm"), Some(&json!(false)));
        let state = shared.lock().unwrap();
        assert_eq!(state.status_requests, 2);
        assert_eq!(
            state
                .commands
                .iter()
                .filter(|command| **command == 0x0011)
                .count(),
            2
        );
        assert!(!state.commands.contains(&0x0013));
    }

    #[tokio::test]
    async fn status_decode_uses_product_tsl_ids_for_custom_and_static_fields() {
        let state = FakeState {
            // ID 999 is a custom BOOL and ID 1 overrides the static battery
            // name, matching the upstream dynamic-TTLV protocol contract.
            status_extra: vec![0x1f, 0x39],
            ..FakeState::default()
        };
        let (mut transport, shared) = make_transport(state);
        let properties = [
            crate::TslProperty::from_api(&serde_json::json!({
                "code": "custom_switch", "id": 999, "dataType": "BOOL"
            }))
            .unwrap(),
            crate::TslProperty::from_api(&serde_json::json!({
                "code": "renamed_battery", "id": 1, "dataType": "INT"
            }))
            .unwrap(),
        ];
        transport.set_controls(crate::TslProperty::datapoint_map(&properties));
        transport.connect().await.unwrap();
        let status = transport.read_status().await.unwrap();
        assert_eq!(status.get("custom_switch"), Some(&json!(true)));
        assert_eq!(status.get("renamed_battery"), Some(&json!(80)));
        assert!(!status.contains_key("battery_percentage"));
        assert_eq!(shared.lock().unwrap().status_requests, 1);
    }

    #[tokio::test]
    async fn cloud_recovery_refreshes_local_status_mappings_on_connected_ble_source() {
        use crate::transport::selection::{StatusTsl, TransportCoordinator, TransportPolicy};

        let (transport, shared) = make_transport(FakeState {
            status_extra: vec![0x01, 0x41, 0x01, 0x78], // ID 40 true, ID 47 false
            ..FakeState::default()
        });
        let catalog = |id| {
            vec![
                crate::TslProperty::from_api(&json!({
                    "code": "ac_switch_hm", "id": id, "dataType": "BOOL"
                }))
                .unwrap(),
            ]
        };
        let status_tsl = StatusTsl::new(catalog(40));
        let source = Arc::new(BleStatusSource::new(transport).with_status_tsl(status_tsl.clone()));
        let policy =
            TransportPolicy::new(crate::TransportMode::BleOnly, Duration::from_secs(1)).unwrap();
        let coordinator = TransportCoordinator::new(policy, "E300LFP", vec![source.clone()])
            .unwrap()
            .with_status_tsl(status_tsl);

        source.ensure_connected("DEVICE-0001").await.unwrap();
        let startup = source.read_status("DEVICE-0001").await.unwrap().unwrap();
        assert_eq!(startup.values["ac_switch_hm"], true);
        coordinator.replace_status_tsl(catalog(47)).await;
        let current = source.read_status("DEVICE-0001").await.unwrap().unwrap();
        assert_eq!(current.values["ac_switch_hm"], false);
        assert_eq!(current.values["field_40"], true);
        let state = shared.lock().unwrap();
        assert_eq!(
            state
                .commands
                .iter()
                .filter(|command| **command == 0x7032)
                .count(),
            1
        );
        assert_eq!(state.status_requests, 2);
    }

    #[tokio::test]
    async fn managed_ble_status_adapter_preserves_per_device_tsl_maps() {
        let (transport_one, _) = make_transport(FakeState {
            status_extra: vec![0x1f, 0x39],
            ..FakeState::default()
        });
        let (transport_two, _) = make_transport(FakeState {
            status_extra: vec![0x1f, 0x38],
            ..FakeState::default()
        });
        let properties_one = [
            crate::TslProperty::from_api(&serde_json::json!({
                "code": "device_one_custom", "id": 999, "dataType": "BOOL"
            }))
            .unwrap(),
            crate::TslProperty::from_api(&serde_json::json!({
                "code": "device_one_battery", "id": 1, "dataType": "INT"
            }))
            .unwrap(),
        ];
        let properties_two = [
            crate::TslProperty::from_api(&serde_json::json!({
                "code": "device_two_custom", "id": 999, "dataType": "BOOL"
            }))
            .unwrap(),
            crate::TslProperty::from_api(&serde_json::json!({
                "code": "device_two_battery", "id": 1, "dataType": "INT"
            }))
            .unwrap(),
        ];
        let source_one = BleStatusSource::new_with_controls(
            transport_one,
            crate::TslProperty::datapoint_map(&properties_one),
        );
        let source_two = BleStatusSource::new_with_controls(
            transport_two,
            crate::TslProperty::datapoint_map(&properties_two),
        );
        source_one.ensure_connected("DEVICE-0001").await.unwrap();
        source_two.ensure_connected("DEVICE-0001").await.unwrap();
        let first = source_one
            .read_status("DEVICE-0001")
            .await
            .unwrap()
            .unwrap()
            .values;
        let second = source_two
            .read_status("DEVICE-0001")
            .await
            .unwrap()
            .unwrap()
            .values;
        assert_eq!(first.get("device_one_custom"), Some(&json!(true)));
        assert_eq!(first.get("device_one_battery"), Some(&json!(80)));
        assert!(!first.contains_key("device_two_custom"));
        assert_eq!(second.get("device_two_custom"), Some(&json!(false)));
        assert_eq!(second.get("device_two_battery"), Some(&json!(80)));
        assert!(!second.contains_key("device_one_custom"));
    }

    #[tokio::test]
    async fn legacy_ble_status_constructor_keeps_transport_mapping() {
        let (mut transport, _) = make_transport(FakeState {
            status_extra: vec![0x1f, 0x39],
            ..FakeState::default()
        });
        let properties = [crate::TslProperty::from_api(&serde_json::json!({
            "code": "legacy_custom", "id": 999, "dataType": "BOOL"
        }))
        .unwrap()];
        transport.set_controls(crate::TslProperty::datapoint_map(&properties));
        let source = BleStatusSource::new(transport);
        source.ensure_connected("DEVICE-0001").await.unwrap();
        let status = source.read_status("DEVICE-0001").await.unwrap().unwrap();
        assert_eq!(status.values.get("legacy_custom"), Some(&json!(true)));
    }

    #[tokio::test]
    async fn numeric_local_write_requires_a_complete_ble_result() {
        for (reply, expected) in [
            (Some(vec![0x00, 0x0a, 0x00, 0x00]), Some(true)),
            (Some(vec![0x00, 0x0a, 0x00, 0x01]), Some(false)),
            (Some(Vec::new()), None),
            (Some(encrypted(&[0x00, 0x0a, 0x00, 0x00])), Some(true)),
            (Some(encrypted(&[0x00, 0x0a, 0x00, 0x01])), Some(false)),
            (Some(encrypted(&[0x00, 0x12, 0x00, 0x00])), None),
            (Some(vec![0xff; 16]), None),
            (None, None),
        ] {
            let (mut transport, shared) = make_transport(FakeState {
                control_result: reply,
                ..FakeState::default()
            });
            transport.connect().await.unwrap();
            let result = transport
                .send_control_without_verification(51, ControlValue::Number(25))
                .await;
            match expected {
                Some(applied) => assert_eq!(result.unwrap(), applied),
                None => assert!(matches!(
                    result,
                    Err(crate::PecronError::LocalControlIndeterminate)
                )),
            }
            let peer = shared.lock().unwrap();
            let sent = peer
                .writes
                .iter()
                .map(|frame| protocol::parse_stuffed_packet(frame).unwrap())
                .filter(|frame| frame.command == 0x0013)
                .collect::<Vec<_>>();
            assert_eq!(sent.len(), 1);
            assert_eq!(sent[0].payload, encrypted(&[0x01, 0x9a, 0x00, 0x19]));
        }
    }

    #[tokio::test]
    async fn local_only_router_sends_validated_numeric_tsl_to_ble() {
        let (transport, peer) = make_transport(FakeState {
            control_result: Some(encrypted(&[0x00, 0x0a, 0x00, 0x00])),
            ..FakeState::default()
        });
        let device = crate::Device {
            product_key: "PK".into(),
            device_key: "DEVICE-0001".into(),
            ..Default::default()
        };
        let property = crate::TslProperty::from_api(&json!({
            "code": "numeric_config", "id": 51, "dataType": "ENUM", "subType": "RW",
            "specs": {"0": "Off", "25": "Low"},
        }))
        .unwrap();
        let mapping =
            crate::control_datapoints_for_tsl(std::slice::from_ref(&property), None).unwrap();
        let backend = crate::BleControlBackend::new(&device, transport, mapping).unwrap();
        let router = crate::ControlRouter::new(vec![Arc::new(backend)]);
        assert!(
            router
                .set(&device, &property, crate::PropertyValue::Integer(24), false)
                .await
                .is_err()
        );
        assert!(peer.lock().unwrap().commands.is_empty());
        let result = router
            .set(&device, &property, crate::PropertyValue::Integer(25), false)
            .await
            .unwrap();
        assert_eq!(result.transport, crate::TransportKind::Ble);
        assert_eq!(peer.lock().unwrap().commands, [0x7032, 0x7034, 0x0013]);
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_raw_local_write_discards_the_ble_session() {
        let (mut transport, _) = make_transport(FakeState::default());
        transport.config.control_indication_timeout = Duration::from_secs(1);
        transport.iv = Some(SESSION_IV);
        let written_commands = Arc::new(Mutex::new(Vec::new()));
        transport.connection = Some(Box::new(TimedIndications {
            steps: VecDeque::new(),
            repeat: Some((
                Duration::from_millis(1),
                protocol::build_local_packet(7, 0x0012, &[]).unwrap(),
            )),
            write_delay: Duration::ZERO,
            written_commands: written_commands.clone(),
        }));
        assert!(
            tokio::time::timeout(
                Duration::from_millis(30),
                transport.send_control_without_verification(51, ControlValue::Integer(1)),
            )
            .await
            .is_err()
        );
        assert_eq!(*written_commands.lock().unwrap(), [0x0013]);
        assert!(!transport.is_connected());
        transport.disconnect().await;
    }

    #[tokio::test(start_paused = true)]
    async fn unrelated_ble_indications_cannot_extend_the_write_result_deadline() {
        let (mut transport, _) = make_transport(FakeState::default());
        transport.config.control_indication_timeout = Duration::from_millis(40);
        transport.iv = Some(SESSION_IV);
        let started = tokio::time::Instant::now();
        let unrelated = protocol::build_local_packet(7, 0x0012, &[]).unwrap();
        let accepted = protocol::build_local_packet(7, 0x7036, &[0x00, 0x0a, 0x00, 0x00]).unwrap();
        let steps = [10, 20, 30, 40]
            .into_iter()
            .map(|ms| (started + Duration::from_millis(ms), unrelated.clone()))
            .chain([(started + Duration::from_millis(45), accepted)])
            .collect();
        let written = Arc::new(Mutex::new(Vec::new()));
        transport.connection = Some(Box::new(TimedIndications {
            steps,
            repeat: None,
            write_delay: Duration::ZERO,
            written_commands: written.clone(),
        }));
        assert!(matches!(
            transport
                .send_control_without_verification(51, ControlValue::Integer(1))
                .await,
            Err(crate::PecronError::LocalControlIndeterminate),
        ));
        assert!(started.elapsed() < Duration::from_millis(45));
        assert_eq!(*written.lock().unwrap(), [0x0013]);
    }

    #[tokio::test]
    async fn explicit_control_uses_readback_and_reports_silent_rejection() {
        let (mut transport, shared) = make_transport(FakeState::default());
        transport.set_controls(HashMap::from([(38, "dc_switch_hm".to_owned())]));
        transport.connect().await.unwrap();
        assert!(
            transport
                .send_control(38, super::ControlValue::Bool(true))
                .await
                .unwrap()
        );
        assert_eq!(
            shared.lock().unwrap().commands,
            [0x7032, 0x7034, 0x0013, 0x0011]
        );

        let rejected = FakeState {
            apply_control: false,
            ..FakeState::default()
        };
        let (mut transport, _) = make_transport(rejected);
        transport.set_controls(HashMap::from([(38, "dc_switch_hm".to_owned())]));
        transport.connect().await.unwrap();
        assert!(
            !transport
                .send_control(38, super::ControlValue::Bool(true))
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn upstream_tsl_control_validation_rejects_direct_ble_writes() {
        let (mut transport, shared) = make_transport(FakeState::default());
        transport.connect().await.unwrap();
        let initial = shared.lock().unwrap().writes.len();
        let property = |id, access| {
            crate::TslProperty::from_api(&serde_json::json!({
                "code": format!("synthetic_{id}"), "id": id, "subType": access, "dataType": "ENUM",
                "specs": {"1":"Low", "3":"High"}
            }))
            .unwrap()
        };
        transport.set_control_catalog(HashMap::from([
            (50, property(50, "RW")),
            (51, property(51, "R")),
        ]));
        for (id, value) in [
            (50, ControlValue::Number(2)),
            (51, ControlValue::Number(1)),
            (52, ControlValue::Number(1)),
        ] {
            assert!(matches!(
                transport.send_control_without_verification(id, value).await,
                Err(crate::PecronError::InvalidInput(_))
            ));
        }
        assert_eq!(shared.lock().unwrap().writes.len(), initial);
    }

    #[tokio::test]
    async fn ble_control_backend_writes_selected_tsl_datapoint_id() {
        let (transport, shared) = make_transport(FakeState::default());
        let device = crate::Device {
            product_key: "product-1".into(),
            device_key: "DEVICE-0001".into(),
            ..crate::Device::default()
        };
        let property = crate::TslProperty::from_api(&serde_json::json!({
            "code": "custom_switch", "id": 731, "subType": "RW"
        }))
        .unwrap();
        let datapoints =
            crate::control_datapoints_for_tsl(std::slice::from_ref(&property), None).unwrap();
        let backend = crate::BleControlBackend::new(&device, transport, datapoints).unwrap();
        let result = crate::ControlBackend::write(
            &backend,
            &device,
            &property,
            &crate::PropertyValue::Bool(true),
            false,
        )
        .await
        .unwrap();
        assert!(matches!(
            result,
            crate::BackendWrite::Applied {
                verification: crate::ControlVerification::NotRequested,
                ..
            }
        ));

        let state = shared.lock().unwrap();
        let write = state
            .writes
            .iter()
            .rev()
            .find_map(|bytes| protocol::parse_stuffed_packet(bytes).ok())
            .filter(|packet| packet.command == 0x0013)
            .expect("custom BLE control packet");
        let plain = Decryptor::<Aes128>::new((&KEY).into(), (&SESSION_IV).into())
            .decrypt_padded_vec_mut::<Pkcs7>(&write.payload)
            .unwrap();
        assert_eq!(
            protocol::parse_fields(&plain).unwrap(),
            [protocol::TtlvField {
                id: 731,
                value: protocol::TtlvValue::Bool(true)
            }]
        );
    }

    #[tokio::test]
    async fn managed_rule_control_catalog_refresh_ble_uses_refreshed_datapoint_id() {
        let (transport, shared) = make_transport(FakeState::default());
        let device = crate::Device {
            product_key: "product-1".into(),
            device_key: "DEVICE-0001".into(),
            ..crate::Device::default()
        };
        let recovered_property = crate::TslProperty::from_api(&serde_json::json!({
            "code": "ac_switch_hm", "id": 38, "dataType": "BOOL", "subType": "RW"
        }))
        .unwrap();
        // The refreshed AC ID is the stale startup ID for DC. A single
        // property write must not reject this otherwise valid ID swap.
        let session = super::BleDeviceSession::new(transport);
        let startup_properties = [("ac_switch_hm", 40), ("dc_switch_hm", 38)].map(|(code, id)| {
            crate::TslProperty::from_api(
                &serde_json::json!({"code":code,"id":id,"dataType":"BOOL","subType":"RW"}),
            )
            .unwrap()
        });
        let status = crate::BleStatusSource::for_session(
            session.clone(),
            crate::transport::selection::StatusTsl::new(startup_properties.to_vec()),
        );
        crate::StatusSource::ensure_connected(&status, &device.device_key)
            .await
            .unwrap();
        crate::StatusSource::read_status(&status, &device.device_key)
            .await
            .unwrap();
        let backend = crate::BleControlBackend::for_session(&device, session, None).unwrap();

        let result = crate::ControlBackend::write(
            &backend,
            &device,
            &recovered_property,
            &crate::PropertyValue::Bool(true),
            false,
        )
        .await
        .unwrap();
        assert!(matches!(
            result,
            crate::BackendWrite::Applied {
                verification: crate::ControlVerification::NotRequested,
                ..
            }
        ));

        let state = shared.lock().unwrap();
        let write = state
            .writes
            .iter()
            .rev()
            .filter_map(|bytes| protocol::parse_stuffed_packet(bytes).ok())
            .find(|packet| packet.command == 0x0013)
            .expect("recovered BLE control packet");
        let plain = Decryptor::<Aes128>::new((&KEY).into(), (&SESSION_IV).into())
            .decrypt_padded_vec_mut::<Pkcs7>(&write.payload)
            .unwrap();
        assert_eq!(
            protocol::parse_fields(&plain).unwrap(),
            [protocol::TtlvField {
                id: 38,
                value: protocol::TtlvValue::Bool(true)
            }]
        );
    }

    #[tokio::test]
    async fn ble_low_selected_id_uses_fixed_tag_and_selected_readback_only() {
        for (status_extra, expected_verification) in [
            (vec![0x01, 0x40], crate::ControlVerification::Mismatch),
            (vec![0x00, 0xf9], crate::ControlVerification::Verified),
        ] {
            let (transport, shared) = make_transport(FakeState {
                status_extra,
                ..FakeState::default()
            });
            let device = crate::Device {
                product_key: "product-1".into(),
                device_key: "DEVICE-0001".into(),
                ..crate::Device::default()
            };
            let property = crate::TslProperty::from_api(&serde_json::json!({
                "code": "ac_switch_hm", "id": 31, "dataType": "BOOL", "subType": "rw"
            }))
            .unwrap();
            let datapoints =
                crate::control_datapoints_for_tsl(std::slice::from_ref(&property), None).unwrap();
            let backend = crate::BleControlBackend::new(&device, transport, datapoints).unwrap();
            let result = crate::ControlBackend::write(
                &backend,
                &device,
                &property,
                &crate::PropertyValue::Bool(true),
                true,
            )
            .await
            .unwrap();
            assert!(matches!(
                result,
                crate::BackendWrite::Applied { verification, .. }
                    if verification == expected_verification
            ));
            let state = shared.lock().unwrap();
            let write = state
                .writes
                .iter()
                .rev()
                .filter_map(|bytes| protocol::parse_stuffed_packet(bytes).ok())
                .find(|packet| packet.command == 0x0013)
                .expect("custom BLE control packet");
            let plain = Decryptor::<Aes128>::new((&KEY).into(), (&SESSION_IV).into())
                .decrypt_padded_vec_mut::<Pkcs7>(&write.payload)
                .unwrap();
            assert_eq!(plain, [0x00, 0xf9]);
        }
    }

    #[tokio::test]
    async fn ble_readback_requires_exact_id_when_code_matches_generated_field_name() {
        let (transport, shared) = make_transport(FakeState {
            status_extra: vec![0xff, 0xf9], // ID 8191, BOOL true.
            ..FakeState::default()
        });
        let device = crate::Device {
            product_key: "product-1".into(),
            device_key: "DEVICE-0001".into(),
            ..crate::Device::default()
        };
        let property = crate::TslProperty::from_api(&serde_json::json!({
            "code": "field_8191", "id": 31, "dataType": "BOOL", "subType": "RW"
        }))
        .unwrap();
        let datapoints =
            crate::control_datapoints_for_tsl(std::slice::from_ref(&property), None).unwrap();
        let backend = crate::BleControlBackend::new(&device, transport, datapoints).unwrap();
        let result = crate::ControlBackend::write(
            &backend,
            &device,
            &property,
            &crate::PropertyValue::Bool(true),
            true,
        )
        .await
        .unwrap();
        assert!(matches!(
            result,
            crate::BackendWrite::Applied {
                verification: crate::ControlVerification::Mismatch,
                ..
            }
        ));
        let state = shared.lock().unwrap();
        let write = state
            .writes
            .iter()
            .rev()
            .filter_map(|bytes| protocol::parse_stuffed_packet(bytes).ok())
            .find(|packet| packet.command == 0x0013)
            .expect("custom BLE control packet");
        let plain = Decryptor::<Aes128>::new((&KEY).into(), (&SESSION_IV).into())
            .decrypt_padded_vec_mut::<Pkcs7>(&write.payload)
            .unwrap();
        assert_eq!(plain, [0x00, 0xf9]);
    }

    #[tokio::test]
    async fn ble_control_readback_ignores_nested_field_with_same_datapoint_id() {
        let (transport, shared) = make_transport(FakeState {
            // Host-packet child ID 2 must not verify root control datapoint 2.
            status_extra: vec![0x01, 0x1c, 0x00, 0x01, 0x00, 0x11],
            ..FakeState::default()
        });
        let device = crate::Device {
            product_key: "product-1".into(),
            device_key: "DEVICE-0001".into(),
            ..crate::Device::default()
        };
        let property = crate::TslProperty::from_api(&serde_json::json!({
            "code": "custom_switch", "id": 2, "dataType": "BOOL", "subType": "RW"
        }))
        .unwrap();
        let datapoints =
            crate::control_datapoints_for_tsl(std::slice::from_ref(&property), None).unwrap();
        let backend = crate::BleControlBackend::new(&device, transport, datapoints).unwrap();
        let result = crate::ControlBackend::write(
            &backend,
            &device,
            &property,
            &crate::PropertyValue::Bool(true),
            true,
        )
        .await
        .unwrap();
        assert!(
            matches!(
                result,
                crate::BackendWrite::Applied {
                    verification: crate::ControlVerification::Mismatch,
                    ..
                }
            ),
            "unexpected nested-field verification result: {result:?}"
        );
        let state = shared.lock().unwrap();
        let write = state
            .writes
            .iter()
            .rev()
            .filter_map(|bytes| protocol::parse_stuffed_packet(bytes).ok())
            .find(|packet| packet.command == 0x0013)
            .expect("custom BLE control packet");
        let plain = Decryptor::<Aes128>::new((&KEY).into(), (&SESSION_IV).into())
            .decrypt_padded_vec_mut::<Pkcs7>(&write.payload)
            .unwrap();
        assert_eq!(plain, [0x00, 0x11]);
    }

    #[tokio::test]
    async fn transient_control_opt_out_sends_no_readback_request() {
        let (mut transport, shared) = make_transport(FakeState::default());
        transport.set_controls(HashMap::from([(38, "dc_switch_hm".to_owned())]));
        transport.connect().await.unwrap();
        assert!(
            transport
                .send_control_without_verification(38, super::ControlValue::Bool(true))
                .await
                .unwrap()
        );
        assert_eq!(shared.lock().unwrap().commands, [0x7032, 0x7034, 0x0013]);
    }

    #[test]
    fn parses_concatenated_and_fragmented_indication_frames_and_ignores_tail_noise() {
        let first = protocol::build_local_packet(1, 0x0012, &[0xaa, 0x55, 0xaa]).unwrap();
        let second = protocol::build_local_packet(2, 0x0014, &[0x01, 0x31]).unwrap();
        let mut stream = b"noise".to_vec();
        stream.extend_from_slice(&first);
        stream.extend_from_slice(&second);
        stream.extend_from_slice(&[0xaa, 0xaa, 0x00]);
        let parsed = parse_indication_packets(&stream, 4).unwrap();
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].payload, [0xaa, 0x55, 0xaa]);
        assert_eq!(parsed[1].command, 0x0014);
    }

    #[test]
    fn ble_indication_unstuffing_preserves_magic_before_0x55_length() {
        let control = protocol::build_local_packet(11, 0x0011, &[0x01, 0x02]).unwrap();
        let payload = vec![0x33; 0x5500 - 5];
        let large = protocol::build_local_packet(12, 0x0022, &payload).unwrap();
        assert_eq!(&large[2..4], &[0x55, 0x00]);
        let following = protocol::build_local_packet(13, 0x0033, &[0xaa, 0x55]).unwrap();

        // The high-length frame is also valid when it begins at buffer offset
        // zero; retain this control beside the shifted-frame reproducer.
        let at_zero = parse_indication_packets(&large, 1).unwrap();
        assert_eq!(at_zero.len(), 1);
        assert_eq!(at_zero[0].packet_id, 12);
        assert_eq!(at_zero[0].payload, payload);

        // Keep one frame at offset zero, then force raw magic to be found after
        // arbitrary prefix bytes and a preceding complete frame. The large
        // frame's first length byte is 0x55 and must not be mistaken for an
        // escape after its AA AA magic.
        let mut stream = control.clone();
        stream.extend_from_slice(b"noise");
        stream.extend_from_slice(&large);
        stream.extend_from_slice(&following);
        stream.extend_from_slice(&[0x99, 0xaa, 0xaa, 0xaa, 0x00]);

        let parsed = parse_indication_packets(&stream, 4).unwrap();
        assert_eq!(parsed.len(), 3);
        assert_eq!(parsed[0].packet_id, 11);
        assert_eq!(parsed[0].command, 0x0011);
        assert_eq!(parsed[0].payload, [0x01, 0x02]);
        assert_eq!(parsed[1].packet_id, 12);
        assert_eq!(parsed[1].command, 0x0022);
        assert_eq!(parsed[1].payload, payload);
        assert_eq!(parsed[2].packet_id, 13);
        assert_eq!(parsed[2].command, 0x0033);
        assert_eq!(parsed[2].payload, [0xaa, 0x55]);

        let mut bad_checksum = large.clone();
        bad_checksum[4] ^= 0x01;
        bad_checksum.extend_from_slice(&following);
        let recovered = parse_indication_packets(&bad_checksum, 1).unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].packet_id, 13);

        assert!(parse_indication_packets(&stream, 2).is_err());
    }

    #[test]
    fn indication_buffer_enforces_configured_bound() {
        let mut bytes = vec![1, 2];
        assert!(append_indication(&mut bytes, &[3], 2).is_err());
        assert_eq!(bytes, [1, 2]);
    }

    #[test]
    fn char_selection_prefers_indicate_write_pair_in_same_service() {
        use btleplug::api::{CharPropFlags, Characteristic, Descriptor, WriteType};
        use std::collections::BTreeSet;
        use uuid::Uuid;

        let service = Uuid::parse_str("12345678-1234-5678-1234-56789abcdef0").unwrap();
        let write_uuid = Uuid::parse_str("12345678-1234-5678-1234-56789abcdef1").unwrap();
        let indicate_uuid = Uuid::parse_str("12345678-1234-5678-1234-56789abcdef2").unwrap();
        let cccd = Uuid::from_u128(0x0000290200001000800000805F9B34FB);
        let characteristics = BTreeSet::from([
            Characteristic {
                uuid: write_uuid,
                service_uuid: service,
                properties: CharPropFlags::WRITE,
                descriptors: BTreeSet::new(),
            },
            Characteristic {
                uuid: indicate_uuid,
                service_uuid: service,
                properties: CharPropFlags::INDICATE,
                descriptors: BTreeSet::from([Descriptor {
                    uuid: cccd,
                    service_uuid: service,
                    characteristic_uuid: indicate_uuid,
                }]),
            },
        ]);
        let (writer, indicator, write_type) =
            super::select_characteristics(&characteristics, &BleGattSelection::default()).unwrap();
        assert_eq!(writer.uuid, write_uuid);
        assert_eq!(indicator.uuid, indicate_uuid);
        assert_eq!(write_type, WriteType::WithResponse);
    }
}
