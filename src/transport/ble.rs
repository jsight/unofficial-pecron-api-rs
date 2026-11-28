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
    pin::Pin,
    sync::Arc,
    time::Duration,
};

use aes::Aes128;
use async_trait::async_trait;
use cbc::{Decryptor, Encryptor};
use cipher::{BlockDecryptMut, BlockEncryptMut, KeyIvInit, block_padding::Pkcs7};
use futures_util::StreamExt;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use tokio::time::timeout;
use uuid::Uuid;

use crate::{
    PecronError, Result,
    protocol::{self, TtlvField, TtlvValue},
};

use super::tcp::{AuthKey, ControlValue};

/// BLE advertisement names used by the upstream Pecron monitor.
pub const BLE_DEVICE_PREFIX: &str = "QUEC_BLE";
const DEFAULT_DISCOVERY_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_CONNECTION_TIMEOUT: Duration = Duration::from_secs(15);
const DEFAULT_GATT_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_CHALLENGE_TIMEOUT: Duration = Duration::from_secs(3);
const DEFAULT_STATUS_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_CONTROL_INDICATION_TIMEOUT: Duration = Duration::from_secs(2);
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
    backend: Arc<dyn BleBackend>,
    connection: Option<Box<dyn BleGattConnection>>,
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
            backend,
            connection: None,
            iv: None,
            packet_id: 0,
        })
    }

    /// Replace the optional datapoint-to-TSL mapping used by control read-back.
    pub fn set_controls(&mut self, controls: HashMap<u16, String>) {
        self.controls = controls;
    }

    /// Whether a GATT connection and encrypted session are both active.
    pub fn is_connected(&self) -> bool {
        self.connection.is_some() && self.iv.is_some()
    }

    /// Conservative upper bound for status indication collection, including
    /// the one empty-response retry supported by this transport.
    pub fn status_read_timeout_bound(&self) -> Duration {
        self.config
            .status_timeout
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
    /// An explicit address takes precedence. Without one, a device-key suffix
    /// is matched against advertisement name/address when available; a sole
    /// Pecron advertisement is accepted when the key suffix is not advertised.
    pub async fn connect(&mut self) -> Result<()> {
        self.disconnect().await;
        let result = self.connect_inner().await;
        if result.is_err() {
            self.disconnect().await;
        }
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
            self.config.challenge_timeout + self.config.retry_delay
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
            let fields = protocol::parse_fields(&packet.payload)?;
            if let Some(bytes) = fields
                .iter()
                .find_map(|field| match (&field.id, &field.value) {
                    (1, TtlvValue::Bytes(bytes)) if bytes.len() >= 16 && bytes.len() <= 64 => {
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
        let suffix = self.device_key.as_deref().map(device_key_suffix);
        if let Some(suffix) = suffix {
            let matches = filter_pecron_devices(devices.clone(), Some(&suffix));
            if matches.len() == 1 {
                return Ok(matches.into_iter().next().expect("one match"));
            }
            if matches.len() > 1 {
                return Err(PecronError::InvalidInput(
                    "BLE device-key suffix matches multiple advertisements".to_owned(),
                ));
            }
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
        let mut output = Vec::new();
        let first = timeout(first_wait, connection.next_indication()).await;
        match first {
            Ok(result) => {
                if let Some(chunk) = result? {
                    append_indication(&mut output, &chunk, self.config.max_indication_bytes)?;
                } else {
                    return Ok(output);
                }
            }
            Err(_) => return Ok(output),
        }
        loop {
            match timeout(quiet_wait, connection.next_indication()).await {
                Ok(Ok(Some(chunk))) => {
                    append_indication(&mut output, &chunk, self.config.max_indication_bytes)?;
                }
                Ok(Ok(None)) | Err(_) => break,
                Ok(Err(error)) => return Err(error),
            }
        }
        Ok(output)
    }

    /// Disconnect and clear the encryption session. Safe to call repeatedly.
    pub async fn disconnect(&mut self) {
        self.iv = None;
        if let Some(mut connection) = self.connection.take() {
            let _ = connection.disconnect().await;
        }
    }

    /// Request telemetry, merge encrypted and unencrypted TTLV field payloads,
    /// and retry once when no response indication arrives.
    pub async fn read_status(&mut self) -> Result<Map<String, Value>> {
        let result = self.read_status_inner().await;
        if result.is_err() {
            self.disconnect().await;
        }
        result
    }

    async fn read_status_inner(&mut self) -> Result<Map<String, Value>> {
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
                    self.config.status_timeout + self.config.retry_delay,
                    self.config.status_quiet_timeout,
                )
                .await?;
        }
        let packets = parse_indication_packets(&response, self.config.max_status_packets)?;
        let mut fields = Vec::<TtlvField>::new();
        for packet in packets {
            if packet.payload.is_empty() {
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
        protocol::fields_to_map(&fields, Some(&self.controls)).map_err(Into::into)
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
        let state = match self.read_status().await {
            Ok(state) => state,
            Err(_) => return Ok(false),
        };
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
        if !self.is_connected() {
            return Ok(false);
        }
        if id > 0x1fff {
            return Err(PecronError::InvalidInput(
                "BLE control datapoint ID must be between 0 and 8191".to_owned(),
            ));
        }
        let result = async {
            let payload = match value {
                ControlValue::Bool(enabled) => {
                    protocol::encode_varint(u64::from((id << 3) | u16::from(enabled)))
                }
                ControlValue::Number(number) => {
                    let mut field = ((id << 3) | 2).to_be_bytes().to_vec();
                    field.push(number);
                    field
                }
            };
            let encrypted = self.encrypt(&payload)?;
            let packet = protocol::build_local_packet(self.next_id(), 0x0013, &encrypted)?;
            self.write(&packet).await?;
            let _response = self
                .collect_indications(
                    self.config.control_indication_timeout,
                    self.config.control_indication_timeout,
                )
                .await?;
            Ok(true)
        }
        .await;
        if result.is_err() {
            self.disconnect().await;
        }
        result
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
    let unstuffed = protocol::byte_unstuff(raw);
    let mut cursor = 0;
    let mut packets = Vec::new();
    while cursor + 4 <= unstuffed.len() {
        if unstuffed[cursor..cursor + 2] != [0xaa, 0xaa] {
            cursor += 1;
            continue;
        }
        let declared = u16::from_be_bytes([unstuffed[cursor + 2], unstuffed[cursor + 3]]) as usize;
        let Some(total) = 4_usize.checked_add(declared) else {
            cursor += 1;
            continue;
        };
        if declared < 5 || total > protocol::MAX_FRAME_SIZE {
            cursor += 1;
            continue;
        }
        if cursor + total > unstuffed.len() {
            break;
        }
        match protocol::parse_unstuffed_packet(&unstuffed[cursor..cursor + total]) {
            Ok(packet) => {
                packets.push(packet);
                if packets.len() > max_packets {
                    return Err(PecronError::InvalidResponse(
                        "BLE indication packet count exceeded configured limit".to_owned(),
                    ));
                }
                cursor += total;
            }
            Err(_) => cursor += 1,
        }
    }
    Ok(packets)
}

fn normalize_address(address: &str) -> String {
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
        })
    }
}

#[async_trait]
impl BleBackend for BtleplugBackend {
    async fn scan(&self, duration: Duration) -> Result<Vec<BleAdvertisement>> {
        use btleplug::api::{Central as _, Peripheral as _, ScanFilter};

        self.adapter
            .start_scan(ScanFilter::default())
            .await
            .map_err(ble_backend_error)?;
        tokio::time::sleep(duration).await;
        self.adapter.stop_scan().await.map_err(ble_backend_error)?;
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
        timeout(DEFAULT_CONNECTION_TIMEOUT, peripheral.connect())
            .await
            .map_err(|_| PecronError::Transport("BLE link connect timed out".to_owned()))?
            .map_err(ble_backend_error)?;

        let result = async {
            peripheral
                .discover_services()
                .await
                .map_err(ble_backend_error)?;
            let characteristics = peripheral.characteristics();
            let (write_characteristic, indicate_characteristic, write_type) =
                select_characteristics(&characteristics, selection)?;
            let notifications = peripheral
                .notifications()
                .await
                .map_err(ble_backend_error)?;
            Ok::<_, PecronError>((
                write_characteristic,
                indicate_characteristic,
                write_type,
                notifications,
            ))
        }
        .await;
        match result {
            Ok((write_characteristic, indicate_characteristic, write_type, notifications)) => {
                Ok(Box::new(BtleplugGattConnection {
                    peripheral,
                    write_characteristic,
                    indicate_characteristic,
                    write_type,
                    notifications,
                }))
            }
            Err(error) => {
                let _ = peripheral.disconnect().await;
                Err(error)
            }
        }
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
        let _ = self
            .peripheral
            .unsubscribe(&self.indicate_characteristic)
            .await;
        self.peripheral
            .disconnect()
            .await
            .map_err(ble_backend_error)
    }
}

fn ble_backend_error(error: impl fmt::Display) -> PecronError {
    PecronError::Transport(format!("BLE adapter operation failed: {error}"))
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{HashMap, VecDeque},
        sync::Mutex,
        time::Duration,
    };

    use aes::Aes128;
    use async_trait::async_trait;
    use cbc::{Decryptor, Encryptor};
    use cipher::{BlockDecryptMut, BlockEncryptMut, KeyIvInit, block_padding::Pkcs7};
    use serde_json::json;

    use crate::protocol;

    use super::{
        BLE_DEVICE_PREFIX, BleAdvertisement, BleBackend, BleGattConnection, BleGattSelection,
        BleTransport, BleTransportConfig, append_indication, filter_pecron_devices,
        parse_indication_packets,
    };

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
        disconnects: usize,
        challenge_requests: usize,
        status_requests: usize,
        omit_first_challenge: bool,
        omit_first_status: bool,
        reject_login: bool,
        apply_control: bool,
        dc_enabled: bool,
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
                disconnects: 0,
                challenge_requests: 0,
                status_requests: 0,
                omit_first_challenge: false,
                omit_first_status: false,
                reject_login: false,
                apply_control: true,
                dc_enabled: false,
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
            self.state.lock().unwrap().indications_enabled = true;
            Ok(())
        }

        async fn write(&mut self, value: &[u8]) -> crate::Result<()> {
            let packet = protocol::parse_packet(value)?;
            let mut state = self.state.lock().unwrap();
            state.commands.push(packet.command);
            state.writes.push(value.to_vec());
            match packet.command {
                0x7032 => {
                    state.challenge_requests += 1;
                    if !(state.omit_first_challenge && state.challenge_requests == 1) {
                        let field = protocol::encode_bytes_field(1, CHALLENGE.as_bytes())?;
                        enqueue_packet(&mut state, 0x7033, &field, 4)?;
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
                        let battery = encrypted(&[0x00, 0x0a, 0x00, 0x50]);
                        enqueue_packet(&mut state, 0x0012, &battery, 5)?;
                        let dc = if state.dc_enabled {
                            [0x01, 0x31]
                        } else {
                            [0x01, 0x30]
                        };
                        enqueue_packet(&mut state, 0x0014, &dc, 3)?;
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
                    enqueue_packet(&mut state, 0x7036, &[], 4)?;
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
                protocol::parse_packet(&state.writes[1])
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
