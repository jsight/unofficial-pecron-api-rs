//! Encrypted Pecron Wi-Fi transport over TCP/6607.
//!
//! Connection and telemetry reads are passive. A device control is transmitted
//! only after an explicit call to [`LocalTcpTransport::send_control`]. The
//! default control path follows the upstream monitor and verifies the value by
//! reading it back when a TSL code is available.

use std::{
    collections::HashMap,
    fmt,
    net::SocketAddr,
    ops::{Deref, DerefMut},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use aes::Aes128;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use cbc::{Decryptor, Encryptor};
use cipher::{BlockDecryptMut, BlockEncryptMut, KeyIvInit, block_padding::Pkcs7};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::{Instant, timeout},
};
use unicode_general_category::{GeneralCategory, get_general_category};
use zeroize::Zeroize;

use crate::{
    PecronError, PropertyValue, Result, TslProperty,
    protocol::{self, TtlvField, TtlvValue},
};

const DEFAULT_PORT: u16 = 6607;
const DEFAULT_MAX_SYNC_BYTES: usize = 200;
const DEFAULT_MAX_FRAME_SIZE: usize = protocol::MAX_FRAME_SIZE;
const DEFAULT_MAX_STATUS_PACKETS: usize = 10;
pub(super) const LOCAL_WRITE_RESULT_COMMAND: u16 = 0x7036;
pub(super) const LOCAL_WRITE_RESULT_TIMEOUT: Duration = Duration::from_secs(8);

/// Commands permitted by the opt-in E3800/E3800LFP read-only validator.
///
/// The handshake commands are included because they are required to establish
/// an encrypted local session. `0x0011` is the status read request. In
/// particular, the local control command (`0x0013`) is deliberately absent.
pub const READ_ONLY_LOCAL_COMMANDS: &[u16] = &[0x7032, 0x7034, 0x0011];

/// Outbound command policy used by read-only hardware validation.
///
/// This guard is opt-in: ordinary transports retain their existing behavior,
/// while a validator can install it before connecting. The check is made at
/// the transport's sole packet-write boundary, before any bytes are written to
/// the peer.
#[derive(Debug, Default)]
struct ReadOnlyGuardState {
    violated: AtomicBool,
    blocked_commands: Mutex<Vec<u16>>,
}

#[derive(Debug, Clone, Default)]
pub struct ReadOnlyCommandGuard {
    state: Arc<ReadOnlyGuardState>,
}

impl ReadOnlyCommandGuard {
    /// Construct a guard that allows only the local handshake and status-read
    /// commands required by the E3800 read-only check.
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether `command` belongs to the read-only allowlist.
    pub const fn allows(&self, command: u16) -> bool {
        matches!(command, 0x7032 | 0x7034 | 0x0011)
    }

    /// Whether this guard has rejected any outbound command or frame.
    ///
    /// The state is intentionally sticky across reconnects. A caller cannot
    /// hide a blocked control attempt by retrying a later read successfully.
    pub fn has_violation(&self) -> bool {
        self.state.violated.load(Ordering::Acquire)
    }

    /// Return the decoded command IDs rejected by this guard.
    pub fn violation_commands(&self) -> Vec<u16> {
        self.state
            .blocked_commands
            .lock()
            .map(|commands| commands.clone())
            .unwrap_or_default()
    }

    fn record_violation(&self, command: Option<u16>) {
        self.state.violated.store(true, Ordering::Release);
        if let Some(command) = command {
            if let Ok(mut commands) = self.state.blocked_commands.lock() {
                commands.push(command);
            }
        }
    }

    fn check(&self, command: u16) -> Result<()> {
        if self.allows(command) {
            Ok(())
        } else {
            self.record_violation(Some(command));
            Err(PecronError::Transport(format!(
                "read-only local command guard rejected outbound command 0x{command:04X}"
            )))
        }
    }

    /// Validate an outbound local frame before it is handed to the socket.
    ///
    /// The expected command is checked against the command decoded from the
    /// actual frame, then the decoded command is checked against the strict
    /// read-only allowlist. This prevents a caller from accidentally (or
    /// incorrectly) pairing an allowed command ID with a control/malformed
    /// frame.
    pub fn validate_packet(&self, expected_command: u16, bytes: &[u8]) -> Result<()> {
        let packet = protocol::parse_stuffed_packet(bytes).map_err(|_| {
            self.record_violation(None);
            PecronError::Transport(
                "read-only local command guard rejected malformed outbound packet".to_owned(),
            )
        })?;
        if packet.command != expected_command {
            self.record_violation(Some(packet.command));
            return Err(PecronError::Transport(format!(
                "read-only local command guard rejected command mismatch (expected 0x{expected_command:04X}, frame 0x{:04X})",
                packet.command
            )));
        }
        self.check(packet.command)
    }
}

/// Per-device local AES key. The decoded bytes are zeroized on drop and never
/// appear in `Debug` output.
pub struct AuthKey([u8; 16]);

impl AuthKey {
    /// Decode the 16-byte Base64 key returned by Pecron device metadata.
    pub fn from_base64(encoded: &str) -> Result<Self> {
        let mut bytes = STANDARD.decode(encoded).map_err(|_| {
            PecronError::InvalidInput("local auth key must be valid Base64".to_owned())
        })?;
        if bytes.len() != 16 {
            bytes.zeroize();
            return Err(PecronError::InvalidInput(
                "local auth key must decode to exactly 16 bytes".to_owned(),
            ));
        }
        let mut key = [0_u8; 16];
        key.copy_from_slice(&bytes);
        bytes.zeroize();
        Ok(Self(key))
    }

    pub(crate) fn expose(&self) -> &[u8; 16] {
        &self.0
    }
}

impl fmt::Debug for AuthKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AuthKey([REDACTED])")
    }
}

impl Drop for AuthKey {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

fn decimal_digit_value(character: char) -> Option<i128> {
    if get_general_category(character) != GeneralCategory::DecimalNumber {
        return None;
    }

    // Unicode decimal digits are arranged in contiguous zero-through-nine
    // sets. Some mathematical digit alphabets are adjacent, so take the
    // offset within each ten-code-point set rather than assuming the whole
    // contiguous run contains only one set.
    let codepoint = character as u32;
    let mut run_start = codepoint;
    while run_start > 0
        && char::from_u32(run_start - 1).is_some_and(|previous| {
            get_general_category(previous) == GeneralCategory::DecimalNumber
        })
    {
        run_start -= 1;
    }
    Some(i128::from((codepoint - run_start) % 10))
}

fn python_integer_text(value: &str) -> Option<i128> {
    let mut characters = value.trim().chars().peekable();
    let negative = match characters.peek() {
        Some('+') => {
            characters.next();
            false
        }
        Some('-') => {
            characters.next();
            true
        }
        _ => false,
    };

    let mut integer = 0_i128;
    let mut saw_digit = false;
    let mut previous_was_digit = false;
    for character in characters {
        if character == '_' {
            if !previous_was_digit {
                return None;
            }
            previous_was_digit = false;
            continue;
        }
        let digit = decimal_digit_value(character)?;
        integer = integer.checked_mul(10)?.checked_add(digit)?;
        saw_digit = true;
        previous_was_digit = true;
    }

    if !saw_digit || !previous_was_digit {
        return None;
    }
    if negative {
        integer.checked_neg()
    } else {
        Some(integer)
    }
}

fn actual_integer(actual: &Value) -> Option<i128> {
    match actual {
        Value::Number(value) => value.as_i128().or_else(|| {
            let number = value.as_f64()?;
            number.is_finite().then_some(number.trunc() as i128)
        }),
        Value::String(value) => python_integer_text(value),
        Value::Bool(value) => Some(i128::from(*value)),
        _ => None,
    }
}

/// Local TCP timing and framing limits.
#[derive(Debug, Clone)]
pub struct TcpTransportConfig {
    pub port: u16,
    pub connect_timeout: Duration,
    pub handshake_timeout: Duration,
    pub packet_timeout: Duration,
    pub multi_packet_timeout: Duration,
    pub first_read_delay: Duration,
    pub empty_read_retry_delay: Duration,
    pub control_settle_delay: Duration,
    pub max_status_packets: usize,
    pub max_sync_bytes: usize,
    pub max_frame_size: usize,
}

impl Default for TcpTransportConfig {
    fn default() -> Self {
        Self {
            port: DEFAULT_PORT,
            connect_timeout: Duration::from_secs(10),
            handshake_timeout: Duration::from_secs(10),
            packet_timeout: Duration::from_secs(10),
            multi_packet_timeout: Duration::from_secs(3),
            first_read_delay: Duration::from_millis(500),
            empty_read_retry_delay: Duration::from_secs(1),
            control_settle_delay: Duration::from_millis(500),
            max_status_packets: DEFAULT_MAX_STATUS_PACKETS,
            max_sync_bytes: DEFAULT_MAX_SYNC_BYTES,
            max_frame_size: DEFAULT_MAX_FRAME_SIZE,
        }
    }
}

/// Supported explicit local control value types.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlValue {
    Bool(bool),
    /// Unsigned convenience value for an enum/integer control.
    Number(u8),
    /// Signed local integer or numeric enum control.
    Integer(i64),
}

impl ControlValue {
    pub(super) fn encode(self, data_point_id: u16) -> Result<Vec<u8>> {
        match self {
            // Local TCP uses a fixed two-byte big-endian tag even for low
            // datapoint IDs. Cloud MQTT deliberately keeps minimal varints.
            Self::Bool(value) => Ok(((data_point_id << 3) | u16::from(value))
                .to_be_bytes()
                .to_vec()),
            Self::Number(value) => Ok(protocol::encode_local_number_field(
                data_point_id,
                i128::from(value),
                0,
            )?),
            Self::Integer(value) => Ok(protocol::encode_local_number_field(
                data_point_id,
                i128::from(value),
                0,
            )?),
        }
    }

    pub(crate) fn matches(self, actual: &Value) -> bool {
        match self {
            Self::Bool(expected) => match actual {
                Value::Bool(value) => *value == expected,
                Value::Number(value) => value
                    .as_f64()
                    .is_some_and(|number| (number != 0.0) == expected),
                Value::String(value) => (!value.is_empty()) == expected,
                Value::Array(values) => (!values.is_empty()) == expected,
                Value::Object(values) => (!values.is_empty()) == expected,
                Value::Null => !expected,
            },
            Self::Number(expected) => actual_integer(actual) == Some(i128::from(expected)),
            Self::Integer(expected) => actual.as_i64() == Some(expected),
        }
    }
}

/// Stateful encrypted local Wi-Fi client.
pub struct LocalTcpTransport {
    host: String,
    auth_key: AuthKey,
    config: TcpTransportConfig,
    controls: HashMap<u16, String>,
    control_catalog: Option<HashMap<u16, TslProperty>>,
    stream: Option<TcpStream>,
    iv: Option<[u8; 16]>,
    next_packet_id: u16,
    first_read_done: bool,
    retried_empty_read: bool,
    read_history: LocalReadHistory,
    outbound_command_guard: Option<ReadOnlyCommandGuard>,
}

#[derive(Debug, Default, PartialEq, Eq)]
enum LocalReadEnd {
    #[default]
    PacketLimit,
    RequestFailure,
    ConnectionLost,
    QuietTimeout,
    PartialFrame,
    InvalidPacket,
    InvalidPayload,
    InvalidFields,
    UnexpectedCommand(u16),
}

#[derive(Debug, Default)]
struct LocalReadDetail {
    attempts: u8,
    acknowledgements: usize,
    acknowledgement_bytes: usize,
    data_frames: usize,
    payload_bytes: usize,
    fields: usize,
    field_ids: Vec<u16>,
    end: LocalReadEnd,
}

#[derive(Default)]
struct LocalReadHistory {
    consecutive: u32,
    empty_since: Option<Instant>,
    last_success: Option<Instant>,
}

impl LocalReadHistory {
    fn record(
        &mut self,
        label: &str,
        started: Instant,
        fresh: bool,
        detail: &LocalReadDetail,
        has_data: bool,
        connected: bool,
    ) {
        let now = Instant::now();
        let session = if fresh { "fresh" } else { "reused" };
        if has_data {
            if let Some(since) = self.empty_since.take() {
                let message = format!(
                    "Local TCP reads recovered for {label} after {} empty responses over {} ms (session={session}, attempts={})",
                    self.consecutive,
                    now.duration_since(since).as_millis(),
                    detail.attempts,
                );
                if log::log_enabled!(log::Level::Info) {
                    log::info!("{message}");
                } else {
                    use std::io::Write as _;
                    let _ = writeln!(std::io::stderr().lock(), "{message}");
                }
            }
            self.consecutive = 0;
            self.last_success = Some(now);
            return;
        }
        self.empty_since.get_or_insert(started);
        self.consecutive = self.consecutive.saturating_add(1);
        let last_success = self
            .last_success
            .map(|last| now.duration_since(last).as_millis());
        let message = format!(
            "Empty local TCP read for {label} (session={session}, consecutive={}, duration_ms={}, last_success_ms={last_success:?}, {detail:?})",
            self.consecutive,
            now.duration_since(started).as_millis(),
        );
        if connected {
            crate::diagnostics::warn_state_read(module_path!(), format_args!("{message}"));
        } else {
            crate::diagnostics::debug_local_read(format_args!("{message}"));
        }
    }
}

/// Ensures a Wi-Fi session is closed even when an async caller is cancelled.
pub(crate) struct LocalTcpDisconnectGuard<'a> {
    transport: &'a mut LocalTcpTransport,
    keep_connected: bool,
}

impl<'a> LocalTcpDisconnectGuard<'a> {
    pub(crate) fn new(transport: &'a mut LocalTcpTransport) -> Self {
        Self {
            transport,
            keep_connected: false,
        }
    }

    pub(super) fn keep_open(mut self) {
        self.keep_connected = true;
    }
}

impl Deref for LocalTcpDisconnectGuard<'_> {
    type Target = LocalTcpTransport;

    fn deref(&self) -> &Self::Target {
        self.transport
    }
}

impl DerefMut for LocalTcpDisconnectGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.transport
    }
}

impl Drop for LocalTcpDisconnectGuard<'_> {
    fn drop(&mut self) {
        if !self.keep_connected {
            self.transport.disconnect();
        }
    }
}

impl fmt::Debug for LocalTcpTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalTcpTransport")
            .field("host", &self.host)
            .field("port", &self.config.port)
            .field("auth_key", &"[REDACTED]")
            .field("connected", &self.is_connected())
            .finish()
    }
}

impl LocalTcpTransport {
    /// Create a client for a host or IP address using the default port 6607.
    pub fn new(host: impl Into<String>, auth_key_base64: &str) -> Result<Self> {
        Self::with_config(host, auth_key_base64, TcpTransportConfig::default())
    }

    /// Create a client with custom timeouts and safety limits.
    pub fn with_config(
        host: impl Into<String>,
        auth_key_base64: &str,
        config: TcpTransportConfig,
    ) -> Result<Self> {
        let host = host.into();
        if host.trim().is_empty() {
            return Err(PecronError::InvalidInput(
                "local device host cannot be empty".to_owned(),
            ));
        }
        if config.port == 0
            || config.max_status_packets == 0
            || config.max_sync_bytes < 2
            || config.max_frame_size < 9
            || config.max_frame_size > DEFAULT_MAX_FRAME_SIZE
        {
            return Err(PecronError::InvalidInput(
                "invalid local TCP port, packet limit, or frame limit".to_owned(),
            ));
        }
        Ok(Self {
            host,
            auth_key: AuthKey::from_base64(auth_key_base64)?,
            config,
            controls: HashMap::new(),
            control_catalog: None,
            stream: None,
            iv: None,
            next_packet_id: 0,
            first_read_done: false,
            retried_empty_read: false,
            read_history: LocalReadHistory::default(),
            outbound_command_guard: None,
        })
    }

    /// Return this transport with the strict read-only command guard enabled.
    pub fn with_outbound_command_guard(mut self, guard: ReadOnlyCommandGuard) -> Self {
        self.outbound_command_guard = Some(guard);
        self
    }

    /// Provide data-point ID to TSL-code mappings for write read-back checks.
    pub fn set_controls(&mut self, controls: HashMap<u16, String>) {
        self.controls = controls;
    }

    /// Require direct writes to match an explicitly supplied TSL catalog.
    /// An empty catalog disables all writes. Read-back mappings are configured separately.
    pub fn set_control_catalog(&mut self, properties: HashMap<u16, TslProperty>) {
        self.control_catalog = Some(properties);
    }

    /// Change the endpoint after authenticated Wi-Fi rediscovery. Any current
    /// socket is closed before the new address is installed.
    pub fn set_host(&mut self, host: impl Into<String>) -> Result<()> {
        let host = host.into();
        if host.trim().is_empty() {
            return Err(PecronError::InvalidInput(
                "local device host cannot be empty".to_owned(),
            ));
        }
        self.disconnect();
        self.host = host;
        Ok(())
    }

    pub(super) fn use_host(&mut self, host: String) -> Result<()> {
        if self.host == host {
            Ok(())
        } else {
            self.set_host(host)
        }
    }

    /// The previous poll should leave a quiet socket. Discard a socket with
    /// unread traffic or EOF before sending a new read request.
    pub(super) fn reusable_status_socket(&mut self) -> bool {
        if !self.is_connected() {
            return false;
        }
        let mut probe = [0];
        let quiet = self.stream.as_ref().is_some_and(|stream| {
            stream
                .try_read(&mut probe)
                .is_err_and(|error| error.kind() == std::io::ErrorKind::WouldBlock)
        });
        if !quiet {
            self.disconnect();
        }
        quiet
    }

    /// Whether the handshake completed and the encrypted stream is active.
    pub fn is_connected(&self) -> bool {
        self.stream.is_some() && self.iv.is_some()
    }

    /// Conservative upper bound for one status read, including the request
    /// write and packet collection on both the first and retry attempts.
    pub fn status_read_timeout_bound(&self) -> Duration {
        const NANOS_PER_SECOND: u128 = 1_000_000_000;
        let packet_nanos = self
            .config
            .multi_packet_timeout
            .as_nanos()
            .saturating_mul(self.config.max_status_packets as u128);
        let packet_window = match u64::try_from(packet_nanos / NANOS_PER_SECOND) {
            Ok(seconds) => Duration::new(seconds, (packet_nanos % NANOS_PER_SECOND) as u32),
            Err(_) => Duration::MAX,
        };
        let attempt_window = self.config.packet_timeout.saturating_add(packet_window);
        self.config
            .first_read_delay
            .saturating_add(attempt_window)
            .saturating_add(self.config.empty_read_retry_delay)
            .saturating_add(attempt_window)
    }

    /// Connect to TCP/6607 and complete the Pecron random/login exchange.
    pub async fn connect(&mut self) -> Result<()> {
        self.disconnect();
        let addresses = tokio::net::lookup_host((self.host.as_str(), self.config.port))
            .await
            .map_err(io_error)?
            .collect::<Vec<SocketAddr>>();
        if addresses.is_empty() {
            return Err(PecronError::Transport(
                "local host resolved to no addresses".to_owned(),
            ));
        }
        let mut last_error = None;
        let mut stream = None;
        for address in addresses {
            match timeout(self.config.connect_timeout, TcpStream::connect(address)).await {
                Ok(Ok(connected)) => {
                    stream = Some(connected);
                    break;
                }
                Ok(Err(error)) => last_error = Some(error),
                Err(_) => {
                    return Err(PecronError::Transport(
                        "local TCP connect timed out".to_owned(),
                    ));
                }
            }
        }
        self.stream = stream;
        if self.stream.is_none() {
            return Err(last_error.map(io_error).unwrap_or_else(|| {
                PecronError::Transport("local TCP connection failed".to_owned())
            }));
        }

        let result = self.handshake().await;
        if let Err(error) = result {
            self.disconnect();
            return Err(error);
        }
        Ok(())
    }

    /// Close the socket and clear the session IV and per-connection read state.
    pub fn disconnect(&mut self) {
        self.stream = None;
        self.iv = None;
        self.first_read_done = false;
        self.retried_empty_read = false;
    }

    async fn handshake(&mut self) -> Result<()> {
        let request = protocol::build_local_packet(self.next_id(), 0x7032, &[])?;
        self.send_command(0x7032, &request).await?;
        let random_packet = self.read_packet(self.config.handshake_timeout).await?;
        if random_packet.command != 0x7033 {
            return Err(PecronError::Authentication {
                message: "local challenge command was not accepted".to_owned(),
                code: None,
            });
        }
        let fields = protocol::parse_fields(&random_packet.payload)?;
        let random_bytes = fields
            .iter()
            .find_map(|field| match (&field.id, &field.value) {
                (1, TtlvValue::Bytes(bytes)) if !bytes.is_empty() => Some(bytes.as_slice()),
                _ => None,
            });
        let random_bytes = random_bytes.ok_or_else(|| PecronError::Authentication {
            message: "local challenge omitted its random value".to_owned(),
            code: None,
        })?;
        let random =
            std::str::from_utf8(random_bytes).map_err(|_| PecronError::Authentication {
                message: "local challenge random value was not UTF-8".to_owned(),
                code: None,
            })?;
        let mut iv = [0_u8; 16];
        let iv_len = random_bytes.len().min(iv.len());
        iv[..iv_len].copy_from_slice(&random_bytes[..iv_len]);

        let hash_input = format!("{};{random}", hex::encode(self.auth_key.expose()));
        let login_hash = hex::encode(Sha256::digest(hash_input.as_bytes()));
        let login_field = protocol::encode_bytes_field(2, login_hash.as_bytes())?;
        let login_request = protocol::build_local_packet(self.next_id(), 0x7034, &login_field)?;
        self.send_command(0x7034, &login_request).await?;
        let login_packet = self.read_packet(self.config.handshake_timeout).await?;
        if login_packet.command != 0x7035 {
            return Err(PecronError::Authentication {
                message: "local login command was not accepted".to_owned(),
                code: None,
            });
        }
        let login_fields = protocol::parse_fields(&login_packet.payload)?;
        if login_fields.iter().any(|field| match &field.value {
            TtlvValue::Integer(result) => *result != 0,
            TtlvValue::Number(result) => *result != 0.0,
            _ => false,
        }) {
            return Err(PecronError::Authentication {
                message: "local device rejected authentication".to_owned(),
                code: None,
            });
        }
        match login_fields
            .iter()
            .find(|field| field.id == 3)
            .map(|field| &field.value)
        {
            Some(TtlvValue::Integer(0)) => {}
            Some(TtlvValue::Number(result)) if *result == 0.0 => {}
            _ => {
                return Err(PecronError::Authentication {
                    message: "local login response omitted a valid result".to_owned(),
                    code: None,
                });
            }
        }
        self.iv = Some(iv);
        Ok(())
    }

    /// Read and merge up to the configured number of status packets.
    ///
    /// A first read after connect waits 500ms by default. ACK packets are
    /// ignored; data packets (`0x0014`) are decrypted and merged. On an empty
    /// response, one delayed retry is made per connection. Any partial fields
    /// received before a disconnect are returned to the caller.
    pub async fn read_status(&mut self) -> Result<Map<String, Value>> {
        self.read_status_for_cycle(true, "unnamed station").await
    }

    pub(super) async fn read_status_for_cycle(
        &mut self,
        retry_empty: bool,
        device_key: &str,
    ) -> Result<Map<String, Value>> {
        let started = Instant::now();
        let fresh = !self.first_read_done;
        let mut detail = LocalReadDetail::default();
        let fields = self
            .read_status_fields_with_retry(retry_empty, &mut detail)
            .await?;
        let mapped = protocol::fields_to_map(&fields, Some(&self.controls)).map_err(|error| {
            self.disconnect();
            detail.end = LocalReadEnd::InvalidFields;
            error.into()
        });
        let label: String = device_key
            .chars()
            .filter(|character| !character.is_control())
            .collect();
        self.read_history.record(
            &label,
            started,
            fresh,
            &detail,
            mapped
                .as_ref()
                .is_ok_and(|values| self.has_named_status(values)),
            self.is_connected(),
        );
        mapped
    }

    pub(super) fn has_named_status(&self, values: &Map<String, Value>) -> bool {
        values.keys().any(|code| {
            code.strip_prefix("field_")
                .and_then(|id| id.parse::<u16>().ok())
                .is_none()
                || self.controls.values().any(|mapped| mapped == code)
        })
    }

    async fn read_status_fields(&mut self) -> Result<Vec<TtlvField>> {
        self.read_status_fields_with_retry(true, &mut LocalReadDetail::default())
            .await
    }

    async fn read_status_fields_with_retry(
        &mut self,
        retry_empty: bool,
        detail: &mut LocalReadDetail,
    ) -> Result<Vec<TtlvField>> {
        if !self.is_connected() {
            return Err(PecronError::Transport(
                "local TCP transport is not connected".to_owned(),
            ));
        }
        if !self.first_read_done {
            tokio::time::sleep(self.config.first_read_delay).await;
            self.first_read_done = true;
        }
        let mut fields = self.read_status_attempt(detail).await;
        if retry_empty
            && !self.retried_empty_read
            && self.is_connected()
            && (fields.is_empty()
                || protocol::fields_to_map(&fields, Some(&self.controls))
                    .is_ok_and(|mapped| !self.has_named_status(&mapped)))
        {
            crate::diagnostics::debug_local_read(format_args!(
                "Empty local TCP read; retrying after {} ms on the same connection ({detail:?})",
                self.config.empty_read_retry_delay.as_millis(),
            ));
            self.retried_empty_read = true;
            tokio::time::sleep(self.config.empty_read_retry_delay).await;
            let retry = self.read_status_attempt(detail).await;
            if !retry.is_empty() {
                fields = retry;
            }
        }
        Ok(fields)
    }

    async fn read_status_attempt(&mut self, detail: &mut LocalReadDetail) -> Vec<TtlvField> {
        detail.attempts += 1;
        detail.end = LocalReadEnd::PacketLimit;
        let request = match protocol::build_local_packet(self.next_id(), 0x0011, &[]) {
            Ok(request) => request,
            Err(_) => {
                detail.end = LocalReadEnd::RequestFailure;
                return Vec::new();
            }
        };
        if self.send_command(0x0011, &request).await.is_err() {
            self.disconnect();
            detail.end = LocalReadEnd::RequestFailure;
            return Vec::new();
        }

        let mut fields = Vec::new();
        for _ in 0..self.config.max_status_packets {
            let packet = match self.read_packet(self.config.multi_packet_timeout).await {
                Ok(packet) => packet,
                Err(PecronError::Transport(message))
                    if message == "local packet read timed out" =>
                {
                    detail.end = if self.is_connected() {
                        LocalReadEnd::QuietTimeout
                    } else {
                        LocalReadEnd::PartialFrame
                    };
                    return fields;
                }
                Err(error) => {
                    detail.end = if matches!(error, PecronError::Ttlv(_)) {
                        LocalReadEnd::InvalidPacket
                    } else {
                        LocalReadEnd::ConnectionLost
                    };
                    self.disconnect();
                    return fields;
                }
            };
            match packet.command {
                0x0012 => {
                    detail.acknowledgements += 1;
                    detail.acknowledgement_bytes = detail
                        .acknowledgement_bytes
                        .saturating_add(packet.payload.len());
                }
                0x0014 => {
                    detail.data_frames += 1;
                    detail.payload_bytes =
                        detail.payload_bytes.saturating_add(packet.payload.len());
                    if packet.payload.is_empty() {
                        continue;
                    }
                    let plain = match self.decrypt(&packet.payload) {
                        Ok(plain) => plain,
                        Err(_) => {
                            detail.end = LocalReadEnd::InvalidPayload;
                            self.disconnect();
                            return fields;
                        }
                    };
                    match protocol::parse_fields(&plain) {
                        Ok(mut incoming) => {
                            detail.fields = detail.fields.saturating_add(incoming.len());
                            detail.field_ids.extend(
                                incoming
                                    .iter()
                                    .take(10 - detail.field_ids.len())
                                    .map(|field| field.id),
                            );
                            fields.append(&mut incoming);
                        }
                        Err(_) => {
                            detail.end = LocalReadEnd::InvalidFields;
                            self.disconnect();
                            return fields;
                        }
                    }
                }
                command => {
                    detail.end = LocalReadEnd::UnexpectedCommand(command);
                    return fields;
                }
            }
        }
        // A full packet budget does not establish a quiet frame boundary.
        self.disconnect();
        fields
    }

    /// Send an explicit boolean or byte-sized numeric control and, when a TSL
    /// mapping exists, confirm it with a status read-back.
    ///
    /// The return value is `false` when a mapped property is absent or differs
    /// after the write. If the caller did not supply a mapping for this
    /// datapoint, success is best-effort because the response has no field name
    /// to compare. Use [`Self::send_control_without_verification`] for
    /// transient controls that intentionally revert.
    pub async fn send_control(&mut self, data_point_id: u16, value: ControlValue) -> Result<bool> {
        let sent = self.write_control_packet(data_point_id, value).await?;
        if !sent {
            return Ok(false);
        }
        self.verify_control_write(data_point_id, value).await
    }

    /// Send a control without the post-write read-back, for explicit
    /// transient commands whose state is expected to revert.
    pub async fn send_control_without_verification(
        &mut self,
        data_point_id: u16,
        value: ControlValue,
    ) -> Result<bool> {
        self.write_control_packet(data_point_id, value).await
    }

    async fn write_control_packet(
        &mut self,
        data_point_id: u16,
        value: ControlValue,
    ) -> Result<bool> {
        validate_local_control(self.control_catalog.as_ref(), data_point_id, value)?;
        if !self.is_connected() {
            return Ok(false);
        }
        if data_point_id > 0x1fff {
            return Err(PecronError::InvalidInput(
                "local control datapoint ID must be between 0 and 8191".to_owned(),
            ));
        }
        let payload = value.encode(data_point_id)?;
        let encrypted = self.encrypt(&payload)?;
        let packet = protocol::build_local_packet(self.next_id(), 0x0013, &encrypted)?;
        let mut operation = LocalTcpDisconnectGuard::new(self);
        let result = async {
            // Preserve a guard rejection before the socket write boundary.
            operation
                .send_command(0x0013, &packet)
                .await
                .map_err(|error| {
                    if operation.outbound_command_guard.is_some() {
                        error
                    } else {
                        PecronError::LocalControlIndeterminate
                    }
                })?;
            let deadline = Instant::now()
                + operation
                    .config
                    .packet_timeout
                    .min(LOCAL_WRITE_RESULT_TIMEOUT);
            loop {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(PecronError::LocalControlIndeterminate);
                }
                let result = operation
                    .read_packet(remaining)
                    .await
                    .map_err(|_| PecronError::LocalControlIndeterminate)?;
                if Instant::now() >= deadline {
                    return Err(PecronError::LocalControlIndeterminate);
                }
                if result.command == LOCAL_WRITE_RESULT_COMMAND {
                    return protocol::decode_local_write_result(&result.payload, |payload| {
                        operation.decrypt(payload)
                    })
                    .ok_or(PecronError::LocalControlIndeterminate);
                }
                tokio::task::consume_budget().await;
            }
        }
        .await;
        if result.is_ok() {
            operation.keep_open();
        }
        result
    }

    async fn verify_control_write(
        &mut self,
        data_point_id: u16,
        value: ControlValue,
    ) -> Result<bool> {
        let Some(code) = self.controls.get(&data_point_id).cloned() else {
            return Ok(true);
        };
        tokio::time::sleep(self.config.control_settle_delay).await;
        let fields = match self.read_status_fields().await {
            Ok(fields) => fields,
            Err(_) => return Ok(false),
        };
        let Some(field) = protocol::find_top_level_field(&fields, data_point_id) else {
            return Ok(false);
        };
        let status = protocol::fields_to_map(std::slice::from_ref(field), Some(&self.controls))?;
        Ok(status
            .get(&code)
            .is_some_and(|actual| value.matches(actual)))
    }

    async fn send_bytes(&mut self, bytes: &[u8]) -> Result<()> {
        let stream = self.stream.as_mut().ok_or_else(|| {
            PecronError::Transport("local TCP transport is not connected".to_owned())
        })?;
        match timeout(self.config.packet_timeout, stream.write_all(bytes)).await {
            Ok(result) => result.map_err(io_error),
            Err(_) => Err(PecronError::Transport(
                "local TCP packet write timed out".to_owned(),
            )),
        }
    }

    async fn send_command(&mut self, command: u16, bytes: &[u8]) -> Result<()> {
        if let Some(guard) = self.outbound_command_guard.as_ref() {
            // Keep this check immediately before the sole socket write path:
            // a rejected control or malformed/mismatched frame can never
            // reach `write_all`.
            guard.validate_packet(command, bytes)?;
        }
        self.send_bytes(bytes).await
    }

    async fn read_packet(&mut self, packet_timeout: Duration) -> Result<protocol::TtlvPacket> {
        let stream = self.stream.as_mut().ok_or_else(|| {
            PecronError::Transport("local TCP transport is not connected".to_owned())
        })?;
        let mut started_frame = false;
        match timeout(
            packet_timeout,
            read_wire_packet_with_progress(
                stream,
                self.config.max_sync_bytes,
                self.config.max_frame_size,
                &mut started_frame,
            ),
        )
        .await
        {
            Ok(Ok(packet)) => Ok(packet),
            Ok(Err(error)) => Err(error),
            Err(_) => {
                if started_frame {
                    self.disconnect();
                }
                Err(PecronError::Transport(
                    "local packet read timed out".to_owned(),
                ))
            }
        }
    }

    fn next_id(&mut self) -> u16 {
        self.next_packet_id = self.next_packet_id.wrapping_add(1);
        if self.next_packet_id == 0 {
            self.next_packet_id = 1;
        }
        self.next_packet_id
    }

    fn encrypt(&self, plain: &[u8]) -> Result<Vec<u8>> {
        let iv = self.iv.as_ref().ok_or_else(|| {
            PecronError::Transport("local encryption session is not active".to_owned())
        })?;
        Ok(
            Encryptor::<Aes128>::new(self.auth_key.expose().into(), iv.into())
                .encrypt_padded_vec_mut::<Pkcs7>(plain),
        )
    }

    fn decrypt(&self, encrypted: &[u8]) -> Result<Vec<u8>> {
        let iv = self.iv.as_ref().ok_or_else(|| {
            PecronError::Transport("local encryption session is not active".to_owned())
        })?;
        Decryptor::<Aes128>::new(self.auth_key.expose().into(), iv.into())
            .decrypt_padded_vec_mut::<Pkcs7>(encrypted)
            .map_err(|_| PecronError::Crypto)
    }
}

pub(super) fn validate_local_control(
    catalog: Option<&HashMap<u16, TslProperty>>,
    id: u16,
    value: ControlValue,
) -> Result<()> {
    let Some(catalog) = catalog else {
        return Ok(());
    };
    let property = catalog
        .get(&id)
        .filter(|property| property.datapoint_id == Some(id))
        .ok_or_else(|| {
            PecronError::InvalidInput("local control is missing from the TSL catalog".into())
        })?;
    let value = match value {
        ControlValue::Bool(value) => PropertyValue::Bool(value),
        ControlValue::Number(value) => PropertyValue::Integer(i64::from(value)),
        ControlValue::Integer(value) => PropertyValue::Integer(value),
    };
    crate::controls::validate_control_value(property, &value)
}

fn io_error(error: std::io::Error) -> PecronError {
    PecronError::Transport(format!("local TCP I/O failed: {error}"))
}

#[cfg(test)]
async fn read_wire_packet(
    stream: &mut TcpStream,
    max_sync_bytes: usize,
    max_frame_size: usize,
) -> Result<protocol::TtlvPacket> {
    read_wire_packet_with_progress(stream, max_sync_bytes, max_frame_size, &mut false).await
}

async fn read_wire_packet_with_progress(
    stream: &mut TcpStream,
    max_sync_bytes: usize,
    max_frame_size: usize,
    started_frame: &mut bool,
) -> Result<protocol::TtlvPacket> {
    let mut prev = None;
    let mut discarded = 0;
    loop {
        let byte = read_byte(stream).await?;
        *started_frame = true;
        if prev == Some(0xaa) && byte == 0xaa {
            break;
        }
        prev = Some(byte);
        discarded += 1;
        if discarded > max_sync_bytes {
            return Err(PecronError::Transport(
                "local TTLV sync bytes not found within limit".to_owned(),
            ));
        }
    }

    let mut raw = vec![0xaa, 0xaa];
    let mut expected_size = None;
    let mut pending_aa = false;
    loop {
        let wire_byte = read_byte(stream).await?;
        if pending_aa {
            if wire_byte == 0x55 {
                raw.push(0xaa);
                pending_aa = false;
                if let Some(packet) = complete_frame(&raw, &mut expected_size, max_frame_size)? {
                    return Ok(packet);
                }
                continue;
            }
            raw.push(0xaa);
            pending_aa = false;
            if let Some(packet) = complete_frame(&raw, &mut expected_size, max_frame_size)? {
                return Ok(packet);
            }
        }
        if wire_byte == 0xaa {
            pending_aa = true;
        } else {
            raw.push(wire_byte);
            if let Some(packet) = complete_frame(&raw, &mut expected_size, max_frame_size)? {
                return Ok(packet);
            }
        }
        // A raw frame ending in AA is valid even if no escape follows it.
        if pending_aa && expected_size == Some(raw.len() + 1) {
            raw.push(0xaa);
            return protocol::parse_unstuffed_packet(&raw).map_err(Into::into);
        }
    }
}

async fn read_byte(stream: &mut TcpStream) -> Result<u8> {
    let mut byte = [0_u8; 1];
    stream.read_exact(&mut byte).await.map_err(io_error)?;
    Ok(byte[0])
}

fn complete_frame(
    raw: &[u8],
    expected_size: &mut Option<usize>,
    max_frame_size: usize,
) -> Result<Option<protocol::TtlvPacket>> {
    if raw.len() == 4 {
        let declared = u16::from_be_bytes([raw[2], raw[3]]) as usize;
        let size = 4_usize
            .checked_add(declared)
            .ok_or(protocol::TtlvError::FrameTooLarge)?;
        if declared < 5 {
            return Err(protocol::TtlvError::InvalidLength(declared).into());
        }
        if size > max_frame_size {
            return Err(protocol::TtlvError::FrameTooLarge.into());
        }
        *expected_size = Some(size);
    }
    if expected_size.is_some_and(|expected| raw.len() == expected) {
        return protocol::parse_unstuffed_packet(raw)
            .map(Some)
            .map_err(Into::into);
    }
    if expected_size.is_some_and(|expected| raw.len() > expected) {
        return Err(protocol::TtlvError::LengthMismatch {
            declared: expected_size.unwrap_or_default(),
            actual: raw.len(),
        }
        .into());
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        net::{IpAddr, Ipv4Addr, SocketAddr},
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use aes::Aes128;
    use async_trait::async_trait;
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use cbc::{Decryptor, Encryptor};
    use cipher::{BlockDecryptMut, BlockEncryptMut, KeyIvInit, block_padding::Pkcs7};
    use serde_json::json;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
        sync::oneshot,
        time::timeout,
    };

    use crate::transport::selection::{
        RecoveringWifiStatusSource, StatusSource, TcpWifiStatusSourceFactory, WifiAddressDiscovery,
        WifiRecoveryPolicy, WifiStatusSourceFactory, WifiTcpStatusSource,
    };
    use crate::{PecronError, PropertyValue, protocol};

    use super::{
        AuthKey, ControlValue, LocalTcpTransport, ReadOnlyCommandGuard, TcpTransportConfig,
        complete_frame, read_wire_packet,
    };

    const KEY: [u8; 16] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];
    const IV: [u8; 16] = [
        16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31,
    ];
    const CHALLENGE: &str = "0123456789abcdef";
    const SESSION_IV: [u8; 16] = *b"0123456789abcdef";

    struct CountingFallback(Arc<AtomicUsize>);

    #[async_trait]
    impl crate::ControlBackend for CountingFallback {
        fn kind(&self) -> crate::TransportKind {
            crate::TransportKind::CloudRest
        }

        fn supports(
            &self,
            _device: &crate::Device,
            _property: &crate::TslProperty,
            _value: &crate::PropertyValue,
        ) -> bool {
            true
        }

        async fn write(
            &self,
            _device: &crate::Device,
            _property: &crate::TslProperty,
            _value: &crate::PropertyValue,
            _verify: bool,
        ) -> crate::Result<crate::BackendWrite> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(crate::BackendWrite::Applied {
                verification: crate::ControlVerification::NotRequested,
                ticket: None,
            })
        }
    }

    fn auth_b64() -> String {
        STANDARD.encode(KEY)
    }

    #[tokio::test]
    async fn upstream_tsl_control_validation_rejects_direct_tcp_writes() {
        let mut transport = LocalTcpTransport::new("127.0.0.1", &auth_b64()).unwrap();
        let property = |id, access| {
            crate::TslProperty::from_api(&serde_json::json!({
                "code": format!("synthetic_{id}"), "id": id, "subType": access, "dataType": "INT",
                "specs": [{"min": 1, "max": 3}]
            }))
            .unwrap()
        };
        transport.set_control_catalog(HashMap::from([
            (50, property(50, "RW")),
            (51, property(51, "R")),
        ]));
        for (id, value) in [
            (50, ControlValue::Number(4)),
            (51, ControlValue::Number(1)),
            (52, ControlValue::Number(1)),
        ] {
            assert!(matches!(
                transport.send_control_without_verification(id, value).await,
                Err(PecronError::InvalidInput(_))
            ));
        }
    }

    fn fast_config() -> TcpTransportConfig {
        TcpTransportConfig {
            connect_timeout: Duration::from_secs(2),
            handshake_timeout: Duration::from_secs(2),
            packet_timeout: Duration::from_secs(2),
            multi_packet_timeout: Duration::from_millis(60),
            first_read_delay: Duration::ZERO,
            empty_read_retry_delay: Duration::ZERO,
            control_settle_delay: Duration::ZERO,
            ..TcpTransportConfig::default()
        }
    }

    #[test]
    fn tcp_status_deadline_accounts_for_both_request_writes() {
        let custom = TcpTransportConfig {
            packet_timeout: Duration::from_millis(11),
            multi_packet_timeout: Duration::from_millis(13),
            max_status_packets: 3,
            first_read_delay: Duration::from_millis(5),
            empty_read_retry_delay: Duration::from_millis(7),
            ..fast_config()
        };
        let bound = |config| {
            LocalTcpTransport::with_config("127.0.0.1", &auth_b64(), config)
                .unwrap()
                .status_read_timeout_bound()
        };
        // First attempt: 5 ms pause + 11 ms write + three 13 ms reads.
        // Retry: 7 ms pause plus the same write and read budget.
        assert_eq!(bound(custom.clone()), Duration::from_millis(112));
        assert_eq!(
            bound(TcpTransportConfig {
                first_read_delay: Duration::ZERO,
                empty_read_retry_delay: Duration::ZERO,
                ..custom.clone()
            }),
            Duration::from_millis(100)
        );
        assert_eq!(
            bound(TcpTransportConfig {
                packet_timeout: Duration::ZERO,
                ..custom.clone()
            }),
            Duration::from_millis(90)
        );
        assert_eq!(
            bound(TcpTransportConfig {
                packet_timeout: Duration::MAX,
                ..custom.clone()
            }),
            Duration::MAX
        );
        assert_eq!(
            bound(TcpTransportConfig {
                multi_packet_timeout: Duration::MAX,
                ..custom.clone()
            }),
            Duration::MAX
        );
        #[cfg(target_pointer_width = "64")]
        assert_eq!(
            bound(TcpTransportConfig {
                max_status_packets: u32::MAX as usize + 1,
                multi_packet_timeout: Duration::from_nanos(1),
                packet_timeout: Duration::ZERO,
                first_read_delay: Duration::ZERO,
                empty_read_retry_delay: Duration::ZERO,
                ..custom
            }),
            Duration::from_nanos(2 * (u64::from(u32::MAX) + 1))
        );
    }

    async fn read_packet(stream: &mut TcpStream) -> protocol::TtlvPacket {
        read_wire_packet(stream, 200, protocol::MAX_FRAME_SIZE)
            .await
            .expect("fake device receives valid request")
    }

    async fn send_packet(stream: &mut TcpStream, command: u16, payload: &[u8]) {
        let frame = protocol::build_local_packet(0x1001, command, payload).unwrap();
        // Split writes to exercise the client's framing across TCP chunks.
        for chunk in frame.chunks(2) {
            stream.write_all(chunk).await.unwrap();
        }
    }

    async fn start_fake<F, Fut>(script: F) -> (SocketAddr, tokio::task::JoinHandle<()>)
    where
        F: FnOnce(TcpStream) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            script(stream).await;
        });
        (address, task)
    }

    #[tokio::test]
    async fn read_only_guard_rejects_truncated_outbound_frame_before_socket_write() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let peer = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut byte = [0_u8; 1];
            let read = timeout(Duration::from_secs(1), stream.read(&mut byte))
                .await
                .expect("guarded malformed frame should close the session")
                .unwrap();
            assert_eq!(read, 0, "truncated outbound bytes reached the peer");
        });

        let stream = TcpStream::connect(address).await.unwrap();
        let guard = ReadOnlyCommandGuard::new();
        let mut transport =
            LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), fast_config())
                .unwrap();
        transport.stream = Some(stream);
        transport.outbound_command_guard = Some(guard.clone());

        let mut truncated = protocol::build_local_packet(1, 0x0011, &[]).unwrap();
        truncated.pop();
        let error = transport
            .send_command(0x0011, &truncated)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("malformed outbound packet"));
        assert!(guard.has_violation());
        transport.disconnect();
        peer.await.unwrap();
    }

    struct FixedDiscovery(IpAddr);

    #[async_trait]
    impl WifiAddressDiscovery for FixedDiscovery {
        async fn discover_address(&self, _device_key: &str) -> crate::Result<Option<IpAddr>> {
            Ok(Some(self.0))
        }
    }

    async fn fake_handshake(stream: &mut TcpStream) {
        let login_result = [0x00, 0x1a, 0x00, 0x00];
        fake_handshake_with_result(stream, &login_result).await;
    }

    async fn fake_handshake_with_result(stream: &mut TcpStream, login_result: &[u8]) {
        let random_request = read_packet(stream).await;
        assert_eq!(random_request.command, 0x7032);
        assert!(random_request.payload.is_empty());
        let random_field = protocol::encode_bytes_field(1, CHALLENGE.as_bytes()).unwrap();
        send_packet(stream, 0x7033, &random_field).await;

        let login_request = read_packet(stream).await;
        assert_eq!(login_request.command, 0x7034);
        let fields = protocol::parse_fields(&login_request.payload).unwrap();
        let hash_bytes = fields
            .iter()
            .find_map(|field| match &field.value {
                protocol::TtlvValue::Bytes(bytes) if field.id == 2 => Some(bytes),
                _ => None,
            })
            .unwrap();
        let hash = "0a80adf14b017e5ac0a1bbf957bdd3b4767e574ee7ad0f05ebfa419d54454e84";
        assert_eq!(hash_bytes, hash.as_bytes());
        // Keep the original wire-vector assertion for a newly constructed
        // transport. Reconnected sessions legitimately advance packet IDs,
        // while retaining the same challenge/hash authentication contract.
        if login_request.packet_id == 47 {
            let expected_wire =
                format!("aaaa00492f0002703400130040{}", hex::encode(hash.as_bytes()));
            assert_eq!(
                protocol::build_local_packet(
                    login_request.packet_id,
                    login_request.command,
                    &login_request.payload
                )
                .unwrap(),
                hex::decode(expected_wire).unwrap()
            );
        }

        send_packet(stream, 0x7035, login_result).await;
    }

    fn encrypted(plain: &[u8]) -> Vec<u8> {
        Encryptor::<Aes128>::new((&KEY).into(), (&SESSION_IV).into())
            .encrypt_padded_vec_mut::<Pkcs7>(plain)
    }

    #[tokio::test]
    async fn key_base64_validation_and_debug_redaction() {
        assert!(AuthKey::from_base64("not base64").is_err());
        assert!(AuthKey::from_base64(&STANDARD.encode([0_u8; 15])).is_err());
        let key = AuthKey::from_base64(&auth_b64()).unwrap();
        assert!(!format!("{key:?}").contains(&hex::encode(KEY)));
    }

    #[tokio::test]
    async fn connect_performs_upstream_challenge_login_and_cbc_vector_round_trip() {
        let (address, server) = start_fake(|mut stream| async move {
            fake_handshake(&mut stream).await;
        })
        .await;
        let mut config = fast_config();
        config.port = address.port();
        let mut transport =
            LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config).unwrap();
        transport.connect().await.unwrap();
        assert!(transport.is_connected());
        assert!(!format!("{transport:?}").contains(&hex::encode(KEY)));
        transport.disconnect();
        server.await.unwrap();

        let mut session =
            LocalTcpTransport::with_config("127.0.0.1", &auth_b64(), fast_config()).unwrap();
        session.iv = Some(IV);
        assert_eq!(
            session.encrypt(b"Pecron wire test").unwrap(),
            hex::decode("5dc40d713df6868c2528122d143f0623f41b811ad19e78a34fb58a5b460aec2b")
                .unwrap()
        );
        assert_eq!(
            session
                .decrypt(&session.encrypt(b"Pecron wire test").unwrap())
                .unwrap(),
            b"Pecron wire test"
        );
    }

    #[tokio::test]
    async fn failed_handshake_clears_socket_and_encryption_state() {
        let (address, server) = start_fake(|mut stream| async move {
            let _ = read_packet(&mut stream).await;
            send_packet(&mut stream, 0x7000, &[]).await;
        })
        .await;
        let mut config = fast_config();
        config.port = address.port();
        let mut transport =
            LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config).unwrap();
        assert!(matches!(
            transport.connect().await,
            Err(PecronError::Authentication { .. })
        ));
        assert!(!transport.is_connected());
        assert!(transport.iv.is_none());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn rejected_local_login_clears_session_without_echoing_key_material() {
        let (address, server) = start_fake(|mut stream| async move {
            assert_eq!(read_packet(&mut stream).await.command, 0x7032);
            let random = protocol::encode_bytes_field(1, CHALLENGE.as_bytes()).unwrap();
            send_packet(&mut stream, 0x7033, &random).await;
            assert_eq!(read_packet(&mut stream).await.command, 0x7034);
            // field 3 is a numeric result code; non-zero means rejected.
            send_packet(&mut stream, 0x7035, &[0x00, 0x1a, 0x00, 0x01]).await;
        })
        .await;
        let mut config = fast_config();
        config.port = address.port();
        let mut transport =
            LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config).unwrap();
        let error = transport.connect().await.unwrap_err();
        assert!(matches!(error, PecronError::Authentication { .. }));
        assert!(!error.to_string().contains(&hex::encode(KEY)));
        assert!(!transport.is_connected());
        assert!(transport.iv.is_none());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn tcp_rejects_conflicting_numeric_login_results() {
        const ZERO: &[u8] = &[0x00, 0x1a, 0x00, 0x00];
        const REJECTED: &[u8] = &[0x00, 0x1a, 0x00, 0x07];
        const DECIMAL_ZERO: &[u8] = &[0x00, 0x1a, 0x08, 0x00];
        const UNRELATED_ZERO: &[u8] = &[0x00, 0x32, 0x00, 0x00];
        const UNRELATED_NONZERO_DECIMAL: &[u8] = &[0x00, 0x32, 0x08, 0x01];
        for (fields, expected_error) in [
            (vec![ZERO], None),
            (vec![DECIMAL_ZERO, UNRELATED_ZERO], None),
            (
                vec![ZERO, REJECTED],
                Some("local device rejected authentication"),
            ),
            (
                vec![ZERO, UNRELATED_NONZERO_DECIMAL],
                Some("local device rejected authentication"),
            ),
            (
                vec![REJECTED, ZERO],
                Some("local device rejected authentication"),
            ),
            (
                vec![UNRELATED_ZERO],
                Some("local login response omitted a valid result"),
            ),
            (
                Vec::new(),
                Some("local login response omitted a valid result"),
            ),
        ] {
            let response = fields.concat();
            let (address, peer) = start_fake(move |mut stream| async move {
                fake_handshake_with_result(&mut stream, &response).await;
                let mut extra = [0];
                assert_eq!(
                    timeout(Duration::from_secs(1), stream.read(&mut extra))
                        .await
                        .unwrap()
                        .unwrap(),
                    0
                );
            })
            .await;
            let mut config = fast_config();
            config.port = address.port();
            let mut transport =
                LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config)
                    .unwrap();
            let result = transport.connect().await;
            if let Some(expected) = expected_error {
                assert!(
                    matches!(result, Err(PecronError::Authentication { message, code: None }) if message == expected)
                );
                assert!(transport.stream.is_none());
                assert!(transport.iv.is_none());
            } else {
                result.unwrap();
                assert!(transport.is_connected());
                transport.disconnect();
            }
            peer.await.unwrap();
        }
    }

    #[tokio::test]
    async fn reads_merge_status_packets_skip_acks_and_preserve_partial_data_on_close() {
        let (address, server) = start_fake(|mut stream| async move {
            fake_handshake(&mut stream).await;
            assert_eq!(read_packet(&mut stream).await.command, 0x0011);
            send_packet(&mut stream, 0x0012, &[]).await;
            send_packet(&mut stream, 0x0014, &encrypted(&[0x00, 0x0a, 0x00, 0x4b])).await;
            send_packet(&mut stream, 0x0014, &encrypted(&[0x01, 0x31])).await;
            // Drop the peer immediately after partial status arrives; the
            // timeout/EOF is a normal terminator for this multi-packet read.
        })
        .await;
        let mut config = fast_config();
        config.port = address.port();
        config.multi_packet_timeout = Duration::from_millis(100);
        let mut transport =
            LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config).unwrap();
        transport.set_controls(HashMap::from([(38, "dc_switch_hm".to_owned())]));
        transport.connect().await.unwrap();
        let status = transport.read_status().await.unwrap();
        assert_eq!(status.get("battery_percentage"), Some(&json!(75)));
        assert_eq!(status.get("dc_switch_hm"), Some(&json!(true)));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn status_decode_uses_product_tsl_ids_for_custom_and_static_fields() {
        let (address, server) = start_fake(|mut stream| async move {
            fake_handshake(&mut stream).await;
            assert_eq!(read_packet(&mut stream).await.command, 0x0011);
            // ID 999 is a product-specific numeric field; ID 1 deliberately
            // overrides the built-in battery name, as in upstream TSL tests.
            send_packet(
                &mut stream,
                0x0014,
                &encrypted(&[0x1f, 0x3a, 0x00, 0x4d, 0x00, 0x0a, 0x00, 0x4b]),
            )
            .await;
        })
        .await;
        let mut config = fast_config();
        config.port = address.port();
        config.multi_packet_timeout = Duration::from_millis(50);
        let mut transport =
            LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config).unwrap();
        let properties = [
            crate::TslProperty::from_api(&serde_json::json!({
                "code": "custom_limit", "id": 999, "dataType": "INT"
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
        assert_eq!(status.get("custom_limit"), Some(&json!(77)));
        assert_eq!(status.get("renamed_battery"), Some(&json!(75)));
        assert!(!status.contains_key("battery_percentage"));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn f5000_product_key_gets_one_fresh_session_after_empty_reads() {
        let unknown_field = &[0x0f, 0xa2, 0x00, 75][..];
        let incomplete_struct = &[0x01, 0x1c, 0x00, 0x02][..];
        for (product_key, recovery_succeeds, first_reply, keep_session) in [
            ("p11vwW", true, None, false),
            ("p11vwW", false, None, false),
            ("OTHER", false, None, false),
            ("p11vwW", true, Some(unknown_field), false),
            ("p11vwW", true, Some(incomplete_struct), false),
            ("p11vwW", false, Some(unknown_field), true),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let peer = tokio::spawn(async move {
                let sessions = if product_key == "p11vwW" { 2 } else { 1 };
                for index in 0..sessions {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    fake_handshake(&mut stream).await;
                    if index == 1 && recovery_succeeds {
                        assert_eq!(read_packet(&mut stream).await.command, 0x0011);
                        send_packet(&mut stream, 0x0014, &encrypted(&[0x00, 0x0a, 0x00, 75])).await;
                    } else if let Some(reply) = first_reply {
                        let attempts = if reply == unknown_field { 2 } else { 1 };
                        for _ in 0..attempts {
                            assert_eq!(read_packet(&mut stream).await.command, 0x0011);
                            send_packet(&mut stream, 0x0014, &encrypted(reply)).await;
                            send_packet(&mut stream, 0x0015, &[]).await;
                        }
                        let mut byte = [0];
                        assert_eq!(stream.read(&mut byte).await.unwrap(), 0);
                    } else {
                        for _ in 0..2 {
                            assert_eq!(read_packet(&mut stream).await.command, 0x0011);
                            send_packet(&mut stream, 0x0012, &[]).await;
                            send_packet(&mut stream, 0x0015, &[]).await;
                        }
                        let mut byte = [0];
                        assert_eq!(stream.read(&mut byte).await.unwrap(), 0);
                    }
                }
                assert!(
                    tokio::time::timeout(Duration::from_millis(30), listener.accept())
                        .await
                        .is_err()
                );
            });
            let config = TcpTransportConfig {
                port: address.port(),
                ..fast_config()
            };
            let source = WifiTcpStatusSource::new(
                LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config)
                    .unwrap(),
            )
            .with_product_key(product_key);
            let result = source
                .read_scheduled_status(
                    "CUSTOM",
                    Duration::from_secs(2),
                    Duration::from_secs(2),
                    keep_session,
                )
                .await
                .unwrap();
            let battery = result
                .and_then(|status| status.observation)
                .and_then(|observation| observation.values.get("battery_percentage")?.as_i64());
            assert_eq!(battery, recovery_succeeds.then_some(75));
            tokio::time::timeout(Duration::from_secs(2), peer)
                .await
                .unwrap()
                .unwrap();
        }
    }

    #[tokio::test]
    async fn scheduled_tcp_reads_reuse_the_socket_until_control_takes_ownership() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let peer = tokio::spawn(async move {
            for requests in [2, 1] {
                let (mut stream, _) = listener.accept().await.unwrap();
                fake_handshake(&mut stream).await;
                for _ in 0..requests {
                    assert_eq!(read_packet(&mut stream).await.command, 0x0011);
                    send_packet(&mut stream, 0x0014, &encrypted(&[0x00, 0x0a, 0x00, 75])).await;
                    send_packet(&mut stream, 0x0015, &[]).await;
                }
                let mut byte = [0];
                assert_eq!(stream.read(&mut byte).await.unwrap(), 0);
            }
        });
        let session = crate::WifiSessionCoordinator::new(Some(address.ip()));
        let config = TcpTransportConfig {
            port: address.port(),
            ..fast_config()
        };
        let transport =
            LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config).unwrap();
        let source = WifiTcpStatusSource::new(transport).with_session_coordinator(session.clone());
        for keep_session in [true, true, false] {
            if !keep_session {
                // All control backends acquire this lock before opening a socket.
                drop(session.lock().await);
            }
            let status = source
                .read_scheduled_status(
                    "DEVICE",
                    Duration::from_secs(2),
                    Duration::from_secs(2),
                    keep_session,
                )
                .await
                .unwrap()
                .unwrap()
                .observation
                .unwrap();
            assert_eq!(status.values["battery_percentage"], 75);
        }
        tokio::time::timeout(Duration::from_secs(2), peer)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn empty_tcp_read_diagnostics_keep_shape_and_recovery_history_per_station() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        const FIXTURE_ACK: &[u8] = b"synthetic-sensitive-ack";
        let peer = tokio::spawn(async move {
            let (mut first, _) = listener.accept().await.unwrap();
            fake_handshake(&mut first).await;
            for _ in 0..2 {
                assert_eq!(read_packet(&mut first).await.command, 0x0011);
                send_packet(&mut first, 0x0012, FIXTURE_ACK).await;
                send_packet(&mut first, 0x0014, &[]).await;
                send_packet(&mut first, 0x0015, &[]).await;
            }
            let (mut fresh, _) = listener.accept().await.unwrap();
            fake_handshake(&mut fresh).await;
            assert_eq!(read_packet(&mut fresh).await.command, 0x0011);
            send_packet(&mut fresh, 0x0014, &encrypted(&[0x00, 0x0a, 0x00, 75])).await;
        });
        let config = TcpTransportConfig {
            port: address.port(),
            ..fast_config()
        };
        let mut transport =
            LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config.clone())
                .unwrap();
        transport.connect().await.unwrap();
        let mut detail = super::LocalReadDetail::default();
        assert!(
            transport
                .read_status_fields_with_retry(true, &mut detail)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(detail.attempts, 2);
        assert_eq!(detail.acknowledgements, 2);
        assert_eq!(detail.acknowledgement_bytes, 2 * FIXTURE_ACK.len());
        assert_eq!(detail.data_frames, 2);
        assert_eq!(detail.end, super::LocalReadEnd::UnexpectedCommand(0x0015));
        assert!(!format!("{detail:?}").contains(std::str::from_utf8(FIXTURE_ACK).unwrap()));
        transport.read_history.record(
            "station",
            tokio::time::Instant::now(),
            true,
            &detail,
            false,
            false,
        );
        let other =
            LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config).unwrap();
        assert_eq!(other.read_history.consecutive, 0);
        transport.disconnect();
        assert_eq!(transport.read_history.consecutive, 1);
        transport.connect().await.unwrap();
        assert_eq!(
            transport
                .read_status_for_cycle(true, "station")
                .await
                .unwrap()["battery_percentage"],
            75
        );
        assert_eq!(transport.read_history.consecutive, 0);
        assert!(transport.read_history.empty_since.is_none());
        assert!(transport.read_history.last_success.is_some());
        peer.await.unwrap();
    }

    #[tokio::test]
    async fn scheduled_tcp_read_recovers_stale_eof_and_preserves_data_before_close() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let peer = tokio::spawn(async move {
            for (index, percentage) in [75, 76, 77].into_iter().enumerate() {
                let (mut stream, _) = listener.accept().await.unwrap();
                fake_handshake(&mut stream).await;
                assert_eq!(read_packet(&mut stream).await.command, 0x0011);
                send_packet(
                    &mut stream,
                    0x0014,
                    &encrypted(&[0x00, 0x0a, 0x00, percentage]),
                )
                .await;
                if index == 0 {
                    send_packet(&mut stream, 0x0015, &[]).await;
                    // Drop the retained socket only after the next request.
                    assert_eq!(read_packet(&mut stream).await.command, 0x0011);
                }
            }
        });
        let config = TcpTransportConfig {
            port: address.port(),
            ..fast_config()
        };
        let source = WifiTcpStatusSource::new(
            LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config).unwrap(),
        );
        for percentage in [75, 76, 77] {
            let status = source
                .read_scheduled_status(
                    "DEVICE",
                    Duration::from_secs(2),
                    Duration::from_secs(2),
                    true,
                )
                .await
                .unwrap()
                .unwrap()
                .observation
                .unwrap();
            assert_eq!(status.values["battery_percentage"], percentage);
        }
        tokio::time::timeout(Duration::from_secs(2), peer)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn scheduled_tcp_read_attempts_only_one_reconnect_after_stale_eof() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let peer = tokio::spawn(async move {
            let (mut first, _) = listener.accept().await.unwrap();
            fake_handshake(&mut first).await;
            assert_eq!(read_packet(&mut first).await.command, 0x0011);
            send_packet(&mut first, 0x0014, &encrypted(&[0x00, 0x0a, 0x00, 75])).await;
            send_packet(&mut first, 0x0015, &[]).await;
            assert_eq!(read_packet(&mut first).await.command, 0x0011);
            drop(first);
            let (mut replacement, _) = listener.accept().await.unwrap();
            assert_eq!(read_packet(&mut replacement).await.command, 0x7032);
            drop(replacement);
            assert!(
                tokio::time::timeout(Duration::from_millis(40), listener.accept())
                    .await
                    .is_err()
            );
        });
        let config = TcpTransportConfig {
            port: address.port(),
            ..fast_config()
        };
        let source = WifiTcpStatusSource::new(
            LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config).unwrap(),
        );
        let poll = || {
            source.read_scheduled_status(
                "DEVICE",
                Duration::from_secs(2),
                Duration::from_secs(2),
                true,
            )
        };
        assert!(poll().await.unwrap().is_some());
        assert!(poll().await.is_err());
        tokio::time::timeout(Duration::from_secs(2), peer)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn scheduled_tcp_empty_live_reply_closes_the_socket_without_repeating_the_request() {
        let (address, peer) = start_fake(|mut stream| async move {
            fake_handshake(&mut stream).await;
            assert_eq!(read_packet(&mut stream).await.command, 0x0011);
            send_packet(&mut stream, 0x0014, &encrypted(&[0x00, 0x0a, 0x00, 75])).await;
            send_packet(&mut stream, 0x0015, &[]).await;
            assert_eq!(read_packet(&mut stream).await.command, 0x0011);
            send_packet(&mut stream, 0x0015, &[]).await;
            let mut byte = [0];
            assert_eq!(stream.read(&mut byte).await.unwrap(), 0);
        })
        .await;
        let config = TcpTransportConfig {
            port: address.port(),
            ..fast_config()
        };
        let source = WifiTcpStatusSource::new(
            LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config).unwrap(),
        );
        let poll = || {
            source.read_scheduled_status(
                "DEVICE",
                Duration::from_secs(2),
                Duration::from_secs(2),
                true,
            )
        };
        assert!(poll().await.unwrap().is_some());
        assert!(poll().await.unwrap().is_none());
        tokio::time::timeout(Duration::from_secs(2), peer)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn scheduled_tcp_retains_data_but_discards_partial_frames_and_packet_limit_sockets() {
        for max_status_packets in [1, 10] {
            let (address, peer) = start_fake(move |mut stream| async move {
                fake_handshake(&mut stream).await;
                assert_eq!(read_packet(&mut stream).await.command, 0x0011);
                send_packet(&mut stream, 0x0014, &encrypted(&[0x00, 0x0a, 0x00, 75])).await;
                if max_status_packets > 1 {
                    stream.write_all(&[0xaa, 0xaa, 0x00]).await.unwrap();
                }
                let mut byte = [0];
                assert_eq!(stream.read(&mut byte).await.unwrap(), 0);
            })
            .await;
            let config = TcpTransportConfig {
                port: address.port(),
                max_status_packets,
                ..fast_config()
            };
            let source = WifiTcpStatusSource::new(
                LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config)
                    .unwrap(),
            );
            let result = source
                .read_scheduled_status(
                    "DEVICE",
                    Duration::from_secs(2),
                    Duration::from_secs(2),
                    true,
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(result.observation.unwrap().values["battery_percentage"], 75);
            tokio::time::timeout(Duration::from_secs(2), peer)
                .await
                .unwrap()
                .unwrap();
        }
    }

    #[tokio::test]
    async fn aborting_an_idle_monitor_closes_retained_tcp_even_with_a_live_clone() {
        let (address, peer) = start_fake(|mut stream| async move {
            fake_handshake(&mut stream).await;
            assert_eq!(read_packet(&mut stream).await.command, 0x0011);
            send_packet(&mut stream, 0x0014, &encrypted(&[0x00, 0x0a, 0x00, 75])).await;
            send_packet(&mut stream, 0x0015, &[]).await;
            let mut byte = [0];
            assert_eq!(stream.read(&mut byte).await.unwrap(), 0);
        })
        .await;
        let config = TcpTransportConfig {
            port: address.port(),
            ..fast_config()
        };
        let source = Arc::new(WifiTcpStatusSource::new(
            LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config).unwrap(),
        ));
        let interval = Duration::from_secs(24);
        let monitor = crate::Monitor::new(
            crate::MonitorPolicy::new(interval, crate::TransportMode::WifiOnly).unwrap(),
            vec![crate::MonitorDevice::new(
                crate::Device {
                    device_key: "DEVICE".into(),
                    ..Default::default()
                },
                Arc::new(
                    crate::TransportCoordinator::new(
                        crate::TransportPolicy::new(crate::TransportMode::WifiOnly, interval)
                            .unwrap(),
                        "E1500LFP",
                        vec![source],
                    )
                    .unwrap(),
                ),
            )],
        )
        .unwrap();
        let retained_monitor = monitor.clone();
        let (_shutdown, receiver) = tokio::sync::watch::channel(false);
        let (send, mut snapshots) = tokio::sync::mpsc::channel(1);
        let task = tokio::spawn(async move { monitor.run_to_channel(receiver, send).await });
        assert!(
            snapshots.recv().await.unwrap().devices[0]
                .telemetry
                .is_some()
        );
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        tokio::time::timeout(Duration::from_secs(2), peer)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(retained_monitor.devices().len(), 1);
    }

    #[tokio::test]
    async fn managed_wifi_status_adapter_decodes_tsl_mapping() {
        let (address, server) = start_fake(|mut stream| async move {
            fake_handshake(&mut stream).await;
            assert_eq!(read_packet(&mut stream).await.command, 0x0011);
            send_packet(
                &mut stream,
                0x0014,
                &encrypted(&[0x1f, 0x3a, 0x00, 0x4d, 0x00, 0x0a, 0x00, 0x4b]),
            )
            .await;
        })
        .await;
        let mut config = fast_config();
        config.port = address.port();
        let mut transport =
            LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config).unwrap();
        let properties = [
            crate::TslProperty::from_api(&serde_json::json!({
                "code": "managed_custom", "id": 999, "dataType": "INT"
            }))
            .unwrap(),
            crate::TslProperty::from_api(&serde_json::json!({
                "code": "managed_battery", "id": 1, "dataType": "INT"
            }))
            .unwrap(),
        ];
        transport.set_controls(crate::TslProperty::datapoint_map(&properties));
        let source = WifiTcpStatusSource::new(transport);
        let status = source.read_status("device-1").await.unwrap().unwrap();
        assert_eq!(status.values.get("managed_custom"), Some(&json!(77)));
        assert_eq!(status.values.get("managed_battery"), Some(&json!(75)));
        assert!(!status.values.contains_key("battery_percentage"));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn managed_wifi_factory_applies_tsl_mapping_to_created_source() {
        let (address, server) = start_fake(|mut stream| async move {
            fake_handshake(&mut stream).await;
            assert_eq!(read_packet(&mut stream).await.command, 0x0011);
            send_packet(
                &mut stream,
                0x0014,
                &encrypted(&[0x1f, 0x3a, 0x00, 0x4d, 0x00, 0x0a, 0x00, 0x4b]),
            )
            .await;
        })
        .await;
        let mut config = fast_config();
        config.port = address.port();
        let properties = [
            crate::TslProperty::from_api(&serde_json::json!({
                "code": "factory_custom", "id": 999, "dataType": "INT"
            }))
            .unwrap(),
            crate::TslProperty::from_api(&serde_json::json!({
                "code": "factory_battery", "id": 1, "dataType": "INT"
            }))
            .unwrap(),
        ];
        let factory = TcpWifiStatusSourceFactory::new(auth_b64(), "E1500")
            .with_tsl(&properties)
            .with_transport_config(config);
        let source = factory.create(address.ip()).unwrap();
        let status = source.read_status("device-1").await.unwrap().unwrap();
        assert_eq!(status.values.get("factory_custom"), Some(&json!(77)));
        assert_eq!(status.values.get("factory_battery"), Some(&json!(75)));
        assert!(!status.values.contains_key("battery_percentage"));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn wifi_replacement_created_by_factory_keeps_custom_tsl_mapping() {
        let (address, server) = start_fake(|mut stream| async move {
            fake_handshake(&mut stream).await;
            assert_eq!(read_packet(&mut stream).await.command, 0x0011);
            send_packet(
                &mut stream,
                0x0014,
                &encrypted(&[0x1f, 0x3a, 0x00, 0x4d, 0x00, 0x0a, 0x00, 0x4b]),
            )
            .await;
        })
        .await;
        let mut config = fast_config();
        config.port = address.port();
        let properties = [
            crate::TslProperty::from_api(&serde_json::json!({
                "code": "replacement_custom", "id": 999, "dataType": "INT"
            }))
            .unwrap(),
            crate::TslProperty::from_api(&serde_json::json!({
                "code": "replacement_battery", "id": 1, "dataType": "INT"
            }))
            .unwrap(),
        ];
        let factory = Arc::new(
            TcpWifiStatusSourceFactory::new(auth_b64(), "E1500")
                .with_tsl(&properties)
                .with_transport_config(config),
        );
        let discovery = Arc::new(FixedDiscovery(address.ip()));
        let source = RecoveringWifiStatusSource::with_policy(
            "device-1",
            Some(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2))),
            true,
            Some(discovery),
            factory,
            None,
            WifiRecoveryPolicy {
                failure_threshold: 1,
                scan_cooldown: Duration::ZERO,
            },
        )
        .unwrap();
        let status = source.read_status("device-1").await.unwrap().unwrap();
        assert_eq!(status.values.get("replacement_custom"), Some(&json!(77)));
        assert_eq!(status.values.get("replacement_battery"), Some(&json!(75)));
        assert!(!status.values.contains_key("battery_percentage"));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn cloud_recovery_refreshes_local_status_mappings_in_live_and_rediscovered_wifi_sources()
    {
        use crate::transport::selection::{StatusTsl, TransportCoordinator, TransportPolicy};

        struct ChangedDiscovery {
            address: IpAddr,
            calls: AtomicUsize,
        }

        #[async_trait]
        impl WifiAddressDiscovery for ChangedDiscovery {
            async fn discover_address(&self, _device_key: &str) -> crate::Result<Option<IpAddr>> {
                Ok((self.calls.fetch_add(1, Ordering::SeqCst) > 0).then_some(self.address))
            }
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let replacement = TcpListener::bind((std::net::Ipv6Addr::LOCALHOST, address.port()))
            .await
            .unwrap();
        let discovery = Arc::new(ChangedDiscovery {
            address: replacement.local_addr().unwrap().ip(),
            calls: AtomicUsize::new(0),
        });
        let server = tokio::spawn(async move {
            for (listener, reject_handshake) in [
                (&listener, false),
                (&listener, false),
                (&listener, true),
                (&replacement, false),
            ] {
                let (mut stream, _) = listener.accept().await.unwrap();
                if reject_handshake {
                    assert_eq!(read_packet(&mut stream).await.command, 0x7032);
                    send_packet(&mut stream, 0x7000, &[]).await;
                    continue;
                }
                fake_handshake(&mut stream).await;
                assert_eq!(read_packet(&mut stream).await.command, 0x0011);
                // Datapoint 40 is true and datapoint 47 is false.
                send_packet(&mut stream, 0x0014, &encrypted(&[0x01, 0x41, 0x01, 0x78])).await;
            }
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
        let mut config = fast_config();
        config.port = address.port();
        let factory = Arc::new(
            TcpWifiStatusSourceFactory::new(auth_b64(), "E300LFP")
                .with_status_tsl(status_tsl.clone())
                .with_transport_config(config),
        );
        let source = Arc::new(
            RecoveringWifiStatusSource::with_policy(
                "device-1",
                Some(address.ip()),
                true,
                Some(discovery),
                factory,
                None,
                WifiRecoveryPolicy {
                    failure_threshold: 1,
                    scan_cooldown: Duration::ZERO,
                },
            )
            .unwrap(),
        );
        let policy =
            TransportPolicy::new(crate::TransportMode::WifiOnly, Duration::from_secs(1)).unwrap();
        let coordinator = TransportCoordinator::new(policy, "E300LFP", vec![source.clone()])
            .unwrap()
            .with_status_tsl(status_tsl);

        let startup = source.read_status("device-1").await.unwrap().unwrap();
        assert_eq!(startup.values["ac_switch_hm"], true);
        coordinator.replace_status_tsl(catalog(47)).await;
        let current = source.read_status("device-1").await.unwrap().unwrap();
        assert_eq!(current.values["ac_switch_hm"], false);
        assert_eq!(current.values["field_40"], true);
        // The third handshake fails and triggers verified-address replacement.
        let rediscovered = source.read_status("device-1").await.unwrap().unwrap();
        assert_eq!(rediscovered.values["ac_switch_hm"], false);
        assert_eq!(rediscovered.values["field_40"], true);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn empty_read_retries_once_and_returns_second_attempt_data() {
        let (address, server) = start_fake(|mut stream| async move {
            fake_handshake(&mut stream).await;
            assert_eq!(read_packet(&mut stream).await.command, 0x0011);
            // Wait for the client's one retry after its first response timeout.
            assert_eq!(read_packet(&mut stream).await.command, 0x0011);
            send_packet(&mut stream, 0x0014, &encrypted(&[0x00, 0x0a, 0x00, 0x50])).await;
        })
        .await;
        let mut config = fast_config();
        config.port = address.port();
        config.multi_packet_timeout = Duration::from_millis(50);
        let mut transport =
            LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config).unwrap();
        transport.connect().await.unwrap();
        let status = transport.read_status().await.unwrap();
        assert_eq!(status.get("battery_percentage"), Some(&json!(80)));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn tcp_status_requests_use_local_stuffing() {
        let stuffed_packet_id: &[u8] = &[0xaa, 0xaa, 0, 5, 0x10, 0xaa, 0x55, 0x55, 0, 0x11];
        let next_packet: &[u8] = &[0xaa, 0xaa, 0, 5, 0x11, 0xaa, 0x56, 0, 0x11];
        let before_checksum_boundary: &[u8] = &[0xaa, 0xaa, 0, 5, 0xa9, 0x55, 0x43, 0, 0x11];
        let stuffed_checksum_boundary: &[u8] = &[0xaa, 0xaa, 0, 5, 0xaa, 0x55, 0x55, 0x44, 0, 0x11];
        for (seed, expected) in [
            (0xaa54, [stuffed_packet_id, next_packet]),
            (
                0x5542,
                [before_checksum_boundary, stuffed_checksum_boundary],
            ),
        ] {
            let (address, peer) = start_fake(move |mut stream| async move {
                fake_handshake(&mut stream).await;
                for frame in expected {
                    let mut wire = vec![0; frame.len()];
                    timeout(Duration::from_secs(1), stream.read_exact(&mut wire))
                        .await
                        .unwrap()
                        .unwrap();
                    assert_eq!(wire, frame);
                    let packet = protocol::parse_stuffed_packet(&wire).unwrap();
                    assert_eq!(packet.command, 0x0011);
                    assert!(packet.payload.is_empty());
                }
                send_packet(&mut stream, 0x0014, &encrypted(&[0x00, 0x0a, 0x00, 0x50])).await;
                let mut extra = [0];
                assert_eq!(
                    timeout(Duration::from_secs(1), stream.read(&mut extra))
                        .await
                        .unwrap()
                        .unwrap(),
                    0
                );
            })
            .await;
            let guard = ReadOnlyCommandGuard::new();
            let mut config = fast_config();
            config.port = address.port();
            let mut transport =
                LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config)
                    .unwrap()
                    .with_outbound_command_guard(guard.clone());
            transport.connect().await.unwrap();
            transport.next_packet_id = seed;
            let status = transport.read_status().await.unwrap();
            assert_eq!(status["battery_percentage"], 80);
            assert!(!guard.has_violation());
            transport.disconnect();
            peer.await.unwrap();
        }
    }

    #[tokio::test]
    async fn tcp_status_mapping_failure_clears_session() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let peer = tokio::spawn(async move {
            for malformed in [true, false] {
                let (mut stream, _) = listener.accept().await.unwrap();
                fake_handshake(&mut stream).await;
                assert_eq!(read_packet(&mut stream).await.command, 0x0011);
                let payload: &[u8] = if malformed {
                    // Valid battery field followed by struct 35 declaring
                    // two children that are absent from the packet.
                    &[0x00, 0x0a, 0x00, 0x22, 0x01, 0x1c, 0x00, 0x02]
                } else {
                    &[0x00, 0x0a, 0x00, 0x50]
                };
                send_packet(&mut stream, 0x0014, &encrypted(payload)).await;
                let mut extra = [0];
                assert_eq!(
                    timeout(Duration::from_secs(1), stream.read(&mut extra))
                        .await
                        .unwrap()
                        .unwrap(),
                    0
                );
            }
        });
        let mut config = fast_config();
        config.port = address.port();
        config.max_status_packets = 1;
        let mut transport =
            LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config).unwrap();
        transport.connect().await.unwrap();
        assert!(matches!(
            transport.read_status().await,
            Err(PecronError::Ttlv(protocol::TtlvError::InvalidStructCount {
                field_id: 35,
                count: 2
            }))
        ));
        assert!(transport.stream.is_none());
        assert!(transport.iv.is_none());

        let source = WifiTcpStatusSource::new(transport);
        let status = source.read_status("device-1").await.unwrap().unwrap();
        assert_eq!(status.values["battery_percentage"], 80);
        peer.await.unwrap();
    }

    #[tokio::test]
    async fn writes_are_explicit_and_readback_confirms_or_reports_mismatch() {
        let (address, server) = start_fake(|mut stream| async move {
            fake_handshake(&mut stream).await;
            let write = read_packet(&mut stream).await;
            assert_eq!(write.command, 0x0013);
            let plain = Decryptor::<Aes128>::new((&KEY).into(), (&SESSION_IV).into())
                .decrypt_padded_vec_mut::<Pkcs7>(&write.payload)
                .unwrap();
            assert_eq!(plain, [0x01, 0x31]); // datapoint 38, BOOL true
            send_packet(&mut stream, 0x7036, &[0x00, 0x0a, 0x00, 0x00]).await;
            assert_eq!(read_packet(&mut stream).await.command, 0x0011);
            send_packet(&mut stream, 0x0014, &encrypted(&[0x01, 0x31])).await;
        })
        .await;
        let mut config = fast_config();
        config.port = address.port();
        let mut transport =
            LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config).unwrap();
        transport.set_controls(HashMap::from([(38, "dc_switch_hm".to_owned())]));
        transport.connect().await.unwrap();
        assert!(
            transport
                .send_control(38, ControlValue::Bool(true))
                .await
                .unwrap()
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn numeric_local_write_requires_a_valid_tcp_result_without_replay() {
        for (reply, expected) in [
            (Some(vec![0x00, 0x0a, 0x00, 0x00]), Some(true)),
            (Some(vec![0x00, 0x0a, 0x00, 0x01]), Some(false)),
            (Some(vec![0x00, 0x12, 0x00, 0x00]), None),
            (Some(encrypted(&[0x00, 0x0a, 0x00, 0x00])), Some(true)),
            (Some(encrypted(&[0x00, 0x0a, 0x00, 0x01])), Some(false)),
            (Some(encrypted(&[0x00, 0x12, 0x00, 0x00])), None),
            (Some(vec![0xff; 16]), None),
            (None, None),
        ] {
            let (address, server) = start_fake(move |mut stream| async move {
                fake_handshake(&mut stream).await;
                let write = read_packet(&mut stream).await;
                assert_eq!(write.command, 0x0013);
                assert_eq!(write.payload, encrypted(&[0x01, 0x9a, 0x81, 0x01, 0x00]));
                send_packet(&mut stream, 0x0012, &[]).await;
                if let Some(reply) = reply {
                    send_packet(&mut stream, 0x7036, &reply).await;
                } else {
                    let mut byte = [0_u8];
                    let read = timeout(Duration::from_secs(2), stream.read(&mut byte))
                        .await
                        .unwrap()
                        .unwrap();
                    assert_eq!(
                        read, 0,
                        "a missing reply closes the connection without retrying the write"
                    );
                }
            })
            .await;
            let config = TcpTransportConfig {
                port: address.port(),
                packet_timeout: Duration::from_millis(250),
                ..fast_config()
            };
            let mut transport =
                LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config)
                    .unwrap();
            transport.connect().await.unwrap();
            let result = transport
                .send_control_without_verification(51, ControlValue::Integer(-256))
                .await;
            match expected {
                Some(applied) => assert_eq!(result.unwrap(), applied),
                None => {
                    assert!(matches!(
                        result,
                        Err(PecronError::LocalControlIndeterminate)
                    ));
                    assert!(!transport.is_connected());
                }
            }
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn local_only_router_sends_validated_numeric_tsl_to_tcp() {
        let (address, server) = start_fake(|mut stream| async move {
            fake_handshake(&mut stream).await;
            let write = read_packet(&mut stream).await;
            assert_eq!(write.command, 0x0013);
            assert_eq!(write.payload, encrypted(&[0x01, 0x9a, 0x81, 0x01, 0x00]));
            send_packet(&mut stream, 0x7036, &encrypted(&[0x00, 0x0a, 0x00, 0x00])).await;
        })
        .await;
        let config = TcpTransportConfig {
            port: address.port(),
            ..fast_config()
        };
        let transport =
            LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config).unwrap();
        let device = crate::Device {
            product_key: "PK".into(),
            device_key: "DK".into(),
            ..Default::default()
        };
        let property = crate::TslProperty::from_api(&json!({
            "code": "numeric_config", "id": 51, "dataType": "INT", "subType": "RW",
            "specs": {"min": -300, "max": 300},
        }))
        .unwrap();
        let mapping =
            crate::control_datapoints_for_tsl(std::slice::from_ref(&property), None).unwrap();
        let backend = crate::WifiControlBackend::new(&device, transport, mapping).unwrap();
        let router = crate::ControlRouter::new(vec![Arc::new(backend)]);
        assert!(
            router
                .set(&device, &property, PropertyValue::Integer(-301), false)
                .await
                .is_err()
        );
        let result = router
            .set(&device, &property, PropertyValue::Integer(-256), false)
            .await
            .unwrap();
        assert_eq!(result.transport, crate::TransportKind::Wifi);
        assert_eq!(
            result.verification,
            crate::ControlVerification::NotRequested
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn cancelled_raw_local_write_discards_the_tcp_session() {
        let (written, seen) = tokio::sync::oneshot::channel();
        let (address, server) = start_fake(move |mut stream| async move {
            fake_handshake(&mut stream).await;
            assert_eq!(read_packet(&mut stream).await.command, 0x0013);
            written.send(()).unwrap();
            let mut byte = [0_u8];
            assert_eq!(stream.read(&mut byte).await.unwrap(), 0);
        })
        .await;
        let config = TcpTransportConfig {
            port: address.port(),
            ..fast_config()
        };
        let mut transport =
            LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config).unwrap();
        transport.connect().await.unwrap();
        tokio::select! {
            result = transport.send_control_without_verification(51, ControlValue::Integer(1)) => {
                panic!("unexpected write result {result:?}");
            }
            observed = seen => observed.unwrap(),
        }
        assert!(!transport.is_connected());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn transient_control_can_skip_readback_when_caller_explicitly_requests_it() {
        let (address, server) = start_fake(|mut stream| async move {
            fake_handshake(&mut stream).await;
            assert_eq!(read_packet(&mut stream).await.command, 0x0013);
            send_packet(&mut stream, 0x7036, &[0x00, 0x0a, 0x00, 0x00]).await;
        })
        .await;
        let mut config = fast_config();
        config.port = address.port();
        let mut transport =
            LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config).unwrap();
        transport.set_controls(HashMap::from([(38, "dc_switch_hm".to_owned())]));
        transport.connect().await.unwrap();
        assert!(
            transport
                .send_control_without_verification(38, ControlValue::Bool(true))
                .await
                .unwrap()
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn wifi_control_backend_writes_selected_tsl_datapoint_id() {
        let (address, server) = start_fake(|mut stream| async move {
            fake_handshake(&mut stream).await;
            let write = read_packet(&mut stream).await;
            assert_eq!(write.command, 0x0013);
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
            send_packet(&mut stream, 0x7036, &[0x00, 0x0a, 0x00, 0x00]).await;
        })
        .await;
        let mut config = fast_config();
        config.port = address.port();
        let transport = LocalTcpTransport::with_config("192.0.2.123", &auth_b64(), config).unwrap();
        let device = crate::Device {
            product_key: "product-1".into(),
            device_key: "device-1".into(),
            ..crate::Device::default()
        };
        let property = crate::TslProperty::from_api(&serde_json::json!({
            "code": "custom_switch", "id": 731, "subType": "RW"
        }))
        .unwrap();
        let datapoints =
            crate::control_datapoints_for_tsl(std::slice::from_ref(&property), None).unwrap();
        let session = crate::WifiSessionCoordinator::default();
        let backend = crate::WifiControlBackend::new_with_session(
            &device,
            transport,
            datapoints,
            session.clone(),
        )
        .unwrap();
        // Authenticated monitor discovery updates the shared endpoint after
        // rule backends have already been constructed.
        session.set_address(address.ip());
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
        server.await.unwrap();
    }

    #[tokio::test]
    async fn managed_rule_control_catalog_refresh_wifi_uses_refreshed_datapoint_id() {
        let (address, server) = start_fake(|mut stream| async move {
            fake_handshake(&mut stream).await;
            let write = read_packet(&mut stream).await;
            assert_eq!(write.command, 0x0013);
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
            send_packet(&mut stream, 0x7036, &[0x00, 0x0a, 0x00, 0x00]).await;
        })
        .await;
        let mut config = fast_config();
        config.port = address.port();
        let transport = LocalTcpTransport::with_config("192.0.2.123", &auth_b64(), config).unwrap();
        let device = crate::Device {
            product_key: "product-1".into(),
            device_key: "device-1".into(),
            ..crate::Device::default()
        };
        let recovered_property = crate::TslProperty::from_api(&serde_json::json!({
            "code": "ac_switch_hm", "id": 38, "dataType": "BOOL", "subType": "RW"
        }))
        .unwrap();
        // AC's refreshed ID now matches DC's stale startup ID. The write
        // operation addresses only AC, so the old DC reverse-map entry must
        // not make this valid ID swap look ambiguous.
        let startup_datapoints = HashMap::from([
            ("ac_switch_hm".to_owned(), 40),
            ("dc_switch_hm".to_owned(), 38),
        ]);
        let session = crate::WifiSessionCoordinator::default();
        let backend = crate::WifiControlBackend::new_with_session_and_tsl_catalog(
            &device,
            transport,
            startup_datapoints,
            session.clone(),
        )
        .unwrap();
        session.set_address(address.ip());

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
        server.await.unwrap();
    }

    #[tokio::test]
    async fn managed_wifi_control_session_reconnects_and_closes_after_each_write() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().await.unwrap();
                fake_handshake(&mut stream).await;
                let write = read_packet(&mut stream).await;
                assert_eq!(write.command, 0x0013);
                send_packet(&mut stream, 0x7036, &[0x00, 0x0a, 0x00, 0x00]).await;
                let mut byte = [0_u8; 1];
                let read = timeout(Duration::from_secs(2), stream.read(&mut byte))
                    .await
                    .expect("control socket closes after the write")
                    .unwrap();
                assert_eq!(read, 0, "client must close each control session");
            }
        });
        let mut config = fast_config();
        config.port = address.port();
        let transport =
            LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config).unwrap();
        let device = crate::Device {
            product_key: "product-1".into(),
            device_key: "device-1".into(),
            ..crate::Device::default()
        };
        let property = crate::TslProperty::from_api(&serde_json::json!({
            "code": "ac_switch_hm", "id": 40, "dataType": "BOOL", "subType": "RW"
        }))
        .unwrap();
        let datapoints =
            crate::control_datapoints_for_tsl(std::slice::from_ref(&property), None).unwrap();
        let backend = crate::WifiControlBackend::new(&device, transport, datapoints).unwrap();
        for value in [true, false] {
            let result = crate::ControlBackend::write(
                &backend,
                &device,
                &property,
                &crate::PropertyValue::Bool(value),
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
        }
        server.await.unwrap();
    }

    #[tokio::test]
    async fn managed_wifi_control_session_failed_handshake_sends_no_control_write() {
        let (address, server) = start_fake(|mut stream| async move {
            assert_eq!(read_packet(&mut stream).await.command, 0x7032);
            // The fake device drops before challenging/authenticating the
            // client; a BOOL write must never follow a failed session setup.
        })
        .await;
        let mut config = fast_config();
        config.port = address.port();
        let transport =
            LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config).unwrap();
        let device = crate::Device {
            product_key: "product-1".into(),
            device_key: "device-1".into(),
            ..crate::Device::default()
        };
        let property = crate::TslProperty::from_api(&serde_json::json!({
            "code": "ac_switch_hm", "id": 40, "dataType": "BOOL", "subType": "RW"
        }))
        .unwrap();
        let datapoints =
            crate::control_datapoints_for_tsl(std::slice::from_ref(&property), None).unwrap();
        let backend = crate::WifiControlBackend::new(&device, transport, datapoints).unwrap();
        let result = crate::ControlBackend::write(
            &backend,
            &device,
            &property,
            &crate::PropertyValue::Bool(true),
            false,
        )
        .await
        .unwrap();
        assert!(matches!(result, crate::BackendWrite::Unavailable));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn managed_wifi_control_session_waits_for_verified_address_before_opening_socket() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let mut config = fast_config();
        config.port = address.port();
        let transport =
            LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config).unwrap();
        let device = crate::Device {
            product_key: "product-1".into(),
            device_key: "device-1".into(),
            ..crate::Device::default()
        };
        let property = crate::TslProperty::from_api(&serde_json::json!({
            "code": "ac_switch_hm", "id": 40, "dataType": "BOOL", "subType": "RW"
        }))
        .unwrap();
        let datapoints =
            crate::control_datapoints_for_tsl(std::slice::from_ref(&property), None).unwrap();
        let backend = crate::WifiControlBackend::new_with_session(
            &device,
            transport,
            datapoints,
            crate::WifiSessionCoordinator::default(),
        )
        .unwrap();

        assert!(matches!(
            crate::ControlBackend::write(
                &backend,
                &device,
                &property,
                &crate::PropertyValue::Bool(true),
                false,
            )
            .await
            .unwrap(),
            crate::BackendWrite::Unavailable
        ));
        assert!(
            crate::ControlBackend::read_value(&backend, &device, &property)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            timeout(Duration::from_millis(30), listener.accept())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn managed_wifi_control_session_does_not_replay_unconfirmed_switch_through_cloud() {
        let (address, server) = start_fake(|mut stream| async move {
            fake_handshake(&mut stream).await;
            assert_eq!(read_packet(&mut stream).await.command, 0x0013);
            // Close the connection after observing the write but before an acknowledgement.
        })
        .await;
        let mut config = fast_config();
        config.port = address.port();
        let transport =
            LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config).unwrap();
        let device = crate::Device {
            product_key: "product-1".into(),
            device_key: "device-1".into(),
            ..crate::Device::default()
        };
        let property = crate::TslProperty::from_api(&serde_json::json!({
            "code": "ac_switch_hm", "id": 40, "dataType": "BOOL", "subType": "RW"
        }))
        .unwrap();
        let datapoints =
            crate::control_datapoints_for_tsl(std::slice::from_ref(&property), None).unwrap();
        let wifi: Arc<dyn crate::ControlBackend> =
            Arc::new(crate::WifiControlBackend::new(&device, transport, datapoints).unwrap());
        let fallback_calls = Arc::new(AtomicUsize::new(0));
        let fallback: Arc<dyn crate::ControlBackend> =
            Arc::new(CountingFallback(fallback_calls.clone()));
        let router = crate::ControlRouter::new(vec![fallback, wifi]);
        assert!(matches!(
            router
                .set(&device, &property, crate::PropertyValue::Bool(true), false)
                .await,
            Err(PecronError::LocalControlIndeterminate),
        ));
        assert_eq!(fallback_calls.load(Ordering::SeqCst), 0);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn managed_wifi_control_session_serializes_same_device_and_keeps_devices_independent() {
        let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address_a = listener_a.local_addr().unwrap();
        let (status_requested_tx, status_requested_rx) = oneshot::channel();
        let (release_status_tx, release_status_rx) = oneshot::channel();
        let server_a = tokio::spawn(async move {
            let mut release_status_rx = release_status_rx;
            let (mut status_stream, _) = listener_a.accept().await.unwrap();
            fake_handshake(&mut status_stream).await;
            assert_eq!(read_packet(&mut status_stream).await.command, 0x0011);
            status_requested_tx.send(()).unwrap();
            tokio::select! {
                biased;
                unexpected = listener_a.accept() => {
                    let _ = unexpected;
                    panic!("same-device control connected while status owned the session");
                }
                _ = &mut release_status_rx => {}
            }
            send_packet(
                &mut status_stream,
                0x0014,
                &encrypted(&[0x00, 0x0a, 0x00, 0x4b]),
            )
            .await;
            let mut bytes = [0_u8; 256];
            timeout(Duration::from_secs(2), async {
                loop {
                    match status_stream.read(&mut bytes).await {
                        Ok(0) => break,
                        Ok(_) => {}
                        // Some TCP stacks report an unread buffered response
                        // during an immediate client close as a reset. Either EOF or reset means this one-shot
                        // session has ended; the next accept below still
                        // proves that the control uses a fresh connection.
                        Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => {
                            break;
                        }
                        Err(error) => panic!("status socket failed before close: {error}"),
                    }
                }
            })
            .await
            .expect("status socket closes before the control session starts");

            // The control connection must start only after the status socket
            // has closed and must perform a second full authentication.
            let (mut control_stream, _) = listener_a.accept().await.unwrap();
            fake_handshake(&mut control_stream).await;
            assert_eq!(read_packet(&mut control_stream).await.command, 0x0013);
            send_packet(&mut control_stream, 0x7036, &[0x00, 0x0a, 0x00, 0x00]).await;
            let mut byte = [0_u8; 1];
            assert_eq!(
                timeout(Duration::from_secs(2), control_stream.read(&mut byte))
                    .await
                    .unwrap()
                    .unwrap(),
                0
            );
        });

        let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address_b = listener_b.local_addr().unwrap();
        let server_b = tokio::spawn(async move {
            let (mut stream, _) = listener_b.accept().await.unwrap();
            fake_handshake(&mut stream).await;
            assert_eq!(read_packet(&mut stream).await.command, 0x0013);
            send_packet(&mut stream, 0x7036, &[0x00, 0x0a, 0x00, 0x00]).await;
            let mut byte = [0_u8; 1];
            assert_eq!(
                timeout(Duration::from_secs(2), stream.read(&mut byte))
                    .await
                    .unwrap()
                    .unwrap(),
                0
            );
        });

        let mut config_a = fast_config();
        config_a.port = address_a.port();
        let session_a = crate::WifiSessionCoordinator::new(Some(address_a.ip()));
        let source_a = WifiTcpStatusSource::new(
            LocalTcpTransport::with_config(
                address_a.ip().to_string(),
                &auth_b64(),
                config_a.clone(),
            )
            .unwrap(),
        )
        .with_session_coordinator(session_a.clone());
        let device_a = crate::Device {
            product_key: "product-1".into(),
            device_key: "device-a".into(),
            ..crate::Device::default()
        };
        let property = crate::TslProperty::from_api(&serde_json::json!({
            "code": "ac_switch_hm", "id": 40, "dataType": "BOOL", "subType": "RW"
        }))
        .unwrap();
        let datapoints =
            crate::control_datapoints_for_tsl(std::slice::from_ref(&property), None).unwrap();
        let backend_a = crate::WifiControlBackend::new_with_session(
            &device_a,
            LocalTcpTransport::with_config(address_a.ip().to_string(), &auth_b64(), config_a)
                .unwrap(),
            datapoints.clone(),
            session_a,
        )
        .unwrap();
        let property_a = property.clone();
        let status_task = tokio::spawn(async move {
            source_a
                .read_status_with_connection(
                    "device-a",
                    Duration::from_secs(2),
                    Duration::from_secs(2),
                )
                .await
                .unwrap()
        });
        status_requested_rx.await.unwrap();

        let control_a = tokio::spawn(async move {
            crate::ControlBackend::write(
                &backend_a,
                &device_a,
                &property_a,
                &crate::PropertyValue::Bool(true),
                false,
            )
            .await
            .unwrap()
        });

        let mut config_b = fast_config();
        config_b.port = address_b.port();
        let device_b = crate::Device {
            product_key: "product-1".into(),
            device_key: "device-b".into(),
            ..crate::Device::default()
        };
        let backend_b = crate::WifiControlBackend::new_with_session(
            &device_b,
            LocalTcpTransport::with_config(address_b.ip().to_string(), &auth_b64(), config_b)
                .unwrap(),
            datapoints,
            crate::WifiSessionCoordinator::new(Some(address_b.ip())),
        )
        .unwrap();
        let result_b = timeout(
            Duration::from_secs(2),
            crate::ControlBackend::write(
                &backend_b,
                &device_b,
                &property,
                &crate::PropertyValue::Bool(true),
                false,
            ),
        )
        .await
        .expect("another device progresses while device A is polling")
        .unwrap();
        assert!(matches!(result_b, crate::BackendWrite::Applied { .. }));

        release_status_tx.send(()).unwrap();
        assert!(status_task.await.unwrap().is_some());
        assert!(matches!(
            control_a.await.unwrap(),
            crate::BackendWrite::Applied { .. }
        ));
        server_a.await.unwrap();
        server_b.await.unwrap();
    }

    #[tokio::test]
    async fn managed_wifi_control_session_cancellation_closes_without_replaying_write() {
        let (readback_requested_tx, readback_requested_rx) = oneshot::channel();
        let (address, server) = start_fake(|mut stream| async move {
            fake_handshake(&mut stream).await;
            assert_eq!(read_packet(&mut stream).await.command, 0x0013);
            send_packet(&mut stream, 0x7036, &[0x00, 0x0a, 0x00, 0x00]).await;
            assert_eq!(read_packet(&mut stream).await.command, 0x0011);
            readback_requested_tx.send(()).unwrap();
            let mut byte = [0_u8; 1];
            assert_eq!(
                timeout(Duration::from_secs(2), stream.read(&mut byte))
                    .await
                    .unwrap()
                    .unwrap(),
                0
            );
        })
        .await;
        let mut config = fast_config();
        config.port = address.port();
        let transport =
            LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config).unwrap();
        let device = crate::Device {
            product_key: "product-1".into(),
            device_key: "device-1".into(),
            ..crate::Device::default()
        };
        let property = crate::TslProperty::from_api(&serde_json::json!({
            "code": "ac_switch_hm", "id": 40, "dataType": "BOOL", "subType": "RW"
        }))
        .unwrap();
        let datapoints =
            crate::control_datapoints_for_tsl(std::slice::from_ref(&property), None).unwrap();
        let backend = crate::WifiControlBackend::new(&device, transport, datapoints).unwrap();
        let task = tokio::spawn(async move {
            crate::ControlBackend::write(
                &backend,
                &device,
                &property,
                &crate::PropertyValue::Bool(true),
                true,
            )
            .await
        });
        readback_requested_rx.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn wifi_low_selected_id_uses_fixed_tag_and_rejects_stale_builtin_readback() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for status_tag in [[0x01, 0x40], [0x00, 0xf9]] {
                let (mut stream, _) = listener.accept().await.unwrap();
                fake_handshake(&mut stream).await;
                let write = read_packet(&mut stream).await;
                assert_eq!(write.command, 0x0013);
                let plain = Decryptor::<Aes128>::new((&KEY).into(), (&SESSION_IV).into())
                    .decrypt_padded_vec_mut::<Pkcs7>(&write.payload)
                    .unwrap();
                assert_eq!(plain, [0x00, 0xf9]); // ID 31, BOOL true, fixed-width tag.
                send_packet(&mut stream, 0x7036, &[0x00, 0x0a, 0x00, 0x00]).await;
                assert_eq!(read_packet(&mut stream).await.command, 0x0011);
                send_packet(&mut stream, 0x0014, &encrypted(&status_tag)).await;
                let mut bytes = [0_u8; 256];
                timeout(Duration::from_secs(2), async {
                    loop {
                        if stream.read(&mut bytes).await.unwrap() == 0 {
                            break;
                        }
                    }
                })
                .await
                .expect("each verification session is closed before the next write");
            }
        });
        let mut config = fast_config();
        config.port = address.port();
        let transport =
            LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config).unwrap();
        let device = crate::Device {
            product_key: "product-1".into(),
            device_key: "device-1".into(),
            ..crate::Device::default()
        };
        let property = crate::TslProperty::from_api(&serde_json::json!({
            "code": "ac_switch_hm", "id": 31, "dataType": "BOOL", "subType": "rw"
        }))
        .unwrap();
        assert!(property.writable);
        let datapoints =
            crate::control_datapoints_for_tsl(std::slice::from_ref(&property), None).unwrap();
        let backend = crate::WifiControlBackend::new(&device, transport, datapoints).unwrap();

        let stale = crate::ControlBackend::write(
            &backend,
            &device,
            &property,
            &crate::PropertyValue::Bool(true),
            true,
        )
        .await
        .unwrap();
        assert!(matches!(
            stale,
            crate::BackendWrite::Applied {
                verification: crate::ControlVerification::Mismatch,
                ..
            }
        ));
        let selected = crate::ControlBackend::write(
            &backend,
            &device,
            &property,
            &crate::PropertyValue::Bool(true),
            true,
        )
        .await
        .unwrap();
        assert!(matches!(
            selected,
            crate::BackendWrite::Applied {
                verification: crate::ControlVerification::Verified,
                ..
            }
        ));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn wifi_control_readback_requires_exact_id_when_code_matches_generated_field_name() {
        let (address, server) = start_fake(|mut stream| async move {
            fake_handshake(&mut stream).await;
            let write = read_packet(&mut stream).await;
            let plain = Decryptor::<Aes128>::new((&KEY).into(), (&SESSION_IV).into())
                .decrypt_padded_vec_mut::<Pkcs7>(&write.payload)
                .unwrap();
            assert_eq!(plain, [0x00, 0xf9]); // Selected ID 31.
            send_packet(&mut stream, 0x7036, &[0x00, 0x0a, 0x00, 0x00]).await;
            assert_eq!(read_packet(&mut stream).await.command, 0x0011);
            // An unrelated unknown ID decodes to the same synthetic field
            // name as this TSL code; it must not verify the selected ID 31.
            send_packet(&mut stream, 0x0014, &encrypted(&[0xff, 0xf9])).await;
        })
        .await;
        let mut config = fast_config();
        config.port = address.port();
        let transport =
            LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config).unwrap();
        let device = crate::Device {
            product_key: "product-1".into(),
            device_key: "device-1".into(),
            ..crate::Device::default()
        };
        let property = crate::TslProperty::from_api(&serde_json::json!({
            "code": "field_8191", "id": 31, "dataType": "BOOL", "subType": "RW"
        }))
        .unwrap();
        let datapoints =
            crate::control_datapoints_for_tsl(std::slice::from_ref(&property), None).unwrap();
        let backend = crate::WifiControlBackend::new(&device, transport, datapoints).unwrap();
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
        server.await.unwrap();
    }

    #[tokio::test]
    async fn wifi_control_readback_ignores_nested_field_with_same_datapoint_id() {
        let (address, server) = start_fake(|mut stream| async move {
            fake_handshake(&mut stream).await;
            let write = read_packet(&mut stream).await;
            let plain = Decryptor::<Aes128>::new((&KEY).into(), (&SESSION_IV).into())
                .decrypt_padded_vec_mut::<Pkcs7>(&write.payload)
                .unwrap();
            assert_eq!(plain, [0x00, 0x09]); // Selected root datapoint ID 1.
            send_packet(&mut stream, 0x7036, &[0x00, 0x0a, 0x00, 0x00]).await;
            assert_eq!(read_packet(&mut stream).await.command, 0x0011);
            // Host packet child ID 1 is not the root control datapoint ID 1.
            send_packet(
                &mut stream,
                0x0014,
                &encrypted(&[0x01, 0x1c, 0x00, 0x01, 0x00, 0x09]),
            )
            .await;
        })
        .await;
        let mut config = fast_config();
        config.port = address.port();
        let transport =
            LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config).unwrap();
        let device = crate::Device {
            product_key: "product-1".into(),
            device_key: "device-1".into(),
            ..crate::Device::default()
        };
        let property = crate::TslProperty::from_api(&serde_json::json!({
            "code": "custom_switch", "id": 1, "dataType": "BOOL", "subType": "RW"
        }))
        .unwrap();
        let datapoints =
            crate::control_datapoints_for_tsl(std::slice::from_ref(&property), None).unwrap();
        let backend = crate::WifiControlBackend::new(&device, transport, datapoints).unwrap();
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
        server.await.unwrap();
    }

    #[tokio::test]
    async fn mapped_missing_or_mismatched_readback_returns_false() {
        let (address, server) = start_fake(|mut stream| async move {
            fake_handshake(&mut stream).await;
            assert_eq!(read_packet(&mut stream).await.command, 0x0013);
            send_packet(&mut stream, 0x7036, &[0x00, 0x0a, 0x00, 0x00]).await;
            assert_eq!(read_packet(&mut stream).await.command, 0x0011);
            send_packet(&mut stream, 0x0014, &encrypted(&[0x00, 0x0a, 0x00, 0x50])).await;
        })
        .await;
        let mut config = fast_config();
        config.port = address.port();
        let mut transport =
            LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config).unwrap();
        transport.set_controls(HashMap::from([(38, "dc_switch_hm".to_owned())]));
        transport.connect().await.unwrap();
        assert!(
            !transport
                .send_control(38, ControlValue::Bool(true))
                .await
                .unwrap()
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn decoder_discards_prefix_reassembles_chunks_and_rejects_bounds() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let frame = protocol::build_local_packet(2, 0x0014, &[0x01, 0x31]).unwrap();
        let writer = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            stream.write_all(b"\x00\x7f\xaa\x00junk").await.unwrap();
            for chunk in frame.chunks(1) {
                stream.write_all(chunk).await.unwrap();
            }
        });
        let mut stream = TcpStream::connect(address).await.unwrap();
        let parsed = read_wire_packet(&mut stream, 200, protocol::MAX_FRAME_SIZE)
            .await
            .unwrap();
        assert_eq!(parsed.command, 0x0014);
        writer.await.unwrap();

        let mut expected = None;
        assert!(complete_frame(&[0xaa, 0xaa, 0xff, 0xff], &mut expected, 100).is_err());
    }

    #[tokio::test]
    async fn decoder_unstuffs_each_frame_exactly_once_and_preserves_following_frame() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let first = protocol::build_local_packet(17, 0x0014, &[0x11, 0xaa, 0x55, 0x22]).unwrap();
        let second = protocol::build_local_packet(18, 0x0012, &[0x33]).unwrap();
        assert!(first.windows(3).any(|bytes| bytes == [0xaa, 0x55, 0x55]));
        let writer = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            stream.write_all(&first).await.unwrap();
            stream.write_all(&second).await.unwrap();
        });

        let mut stream = TcpStream::connect(address).await.unwrap();
        let parsed_first = read_wire_packet(&mut stream, 200, protocol::MAX_FRAME_SIZE)
            .await
            .unwrap();
        assert_eq!(parsed_first.packet_id, 17);
        assert_eq!(parsed_first.command, 0x0014);
        assert_eq!(parsed_first.payload, [0x11, 0xaa, 0x55, 0x22]);

        let parsed_second = read_wire_packet(&mut stream, 200, protocol::MAX_FRAME_SIZE)
            .await
            .unwrap();
        assert_eq!(parsed_second.packet_id, 18);
        assert_eq!(parsed_second.command, 0x0012);
        assert_eq!(parsed_second.payload, [0x33]);
        writer.await.unwrap();
    }

    #[tokio::test]
    async fn decoder_unstuffs_each_frame_exactly_once_with_trailing_aa_and_next_frame() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let trailing_aa =
            protocol::build_local_packet(21, 0x0014, &[0x11, 0xaa, 0x55, 0xaa]).unwrap();
        let next = protocol::build_local_packet(22, 0x0012, &[0x33]).unwrap();
        assert!(
            trailing_aa
                .windows(3)
                .any(|bytes| bytes == [0xaa, 0x55, 0x55])
        );
        assert_eq!(trailing_aa.last(), Some(&0xaa));
        let writer = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            stream.write_all(&trailing_aa).await.unwrap();
            stream.write_all(&next).await.unwrap();
        });

        let mut stream = TcpStream::connect(address).await.unwrap();
        let parsed_trailing = read_wire_packet(&mut stream, 200, protocol::MAX_FRAME_SIZE)
            .await
            .unwrap();
        assert_eq!(parsed_trailing.packet_id, 21);
        assert_eq!(parsed_trailing.command, 0x0014);
        assert_eq!(parsed_trailing.payload, [0x11, 0xaa, 0x55, 0xaa]);

        let parsed_next = read_wire_packet(&mut stream, 200, protocol::MAX_FRAME_SIZE)
            .await
            .unwrap();
        assert_eq!(parsed_next.packet_id, 22);
        assert_eq!(parsed_next.command, 0x0012);
        assert_eq!(parsed_next.payload, [0x33]);
        writer.await.unwrap();
    }

    #[tokio::test]
    async fn control_value_matching_accepts_bool_number_and_rejects_invalid_values() {
        assert!(ControlValue::Bool(true).matches(&json!(1)));
        assert!(ControlValue::Bool(false).matches(&json!(false)));
        assert!(ControlValue::Number(1).matches(&json!(true)));
        assert!(ControlValue::Number(0).matches(&json!(false)));
        assert!(ControlValue::Number(2).matches(&json!("2")));
        assert!(ControlValue::Number(2).matches(&json!("0_2")));
        assert!(ControlValue::Number(2).matches(&json!("٢")));
        assert!(ControlValue::Number(2).matches(&json!(" +٢ ")));
        assert!(ControlValue::Number(2).matches(&json!(2.4)));
        assert!(!ControlValue::Number(2).matches(&json!("2.4")));
        assert!(!ControlValue::Number(2).matches(&json!("not-an-integer")));
        assert!(!ControlValue::Number(2).matches(&json!("2__0")));
        assert!(!ControlValue::Number(2).matches(&json!("²")));
        assert_eq!(
            ControlValue::Number(3).encode(51).unwrap(),
            [0x01, 0x9a, 0x00, 0x03]
        );
    }
}
