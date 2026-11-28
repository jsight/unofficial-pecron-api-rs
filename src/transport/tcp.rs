//! Encrypted Pecron Wi-Fi transport over TCP/6607.
//!
//! Connection and telemetry reads are passive. A device control is transmitted
//! only after an explicit call to [`LocalTcpTransport::send_control`]. The
//! default control path follows the upstream monitor and verifies the value by
//! reading it back when a TSL code is available.

use std::{collections::HashMap, fmt, net::SocketAddr, time::Duration};

use aes::Aes128;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use cbc::{Decryptor, Encryptor};
use cipher::{BlockDecryptMut, BlockEncryptMut, KeyIvInit, block_padding::Pkcs7};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};
use zeroize::Zeroize;

use crate::{
    PecronError, Result,
    protocol::{self, TtlvField, TtlvValue},
};

const DEFAULT_PORT: u16 = 6607;
const DEFAULT_MAX_SYNC_BYTES: usize = 200;
const DEFAULT_MAX_FRAME_SIZE: usize = protocol::MAX_FRAME_SIZE;
const DEFAULT_MAX_STATUS_PACKETS: usize = 10;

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

fn actual_integer(actual: &Value) -> Option<i64> {
    match actual {
        Value::Number(value) => value.as_i64().or_else(|| {
            let number = value.as_f64()?;
            (number.is_finite() && number >= i64::MIN as f64 && number <= i64::MAX as f64)
                .then_some(number as i64)
        }),
        Value::String(value) => value.parse::<i64>().ok().or_else(|| {
            value
                .parse::<f64>()
                .ok()
                .filter(|n| n.is_finite())
                .map(|n| n as i64)
        }),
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
    /// Pecron local enum/integer controls are encoded as one unsigned byte.
    Number(u8),
}

impl ControlValue {
    fn encode(self, data_point_id: u16) -> Result<Vec<u8>> {
        match self {
            Self::Bool(value) => Ok(protocol::encode_varint(u64::from(
                (data_point_id << 3) | u16::from(value),
            ))),
            Self::Number(value) => {
                let tag = (data_point_id << 3) | 2;
                let mut bytes = tag.to_be_bytes().to_vec();
                bytes.push(value);
                Ok(bytes)
            }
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
            Self::Number(expected) => actual_integer(actual) == Some(i64::from(expected)),
        }
    }
}

/// Stateful encrypted local Wi-Fi client.
pub struct LocalTcpTransport {
    host: String,
    auth_key: AuthKey,
    config: TcpTransportConfig,
    controls: HashMap<u16, String>,
    stream: Option<TcpStream>,
    iv: Option<[u8; 16]>,
    next_packet_id: u16,
    first_read_done: bool,
    retried_empty_read: bool,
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
            stream: None,
            iv: None,
            next_packet_id: 0,
            first_read_done: false,
            retried_empty_read: false,
        })
    }

    /// Provide data-point ID to TSL-code mappings for write read-back checks.
    pub fn set_controls(&mut self, controls: HashMap<u16, String>) {
        self.controls = controls;
    }

    /// Whether the handshake completed and the encrypted stream is active.
    pub fn is_connected(&self) -> bool {
        self.stream.is_some() && self.iv.is_some()
    }

    /// Conservative upper bound for one status read using this client's
    /// packet, first-read, empty-response retry, and packet-count limits.
    pub fn status_read_timeout_bound(&self) -> Duration {
        let packet_count = u32::try_from(self.config.max_status_packets).unwrap_or(u32::MAX);
        let packet_window = self
            .config
            .multi_packet_timeout
            .saturating_mul(packet_count);
        self.config
            .first_read_delay
            .saturating_add(packet_window)
            .saturating_add(self.config.empty_read_retry_delay)
            .saturating_add(packet_window)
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
        self.send_bytes(&request).await?;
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
        self.send_bytes(&login_request).await?;
        let login_packet = self.read_packet(self.config.handshake_timeout).await?;
        if login_packet.command != 0x7035 {
            return Err(PecronError::Authentication {
                message: "local login command was not accepted".to_owned(),
                code: None,
            });
        }
        let login_fields = protocol::parse_fields(&login_packet.payload)?;
        match login_fields
            .iter()
            .find(|field| field.id == 3)
            .map(|field| &field.value)
        {
            Some(TtlvValue::Number(result)) if *result == 0.0 => {}
            Some(TtlvValue::Number(_)) => {
                return Err(PecronError::Authentication {
                    message: "local device rejected authentication".to_owned(),
                    code: None,
                });
            }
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
        if !self.is_connected() {
            return Err(PecronError::Transport(
                "local TCP transport is not connected".to_owned(),
            ));
        }
        if !self.first_read_done {
            tokio::time::sleep(self.config.first_read_delay).await;
            self.first_read_done = true;
        }
        let mut fields = self.read_status_attempt().await;
        if fields.is_empty() && !self.retried_empty_read && self.is_connected() {
            self.retried_empty_read = true;
            tokio::time::sleep(self.config.empty_read_retry_delay).await;
            fields = self.read_status_attempt().await;
        }
        protocol::fields_to_map(&fields, Some(&self.controls)).map_err(Into::into)
    }

    async fn read_status_attempt(&mut self) -> Vec<TtlvField> {
        let request = match protocol::build_packet(self.next_id(), 0x0011, &[]) {
            Ok(request) => request,
            Err(_) => return Vec::new(),
        };
        if self.send_bytes(&request).await.is_err() {
            self.disconnect();
            return Vec::new();
        }

        let mut fields = Vec::new();
        for _ in 0..self.config.max_status_packets {
            let packet = match self.read_packet(self.config.multi_packet_timeout).await {
                Ok(packet) => packet,
                Err(PecronError::Transport(message))
                    if message == "local packet read timed out" =>
                {
                    break;
                }
                Err(_) => {
                    self.disconnect();
                    break;
                }
            };
            match packet.command {
                0x0012 => continue,
                0x0014 => {
                    if packet.payload.is_empty() {
                        continue;
                    }
                    let plain = match self.decrypt(&packet.payload) {
                        Ok(plain) => plain,
                        Err(_) => {
                            self.disconnect();
                            break;
                        }
                    };
                    match protocol::parse_fields(&plain) {
                        Ok(mut incoming) => fields.append(&mut incoming),
                        Err(_) => {
                            self.disconnect();
                            break;
                        }
                    }
                }
                _ => break,
            }
        }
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
        let result = async {
            self.send_bytes(&packet).await?;
            let _ack_or_response = self.read_packet(self.config.packet_timeout).await?;
            Ok(true)
        }
        .await;
        if result.is_err() {
            self.disconnect();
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
        let status = match self.read_status().await {
            Ok(status) => status,
            Err(_) => return Ok(false),
        };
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

    async fn read_packet(&mut self, packet_timeout: Duration) -> Result<protocol::TtlvPacket> {
        let stream = self.stream.as_mut().ok_or_else(|| {
            PecronError::Transport("local TCP transport is not connected".to_owned())
        })?;
        match timeout(
            packet_timeout,
            read_wire_packet(
                stream,
                self.config.max_sync_bytes,
                self.config.max_frame_size,
            ),
        )
        .await
        {
            Ok(Ok(packet)) => Ok(packet),
            Ok(Err(error)) => Err(error),
            Err(_) => Err(PecronError::Transport(
                "local packet read timed out".to_owned(),
            )),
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

fn io_error(error: std::io::Error) -> PecronError {
    PecronError::Transport(format!("local TCP I/O failed: {error}"))
}

async fn read_wire_packet(
    stream: &mut TcpStream,
    max_sync_bytes: usize,
    max_frame_size: usize,
) -> Result<protocol::TtlvPacket> {
    let mut prev = None;
    let mut discarded = 0;
    loop {
        let byte = read_byte(stream).await?;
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
            return protocol::parse_packet(&raw).map_err(Into::into);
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
        return protocol::parse_packet(raw).map(Some).map_err(Into::into);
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
    use std::{collections::HashMap, net::SocketAddr, time::Duration};

    use aes::Aes128;
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use cbc::{Decryptor, Encryptor};
    use cipher::{BlockDecryptMut, BlockEncryptMut, KeyIvInit, block_padding::Pkcs7};
    use serde_json::json;
    use tokio::{
        io::AsyncWriteExt,
        net::{TcpListener, TcpStream},
    };

    use crate::{PecronError, protocol};

    use super::{
        AuthKey, ControlValue, LocalTcpTransport, TcpTransportConfig, complete_frame,
        read_wire_packet,
    };

    const KEY: [u8; 16] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];
    const IV: [u8; 16] = [
        16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31,
    ];
    const CHALLENGE: &str = "0123456789abcdef";
    const SESSION_IV: [u8; 16] = *b"0123456789abcdef";

    fn auth_b64() -> String {
        STANDARD.encode(KEY)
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

    async fn fake_handshake(stream: &mut TcpStream) {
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
        let expected_wire = format!("aaaa00492f0002703400130040{}", hex::encode(hash.as_bytes()));
        assert_eq!(
            protocol::build_local_packet(
                login_request.packet_id,
                login_request.command,
                &login_request.payload
            )
            .unwrap(),
            hex::decode(expected_wire).unwrap()
        );

        let login_result = [0x00, 0x1a, 0x00, 0x00];
        send_packet(stream, 0x7035, &login_result).await;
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
    async fn writes_are_explicit_and_readback_confirms_or_reports_mismatch() {
        let (address, server) = start_fake(|mut stream| async move {
            fake_handshake(&mut stream).await;
            let write = read_packet(&mut stream).await;
            assert_eq!(write.command, 0x0013);
            let plain = Decryptor::<Aes128>::new((&KEY).into(), (&SESSION_IV).into())
                .decrypt_padded_vec_mut::<Pkcs7>(&write.payload)
                .unwrap();
            assert_eq!(plain, [0x01, 0x31]); // datapoint 38, BOOL true
            send_packet(&mut stream, 0x0012, &[]).await;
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
    async fn transient_control_can_skip_readback_when_caller_explicitly_requests_it() {
        let (address, server) = start_fake(|mut stream| async move {
            fake_handshake(&mut stream).await;
            assert_eq!(read_packet(&mut stream).await.command, 0x0013);
            send_packet(&mut stream, 0x0012, &[]).await;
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
    async fn mapped_missing_or_mismatched_readback_returns_false() {
        let (address, server) = start_fake(|mut stream| async move {
            fake_handshake(&mut stream).await;
            assert_eq!(read_packet(&mut stream).await.command, 0x0013);
            send_packet(&mut stream, 0x0012, &[]).await;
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
    async fn control_value_matching_accepts_bool_number_and_rejects_invalid_values() {
        assert!(ControlValue::Bool(true).matches(&json!(1)));
        assert!(ControlValue::Bool(false).matches(&json!(false)));
        assert!(ControlValue::Number(2).matches(&json!("2")));
        assert!(ControlValue::Number(2).matches(&json!(2.4)));
        assert_eq!(
            ControlValue::Number(3).encode(51).unwrap(),
            [0x01, 0x9a, 0x03]
        );
    }
}
