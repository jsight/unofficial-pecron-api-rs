//! Shared E3800/E3800LFP read-only validation helpers.
//!
//! The physical test is intentionally kept in `e3800_readonly.rs`, while this
//! module is also included by the hardware-free contract test. Keeping the
//! model/field/deadline behavior in one place prevents the opt-in path from
//! drifting away from the deterministic checks.

use std::time::{Duration, Instant};

use serde_json::{Map, Value};
use tokio::time::{sleep, timeout};
use unofficial_pecron_api_rs::{ReadOnlyCommandGuard, transport::tcp::LocalTcpTransport};

pub const ALLOWED_MODELS: &[&str] = &["E3800", "E3800LFP"];
pub const READ_WINDOW: Duration = Duration::from_secs(45);
pub const SOCKET_TIMEOUT: Duration = Duration::from_secs(5);
pub const RETRY_DELAY: Duration = Duration::from_secs(1);
pub const FIRST_READ_DELAY: Duration = Duration::from_millis(500);

pub struct ReadTiming {
    pub window: Duration,
    pub socket_timeout: Duration,
    pub retry_delay: Duration,
    pub first_read_delay: Duration,
}

/// The three observations required by the upstream E3800 read-only check.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RequiredReadings {
    pub battery_percent: Option<Value>,
    pub voltage: Option<Value>,
    pub temperature: Option<Value>,
}

/// Summary returned by one bounded read-only validation run.
#[derive(Debug, Clone, PartialEq)]
pub struct ValidationResult {
    pub attempts: usize,
    pub readings: RequiredReadings,
}

pub fn model_is_allowed(model: &str) -> bool {
    ALLOWED_MODELS.contains(&model)
}

pub fn extract_sensor(status: &Map<String, Value>, sensor_name: &str) -> Option<Value> {
    let paths: &[&[&str]] = match sensor_name {
        "battery_percent" => &[
            &["host_packet_data_jdb", "host_packet_electric_percentage"],
            &["battery_percentage"],
        ],
        "voltage" => &[&["host_packet_data_jdb", "host_packet_voltage"]],
        "temperature" => &[
            &["host_packet_data_jdb", "host_packet_temp"],
            &["battery_temp"],
        ],
        _ => return None,
    };

    let root = Value::Object(status.clone());
    paths.iter().find_map(|path| {
        value_at_path(&root, path)
            .filter(|value| !value.is_null())
            .cloned()
    })
}

pub fn required_readings(status: &Map<String, Value>) -> RequiredReadings {
    RequiredReadings {
        battery_percent: extract_sensor(status, "battery_percent"),
        voltage: extract_sensor(status, "voltage"),
        temperature: extract_sensor(status, "temperature"),
    }
}

pub fn readings_are_complete(readings: &RequiredReadings) -> bool {
    readings.battery_percent.is_some()
        && readings.voltage.as_ref().is_some_and(voltage_is_nonzero)
        && readings.temperature.is_some()
}

/// Run the upstream reconnect/read/retry loop with a caller-supplied window.
///
/// `READ_WINDOW` is used by the physical test. Tests use a short injected
/// budget and an ephemeral loopback peer, so retry and deadline behavior stays
/// deterministic without waiting 45 seconds.
pub async fn validate_tcp(
    host: impl Into<String>,
    auth_key_base64: &str,
    model: &str,
    port: u16,
    timing: ReadTiming,
) -> std::result::Result<ValidationResult, String> {
    validate_tcp_with_guard(
        host,
        auth_key_base64,
        model,
        port,
        timing,
        ReadOnlyCommandGuard::new(),
    )
    .await
}

/// Variant of [`validate_tcp`] that lets contract tests share the guard with
/// an earlier operation. The shared state makes any blocked command sticky,
/// including when a later reconnect/read succeeds.
pub async fn validate_tcp_with_guard(
    host: impl Into<String>,
    auth_key_base64: &str,
    model: &str,
    port: u16,
    timing: ReadTiming,
    guard: ReadOnlyCommandGuard,
) -> std::result::Result<ValidationResult, String> {
    let ReadTiming {
        window,
        socket_timeout,
        retry_delay,
        first_read_delay,
    } = timing;
    if !model_is_allowed(model) {
        return Err("read-only harness requires model E3800LFP or E3800".to_owned());
    }
    if port == 0 {
        return Err("read-only harness requires a valid TCP port".to_owned());
    }

    let config = unofficial_pecron_api_rs::transport::tcp::TcpTransportConfig {
        port,
        connect_timeout: socket_timeout,
        handshake_timeout: socket_timeout,
        packet_timeout: socket_timeout,
        multi_packet_timeout: socket_timeout,
        first_read_delay,
        empty_read_retry_delay: retry_delay,
        ..Default::default()
    };

    let mut transport = LocalTcpTransport::with_config(host, auth_key_base64, config)
        .map_err(|_| "invalid read-only Wi-Fi test settings".to_owned())?
        .with_outbound_command_guard(guard.clone());
    let deadline = Instant::now() + window;
    let mut attempts = 0;
    let mut readings = RequiredReadings::default();

    while Instant::now() < deadline {
        attempts += 1;
        transport.disconnect();
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }

        let connected = timeout(remaining, transport.connect()).await;
        if matches!(connected, Ok(Ok(()))) {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if !remaining.is_zero() {
                if let Ok(Ok(status)) = timeout(remaining, transport.read_status()).await {
                    readings = required_readings(&status);
                    if readings_are_complete(&readings) {
                        break;
                    }
                }
            }
        }

        // The upstream harness disconnects after every failed/incomplete
        // attempt. This also closes a peer that sent a partial response.
        transport.disconnect();
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        sleep(retry_delay.min(remaining)).await;
    }
    transport.disconnect();

    if guard.has_violation() {
        return Err("read-only local command guard blocked an outbound command".to_owned());
    }

    Ok(ValidationResult { attempts, readings })
}

fn value_at_path<'a>(root: &'a Value, path: &[&str]) -> Option<&'a Value> {
    path.iter().try_fold(root, |value, key| value.get(*key))
}

fn voltage_is_nonzero(value: &Value) -> bool {
    match value {
        Value::Number(number) => number
            .as_f64()
            .is_some_and(|number| number.is_finite() && number != 0.0),
        // The upstream protocol emits numeric values. Preserve the upstream
        // nonzero check for stringified numeric fixtures without accepting an
        // empty/malformed placeholder as a voltage.
        Value::String(text) => text
            .parse::<f64>()
            .is_ok_and(|number| number.is_finite() && number != 0.0),
        _ => false,
    }
}
