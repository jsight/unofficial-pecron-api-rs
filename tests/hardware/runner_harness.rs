//! Hardware-free selection and aggregation helpers shared by physical targets.
//!
//! Keeping selection/continuation policy here lets the fake contract prove
//! that a failure on one device does not skip later devices, and that a
//! target-specific preflight completes before any physical read begins.

use std::{fmt, future::Future, pin::Pin};

use serde_json::{Map, Value};

pub type CheckFuture<'a> = Pin<Box<dyn Future<Output = DeviceCheckOutcome> + 'a>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeviceCheckOutcome {
    pub checks_attempted: usize,
    pub passed: bool,
}

impl DeviceCheckOutcome {
    pub const fn passed(checks_attempted: usize) -> Self {
        Self {
            checks_attempted,
            passed: checks_attempted > 0,
        }
    }

    pub const fn failed(checks_attempted: usize) -> Self {
        Self {
            checks_attempted,
            passed: false,
        }
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RunnerSummary {
    pub devices_checked: usize,
    pub checks_attempted: usize,
    /// Already-redacted device identifiers only; transport errors and secrets
    /// are intentionally never retained in the aggregate.
    pub failed_devices: Vec<String>,
}

impl RunnerSummary {
    pub fn report(&self) -> String {
        let failures = if self.failed_devices.is_empty() {
            "none".to_owned()
        } else {
            self.failed_devices.join(", ")
        };
        format!(
            "checked {} device(s) across {} local transport(s); failed device(s): {failures}",
            self.devices_checked, self.checks_attempted
        )
    }
}

/// Sequentially check every configured device and aggregate only safe labels.
///
/// The higher-ranked boxed future allows each asynchronous check to borrow its
/// device while the runner awaits it before moving to the next one.
pub async fn run_devices<T, Key, Check>(
    devices: &[T],
    mut key: Key,
    mut check: Check,
) -> RunnerSummary
where
    Key: FnMut(&T) -> String,
    Check: for<'a> FnMut(&'a T) -> CheckFuture<'a>,
{
    let mut summary = RunnerSummary::default();
    for device in devices {
        summary.devices_checked += 1;
        let outcome = check(device).await;
        summary.checks_attempted += outcome.checks_attempted;
        if !outcome.passed {
            summary.failed_devices.push(key(device));
        }
    }
    summary
}

/// Mask a device key in interactive and aggregate hardware-test output.
pub fn redact_device_key(device_key: &str) -> String {
    let characters = device_key.chars().collect::<Vec<_>>();
    if characters.len() <= 4 {
        return "****".to_owned();
    }
    let visible = characters[characters.len() - 4..]
        .iter()
        .collect::<String>();
    format!("…{visible}")
}

/// Match `test_all_devices.py::extract_sensor` and its required-field checks.
/// Battery and temperature zero are valid observations; only missing values
/// and a numeric zero voltage fail this upstream smoke-test contract.
pub fn status_has_required_values(status: &Map<String, Value>) -> bool {
    let root = Value::Object(status.clone());
    let battery = first_sensor(
        &root,
        &[
            &["host_packet_data_jdb", "host_packet_electric_percentage"],
            &["battery_percentage"],
        ],
    );
    let voltage = first_sensor(&root, &[&["host_packet_data_jdb", "host_packet_voltage"]]);
    let temperature = first_sensor(
        &root,
        &[
            &["host_packet_data_jdb", "host_packet_temp"],
            &["battery_temp"],
        ],
    );

    battery.is_some()
        && voltage.is_some_and(
            |value| !matches!(value, Value::Number(number) if number.as_f64() == Some(0.0)),
        )
        && temperature.is_some()
}

fn first_sensor<'a>(root: &'a Value, paths: &[&[&str]]) -> Option<&'a Value> {
    paths.iter().find_map(|path| {
        let value = path.iter().try_fold(root, |value, key| value.get(*key))?;
        (!value.is_null()).then_some(value)
    })
}

#[derive(Clone, PartialEq, Eq)]
pub struct E3800Candidate {
    pub device_key: String,
    pub model: String,
    pub lan_ip: Option<String>,
    pub auth_key_base64: Option<String>,
}

impl fmt::Debug for E3800Candidate {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("E3800Candidate")
            .field("device_key", &redact_device_key(&self.device_key))
            .field("model", &self.model)
            .field("lan_ip", &self.lan_ip)
            .field("auth_key_base64", &"[REDACTED]")
            .finish()
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct E3800Target {
    pub device_key: String,
    pub model: String,
    pub lan_ip: String,
    pub auth_key_base64: String,
}

impl fmt::Debug for E3800Target {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("E3800Target")
            .field("device_key", &redact_device_key(&self.device_key))
            .field("model", &self.model)
            .field("lan_ip", &self.lan_ip)
            .field("auth_key_base64", &"[REDACTED]")
            .finish()
    }
}

/// Select all E3800-family devices and validate every target before allowing
/// the caller to open the first socket. A later BLE-only E3800 therefore
/// cannot be discovered after an earlier configured device was contacted.
pub fn preflight_e3800_targets(
    candidates: impl IntoIterator<Item = E3800Candidate>,
) -> Result<Vec<E3800Target>, Vec<String>> {
    let mut targets = Vec::new();
    let mut errors = Vec::new();
    let mut matched_model = false;

    for candidate in candidates {
        if !matches!(candidate.model.as_str(), "E3800" | "E3800LFP") {
            continue;
        }
        matched_model = true;
        let lan_ip = candidate.lan_ip.filter(|ip| !ip.trim().is_empty());
        let auth_key_base64 = candidate
            .auth_key_base64
            .filter(|key| !key.trim().is_empty());
        if lan_ip.is_none() {
            errors.push(format!(
                "{} ({}): missing LAN IP for TCP-only read-only validation",
                redact_device_key(&candidate.device_key),
                candidate.model
            ));
        }
        if auth_key_base64.is_none() {
            errors.push(format!(
                "{} ({}): missing local auth key for read-only validation",
                redact_device_key(&candidate.device_key),
                candidate.model
            ));
        }
        if let (Some(lan_ip), Some(auth_key_base64)) = (lan_ip, auth_key_base64) {
            targets.push(E3800Target {
                device_key: candidate.device_key,
                model: candidate.model,
                lan_ip,
                auth_key_base64,
            });
        }
    }

    if !matched_model {
        return Err(vec![
            "no enabled E3800/E3800LFP device is configured".to_owned(),
        ]);
    }
    if !errors.is_empty() {
        return Err(errors);
    }
    Ok(targets)
}
