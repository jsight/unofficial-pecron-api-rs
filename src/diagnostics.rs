//! Read-only cloud/device diagnostics, TSL capability inspection, and safe raw
//! telemetry views.
//!
//! Network probing is an explicit call through [`CloudDiagnosticApi`]. The
//! trait is fakeable for tests and can be implemented by applications that
//! already own an authenticated client. Reports include booleans for secret
//! presence, never secret values or raw transport error bodies.

use std::{
    collections::{HashMap, HashSet},
    io::Write,
    time::{SystemTime, UNIX_EPOCH},
};

pub(crate) fn warn_state_read(target: &str, message: std::fmt::Arguments<'_>) {
    if log::log_enabled!(target: target, log::Level::Warn) {
        log::warn!(target: target, "{message}");
    } else {
        // Standalone binaries have no log subscriber by default.
        let _ = writeln!(std::io::stderr().lock(), "{message}");
    }
}

static PRINT_LOCAL_READ_DEBUG: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

#[cfg(feature = "cli")]
pub(crate) fn set_verbose_local_reads(enabled: bool) {
    PRINT_LOCAL_READ_DEBUG.store(enabled, std::sync::atomic::Ordering::Relaxed);
}

pub(crate) fn debug_local_read(message: std::fmt::Arguments<'_>) {
    const TARGET: &str = "pecron::local_tcp";
    if log::log_enabled!(target: TARGET, log::Level::Debug) {
        log::debug!(target: TARGET, "{message}");
    } else if PRINT_LOCAL_READ_DEBUG.load(std::sync::atomic::Ordering::Relaxed) {
        let _ = writeln!(std::io::stderr().lock(), "{message}");
    }
}

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::{
    AccountDeviceSnapshot, AppConfig, CloudClient, Device, DeviceStatus, PecronError, Result,
    TslProperty,
    cloud_api::match_account_device,
    config::{ConfigDevice, ConfigRegion},
    telemetry::{DeviceTelemetry, SENSOR_FIELD_MAPPINGS},
    transport::selection::TransportKind,
};

/// Cloud reads used by diagnostics. All methods are read-only.
#[async_trait]
pub trait CloudDiagnosticApi: Send + Sync {
    /// List the devices bound to the already authenticated account.
    async fn list_bound_devices(&self) -> Result<Vec<Device>>;

    /// List bound devices and optionally provide tri-state availability.
    async fn list_bound_devices_with_status(
        &self,
    ) -> Result<(Vec<Device>, Option<AccountDeviceSnapshot>)> {
        Ok((self.list_bound_devices().await?, None))
    }

    /// Read product keys and names from the product catalog.
    async fn product_catalog(&self) -> Result<Map<String, Value>>;

    /// Read the product's TSL definitions.
    async fn product_tsl(&self, device: &Device) -> Result<Vec<TslProperty>>;
}

#[async_trait]
impl CloudDiagnosticApi for CloudClient {
    async fn list_bound_devices(&self) -> Result<Vec<Device>> {
        self.get_devices().await
    }

    async fn list_bound_devices_with_status(
        &self,
    ) -> Result<(Vec<Device>, Option<AccountDeviceSnapshot>)> {
        let (devices, status) = self.get_devices_with_status().await?;
        Ok((devices, Some(status)))
    }

    async fn product_catalog(&self) -> Result<Map<String, Value>> {
        self.get_product_catalog().await
    }

    async fn product_tsl(&self, device: &Device) -> Result<Vec<TslProperty>> {
        self.get_product_tsl(device).await
    }
}

/// State of one diagnostic check.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiagnosticState {
    /// The checked condition is valid or the read succeeded.
    Passed,
    /// The condition may be valid but needs user attention.
    Warning,
    /// The check found a configuration or connectivity failure.
    Failed,
    /// The check was skipped because its required client/data was not supplied.
    NotChecked,
}

/// A diagnostic check with an intentionally sanitized human explanation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiagnosticCheck {
    /// Result category.
    pub state: DiagnosticState,
    /// Safe summary that contains no credentials or server error body.
    pub summary: String,
}

/// Per-source health copied from the last monitor read cycle.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceDiagnostic {
    /// Source that was attempted.
    pub source: TransportKind,
    /// Whether a connection/read attempt ran.
    pub attempted: bool,
    /// Whether a response arrived.
    pub returned_data: bool,
    /// Whether any individual operation timed out.
    pub timed_out: bool,
    /// Whether any operation failed.
    pub failed: bool,
    /// Number of bounded attempts made by the coordinator.
    pub attempts: u16,
}

/// Read-only TSL inventory and the capabilities advertised for a product.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ControlCatalog {
    /// Number of parsed TSL properties.
    pub property_count: usize,
    /// Number of writable TSL properties.
    pub writable_count: usize,
    /// Number of read-only TSL properties.
    pub read_only_count: usize,
    /// Number of enum-valued properties.
    pub enum_count: usize,
    /// Number of properties with integer range/unit metadata.
    pub integer_spec_count: usize,
    /// Property definitions sorted by property code.
    pub properties: Vec<TslProperty>,
}

impl ControlCatalog {
    /// Summarize TSL properties and sort them by stable property code.
    pub fn from_tsl(properties: &[TslProperty]) -> Self {
        let mut properties = properties.to_vec();
        properties.sort_by(|left, right| left.code.cmp(&right.code));
        Self {
            property_count: properties.len(),
            writable_count: properties
                .iter()
                .filter(|property| property.writable)
                .count(),
            read_only_count: properties
                .iter()
                .filter(|property| !property.writable)
                .count(),
            enum_count: properties
                .iter()
                .filter(|property| !property.enum_values.is_empty())
                .count(),
            integer_spec_count: properties
                .iter()
                .filter(|property| property.int_spec.is_some())
                .count(),
            properties,
        }
    }

    /// Return the writable codes that may be offered as controls. Writes still
    /// require the explicit TSL-gated control API.
    pub fn writable_codes(&self) -> Vec<&str> {
        self.properties
            .iter()
            .filter(|property| property.writable)
            .map(|property| property.code.as_str())
            .collect()
    }
}

/// One logical field resolved from the raw status payload.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RawField {
    /// Stable logical name from the shared sensor mapping.
    pub name: String,
    /// Redacted value at the selected source path.
    pub value: Value,
}

/// Safe, forward-compatible view over a raw telemetry object.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RawInspection {
    /// Pecron device key for the inspected payload.
    pub device_key: String,
    /// Known logical sensors present in the payload.
    pub known_fields: Vec<RawField>,
    /// Top-level keys not referenced by the current sensor path table.
    pub unknown_fields: Map<String, Value>,
    /// Complete source object with values under sensitive keys redacted.
    pub raw: Map<String, Value>,
}

/// Safe summary of one configured device's identity and reachable sources.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiagnosticDevice {
    /// Configured display name.
    pub name: String,
    /// Account-bound product key.
    pub product_key: String,
    /// Account-bound device key.
    pub device_key: String,
    /// Model or catalog name configured for the device.
    pub configured_model: Option<String>,
    /// Whether a local auth key is configured, without including it.
    pub local_auth_key_configured: bool,
    /// Whether LAN TCP discovery/configuration is available.
    pub lan_ip_configured: bool,
    /// Whether BLE is enabled and whether an address is pinned.
    pub ble_enabled: bool,
    /// Whether a BLE address is configured.
    pub ble_address_configured: bool,
    /// Exact account product/device binding result.
    pub account_binding: DiagnosticCheck,
    /// Product catalog membership result.
    pub product_catalog: DiagnosticCheck,
    /// Product TSL retrieval and contents result.
    pub product_tsl: DiagnosticCheck,
    /// Catalog's canonical model name, when available.
    pub catalog_model: Option<String>,
    /// Account cloud's current online flag, if the device was listed.
    pub online: Option<bool>,
    /// TSL availability and capability counts.
    pub control_catalog: Option<ControlCatalog>,
    /// Last observed monitor source and data quality, if supplied.
    pub selected_transport: Option<TransportKind>,
    /// Age of the selected monitor observation in whole seconds.
    pub observed_age_seconds: Option<u64>,
    /// Data quality from the most recent monitor cycle.
    pub telemetry_quality: Option<crate::MonitorQuality>,
    /// Bounded source outcomes from the most recent monitor cycle.
    pub sources: Vec<SourceDiagnostic>,
    /// Optional raw telemetry, with sensitive values scrubbed.
    pub raw_inspection: Option<RawInspection>,
    /// Actionable next steps that never contain credentials.
    pub recommendations: Vec<String>,
}

/// Sanitized report for config, cloud binding, transport health, and TSL.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiagnosticReport {
    /// Unix timestamp in milliseconds when the report was assembled.
    pub generated_at_unix_ms: u64,
    /// Selected cloud region.
    pub region: ConfigRegion,
    /// Whether the app config passes structural validation.
    pub configuration_valid: bool,
    /// Safe summary of configuration validation.
    pub configuration: DiagnosticCheck,
    /// Whether account email/password values are present; values are omitted.
    pub account_credentials_configured: bool,
    /// Whether the supplied CloudDiagnosticApi was able to list devices.
    pub cloud_account: DiagnosticCheck,
    /// Whether the product catalog was reachable.
    pub cloud_catalog: DiagnosticCheck,
    /// Per-device diagnostics.
    pub devices: Vec<DiagnosticDevice>,
    /// Safe report-level suggestions.
    pub recommendations: Vec<String>,
}

#[derive(Debug, Clone, Copy)]
enum CloudFailure {
    Authentication,
    Unreachable,
    RateLimited,
    Request,
}

impl From<&PecronError> for CloudFailure {
    fn from(error: &PecronError) -> Self {
        match error {
            PecronError::Authentication { .. } => Self::Authentication,
            PecronError::Transport(_) | PecronError::Http(_) => Self::Unreachable,
            PecronError::RateLimited { .. } => Self::RateLimited,
            _ => Self::Request,
        }
    }
}

impl DiagnosticReport {
    /// Assemble a diagnostics report from configuration, an optional already
    /// authenticated cloud reader, and monitor snapshots. API errors are
    /// classified without retaining server-provided text.
    pub async fn collect(
        config: &AppConfig,
        cloud: Option<&dyn CloudDiagnosticApi>,
        statuses: &[DeviceStatus],
    ) -> Self {
        let configuration_valid = config.validate().is_ok();
        let configuration = check(
            if configuration_valid {
                DiagnosticState::Passed
            } else {
                DiagnosticState::Failed
            },
            if configuration_valid {
                "Configuration passed structural validation"
            } else {
                "Configuration failed validation; review device identities and settings"
            },
        );
        let account_credentials_configured = config
            .email
            .as_deref()
            .is_some_and(|email| !email.trim().is_empty())
            && config
                .password
                .as_ref()
                .is_some_and(|password| !password.is_empty());
        let account_devices = if let Some(cloud) = cloud {
            Some(cloud.list_bound_devices_with_status().await)
        } else {
            None
        };
        let catalog = if let Some(cloud) = cloud {
            Some(cloud.product_catalog().await)
        } else {
            None
        };

        let cloud_account = match &account_devices {
            Some(Ok(_)) => check(
                DiagnosticState::Passed,
                "Authenticated account device list is reachable",
            ),
            Some(Err(error)) => cloud_failure_check("Account device list", error),
            None => check(
                DiagnosticState::NotChecked,
                "No authenticated cloud reader was supplied",
            ),
        };
        let cloud_catalog = match &catalog {
            Some(Ok(_)) => check(DiagnosticState::Passed, "Product catalog is reachable"),
            Some(Err(error)) => cloud_failure_check("Product catalog", error),
            None => check(
                DiagnosticState::NotChecked,
                "No authenticated cloud reader was supplied",
            ),
        };

        let mut tsl_cache: HashMap<String, std::result::Result<Vec<TslProperty>, CloudFailure>> =
            HashMap::new();
        if let Some(cloud) = cloud {
            let mut queried_products = HashSet::new();
            for configured in &config.devices {
                let product_cache_key = configured.product_key.clone();
                if queried_products.insert(product_cache_key.clone()) {
                    let query_device = config_device_as_device(configured);
                    let result = cloud
                        .product_tsl(&query_device)
                        .await
                        .map_err(|error| CloudFailure::from(&error));
                    tsl_cache.insert(product_cache_key, result);
                }
            }
        }

        let mut devices = Vec::with_capacity(config.devices.len());
        for configured in &config.devices {
            let account_match = account_devices
                .as_ref()
                .and_then(|result| result.as_ref().ok())
                .and_then(|(devices, status)| {
                    let device = match_account_device(
                        &configured.product_key,
                        &configured.device_key,
                        devices,
                    )?;
                    let exact = device.product_key == configured.product_key;
                    let online = match status {
                        Some(status) => status.online(device),
                        None => Some(device.online),
                    };
                    Some((online, exact))
                });
            let catalog_model = catalog
                .as_ref()
                .and_then(|result| result.as_ref().ok())
                .and_then(|products| products.get(&configured.product_key))
                .and_then(Value::as_str)
                .map(str::to_owned);
            let product_catalog = match (&catalog, &catalog_model) {
                (Some(Ok(_)), Some(_)) => check(
                    DiagnosticState::Passed,
                    "Configured product is present in the catalog",
                ),
                (Some(Ok(_)), None) => check(
                    DiagnosticState::Warning,
                    "Configured product key is absent from the catalog",
                ),
                (Some(Err(_)), _) => {
                    check(DiagnosticState::Failed, "Product catalog request failed")
                }
                (None, _) => check(
                    DiagnosticState::NotChecked,
                    "No authenticated cloud reader was supplied",
                ),
            };
            let account_binding = match (&account_devices, account_match) {
                (Some(Ok(_)), Some((_, true))) => check(
                    DiagnosticState::Passed,
                    "Configured product/device pair is account-bound",
                ),
                (Some(Ok(_)), Some((_, false))) => check(
                    DiagnosticState::Warning,
                    "Device key is bound under a different product key",
                ),
                (Some(Ok(_)), None) => check(
                    DiagnosticState::Failed,
                    "Configured product/device pair is not account-bound",
                ),
                (Some(Err(_)), _) => check(
                    DiagnosticState::Failed,
                    "Account device list request failed",
                ),
                (None, _) => check(
                    DiagnosticState::NotChecked,
                    "No authenticated cloud reader was supplied",
                ),
            };
            let product_tsl = match tsl_cache.get(&configured.product_key) {
                Some(Ok(properties)) if properties.is_empty() => check(
                    DiagnosticState::Warning,
                    "Product TSL was read but contains no properties",
                ),
                Some(Ok(_)) => check(DiagnosticState::Passed, "Product TSL is available"),
                Some(Err(error)) => cloud_failure_check("Product TSL", *error),
                None => check(
                    DiagnosticState::NotChecked,
                    "No authenticated cloud reader was supplied",
                ),
            };
            let control_catalog = tsl_cache
                .get(&configured.product_key)
                .and_then(|result| result.as_ref().ok())
                .map(|properties| ControlCatalog::from_tsl(properties));
            let mut recommendations = Vec::new();
            if !configuration_valid {
                recommendations
                    .push("Review device identities and monitor configuration settings".into());
            }
            match account_binding.state {
                DiagnosticState::Failed => recommendations.push(
                    "Confirm the product key and device key in the Pecron app, then select the bound device during setup".into(),
                ),
                DiagnosticState::Warning => recommendations.push(
                    "Update the configured product key to match the product that owns this bound device key".into(),
                ),
                _ => {}
            }
            if product_catalog.state == DiagnosticState::Warning {
                recommendations.push(
                    "Refresh the product catalog or verify the configured product key".into(),
                );
            }
            if configured.lan_ip.is_some()
                && configured
                    .auth_key
                    .as_ref()
                    .is_none_or(|key| key.is_empty())
            {
                recommendations.push(
                    "Fetch the existing device auth key before using the configured LAN address"
                        .into(),
                );
            }
            if configured.uses_ble() && configured.ble_address.is_none() {
                recommendations
                    .push("Scan for a unique BLE advertisement or configure its address".into());
            }
            if product_tsl.state == DiagnosticState::Warning {
                recommendations.push(
                    "Product TSL is empty; verify the product model and cloud catalog".into(),
                );
            } else if product_tsl.state == DiagnosticState::Failed {
                recommendations.push(
                    "Product TSL could not be read; retry after checking cloud access".into(),
                );
            }

            let status = statuses.iter().find(|status| {
                status
                    .device_key
                    .eq_ignore_ascii_case(&configured.device_key)
            });
            if let Some(status) = status {
                match status.quality {
                    crate::MonitorQuality::Offline => recommendations.push(
                        "No transport returned status; wake the station and check local network or cloud connectivity".into(),
                    ),
                    crate::MonitorQuality::Stale => {
                        recommendations.push("Status is stale; check the selected transport and reconnect state".into())
                    }
                    crate::MonitorQuality::Partial => {
                        recommendations.push("Only partial or settings data arrived; request another status cycle".into())
                    }
                    crate::MonitorQuality::Telemetry => {}
                }
                if status
                    .cloud_availability
                    .as_ref()
                    .is_some_and(|cloud| cloud.online == Some(false))
                {
                    recommendations.push(if status.telemetry.is_some() {
                        "Pecron cloud reports this device offline; local telemetry is still available, so check the station's cloud Wi-Fi connection".into()
                    } else {
                        "Pecron cloud reports this device offline; check station power and its Wi-Fi connection".into()
                    });
                }
                if status
                    .cloud_availability
                    .as_ref()
                    .is_some_and(|cloud| cloud.mqtt_connected == Some(false))
                {
                    recommendations.push(
                        "Pecron MQTT is disconnected; check cloud connectivity and allow reconnection"
                            .into(),
                    );
                }
            } else {
                recommendations
                    .push("Run one read-only monitor poll to check transport reachability".into());
            }

            devices.push(DiagnosticDevice {
                name: configured.name.clone(),
                product_key: configured.product_key.clone(),
                device_key: configured.device_key.clone(),
                configured_model: configured
                    .model
                    .clone()
                    .or_else(|| configured.product_name.clone()),
                local_auth_key_configured: configured
                    .auth_key
                    .as_ref()
                    .is_some_and(|key| !key.is_empty()),
                lan_ip_configured: configured.lan_ip.is_some(),
                ble_enabled: configured.uses_ble(),
                ble_address_configured: configured.ble_address.is_some(),
                account_binding,
                product_catalog,
                product_tsl,
                catalog_model,
                online: status
                    .and_then(|status| {
                        status
                            .cloud_availability
                            .as_ref()
                            .and_then(|cloud| cloud.online)
                    })
                    .or_else(|| account_match.and_then(|(online, _)| online)),
                control_catalog,
                selected_transport: status.and_then(|status| status.source),
                observed_age_seconds: status.and_then(|status| status.observed_age_seconds),
                telemetry_quality: status.map(|status| status.quality),
                sources: status
                    .map(|status| {
                        status
                            .source_outcomes
                            .iter()
                            .map(|outcome| SourceDiagnostic {
                                source: outcome.source,
                                attempted: outcome.attempted,
                                returned_data: outcome.returned_data,
                                timed_out: outcome.timed_out,
                                failed: outcome.failed,
                                attempts: outcome.attempts,
                            })
                            .collect()
                    })
                    .unwrap_or_default(),
                raw_inspection: status.and_then(|status| {
                    status
                        .telemetry
                        .as_ref()
                        .map(|telemetry| inspect_telemetry(&configured.device_key, telemetry))
                }),
                recommendations,
            });
        }

        let mut recommendations = Vec::new();
        if config.devices.is_empty() {
            recommendations.push("Select at least one account-bound device".into());
        }
        if cloud.is_none() {
            recommendations
                .push("Supply an authenticated cloud reader for binding and product checks".into());
        }
        Self {
            generated_at_unix_ms: unix_time_ms(),
            region: config.region,
            configuration_valid,
            configuration,
            account_credentials_configured,
            cloud_account,
            cloud_catalog,
            devices,
            recommendations,
        }
    }

    /// Serialize the report without access to any credential-bearing config.
    pub fn to_json(&self) -> Result<String> {
        Ok(serde_json::to_string_pretty(self)?)
    }
}

/// Build a control catalog from product TSL.
pub fn inspect_controls(properties: &[TslProperty]) -> ControlCatalog {
    ControlCatalog::from_tsl(properties)
}

/// Resolve known fields and return a full scrubbed raw view of telemetry.
pub fn inspect_telemetry(device_key: &str, telemetry: &DeviceTelemetry) -> RawInspection {
    let mut known_fields = Vec::new();
    let mut known_roots = std::collections::HashSet::new();
    for mapping in SENSOR_FIELD_MAPPINGS {
        for path in mapping.paths {
            if let Some(root) = path.first() {
                known_roots.insert(*root);
            }
        }
        if let Some(value) = telemetry.sensors.get(mapping.name) {
            known_fields.push(RawField {
                name: mapping.name.to_owned(),
                value: redact_sensitive_value(value),
            });
        }
    }
    let raw_value = redact_sensitive_value(&Value::Object(telemetry.raw.clone()));
    let raw = raw_value.as_object().cloned().unwrap_or_default();
    let unknown_fields = raw
        .iter()
        .filter(|(key, _)| !known_roots.contains(key.as_str()))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    RawInspection {
        device_key: device_key.into(),
        known_fields,
        unknown_fields,
        raw,
    }
}

/// Recursively replace values below credential-shaped JSON keys. Unknown
/// non-sensitive fields are retained verbatim for diagnostics and forward
/// compatibility.
pub fn redact_sensitive_value(value: &Value) -> Value {
    match value {
        Value::Object(object) => {
            let sensitive_attribute = object
                .get("resourceCode")
                .or_else(|| object.get("code"))
                .and_then(Value::as_str)
                .is_some_and(sensitive_key);
            let sanitized = object
                .iter()
                .map(|(key, value)| {
                    let is_attribute_value =
                        matches!(key.as_str(), "resourceValce" | "resourceValue" | "value");
                    let value = if sensitive_key(key) || (sensitive_attribute && is_attribute_value)
                    {
                        Value::String("[REDACTED]".into())
                    } else {
                        redact_sensitive_value(value)
                    };
                    (key.clone(), value)
                })
                .collect();
            Value::Object(sanitized)
        }
        Value::Array(values) => Value::Array(values.iter().map(redact_sensitive_value).collect()),
        Value::String(text)
            if text.trim_start().starts_with('{') || text.trim_start().starts_with('[') =>
        {
            let Ok(parsed) = serde_json::from_str::<Value>(text) else {
                return value.clone();
            };
            let redacted = redact_sensitive_value(&parsed);
            if redacted == parsed {
                value.clone()
            } else {
                Value::String(
                    serde_json::to_string(&redacted).expect("serializing a JSON value cannot fail"),
                )
            }
        }
        other => other.clone(),
    }
}

pub(crate) fn sensitive_key(key: &str) -> bool {
    let normalized: String = key
        .chars()
        .filter(|character| character.is_ascii_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect();
    [
        "password",
        "token",
        "secret",
        "authkey",
        "authorization",
        "authcode",
        "credential",
        "email",
        "accountid",
        "userid",
        "username",
        "phone",
        "mobile",
        "accesskey",
        "refreshkey",
        "apikey",
        "productkey",
    ]
    .iter()
    .any(|needle| normalized.contains(needle))
}

fn check(state: DiagnosticState, summary: &str) -> DiagnosticCheck {
    DiagnosticCheck {
        state,
        summary: summary.into(),
    }
}

fn cloud_failure_check(subject: &str, failure: impl Into<CloudFailure>) -> DiagnosticCheck {
    let summary = match failure.into() {
        CloudFailure::Authentication => format!("{subject} authentication failed; sign in again"),
        CloudFailure::Unreachable => format!("{subject} could not be reached; check connectivity"),
        CloudFailure::RateLimited => format!("{subject} is rate-limited; retry later"),
        CloudFailure::Request => format!("{subject} request failed"),
    };
    check(DiagnosticState::Failed, &summary)
}

fn config_device_as_device(configured: &ConfigDevice) -> Device {
    Device {
        device_name: configured.name.clone(),
        product_key: configured.product_key.clone(),
        device_key: configured.device_key.clone(),
        product_name: configured
            .product_name
            .clone()
            .or_else(|| configured.model.clone())
            .unwrap_or_default(),
        ..Device::default()
    }
}

fn unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u128::from(u64::MAX)) as u64
}

#[cfg(test)]
#[path = "diagnostics_tests.rs"]
mod tests;
