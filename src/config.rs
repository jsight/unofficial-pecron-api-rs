//! Secure YAML configuration and passive local-device discovery.
//!
//! Configuration files contain credentials and local auth keys. [`ConfigStore`]
//! writes a same-directory temporary file with owner-only permissions before
//! replacing the target. Discovery probes only TCP/6607 authentication and BLE
//! advertisements; it never sends a device control command.

use std::{
    collections::HashSet,
    fs::{self, OpenOptions},
    io::{self, Write},
    net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::{net::TcpStream, task::JoinSet, time::timeout};

use crate::{
    CloudClient, Device, PecronError, Region, Result, SecretString,
    transport::{
        selection::{LanAddressPersister, TransportMode, WifiAddressDiscovery},
        tcp::LocalTcpTransport,
    },
};

fn is_false(value: &bool) -> bool {
    !value
}

const DEFAULT_POLL_INTERVAL: u64 = 70;
/// Default time to request faster cloud MQTT reports during monitor startup.
pub const DEFAULT_HIGH_FREQUENCY_WARMUP_SECONDS: u64 = 60;
/// Default minimum delay between Pecron MQTT rebuilds after broker rejection.
pub const DEFAULT_MQTT_RECONNECT_INTERVAL: u64 = 60;
const DEFAULT_PORT: u16 = 6607;
const MAX_SCAN_HOSTS: u32 = 256;
const LAN_SCAN_MAX_CONCURRENCY: usize = 30;
const MIN_CLOUD_POLL_INTERVAL: u64 = 63;
/// Delay between authenticated LAN discovery attempts, matching the
/// upstream monitor's `time.sleep(0.1)` pacing. Port scanning remains
/// concurrent and is intentionally not paced by this interval.
const DISCOVERY_AUTH_ATTEMPT_DELAY: Duration = Duration::from_millis(100);
const FALLBACK_LAN_SUBNET: Ipv4Subnet = Ipv4Subnet {
    address: Ipv4Addr::new(192, 168, 1, 0),
    prefix: 24,
};
static TEMP_FILE_ID: AtomicU64 = AtomicU64::new(0);

/// YAML-friendly Pecron cloud region.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfigRegion {
    #[default]
    Na,
    Eu,
    Cn,
}

impl From<ConfigRegion> for Region {
    fn from(value: ConfigRegion) -> Self {
        match value {
            ConfigRegion::Na => Self::US,
            ConfigRegion::Eu => Self::EU,
            ConfigRegion::Cn => Self::CN,
        }
    }
}

/// Root configuration, compatible with the upstream monitor's YAML model.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct AppConfig {
    pub email: Option<String>,
    pub password: Option<SecretString>,
    pub region: ConfigRegion,
    pub devices: Vec<ConfigDevice>,
    pub poll_interval: u64,
    /// Seconds between automatic cloud recovery attempts after an unplanned
    /// cloud outage. Zero retries on each monitor cycle.
    pub cloud_retry_interval: u64,
    /// Minimum seconds between Pecron MQTT rebuilds after a rejected CONNACK.
    pub mqtt_reconnect_interval: u64,
    /// Temporary cloud MQTT reporting boost duration; zero disables it.
    #[serde(alias = "high_freq_warmup_seconds")]
    pub high_frequency_warmup_seconds: u64,
    pub transport: TransportMode,
    pub alerts: AlertConfig,
    #[serde(rename = "homeassistant")]
    pub home_assistant: HomeAssistantConfig,
    pub rule_state: RuleStateConfig,
    /// Legacy top-level rule-state path accepted by upstream configurations.
    pub rule_state_path: Option<PathBuf>,
    pub rules: Vec<RuleConfig>,
    #[serde(rename = "restore_outputs_after_shutdown")]
    pub restore_outputs: RestoreOutputsConfig,
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            email: None,
            password: None,
            region: ConfigRegion::default(),
            devices: Vec::new(),
            poll_interval: DEFAULT_POLL_INTERVAL,
            cloud_retry_interval: 300,
            mqtt_reconnect_interval: DEFAULT_MQTT_RECONNECT_INTERVAL,
            high_frequency_warmup_seconds: DEFAULT_HIGH_FREQUENCY_WARMUP_SECONDS,
            transport: TransportMode::Automatic,
            alerts: AlertConfig::default(),
            home_assistant: HomeAssistantConfig::default(),
            rule_state: RuleStateConfig::default(),
            rule_state_path: None,
            rules: Vec::new(),
            restore_outputs: RestoreOutputsConfig::default(),
        }
    }
}

/// Account-bound device and its optional local connection hints.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ConfigDevice {
    pub product_key: String,
    pub device_key: String,
    #[serde(alias = "device_name")]
    pub name: String,
    pub product_name: Option<String>,
    pub model: Option<String>,
    pub auth_key: Option<SecretString>,
    pub lan_ip: Option<IpAddr>,
    /// Rescan and replace `lan_ip` when TCP recovery fails. Existing configs
    /// default to pinned addresses; setup discovery opts this in explicitly.
    #[serde(alias = "auto_discover_lan")]
    pub auto_discover: bool,
    pub ble_address: Option<String>,
    /// Explicit preference for BLE. An omitted preference uses a saved address.
    #[serde(rename = "ble", skip_serializing_if = "Option::is_none")]
    pub ble_enabled: Option<bool>,
    pub tsl_cache: Option<Vec<serde_json::Value>>,
    /// Preserve authoritative empty or malformed-live resolution across
    /// restarts. Missing/false keeps the legacy empty-cache default behavior.
    #[serde(default, skip_serializing_if = "is_false")]
    pub tsl_cache_authoritative: bool,
    /// Distinguish setup-generated default rows from a previously valid live
    /// or user-provided cache when a later live TSL response is malformed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tsl_cache_is_default: Option<bool>,
    pub controls: Option<serde_json::Value>,
}

/// Alert thresholds and optional notification integration credentials.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct AlertConfig {
    pub low_battery_percent: Option<u8>,
    pub cooldown_minutes: Option<u64>,
    /// Send a product-extension notification when a low-battery episode ends.
    /// Upstream does not emit recovery notifications, so this is disabled by
    /// default for parity.
    pub recovery_notifications: bool,
    pub telegram: TelegramAlertConfig,
    pub ntfy: AlertEndpointConfig,
    pub webhook: AlertEndpointConfig,
}

impl Default for AlertConfig {
    fn default() -> Self {
        Self {
            low_battery_percent: None,
            cooldown_minutes: Some(30),
            recovery_notifications: false,
            telegram: TelegramAlertConfig::default(),
            ntfy: AlertEndpointConfig::default(),
            webhook: AlertEndpointConfig::default(),
        }
    }
}

/// Telegram notification channel settings.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct TelegramAlertConfig {
    pub enabled: bool,
    pub bot_token: Option<SecretString>,
    pub chat_id: Option<String>,
}

/// URL-based ntfy/webhook channel settings.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct AlertEndpointConfig {
    pub enabled: bool,
    pub url: Option<SecretString>,
}

impl AlertConfig {
    /// Reject incomplete channel settings and unsafe or malformed notification
    /// destinations without including secret URL contents in any error.
    pub fn validate(&self) -> Result<()> {
        if self.low_battery_percent.is_some_and(|value| value > 100) {
            return Err(PecronError::InvalidInput(
                "low battery threshold must be between 0 and 100".into(),
            ));
        }
        self.destination_errors()
            .into_iter()
            .flatten()
            .next()
            .map_or(Ok(()), Err)
    }

    pub(crate) fn disable_invalid_destinations(&mut self, mut report: impl FnMut(&PecronError)) {
        let errors = self.destination_errors();
        for (error, enabled) in errors.into_iter().zip([
            &mut self.telegram.enabled,
            &mut self.ntfy.enabled,
            &mut self.webhook.enabled,
        ]) {
            if let Some(error) = error {
                *enabled = false;
                report(&error);
            }
        }
    }

    fn destination_errors(&self) -> [Option<PecronError>; 3] {
        let missing_telegram = self.telegram.enabled
            && (self
                .telegram
                .bot_token
                .as_ref()
                .is_none_or(|token| token.expose_secret().trim().is_empty())
                || self
                    .telegram
                    .chat_id
                    .as_deref()
                    .is_none_or(|chat_id| chat_id.trim().is_empty()));
        [
            missing_telegram.then(|| {
                PecronError::InvalidInput(
                    "enabled Telegram alerts require bot_token and chat_id".into(),
                )
            }),
            validate_alert_endpoint("ntfy", &self.ntfy).err(),
            validate_alert_endpoint("webhook", &self.webhook).err(),
        ]
    }
}

fn validate_alert_endpoint(name: &str, endpoint: &AlertEndpointConfig) -> Result<()> {
    if !endpoint.enabled {
        return Ok(());
    }
    let value = endpoint
        .url
        .as_ref()
        .filter(|value| !value.is_empty())
        .ok_or_else(|| PecronError::InvalidInput(format!("enabled {name} alerts require a URL")))?;
    let parsed = url::Url::parse(value.expose_secret())
        .map_err(|_| PecronError::InvalidInput(format!("enabled {name} alert URL is invalid")))?;
    if !matches!(parsed.scheme(), "https" | "http")
        || parsed.host_str().is_none()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.fragment().is_some()
    {
        return Err(PecronError::InvalidInput(format!(
            "enabled {name} alert URL must be an HTTP(S) URL without user info or a fragment"
        )));
    }
    Ok(())
}

/// Optional Home Assistant MQTT discovery settings.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct HomeAssistantConfig {
    pub enabled: bool,
    pub mqtt_host: Option<String>,
    pub mqtt_port: Option<u16>,
    /// Verify the MQTT broker's certificate and encrypt the Home Assistant
    /// MQTT connection with system-trusted TLS roots.
    pub mqtt_tls: bool,
    #[serde(rename = "mqtt_user", alias = "mqtt_username")]
    pub mqtt_username: Option<String>,
    pub mqtt_password: Option<SecretString>,
    /// Seconds between initial MQTT connection attempts and the maximum
    /// automatic backoff after an established session. Defaults to 60.
    pub retry_interval: Option<u32>,
    pub discovery_prefix: Option<String>,
    pub clear_discovery_on_startup: Option<bool>,
    /// Seconds without a fresh reading before Home Assistant marks a device unavailable.
    pub stale_after_seconds: Option<f64>,
    /// Opt-in, persisted power-to-energy counters for the Home Assistant Energy dashboard.
    pub energy_sensors: bool,
    /// Optional override for the derived energy state file.
    pub energy_state_path: Option<PathBuf>,
    /// Maximum interval between observed power samples to integrate.
    pub energy_max_gap_seconds: Option<f64>,
}

impl HomeAssistantConfig {
    pub(crate) fn validate(&self) -> Result<()> {
        if self.retry_interval == Some(0) {
            return Err(PecronError::InvalidInput(
                "Home Assistant MQTT retry_interval must be positive".into(),
            ));
        }
        if self.mqtt_port == Some(0) {
            return Err(PecronError::InvalidInput(
                "Home Assistant MQTT port must be nonzero".into(),
            ));
        }
        if self.enabled
            && self
                .mqtt_host
                .as_deref()
                .is_none_or(|host| host.trim().is_empty())
        {
            return Err(PecronError::InvalidInput(
                "Home Assistant MQTT host is required when integration is enabled".into(),
            ));
        }
        if self.stale_after_seconds.is_some_and(|seconds| {
            !seconds.is_finite() || seconds <= 0.0 || Duration::try_from_secs_f64(seconds).is_err()
        }) {
            return Err(PecronError::InvalidInput(
                "home_assistant.stale_after_seconds must be positive and finite".into(),
            ));
        }
        if self.energy_sensors
            && self.energy_max_gap_seconds.is_some_and(|seconds| {
                !seconds.is_finite()
                    || seconds <= 0.0
                    || Duration::try_from_secs_f64(seconds).is_err()
            })
        {
            return Err(PecronError::InvalidInput(
                "energy_max_gap_seconds must be positive and finite when energy sensors are enabled".into(),
            ));
        }
        if self.energy_sensors
            && self
                .energy_state_path
                .as_ref()
                .is_some_and(|path| path.as_os_str().is_empty())
        {
            return Err(PecronError::InvalidInput(
                "energy_state_path cannot be empty when energy sensors are enabled".into(),
            ));
        }
        Ok(())
    }
}

/// Simple monitor rule retained by config so callers can implement policies.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct RuleConfig {
    pub name: String,
    pub device_key: Option<String>,
    pub condition: serde_json::Value,
    pub action: serde_json::Value,
    pub cooldown_minutes: Option<u64>,
}

impl Default for RuleConfig {
    fn default() -> Self {
        Self {
            name: String::new(),
            device_key: None,
            condition: serde_json::Value::Null,
            action: serde_json::Value::Null,
            cooldown_minutes: None,
        }
    }
}

/// Persisted rule-state policy from the upstream monitor configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct RuleStateConfig {
    /// A legacy single state string or a map of named state variables.
    pub initial_state: serde_json::Value,
    pub path: Option<PathBuf>,
}

impl Default for RuleStateConfig {
    fn default() -> Self {
        Self {
            initial_state: serde_json::json!("default"),
            path: None,
        }
    }
}

/// Startup behavior for AC and DC outputs.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct RestoreOutputsConfig {
    pub enabled: bool,
    pub shutdown_threshold_pct: Option<u8>,
    pub shutdown_threshold_voltage: Option<f64>,
    pub minimum_offline_seconds: Option<u64>,
    pub retry_interval_seconds: Option<u64>,
    pub retry_timeout_seconds: Option<u64>,
    pub snapshot_max_age_seconds: Option<u64>,
    /// Optional snapshot file override; `PECRON_STATE_PATH` takes precedence.
    pub state_path: Option<PathBuf>,
}

impl AppConfig {
    /// Replace the selected devices with entries confirmed by the account's
    /// bound-device list while preserving local hints and cached auth keys.
    pub fn select_devices_from_account(
        &mut self,
        account_devices: &[Device],
        selected_device_keys: &[String],
    ) -> Result<()> {
        self.devices = select_bound_devices(account_devices, selected_device_keys, &self.devices)?;
        self.validate()
    }

    /// Reject incomplete or ambiguous settings before saving or connecting.
    pub fn validate(&self) -> Result<()> {
        if self.high_frequency_warmup_seconds > 3_600 {
            return Err(PecronError::InvalidInput(
                "high_frequency_warmup_seconds must be between 0 and 3600".into(),
            ));
        }
        if self.poll_interval == 0 || self.poll_interval > 86_400 {
            return Err(PecronError::InvalidInput(
                "poll_interval must be between 1 and 86400 seconds".into(),
            ));
        }
        if !matches!(
            self.transport,
            TransportMode::LocalOnly
                | TransportMode::WifiOnly
                | TransportMode::BleOnly
                | TransportMode::MqttOnly
        ) && self.poll_interval < MIN_CLOUD_POLL_INTERVAL
        {
            return Err(PecronError::InvalidInput(format!(
                "cloud-enabled poll_interval must be at least {MIN_CLOUD_POLL_INTERVAL} seconds"
            )));
        }
        if self
            .email
            .as_deref()
            .is_some_and(|email| email.trim().is_empty())
        {
            return Err(PecronError::InvalidInput("email cannot be empty".into()));
        }
        if self.email.is_some() != self.password.is_some() {
            return Err(PecronError::InvalidInput(
                "email and password must be configured together".into(),
            ));
        }
        if self.password.as_ref().is_some_and(SecretString::is_empty) {
            return Err(PecronError::InvalidInput("password cannot be empty".into()));
        }
        self.alerts.validate()?;
        self.home_assistant.validate()?;
        if self
            .restore_outputs
            .shutdown_threshold_pct
            .is_some_and(|value| value > 100)
            || self
                .restore_outputs
                .shutdown_threshold_voltage
                .is_some_and(|value| !value.is_finite() || value <= 0.0)
        {
            return Err(PecronError::InvalidInput(
                "restore-output thresholds must be a percentage up to 100 or a positive voltage"
                    .into(),
            ));
        }
        if self
            .restore_outputs
            .state_path
            .as_ref()
            .is_some_and(|path| path.as_os_str().is_empty())
        {
            return Err(PecronError::InvalidInput(
                "restore-output state file path cannot be empty".into(),
            ));
        }

        let mut identities = HashSet::new();
        let mut device_keys = HashSet::new();
        for device in &self.devices {
            if device.product_key.trim().is_empty() || device.device_key.trim().is_empty() {
                return Err(PecronError::InvalidInput(
                    "each configured device requires product_key and device_key".into(),
                ));
            }
            if !identities.insert((&device.product_key, &device.device_key)) {
                return Err(PecronError::InvalidInput(
                    "duplicate product_key/device_key pair in devices".into(),
                ));
            }
            if !device_keys.insert(device.device_key.to_ascii_lowercase()) {
                return Err(PecronError::InvalidInput(
                    "configured device keys must be unique, ignoring case".into(),
                ));
            }
            if let Some(key) = device.local_auth_key() {
                crate::transport::tcp::AuthKey::from_base64(key.expose_secret())?;
            }
            if device.ble_enabled == Some(true)
                && device
                    .ble_address
                    .as_deref()
                    .is_some_and(|address| address.trim().is_empty())
            {
                return Err(PecronError::InvalidInput(
                    "BLE address cannot be empty when BLE is enabled".into(),
                ));
            }
        }
        for rule in &self.rules {
            if rule.name.trim().is_empty() || rule.condition.is_null() || rule.action.is_null() {
                return Err(PecronError::InvalidInput(
                    "rules require a name, condition, and action".into(),
                ));
            }
            crate::rules::validate_rule_config(rule)?;
        }
        Ok(())
    }
}

impl ConfigDevice {
    /// Apply explicit local control mappings only to their configured cloud product.
    pub fn controls_for_product(&self, product_key: &str) -> Option<&serde_json::Value> {
        self.controls
            .as_ref()
            .filter(|_| self.product_key == product_key)
    }

    /// Return the cached local authentication key when a value is configured.
    pub fn local_auth_key(&self) -> Option<&SecretString> {
        self.auth_key.as_ref().filter(|key| !key.is_empty())
    }

    /// Whether BLE is requested by the device configuration. A host can also
    /// disable BLE globally or exclude it from the selected transport mode.
    pub fn uses_ble(&self) -> bool {
        self.ble_enabled.unwrap_or_else(|| {
            self.ble_address
                .as_deref()
                .is_some_and(|address| !address.trim().is_empty())
        })
    }

    /// Choose local read timing after verifying the Pecron product binding.
    /// An explicit model override wins over the recovered cloud label.
    pub fn recovered_local_model<'a>(
        &'a self,
        bound_device: &'a Device,
        fallback: &'a str,
    ) -> &'a str {
        [
            self.model.as_deref(),
            Some(bound_device.product_name.as_str()),
            self.product_name.as_deref(),
        ]
        .into_iter()
        .flatten()
        .find(|label| !label.trim().is_empty())
        .unwrap_or(fallback)
    }

    /// Fill a missing local auth key in memory from an authenticated cloud
    /// session. The caller must supply the verified account binding for this
    /// device. Requests use the read endpoint and never rotate the key.
    pub async fn fetch_missing_local_auth_key(
        &mut self,
        cloud: &CloudClient,
        bound_device: &Device,
    ) -> Result<()> {
        if self.local_auth_key().is_some() || cloud.tokens().is_none() {
            return Ok(());
        }
        if !self
            .device_key
            .eq_ignore_ascii_case(&bound_device.device_key)
        {
            return Err(PecronError::InvalidInput(
                "local auth key lookup requires the same configured and bound device key".into(),
            ));
        }
        self.auth_key = Some(cloud.get_device_auth_key(bound_device).await?);
        Ok(())
    }

    /// Construct a config record from a device returned by `userDeviceList`.
    pub fn from_cloud(device: &Device) -> Result<Self> {
        if device.product_key.trim().is_empty() || device.device_key.trim().is_empty() {
            return Err(PecronError::InvalidInput(
                "cloud device is missing its product or device key".into(),
            ));
        }
        Ok(Self {
            product_key: device.product_key.clone(),
            device_key: device.device_key.clone(),
            name: device.device_name.clone(),
            product_name: Some(device.product_name.clone()),
            ..Self::default()
        })
    }
}

/// Select configured devices from an account-bound device list. Matching is
/// case-insensitive on device key. If a key is ambiguous, callers can use the
/// case-exact product key in [`device_selection_id`]'s full selector.
pub fn select_bound_devices(
    account_devices: &[Device],
    selected_device_keys: &[String],
    existing: &[ConfigDevice],
) -> Result<Vec<ConfigDevice>> {
    if selected_device_keys.is_empty() {
        return Err(PecronError::InvalidInput(
            "select at least one account-bound Pecron device".into(),
        ));
    }
    let mut selected = HashSet::new();
    let mut selected_identities = HashSet::new();
    let mut selected_device_keys_normalized = HashSet::new();
    let mut result = Vec::with_capacity(selected_device_keys.len());
    for selected_key in selected_device_keys {
        let selected_key = selected_key.trim();
        let normalized = selected_key.split_once("::").map_or_else(
            || selected_key.to_ascii_lowercase(),
            |(product, device)| {
                format!("{}::{}", product.trim(), device.trim().to_ascii_lowercase())
            },
        );
        if normalized.is_empty() || !selected.insert(normalized) {
            return Err(PecronError::InvalidInput(
                "device selection contains an empty or duplicate key".into(),
            ));
        }
        let device = if let Some((product_key, device_key)) = selected_key.split_once("::") {
            let mut matches = account_devices.iter().filter(|device| {
                device.product_key == product_key.trim()
                    && device.device_key.eq_ignore_ascii_case(device_key.trim())
            });
            let device = matches.next().ok_or_else(|| {
                PecronError::InvalidInput(
                    "selected product/device pair is not bound to the authenticated account".into(),
                )
            })?;
            if matches.next().is_some() {
                return Err(PecronError::InvalidInput(
                    "selected product/device pair is ambiguous in the authenticated account".into(),
                ));
            }
            device
        } else {
            let mut matches = account_devices
                .iter()
                .filter(|device| device.device_key.eq_ignore_ascii_case(selected_key.trim()));
            let device = matches.next().ok_or_else(|| {
                PecronError::InvalidInput(
                    "selected device is not bound to the authenticated account".into(),
                )
            })?;
            if matches.next().is_some() {
                return Err(PecronError::InvalidInput(format!(
                    "device key {:?} is ambiguous; select it as product_key::device_key",
                    selected_key.trim()
                )));
            }
            device
        };
        let identity = (
            device.product_key.as_str(),
            device.device_key.to_ascii_lowercase(),
        );
        if !selected_identities.insert(identity) {
            return Err(PecronError::InvalidInput(
                "device selection contains the same account device more than once".into(),
            ));
        }
        if !selected_device_keys_normalized.insert(device.device_key.to_ascii_lowercase()) {
            return Err(PecronError::InvalidInput(
                "only one account-bound device per device key can be configured".into(),
            ));
        }
        let mut config = ConfigDevice::from_cloud(device)?;
        if let Some(prior) = existing.iter().find(|prior| {
            prior.device_key.eq_ignore_ascii_case(&device.device_key)
                && prior.product_key == device.product_key
        }) {
            config.auth_key.clone_from(&prior.auth_key);
            config.lan_ip = prior.lan_ip;
            config.auto_discover = prior.auto_discover;
            config.ble_address.clone_from(&prior.ble_address);
            config.ble_enabled = prior.ble_enabled;
            config.tsl_cache.clone_from(&prior.tsl_cache);
            config
                .tsl_cache_authoritative
                .clone_from(&prior.tsl_cache_authoritative);
            config
                .tsl_cache_is_default
                .clone_from(&prior.tsl_cache_is_default);
            config.controls.clone_from(&prior.controls);
        }
        result.push(config);
    }
    Ok(result)
}

/// Stable setup selector for an account device, preserving the full identity
/// when multiple account rows share the same device key.
pub fn device_selection_id(device: &Device) -> String {
    format!("{}::{}", device.product_key, device.device_key)
}

/// Fetch product TSL and optionally the local auth key for a selected,
/// account-bound cloud device. Auth-key rotation remains separately opted in.
pub async fn prepare_config_device(
    client: &CloudClient,
    device: &Device,
    fetch_auth_key: bool,
    allow_auth_key_regeneration: bool,
) -> Result<ConfigDevice> {
    let mut config = ConfigDevice::from_cloud(device)?;
    let catalog = client.get_product_tsl_catalog(device).await?;
    let catalog_complete = catalog.is_complete();
    let mut properties = if catalog_complete {
        catalog.into_properties()
    } else {
        Vec::new()
    };
    let generated_defaults = catalog_complete && properties.is_empty();
    if generated_defaults {
        properties = crate::controls::default_control_tsl();
    }
    config.tsl_cache_authoritative = !catalog_complete;
    config.tsl_cache_is_default = Some(generated_defaults);
    config.tsl_cache = Some(
        properties
            .into_iter()
            .map(|property| serde_json::to_value(property).map_err(PecronError::from))
            .collect::<Result<Vec<_>>>()?,
    );
    if fetch_auth_key {
        config.auth_key = Some(
            client
                .get_device_auth_key_with_optional_regeneration(device, allow_auth_key_regeneration)
                .await?,
        );
    }
    Ok(config)
}

/// YAML config file access with validation, redacted parse errors, and 0600
/// creation permissions on Unix.
#[derive(Debug, Clone)]
pub struct ConfigStore {
    path: PathBuf,
    discovery_save_lock: Arc<std::sync::Mutex<()>>,
}

impl ConfigStore {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            discovery_save_lock: Arc::new(std::sync::Mutex::new(())),
        }
    }

    /// Platform default under XDG config, `~/.config`, or APPDATA.
    pub fn default_path() -> Result<PathBuf> {
        if let Some(path) = std::env::var_os("XDG_CONFIG_HOME").filter(|path| !path.is_empty()) {
            return Ok(PathBuf::from(path).join("pecron-monitor/config.yaml"));
        }
        #[cfg(windows)]
        if let Some(path) = std::env::var_os("APPDATA") {
            return Ok(PathBuf::from(path).join("pecron-monitor/config.yaml"));
        }
        std::env::var_os("HOME")
            .map(PathBuf::from)
            .map(|home| home.join(".config/pecron-monitor/config.yaml"))
            .ok_or_else(|| {
                PecronError::InvalidInput("no user config directory is available".into())
            })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn load(&self) -> Result<AppConfig> {
        self.load_with_runtime_overrides(None, None, false, true)
    }

    /// Load and validate configuration using the command's effective
    /// transport and poll cadence when either overrides the saved defaults.
    /// The returned values remain unchanged; overrides affect validation only.
    pub(crate) fn load_with_runtime_overrides(
        &self,
        transport_override: Option<TransportMode>,
        poll_interval_override: Option<u64>,
        monitoring: bool,
        protect_file: bool,
    ) -> Result<AppConfig> {
        let metadata = fs::symlink_metadata(&self.path).map_err(|_| {
            PecronError::InvalidInput("configuration file cannot be accessed".into())
        })?;
        if metadata.file_type().is_symlink() || !metadata.is_file() {
            return Err(PecronError::InvalidInput(
                "configuration path must be a regular file, not a symlink".into(),
            ));
        }
        if protect_file {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = metadata.permissions().mode() & 0o7777;
                // An already private config can be mounted read-only.
                if !matches!(mode, 0o400 | 0o600) {
                    fs::set_permissions(&self.path, fs::Permissions::from_mode(0o600)).map_err(
                        |_| {
                            PecronError::InvalidInput(
                                "configuration permissions cannot be restricted".into(),
                            )
                        },
                    )?;
                }
            }
        }
        let text = fs::read_to_string(&self.path)
            .map_err(|_| PecronError::InvalidInput("configuration file cannot be read".into()))?;
        let config: AppConfig = serde_norway::from_str(&text).map_err(|_| {
            // YAML parser diagnostics can include offending secret scalar values.
            PecronError::InvalidInput("configuration YAML is invalid (details redacted)".into())
        })?;
        let mut validation_config = config.clone();
        if let Some(transport) = transport_override {
            validation_config.transport = transport;
        }
        if let Some(poll_interval) = poll_interval_override {
            validation_config.poll_interval = poll_interval;
        }
        // Continuous CLI startup reports the exact 63-second policy error
        // before authentication. Preserve all other bounds here while letting
        // that command-level check own the cloud floor and warning behavior.
        if monitoring {
            validation_config
                .alerts
                .disable_invalid_destinations(|_| {});
        }
        if monitoring
            && !matches!(
                validation_config.transport,
                TransportMode::LocalOnly
                    | TransportMode::WifiOnly
                    | TransportMode::BleOnly
                    | TransportMode::MqttOnly
            )
            && (1..MIN_CLOUD_POLL_INTERVAL).contains(&validation_config.poll_interval)
        {
            validation_config.poll_interval = MIN_CLOUD_POLL_INTERVAL;
        }
        validation_config.validate()?;
        Ok(config)
    }

    pub fn save(&self, config: &AppConfig) -> Result<()> {
        config.validate()?;
        if fs::symlink_metadata(&self.path).is_ok_and(|metadata| metadata.file_type().is_symlink())
        {
            return Err(PecronError::InvalidInput(
                "configuration path must not be a symlink".into(),
            ));
        }
        let parent = self
            .path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        fs::create_dir_all(parent).map_err(|_| {
            PecronError::InvalidInput("configuration directory cannot be created".into())
        })?;
        let content = serde_norway::to_string(config).map_err(|_| {
            PecronError::InvalidInput("configuration could not be serialized".into())
        })?;
        let temp_path = temporary_path(&self.path);
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let result = (|| {
            let mut file = options.open(&temp_path).map_err(|_| {
                PecronError::InvalidInput("temporary config file cannot be created".into())
            })?;
            file.write_all(content.as_bytes()).map_err(|_| {
                PecronError::InvalidInput("configuration file cannot be written".into())
            })?;
            file.sync_all().map_err(|_| {
                PecronError::InvalidInput("configuration file cannot be synced".into())
            })?;
            drop(file);
            #[cfg(windows)]
            if self.path.exists() {
                fs::remove_file(&self.path).map_err(|_| {
                    PecronError::InvalidInput("configuration file cannot be replaced".into())
                })?;
            }
            fs::rename(&temp_path, &self.path).map_err(|_| {
                PecronError::InvalidInput("configuration file cannot be replaced".into())
            })?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&self.path, fs::Permissions::from_mode(0o600)).map_err(
                    |_| {
                        PecronError::InvalidInput(
                            "configuration permissions cannot be restricted".into(),
                        )
                    },
                )?;
            }
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(temp_path);
        }
        result
    }

    /// Persist a LAN address only after the device authenticated during
    /// discovery. This uses the same validation and atomic-save path as setup.
    pub fn save_discovered_lan_ip(&self, device_key: &str, address: IpAddr) -> Result<()> {
        let _guard = self
            .discovery_save_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut config = self.load()?;
        let device = config
            .devices
            .iter_mut()
            .find(|device| device.device_key.eq_ignore_ascii_case(device_key))
            .ok_or_else(|| PecronError::DeviceNotFound("configured device not found".into()))?;
        device.lan_ip = Some(address);
        device.auto_discover = true;
        self.save(&config)
    }
}

impl LanAddressPersister for ConfigStore {
    fn persist_verified_address(&self, device_key: &str, address: IpAddr) -> Result<()> {
        self.save_discovered_lan_ip(device_key, address)
    }
}

fn temporary_path(path: &Path) -> PathBuf {
    let id = TEMP_FILE_ID.fetch_add(1, Ordering::Relaxed);
    let name = path.file_name().unwrap_or_default().to_string_lossy();
    path.with_file_name(format!(".{name}.{}.{}.tmp", std::process::id(), id))
}

/// Bounded IPv4 network description for passive TCP/6607 discovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ipv4Subnet {
    address: Ipv4Addr,
    prefix: u8,
}

impl Ipv4Subnet {
    pub fn new(address: Ipv4Addr, prefix: u8) -> Result<Self> {
        if !(24..=32).contains(&prefix) {
            return Err(PecronError::InvalidInput(
                "discovery subnet must be /24 or smaller".into(),
            ));
        }
        Ok(Self { address, prefix })
    }

    pub fn hosts(self) -> Vec<Ipv4Addr> {
        let host_bits = u32::from(32 - self.prefix);
        let mask = if host_bits == 0 {
            u32::MAX
        } else {
            u32::MAX << host_bits
        };
        let network = u32::from(self.address) & mask;
        let broadcast = network | !mask;
        let (start, end) = if self.prefix >= 31 {
            // Point-to-point networks and single hosts have no reserved
            // endpoint addresses to omit.
            (network, broadcast)
        } else {
            (network.saturating_add(1), broadcast.saturating_sub(1))
        };
        if end < start || end - start + 1 > MAX_SCAN_HOSTS {
            return Vec::new();
        }
        (start..=end).map(Ipv4Addr::from).collect()
    }
}

impl std::fmt::Display for Ipv4Subnet {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}/{}", self.address, self.prefix)
    }
}

fn select_discovery_subnet(
    configured: Option<Ipv4Subnet>,
    detected: impl FnOnce() -> Option<Ipv4Subnet>,
) -> Ipv4Subnet {
    configured.or_else(detected).unwrap_or(FALLBACK_LAN_SUBNET)
}

/// Best-effort detection of the host's primary IPv4 `/24` for setup discovery.
/// The UDP connect performs route selection only; it sends no datagram. A
/// caller that wants the automatic upstream fallback should pass this result
/// through the shared subnet selector. Callers can supply a subnet manually
/// when the host has multiple LANs or a different prefix length.
pub fn detect_default_lan_subnet() -> Option<Ipv4Subnet> {
    let socket = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).ok()?;
    socket.connect((Ipv4Addr::new(8, 8, 8, 8), 80)).ok()?;
    let IpAddr::V4(address) = socket.local_addr().ok()?.ip() else {
        return None;
    };
    Ipv4Subnet::new(address, 24).ok()
}

fn build_lan_discovery_adapters_with_factories<Detect, Scanner, Auth>(
    configured_subnet: Option<Ipv4Subnet>,
    detect_subnet: Detect,
    scanner_timeout: Duration,
    authenticator_timeout: Duration,
    scanner_factory: Scanner,
    authenticator_factory: Auth,
) -> (
    Ipv4Subnet,
    Arc<dyn LanScanner>,
    Arc<dyn DeviceAuthenticator>,
)
where
    Detect: FnOnce() -> Option<Ipv4Subnet>,
    Scanner: FnOnce(Ipv4Subnet, Duration) -> Arc<dyn LanScanner>,
    Auth: FnOnce(Duration) -> Arc<dyn DeviceAuthenticator>,
{
    let subnet = select_discovery_subnet(configured_subnet, detect_subnet);
    let scanner = scanner_factory(subnet, scanner_timeout);
    let authenticator = authenticator_factory(authenticator_timeout);
    (subnet, scanner, authenticator)
}

/// Build the bounded production LAN scanner and authentication boundary.
/// Explicit subnets are retained; when no subnet is supplied, route
/// detection falls back to the upstream `192.168.1.0/24` default.
pub(crate) fn build_lan_discovery_adapters(
    configured_subnet: Option<Ipv4Subnet>,
    scanner_timeout: Duration,
    authenticator_timeout: Duration,
) -> (
    Ipv4Subnet,
    Arc<dyn LanScanner>,
    Arc<dyn DeviceAuthenticator>,
) {
    build_lan_discovery_adapters_with_factories(
        configured_subnet,
        detect_default_lan_subnet,
        scanner_timeout,
        authenticator_timeout,
        |subnet, timeout_each| {
            Arc::new(TcpLanScanner {
                subnet,
                timeout_each,
            })
        },
        |timeout| Arc::new(TcpDeviceAuthenticator { timeout }),
    )
}

/// Find reachable TCP/6607 candidates with concurrency and time bounds.
/// Results are candidates only; callers must verify each using a device key.
pub async fn scan_lan_tcp(subnet: Ipv4Subnet, timeout_each: Duration) -> Result<Vec<IpAddr>> {
    scan_lan_tcp_with_probe(subnet, timeout_each, Arc::new(SystemTcpConnectProbe)).await
}

#[async_trait]
trait TcpConnectProbe: Send + Sync {
    async fn connect(&self, address: SocketAddr) -> io::Result<()>;
}

struct SystemTcpConnectProbe;

#[async_trait]
impl TcpConnectProbe for SystemTcpConnectProbe {
    async fn connect(&self, address: SocketAddr) -> io::Result<()> {
        TcpStream::connect(address).await.map(drop)
    }
}

async fn scan_lan_tcp_with_probe(
    subnet: Ipv4Subnet,
    timeout_each: Duration,
    probe: Arc<dyn TcpConnectProbe>,
) -> Result<Vec<IpAddr>> {
    if timeout_each.is_zero() {
        return Err(PecronError::InvalidInput(
            "scan timeout must be nonzero".into(),
        ));
    }
    let mut set = JoinSet::new();
    let mut candidates = Vec::new();
    for ip in subnet.hosts() {
        let probe = probe.clone();
        set.spawn(async move {
            let address = SocketAddr::new(IpAddr::V4(ip), DEFAULT_PORT);
            timeout(timeout_each, probe.connect(address))
                .await
                .ok()
                .and_then(std::result::Result::ok)
                .map(|_| IpAddr::V4(ip))
        });
        if set.len() >= LAN_SCAN_MAX_CONCURRENCY {
            if let Some(Ok(Some(ip))) = set.join_next().await {
                candidates.push(ip);
            }
        }
    }
    while let Some(result) = set.join_next().await {
        if let Ok(Some(ip)) = result {
            candidates.push(ip);
        }
    }
    candidates.sort();
    Ok(candidates)
}

/// Injectable LAN discovery boundary for setup flows and hardware-free tests.
#[async_trait]
pub trait LanScanner: Send + Sync {
    async fn candidates(&self) -> Result<Vec<IpAddr>>;
}

/// Injectable device-authentication boundary; implementations must only
/// authenticate and must not issue a control or status command.
#[async_trait]
pub trait DeviceAuthenticator: Send + Sync {
    /// Authenticate one candidate and close its local session before
    /// returning. Implementations must not issue a control or status command.
    async fn verify(&self, device: &ConfigDevice, address: IpAddr) -> Result<bool>;
}

/// Injectable delay boundary for authenticated discovery pacing.
///
/// Production discovery uses Tokio's timer. Tests can inject a recorder or a
/// clock-backed implementation so the 100 ms upstream spacing is verified
/// without waiting in real time.
#[async_trait]
trait DiscoveryPacer: Send + Sync {
    async fn wait(&self, delay: Duration);
}

struct TokioDiscoveryPacer;

#[async_trait]
impl DiscoveryPacer for TokioDiscoveryPacer {
    async fn wait(&self, delay: Duration) {
        tokio::time::sleep(delay).await;
    }
}

/// Production bounded TCP candidate scanner for one caller-selected subnet.
pub struct TcpLanScanner {
    pub subnet: Ipv4Subnet,
    pub timeout_each: Duration,
}

#[async_trait]
impl LanScanner for TcpLanScanner {
    async fn candidates(&self) -> Result<Vec<IpAddr>> {
        scan_lan_tcp(self.subnet, self.timeout_each).await
    }
}

/// Production authenticator that completes the local challenge/login only.
pub struct TcpDeviceAuthenticator {
    pub timeout: Duration,
}

#[async_trait]
impl DeviceAuthenticator for TcpDeviceAuthenticator {
    async fn verify(&self, device: &ConfigDevice, address: IpAddr) -> Result<bool> {
        let Some(auth_key) = &device.auth_key else {
            return Ok(false);
        };
        verify_lan_device(address, auth_key.expose_secret(), self.timeout).await
    }
}

/// Authenticated address discovery for one configured device, using the same
/// bounded scanner and passive handshake as setup.
pub struct AuthenticatedWifiAddressDiscovery {
    device: ConfigDevice,
    scanner: Arc<dyn LanScanner>,
    authenticator: Arc<dyn DeviceAuthenticator>,
}

impl AuthenticatedWifiAddressDiscovery {
    pub fn new(
        device: ConfigDevice,
        scanner: Arc<dyn LanScanner>,
        authenticator: Arc<dyn DeviceAuthenticator>,
    ) -> Self {
        Self {
            device,
            scanner,
            authenticator,
        }
    }
}

#[async_trait]
impl WifiAddressDiscovery for AuthenticatedWifiAddressDiscovery {
    async fn discover_address(&self, device_key: &str) -> Result<Option<IpAddr>> {
        if !self.device.device_key.eq_ignore_ascii_case(device_key) {
            return Ok(None);
        }
        Ok(discover_lan_devices(
            std::slice::from_ref(&self.device),
            self.scanner.as_ref(),
            self.authenticator.as_ref(),
        )
        .await?
        .into_iter()
        .next()
        .map(|(_, address)| address))
    }
}

/// Match configured auth keys against discovered TCP candidates. Devices
/// without keys are skipped, and each candidate can match at most once.
pub async fn discover_lan_devices(
    devices: &[ConfigDevice],
    scanner: &dyn LanScanner,
    authenticator: &dyn DeviceAuthenticator,
) -> Result<Vec<(String, IpAddr)>> {
    discover_lan_devices_with_pacer(devices, scanner, authenticator, &TokioDiscoveryPacer).await
}

async fn discover_lan_devices_with_pacer(
    devices: &[ConfigDevice],
    scanner: &dyn LanScanner,
    authenticator: &dyn DeviceAuthenticator,
    pacer: &dyn DiscoveryPacer,
) -> Result<Vec<(String, IpAddr)>> {
    let candidates = scanner.candidates().await?;
    // Validate once per configured device before issuing any handshake.
    // The public discovery API also accepts devices that did not pass
    // through persisted configuration validation.
    let devices = devices
        .iter()
        .filter(|device| {
            !device.device_key.is_empty()
                && device.local_auth_key().is_some_and(|key| {
                    crate::transport::tcp::AuthKey::from_base64(key.expose_secret()).is_ok()
                })
        })
        .collect::<Vec<_>>();
    let mut used = HashSet::new();
    let mut matches = Vec::new();
    for address in &candidates {
        if used.contains(address) {
            continue;
        }
        // Upstream traverses open IP candidates first, then tries configured
        // device keys in configuration order. The production scanner sorts
        // candidate IPs so that ambiguous matches resolve deterministically.
        for &device in &devices {
            if matches
                .iter()
                .any(|(matched_key, _)| matched_key == &device.device_key)
            {
                continue;
            }
            // The upstream monitor deliberately spaces authenticated
            // handshakes to avoid overwhelming devices. Keep this delay out
            // of the initial port scan, which is bounded and concurrent.
            pacer.wait(DISCOVERY_AUTH_ATTEMPT_DELAY).await;
            match authenticator.verify(device, *address).await {
                Ok(true) => {
                    used.insert(*address);
                    matches.push((device.device_key.clone(), *address));
                    break;
                }
                // A rejected candidate may close/reset its socket or return
                // malformed challenge framing. These are candidate-local
                // failures; upstream continues probing the remaining IPs.
                Ok(false) | Err(PecronError::Transport(_) | PecronError::Ttlv(_)) => {}
                Err(error) => return Err(error),
            }
        }
    }
    Ok(matches)
}

/// Verify a candidate by completing only the Pecron authentication handshake.
pub async fn verify_lan_device(
    ip: IpAddr,
    auth_key: &str,
    operation_timeout: Duration,
) -> Result<bool> {
    if operation_timeout.is_zero() {
        return Err(PecronError::InvalidInput(
            "discovery timeout must be nonzero".into(),
        ));
    }
    let config = discovery_auth_transport_config(operation_timeout);
    let mut transport = LocalTcpTransport::with_config(ip.to_string(), auth_key, config)?;
    let result = transport.connect().await;
    // `connect` also cleans up failed handshakes, but explicitly close the
    // transport on every result so an attempt can never overlap the next one.
    transport.disconnect();
    match result {
        Ok(()) => Ok(true),
        Err(crate::PecronError::Authentication { .. }) => Ok(false),
        Err(error) => Err(error),
    }
}

fn discovery_auth_transport_config(timeout: Duration) -> crate::transport::tcp::TcpTransportConfig {
    crate::transport::tcp::TcpTransportConfig {
        connect_timeout: timeout,
        handshake_timeout: timeout,
        // Upstream LocalTransport sets one socket timeout used by connect,
        // both handshake writes, and both handshake reads. Rust separates
        // connect, read, and write bounds, so pin each to the same value.
        packet_timeout: timeout,
        ..crate::transport::tcp::TcpTransportConfig::default()
    }
}

#[cfg(feature = "ble")]
pub fn match_ble_advertisement(
    device_key: &str,
    advertisements: impl IntoIterator<Item = crate::transport::ble::BleAdvertisement>,
) -> Result<Option<crate::transport::ble::BleAdvertisement>> {
    let suffix = device_key.trim();
    if suffix.is_empty() {
        return Err(PecronError::InvalidInput(
            "device key is not usable for BLE matching".into(),
        ));
    }
    let suffix = suffix
        .chars()
        .rev()
        .take(4)
        .collect::<String>()
        .chars()
        .rev()
        .collect::<String>();
    let matches = crate::transport::ble::filter_pecron_devices(advertisements, Some(&suffix));
    match matches.as_slice() {
        [] => Ok(None),
        [device] => Ok(Some(device.clone())),
        _ => Err(PecronError::InvalidInput(
            "BLE device match is ambiguous; select an address explicitly".into(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_dir() -> PathBuf {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path =
            std::env::temp_dir().join(format!("pecron-config-test-{}-{nonce}", std::process::id()));
        fs::create_dir_all(&path).unwrap();
        path
    }

    fn sample() -> AppConfig {
        AppConfig {
            email: Some("unit@example.invalid".into()),
            password: Some(SecretString::new("ultra-secret-password")),
            devices: vec![ConfigDevice {
                product_key: "pk".into(),
                device_key: "dk".into(),
                name: "Unit".into(),
                auth_key: Some(SecretString::new("MDEyMzQ1Njc4OWFiY2RlZg==")),
                ..ConfigDevice::default()
            }],
            ..AppConfig::default()
        }
    }

    #[test]
    fn account_selection_accepts_only_bound_devices_and_preserves_local_settings() {
        let account_devices = vec![Device {
            product_key: "pk".into(),
            device_key: "AABBCCDDEEFF".into(),
            device_name: "E1500".into(),
            product_name: "E1500 LFP".into(),
            ..Device::default()
        }];
        let existing = vec![ConfigDevice {
            product_key: "pk".into(),
            device_key: "aabbccddeeff".into(),
            auth_key: Some(SecretString::new("MDEyMzQ1Njc4OWFiY2RlZg==")),
            lan_ip: Some(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 9))),
            auto_discover: true,
            ble_enabled: Some(true),
            ..ConfigDevice::default()
        }];
        let selected =
            select_bound_devices(&account_devices, &["aabbccddeeff".into()], &existing).unwrap();
        assert_eq!(selected[0].name, "E1500");
        assert_eq!(selected[0].product_name.as_deref(), Some("E1500 LFP"));
        assert!(selected[0].auth_key.is_some());
        assert_eq!(selected[0].lan_ip, existing[0].lan_ip);
        assert!(selected[0].auto_discover);
        assert_eq!(selected[0].ble_enabled, Some(true));
        assert!(select_bound_devices(&account_devices, &["unbound".into()], &[]).is_err());
        assert!(
            select_bound_devices(
                &account_devices,
                &["AABBCCDDEEFF".into(), "aabbccddeeff".into()],
                &[]
            )
            .is_err()
        );
    }

    #[test]
    fn account_selection_requires_a_unique_device_key_or_a_full_pair_selector() {
        let account_devices = vec![
            Device {
                product_key: "PK-ONE".into(),
                device_key: "DK-SHARED".into(),
                device_name: "First station".into(),
                ..Device::default()
            },
            Device {
                product_key: "PK-TWO".into(),
                device_key: "dk-shared".into(),
                device_name: "Second station".into(),
                ..Device::default()
            },
        ];
        assert!(select_bound_devices(&account_devices, &["DK-SHARED".into()], &[]).is_err());
        assert!(
            select_bound_devices(
                &account_devices,
                &["PK-ONE::DK-SHARED".into(), "PK-TWO::dk-shared".into()],
                &[]
            )
            .is_err()
        );

        for ordered in [
            account_devices.clone(),
            account_devices.iter().cloned().rev().collect(),
        ] {
            let selected =
                select_bound_devices(&ordered, &["PK-TWO::dk-shared".into()], &[]).unwrap();
            assert_eq!(selected.len(), 1);
            assert_eq!(selected[0].product_key, "PK-TWO");
            assert_eq!(selected[0].device_key, "dk-shared");
        }

        let mut case_variants = account_devices;
        case_variants[1].product_key = "pk-one".into();
        let selected =
            select_bound_devices(&case_variants, &["pk-one::DK-SHARED".into()], &[]).unwrap();
        assert_eq!(selected[0].product_key, "pk-one");
        assert!(select_bound_devices(&case_variants, &["Pk-One::DK-SHARED".into()], &[]).is_err());
    }

    #[test]
    fn yaml_round_trip_keeps_secrets_serializable_and_debug_redacted() {
        let config = sample();
        let yaml = serde_norway::to_string(&config).unwrap();
        let parsed: AppConfig = serde_norway::from_str(&yaml).unwrap();
        assert_eq!(
            parsed.password.as_ref().unwrap().expose_secret(),
            "ultra-secret-password"
        );
        let debug = format!("{parsed:?}");
        assert!(!debug.contains("ultra-secret-password"));
        assert!(!debug.contains("MDEyMzQ1Njc4OWFiY2RlZg=="));
    }

    #[test]
    fn recovery_notifications_default_off_and_legacy_configs_stay_off() {
        assert!(!AlertConfig::default().recovery_notifications);
        assert!(!AppConfig::default().alerts.recovery_notifications);
        assert_eq!(AppConfig::default().cloud_retry_interval, 300);

        // Configurations written before the opt-in field existed must retain
        // upstream behavior when loaded from either supported format.
        let legacy_yaml = r#"
alerts:
  low_battery_percent: 20
  cooldown_minutes: 30
"#;
        let parsed_yaml: AppConfig = serde_norway::from_str(legacy_yaml).unwrap();
        assert!(!parsed_yaml.alerts.recovery_notifications);
        assert_eq!(parsed_yaml.cloud_retry_interval, 300);

        let legacy_json = r#"{"alerts":{"low_battery_percent":20,"cooldown_minutes":30}}"#;
        let parsed_json: AppConfig = serde_json::from_str(legacy_json).unwrap();
        assert!(!parsed_json.alerts.recovery_notifications);
        assert_eq!(parsed_json.cloud_retry_interval, 300);
    }

    #[test]
    fn cloud_recovery_interval_round_trips_and_zero_is_supported() {
        let mut config = AppConfig {
            cloud_retry_interval: 0,
            ..AppConfig::default()
        };
        let yaml = serde_norway::to_string(&config).unwrap();
        let parsed: AppConfig = serde_norway::from_str(&yaml).unwrap();
        assert_eq!(parsed.cloud_retry_interval, 0);
        config.cloud_retry_interval = 600;
        config.validate().unwrap();
        assert_eq!(config.cloud_retry_interval, 600);
    }

    #[test]
    fn mqtt_connack_rebuild_honors_configured_boundary_in_yaml() {
        let legacy: AppConfig = serde_norway::from_str("poll_interval: 70").unwrap();
        assert_eq!(legacy.mqtt_reconnect_interval, 60);
        for seconds in [0, 7, 120] {
            let yaml = format!("mqtt_reconnect_interval: {seconds}\n");
            let config: AppConfig = serde_norway::from_str(&yaml).unwrap();
            config.validate().unwrap();
            let reloaded: AppConfig =
                serde_norway::from_str(&serde_norway::to_string(&config).unwrap()).unwrap();
            assert_eq!(reloaded.mqtt_reconnect_interval, seconds);
        }
    }

    #[test]
    fn upstream_yaml_shape_keeps_nested_alerts_rules_and_restore_options() {
        let yaml = r#"
email: owner@example.invalid
password: cloud-secret
region: na
devices:
  - product_key: pk
    device_key: dk
    name: E1500
    ble: true
    auth_key: MDEyMzQ1Njc4OWFiY2RlZg==
    tsl_cache:
      - code: battery_percentage
        id: 1
        dataType: INT
poll_interval: 70
alerts:
  low_battery_percent: 20
  cooldown_minutes: 30
  recovery_notifications: false
  telegram:
    enabled: true
    bot_token: telegram-secret
    chat_id: "123"
  ntfy:
    enabled: false
    url: ""
  webhook:
    enabled: false
    url: ""
homeassistant:
  enabled: true
  mqtt_host: localhost
  mqtt_port: 1883
  mqtt_user: monitor
  mqtt_password: broker-secret
  discovery_prefix: homeassistant
  stale_after_seconds: 600.0
  energy_sensors: true
  energy_state_path: /tmp/pecron-energy.json
  energy_max_gap_seconds: 321.5
rule_state:
  initial_state: default
rules:
  - name: Low battery
    condition:
      battery_below: 10
    action:
      set_ac: false
    cooldown_minutes: 30
restore_outputs_after_shutdown:
  enabled: true
  shutdown_threshold_pct: 10
  shutdown_threshold_voltage: 48.0
  minimum_offline_seconds: 120
"#;
        let config: AppConfig = serde_norway::from_str(yaml).unwrap();
        config.validate().unwrap();
        assert_eq!(
            config.high_frequency_warmup_seconds,
            DEFAULT_HIGH_FREQUENCY_WARMUP_SECONDS
        );
        assert_eq!(config.devices[0].ble_enabled, Some(true));
        assert_eq!(config.devices[0].tsl_cache.as_ref().unwrap().len(), 1);
        assert_eq!(config.devices[0].tsl_cache.as_ref().unwrap()[0]["id"], 1);
        assert_eq!(
            config.home_assistant.mqtt_username.as_deref(),
            Some("monitor")
        );
        assert!(config.home_assistant.energy_sensors);
        assert_eq!(
            config.home_assistant.energy_state_path.as_deref(),
            Some(Path::new("/tmp/pecron-energy.json"))
        );
        assert_eq!(config.home_assistant.energy_max_gap_seconds, Some(321.5));
        assert_eq!(config.home_assistant.stale_after_seconds, Some(600.0));
        assert!(config.alerts.telegram.enabled);
        assert_eq!(config.rules[0].condition["battery_below"], 10);
        assert!(config.restore_outputs.enabled);

        let saved = serde_norway::to_string(&config).unwrap();
        assert!(saved.contains("homeassistant:"));
        assert!(saved.contains("restore_outputs_after_shutdown:"));
        assert!(saved.contains("mqtt_user: monitor"));
        assert!(saved.contains("energy_sensors: true"));
        assert!(saved.contains("energy_max_gap_seconds: 321.5"));
        assert!(saved.contains("stale_after_seconds: 600.0"));
    }

    #[test]
    fn high_frequency_warmup_window_defaults_and_is_bounded() {
        let mut config = AppConfig::default();
        assert_eq!(config.high_frequency_warmup_seconds, 60);
        config.validate().unwrap();
        config.high_frequency_warmup_seconds = 0;
        config.validate().unwrap();
        config.high_frequency_warmup_seconds = 3_600;
        config.validate().unwrap();
        config.high_frequency_warmup_seconds = 3_601;
        assert!(config.validate().is_err());
    }

    #[test]
    fn upstream_warmup_option_spelling_preserves_disable_in_yaml_and_json() {
        for seconds in [0, 45, 3_600, 3_601] {
            let yaml: AppConfig =
                serde_norway::from_str(&format!("high_freq_warmup_seconds: {seconds}")).unwrap();
            let json: AppConfig =
                serde_json::from_value(serde_json::json!({"high_freq_warmup_seconds":seconds}))
                    .unwrap();
            for config in [yaml, json] {
                assert_eq!(config.high_frequency_warmup_seconds, seconds);
                assert_eq!(config.validate().is_ok(), seconds <= 3_600);
                let saved = serde_json::to_value(&config).unwrap();
                assert_eq!(saved["high_frequency_warmup_seconds"], seconds);
                assert!(saved.get("high_freq_warmup_seconds").is_none());
            }
        }
        for (yaml, json) in [
            (
                "high_freq_warmup_seconds: 0\nhigh_frequency_warmup_seconds: 60",
                r#"{"high_freq_warmup_seconds":0,"high_frequency_warmup_seconds":60}"#,
            ),
            (
                "high_frequency_warmup_seconds: 60\nhigh_freq_warmup_seconds: 0",
                r#"{"high_frequency_warmup_seconds":60,"high_freq_warmup_seconds":0}"#,
            ),
            (
                "high_freq_warmup_seconds: 0\nhigh_frequency_warmup_seconds: 0",
                r#"{"high_freq_warmup_seconds":0,"high_frequency_warmup_seconds":0}"#,
            ),
        ] {
            assert!(serde_norway::from_str::<AppConfig>(yaml).is_err());
            assert!(serde_json::from_str::<AppConfig>(json).is_err());
        }
        let legacy: AppConfig = serde_norway::from_str("unrelated_option: true").unwrap();
        assert_eq!(
            legacy.high_frequency_warmup_seconds,
            DEFAULT_HIGH_FREQUENCY_WARMUP_SECONDS
        );
    }

    #[test]
    fn energy_configuration_requires_positive_finite_gap_only_when_enabled() {
        let mut config = AppConfig::default();
        config.home_assistant.energy_sensors = true;
        config.home_assistant.energy_max_gap_seconds = Some(321.5);
        config.validate().unwrap();
        for invalid in [0.0, -1.0, f64::INFINITY, f64::NAN, f64::MAX] {
            config.home_assistant.energy_max_gap_seconds = Some(invalid);
            assert!(config.validate().is_err(), "accepted invalid gap {invalid}");
        }
        config.home_assistant.energy_sensors = false;
        config.home_assistant.energy_max_gap_seconds = Some(f64::NAN);
        config.validate().unwrap();
    }

    #[test]
    fn home_assistant_stale_after_must_be_positive_and_finite_when_set() {
        let mut config = AppConfig::default();
        config.validate().unwrap();
        for invalid in [0.0, -1.0, f64::INFINITY, f64::NAN, f64::MAX] {
            config.home_assistant.stale_after_seconds = Some(invalid);
            assert!(
                config.validate().is_err(),
                "accepted stale timeout {invalid}"
            );
        }
        config.home_assistant.stale_after_seconds = Some(600.0);
        config.validate().unwrap();
    }

    #[test]
    fn save_load_restricts_permissions_and_round_trips() {
        let dir = temp_dir();
        let path = dir.join("config.yaml");
        let store = ConfigStore::new(&path);
        store.save(&sample()).unwrap();
        assert_eq!(store.load().unwrap().devices.len(), 1);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
            fs::set_permissions(&path, fs::Permissions::from_mode(0o400)).unwrap();
            store.load().unwrap();
            assert_eq!(
                fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o400
            );
            fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
            store.load().unwrap();
            assert_eq!(
                fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn managed_ble_explicit_disable_wins_over_saved_address_on_config_reload() {
        let dir = temp_dir();
        let store = ConfigStore::new(dir.join("config.yaml"));
        for (flag, expected) in [
            (None, [false, true]),
            (Some(false), [false; 2]),
            (Some(true), [true; 2]),
        ] {
            for (address, expected) in [None, Some("AA:BB:CC:DD:EE:FF")].into_iter().zip(expected) {
                let mut yaml = String::from("devices:\n  - product_key: pk\n    device_key: dk\n");
                if let Some(flag) = flag {
                    yaml.push_str(&format!("    ble: {flag}\n"));
                }
                if let Some(address) = address {
                    yaml.push_str(&format!("    ble_address: '{address}'\n"));
                }
                let parsed: AppConfig = serde_norway::from_str(&yaml).unwrap();
                store.save(&parsed).unwrap();
                let saved = store.load().unwrap();
                let device = &saved.devices[0];
                assert_eq!(device.ble_enabled, flag);
                assert_eq!(device.ble_address.as_deref(), address);
                assert_eq!(device.uses_ble(), expected);
                assert_eq!(
                    serde_json::to_value(device)
                        .unwrap()
                        .get("ble")
                        .and_then(serde_json::Value::as_bool),
                    flag
                );
            }
        }
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn setup_save_reload_preserves_tsl_ids_and_legacy_static_fallbacks() {
        let dir = temp_dir();
        let path = dir.join("config.yaml");
        let store = ConfigStore::new(&path);
        let mut config = sample();
        config.devices[0].tsl_cache = Some(vec![serde_json::json!({
            "code": "custom_limit",
            "id": 999,
            "name": "Custom limit",
            "data_type": "INT",
            "sub_type": "R",
            "writable": false
        })]);
        store.save(&config).unwrap();
        let reloaded = store.load().unwrap();
        let cached = reloaded.devices[0].tsl_cache.as_ref().unwrap();
        let properties = cached
            .iter()
            .filter_map(|value| serde_json::from_value::<crate::TslProperty>(value.clone()).ok())
            .collect::<Vec<_>>();
        assert_eq!(properties[0].datapoint_id, Some(999));
        assert_eq!(
            crate::TslProperty::datapoint_map(&properties).get(&999),
            Some(&"custom_limit".to_owned())
        );

        // Older setup files omit IDs. Load that actual legacy cache shape and
        // prove typed parsing leaves the generated map empty, so the static
        // protocol table and field_<id> fallback remain authoritative.
        let mut legacy_config = reloaded;
        legacy_config.devices[0].tsl_cache = Some(vec![serde_json::json!({
            "code": "battery_percentage",
            "name": "Battery",
            "data_type": "INT",
            "sub_type": "R",
            "writable": false
        })]);
        store.save(&legacy_config).unwrap();
        let legacy_loaded = store.load().unwrap();
        let legacy = legacy_loaded.devices[0]
            .tsl_cache
            .as_ref()
            .unwrap()
            .iter()
            .filter_map(|value| serde_json::from_value::<crate::TslProperty>(value.clone()).ok())
            .collect::<Vec<_>>();
        assert_eq!(legacy.len(), 1);
        assert!(legacy[0].datapoint_id.is_none());
        let legacy_map = crate::TslProperty::datapoint_map(&legacy);
        assert!(legacy_map.is_empty());
        let fields = vec![
            crate::protocol::TtlvField {
                id: 1,
                value: crate::protocol::TtlvValue::Number(80.0),
            },
            crate::protocol::TtlvField {
                id: 998,
                value: crate::protocol::TtlvValue::Bool(true),
            },
        ];
        let decoded = crate::protocol::fields_to_map(&fields, Some(&legacy_map)).unwrap();
        assert_eq!(decoded["battery_percentage"], 80);
        assert_eq!(decoded["field_998"], true);

        // Typed serde is the same entry path used by the production cache
        // loader. A malformed cached row before a valid row must neither
        // override the static ID 1 name nor reserve the valid ID 999.
        let mut malformed_cache = legacy_loaded;
        malformed_cache.devices[0].tsl_cache = Some(vec![
            serde_json::json!({
                "code": " ",
                "id": 1,
                "name": "Invalid shadow",
                "data_type": "INT",
                "sub_type": "R",
                "writable": false
            }),
            serde_json::json!({
                "code": "cached_custom",
                "id": 999,
                "name": "Cached custom",
                "data_type": "INT",
                "sub_type": "R",
                "writable": false
            }),
        ]);
        store.save(&malformed_cache).unwrap();
        let malformed_loaded = store.load().unwrap();
        let malformed = malformed_loaded.devices[0]
            .tsl_cache
            .as_ref()
            .unwrap()
            .iter()
            .filter_map(|value| serde_json::from_value::<crate::TslProperty>(value.clone()).ok())
            .collect::<Vec<_>>();
        let malformed_map = crate::TslProperty::datapoint_map(&malformed);
        assert!(!malformed_map.contains_key(&1));
        assert_eq!(
            malformed_map.get(&999).map(String::as_str),
            Some("cached_custom")
        );
        let decoded = crate::protocol::fields_to_map(&fields, Some(&malformed_map)).unwrap();
        assert_eq!(decoded["battery_percentage"], 80);
        assert_eq!(decoded["field_998"], true);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn discovered_lan_address_uses_config_store_and_preserves_other_settings() {
        let dir = temp_dir();
        let path = dir.join("config.yaml");
        let store = ConfigStore::new(&path);
        let mut config = sample();
        config.devices[0].lan_ip = Some("192.168.1.10".parse().unwrap());
        store.save(&config).unwrap();

        let replacement = "192.168.1.60".parse().unwrap();
        store.save_discovered_lan_ip("DK", replacement).unwrap();
        let saved = store.load().unwrap();
        assert_eq!(saved.devices[0].lan_ip, Some(replacement));
        assert!(saved.devices[0].auto_discover);
        assert_eq!(
            saved.devices[0].auth_key.as_ref().unwrap().expose_secret(),
            "MDEyMzQ1Njc4OWFiY2RlZg=="
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn config_store_rejects_symlink_input_and_output() {
        use std::os::unix::fs::symlink;
        let dir = temp_dir();
        let target = dir.join("target.yaml");
        fs::write(&target, serde_norway::to_string(&sample()).unwrap()).unwrap();
        let link = dir.join("link.yaml");
        symlink(&target, &link).unwrap();
        let store = ConfigStore::new(&link);
        assert!(store.load().is_err());
        assert!(store.save(&sample()).is_err());
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn load_sanitizes_yaml_error_that_contains_a_secret() {
        let dir = temp_dir();
        let path = dir.join("config.yaml");
        fs::write(&path, "password: ultra-secret-password\ninvalid: [\n").unwrap();
        let error = ConfigStore::new(&path).load().unwrap_err().to_string();
        assert!(!error.contains("ultra-secret-password"));
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn validation_rejects_bad_auth_keys_and_duplicate_devices() {
        let mut config = sample();
        config.devices[0].auth_key = Some(SecretString::new("bad-key"));
        assert!(config.validate().is_err());
        config = sample();
        config.devices.push(config.devices[0].clone());
        assert!(
            config
                .validate()
                .unwrap_err()
                .to_string()
                .contains("duplicate")
        );

        config = sample();
        config.devices.push(ConfigDevice {
            product_key: "pk-other".into(),
            device_key: "DK".into(),
            ..ConfigDevice::default()
        });
        assert!(
            config
                .validate()
                .unwrap_err()
                .to_string()
                .contains("unique")
        );
    }

    #[test]
    fn cloud_config_obeys_rest_poll_floor_but_local_modes_can_poll_faster() {
        let mut config = AppConfig {
            poll_interval: 30,
            ..AppConfig::default()
        };
        assert!(config.validate().is_err());
        config.transport = TransportMode::LocalOnly;
        assert!(config.validate().is_ok());
    }

    #[test]
    fn discovery_subnet_is_bounded_and_excludes_network_and_broadcast() {
        assert!(Ipv4Subnet::new(Ipv4Addr::new(10, 0, 0, 0), 16).is_err());
        let subnet = Ipv4Subnet::new(Ipv4Addr::new(192, 168, 1, 20), 24).unwrap();
        let hosts = subnet.hosts();
        assert_eq!(hosts.len(), 254);
        assert_eq!(hosts[0], Ipv4Addr::new(192, 168, 1, 1));
        assert_eq!(hosts[253], Ipv4Addr::new(192, 168, 1, 254));
    }

    #[derive(Clone)]
    struct ScriptedTcpProbe {
        open: HashSet<IpAddr>,
        delayed: IpAddr,
        attempts: Arc<std::sync::Mutex<Vec<IpAddr>>>,
    }

    #[async_trait]
    impl TcpConnectProbe for ScriptedTcpProbe {
        async fn connect(&self, address: SocketAddr) -> io::Result<()> {
            let ip = address.ip();
            self.attempts.lock().unwrap().push(ip);
            if ip == self.delayed {
                tokio::time::sleep(Duration::from_millis(100)).await;
                return Ok(());
            }
            if self.open.contains(&ip) {
                Ok(())
            } else {
                Err(io::Error::from(io::ErrorKind::ConnectionRefused))
            }
        }
    }

    #[tokio::test]
    async fn lan_discovery_scanner_bounds_open_closed_and_timed_out_candidates() {
        let subnet = Ipv4Subnet::new(Ipv4Addr::new(192, 168, 1, 0), 29).unwrap();
        let first_open = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1));
        let delayed = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 3));
        let last_open = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 6));
        let attempts = Arc::new(std::sync::Mutex::new(Vec::new()));
        let probe = ScriptedTcpProbe {
            open: HashSet::from([first_open, last_open]),
            delayed,
            attempts: attempts.clone(),
        };

        let candidates =
            scan_lan_tcp_with_probe(subnet, Duration::from_millis(10), Arc::new(probe))
                .await
                .unwrap();

        assert_eq!(candidates, [first_open, last_open]);
        let attempts = attempts.lock().unwrap().clone();
        assert_eq!(attempts.len(), subnet.hosts().len());
        assert!(
            attempts.contains(&delayed),
            "timed out candidates were probed"
        );
        assert!(
            scan_lan_tcp_with_probe(
                subnet,
                Duration::ZERO,
                Arc::new(ScriptedTcpProbe {
                    open: HashSet::new(),
                    delayed,
                    attempts: Arc::new(std::sync::Mutex::new(Vec::new())),
                }),
            )
            .await
            .is_err(),
            "zero per-candidate timeout is rejected before probing"
        );
    }

    #[tokio::test]
    async fn lan_discovery_point_to_point_subnet_probes_both_endpoints() {
        let low = Ipv4Addr::new(192, 0, 2, 8);
        let high = Ipv4Addr::new(192, 0, 2, 9);
        let subnet = Ipv4Subnet::new(high, 31).unwrap();
        assert_eq!(subnet.hosts(), [low, high]);
        assert_eq!(Ipv4Subnet::new(low, 31).unwrap().hosts(), [low, high]);
        assert_eq!(Ipv4Subnet::new(high, 32).unwrap().hosts(), [high]);
        assert_eq!(
            Ipv4Subnet::new(high, 30).unwrap().hosts(),
            [high, Ipv4Addr::new(192, 0, 2, 10)]
        );
        assert_eq!(
            Ipv4Subnet::new(Ipv4Addr::BROADCAST, 31).unwrap().hosts(),
            [Ipv4Addr::new(255, 255, 255, 254), Ipv4Addr::BROADCAST]
        );

        let both = [IpAddr::V4(low), IpAddr::V4(high)];
        let attempts = Arc::new(std::sync::Mutex::new(Vec::new()));
        let probe = ScriptedTcpProbe {
            open: HashSet::from(both),
            delayed: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            attempts: attempts.clone(),
        };
        let candidates =
            scan_lan_tcp_with_probe(subnet, Duration::from_millis(10), Arc::new(probe))
                .await
                .unwrap();
        assert_eq!(candidates, both);
        let mut attempts = attempts.lock().unwrap().clone();
        attempts.sort();
        assert_eq!(attempts, both);
    }

    #[test]
    fn lan_discovery_auth_connect_read_and_write_share_the_requested_timeout() {
        let expected = Duration::from_secs(3);
        let config = discovery_auth_transport_config(expected);
        assert_eq!(config.connect_timeout, expected);
        assert_eq!(config.handshake_timeout, expected);
        assert_eq!(config.packet_timeout, expected);
    }

    #[test]
    fn lan_subnet_fallback_uses_default_when_route_detection_fails() {
        let fallback = select_discovery_subnet(None, || None);
        assert_eq!(fallback, FALLBACK_LAN_SUBNET);

        let routed = select_discovery_subnet(None, || {
            Some(Ipv4Subnet::new(Ipv4Addr::new(10, 42, 7, 19), 24).unwrap())
        });
        assert_eq!(
            routed,
            Ipv4Subnet::new(Ipv4Addr::new(10, 42, 7, 19), 24).unwrap()
        );

        // An explicitly configured subnet always wins and does not invoke
        // route detection, including when the route lookup would fail.
        let explicit = Ipv4Subnet::new(Ipv4Addr::new(172, 20, 4, 9), 24).unwrap();
        assert_eq!(
            select_discovery_subnet(Some(explicit), || {
                panic!("route detection must not run for an explicit subnet")
            }),
            explicit
        );
    }

    #[cfg(feature = "ble")]
    #[test]
    fn ble_matching_is_suffix_based_and_rejects_ambiguity() {
        use crate::transport::ble::BleAdvertisement;
        let advertisements = vec![BleAdvertisement {
            address: "AA:BB:CC:DD:EE:12:AB".into(),
            name: "QUEC_BLE-12AB".into(),
            rssi: Some(-50),
        }];
        assert_eq!(
            match_ble_advertisement("0012AB", advertisements)
                .unwrap()
                .unwrap()
                .address,
            "AA:BB:CC:DD:EE:12:AB"
        );
    }

    struct FakeScanner(Vec<IpAddr>);

    #[async_trait]
    impl LanScanner for FakeScanner {
        async fn candidates(&self) -> Result<Vec<IpAddr>> {
            Ok(self.0.clone())
        }
    }

    struct KeyMatcher;

    #[async_trait]
    impl DeviceAuthenticator for KeyMatcher {
        async fn verify(&self, device: &ConfigDevice, address: IpAddr) -> Result<bool> {
            Ok(
                device.device_key == "dk-1"
                    && address == IpAddr::V4(Ipv4Addr::new(192, 168, 1, 10)),
            )
        }
    }

    struct AmbiguousMatcher {
        attempts: Arc<std::sync::Mutex<Vec<(String, IpAddr)>>>,
    }

    #[async_trait]
    impl DeviceAuthenticator for AmbiguousMatcher {
        async fn verify(&self, device: &ConfigDevice, address: IpAddr) -> Result<bool> {
            self.attempts
                .lock()
                .unwrap()
                .push((device.device_key.clone(), address));
            // Models two configured auth keys that both authenticate more
            // than one open endpoint. Traversal order defines ownership.
            Ok(true)
        }
    }

    #[derive(Clone, Default)]
    struct RecordingPacer {
        delays: Arc<std::sync::Mutex<Vec<Duration>>>,
        events: Arc<std::sync::Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl DiscoveryPacer for RecordingPacer {
        async fn wait(&self, delay: Duration) {
            self.delays.lock().unwrap().push(delay);
            self.events.lock().unwrap().push("wait".into());
        }
    }

    struct SequencedAuthenticator {
        attempts: Arc<std::sync::Mutex<Vec<IpAddr>>>,
        outcomes: std::sync::Mutex<Vec<Result<bool>>>,
        events: Arc<std::sync::Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl DeviceAuthenticator for SequencedAuthenticator {
        async fn verify(&self, _device: &ConfigDevice, address: IpAddr) -> Result<bool> {
            self.attempts.lock().unwrap().push(address);
            self.events
                .lock()
                .unwrap()
                .push(format!("attempt:{address}"));
            self.outcomes.lock().unwrap().remove(0)
        }
    }

    struct RoutedFakeScanner {
        candidates: Vec<IpAddr>,
    }

    #[async_trait]
    impl LanScanner for RoutedFakeScanner {
        async fn candidates(&self) -> Result<Vec<IpAddr>> {
            Ok(self.candidates.clone())
        }
    }

    #[tokio::test]
    async fn lan_subnet_fallback_reaches_authenticated_scanner_and_rejects_open_tcp_candidate() {
        let scanner_subnet = Arc::new(std::sync::Mutex::new(None));
        let scanner_subnet_for_factory = scanner_subnet.clone();
        let (subnet, scanner, authenticator) = build_lan_discovery_adapters_with_factories(
            None,
            || None,
            Duration::from_millis(350),
            Duration::from_secs(3),
            |subnet, _timeout| {
                *scanner_subnet_for_factory.lock().unwrap() = Some(subnet);
                Arc::new(RoutedFakeScanner {
                    // The first endpoint models an unrelated process with
                    // TCP/6607 open. Only the auth handshake can establish
                    // device identity.
                    candidates: vec![
                        IpAddr::V4(Ipv4Addr::new(192, 168, 1, 11)),
                        IpAddr::V4(Ipv4Addr::new(192, 168, 1, 10)),
                    ],
                }) as Arc<dyn LanScanner>
            },
            |_timeout| Arc::new(KeyMatcher) as Arc<dyn DeviceAuthenticator>,
        );
        let device = ConfigDevice {
            device_key: "dk-1".into(),
            auth_key: Some(SecretString::new("MDEyMzQ1Njc4OWFiY2RlZg==")),
            ..ConfigDevice::default()
        };
        let discovery = AuthenticatedWifiAddressDiscovery::new(device, scanner, authenticator);

        let found = discovery.discover_address("DK-1").await.unwrap();
        assert_eq!(subnet, FALLBACK_LAN_SUBNET);
        assert_eq!(*scanner_subnet.lock().unwrap(), Some(FALLBACK_LAN_SUBNET));
        assert_eq!(found, Some(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 10))));
    }

    #[tokio::test]
    async fn injected_discovery_authenticates_candidates_without_control_surface() {
        let devices = vec![ConfigDevice {
            device_key: "dk-1".into(),
            auth_key: Some(SecretString::new("MDEyMzQ1Njc4OWFiY2RlZg==")),
            ..ConfigDevice::default()
        }];
        let scanner = FakeScanner(vec![
            IpAddr::V4(Ipv4Addr::new(192, 168, 1, 10)),
            IpAddr::V4(Ipv4Addr::new(192, 168, 1, 11)),
        ]);
        let found = discover_lan_devices(&devices, &scanner, &KeyMatcher)
            .await
            .unwrap();
        assert_eq!(
            found,
            vec![("dk-1".into(), IpAddr::V4(Ipv4Addr::new(192, 168, 1, 10)))]
        );
    }

    #[tokio::test]
    async fn lan_discovery_ambiguous_matches_follow_ip_then_config_order() {
        let devices = vec![
            ConfigDevice {
                device_key: "dk-first".into(),
                auth_key: Some(SecretString::new("MDEyMzQ1Njc4OWFiY2RlZg==")),
                ..ConfigDevice::default()
            },
            ConfigDevice {
                device_key: "dk-second".into(),
                auth_key: Some(SecretString::new("MDEyMzQ1Njc4OWFiY2RlZg==")),
                ..ConfigDevice::default()
            },
        ];
        let first_ip = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 10));
        let second_ip = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 11));
        let scanner = FakeScanner(vec![first_ip, second_ip]);
        let attempts = Arc::new(std::sync::Mutex::new(Vec::new()));
        let authenticator = AmbiguousMatcher {
            attempts: attempts.clone(),
        };
        let pacer = RecordingPacer::default();

        let found = discover_lan_devices_with_pacer(&devices, &scanner, &authenticator, &pacer)
            .await
            .unwrap();

        assert_eq!(
            *attempts.lock().unwrap(),
            vec![
                ("dk-first".into(), first_ip),
                ("dk-second".into(), second_ip)
            ]
        );
        assert_eq!(
            found,
            vec![
                ("dk-first".into(), first_ip),
                ("dk-second".into(), second_ip)
            ]
        );
    }

    #[tokio::test]
    async fn lan_discovery_bad_key_does_not_hide_valid_devices() {
        struct FailingScanner;

        #[async_trait]
        impl LanScanner for FailingScanner {
            async fn candidates(&self) -> Result<Vec<IpAddr>> {
                Err(PecronError::Transport("synthetic scanner failure".into()))
            }
        }

        let devices = [
            ("bad-base64", Some("not-valid-base64")),
            ("good", Some("MDEyMzQ1Njc4OWFiY2RlZg==")),
            ("bad-size", Some("YQ==")),
            ("empty", Some("")),
            ("missing", None),
            ("", Some("MDEyMzQ1Njc4OWFiY2RlZg==")),
        ]
        .into_iter()
        .map(|(id, key)| ConfigDevice {
            device_key: id.into(),
            auth_key: key.map(SecretString::new),
            ..Default::default()
        })
        .collect::<Vec<_>>();
        let candidates = [
            IpAddr::V4(Ipv4Addr::new(192, 0, 2, 8)),
            IpAddr::V4(Ipv4Addr::new(192, 0, 2, 9)),
        ];
        let attempts = Arc::new(std::sync::Mutex::new(Vec::new()));
        let pacer = RecordingPacer::default();
        let authenticator = SequencedAuthenticator {
            attempts: attempts.clone(),
            outcomes: std::sync::Mutex::new(vec![Ok(false), Ok(true)]),
            events: pacer.events.clone(),
        };

        let failure =
            discover_lan_devices_with_pacer(&devices, &FailingScanner, &authenticator, &pacer)
                .await;
        assert!(
            matches!(failure, Err(PecronError::Transport(message)) if message == "synthetic scanner failure")
        );
        assert!(attempts.lock().unwrap().is_empty());
        let scanner = FakeScanner(candidates.to_vec());
        let found = discover_lan_devices_with_pacer(&devices, &scanner, &authenticator, &pacer)
            .await
            .unwrap();
        assert_eq!(found, [("good".into(), candidates[1])]);
        assert_eq!(*attempts.lock().unwrap(), candidates);
        assert_eq!(
            *pacer.delays.lock().unwrap(),
            [DISCOVERY_AUTH_ATTEMPT_DELAY; 2]
        );

        authenticator
            .outcomes
            .lock()
            .unwrap()
            .push(Err(PecronError::InvalidInput(
                "synthetic hard authenticator error".into(),
            )));
        let failure =
            discover_lan_devices_with_pacer(&devices, &scanner, &authenticator, &pacer).await;
        assert!(
            matches!(failure, Err(PecronError::InvalidInput(message)) if message == "synthetic hard authenticator error")
        );
    }

    #[tokio::test]
    async fn discovery_handshake_pacing() {
        let devices = vec![ConfigDevice {
            device_key: "dk-1".into(),
            auth_key: Some(SecretString::new("MDEyMzQ1Njc4OWFiY2RlZg==")),
            ..ConfigDevice::default()
        }];
        let candidates = vec![
            IpAddr::V4(Ipv4Addr::new(192, 168, 1, 10)),
            IpAddr::V4(Ipv4Addr::new(192, 168, 1, 11)),
            IpAddr::V4(Ipv4Addr::new(192, 168, 1, 12)),
            IpAddr::V4(Ipv4Addr::new(192, 168, 1, 13)),
            IpAddr::V4(Ipv4Addr::new(192, 168, 1, 14)),
        ];
        let scanner = FakeScanner(candidates.clone());
        let attempts = Arc::new(std::sync::Mutex::new(Vec::new()));
        let events = Arc::new(std::sync::Mutex::new(Vec::new()));
        let authenticator = SequencedAuthenticator {
            attempts: attempts.clone(),
            outcomes: std::sync::Mutex::new(vec![
                Ok(false),
                Err(PecronError::Transport("candidate rejected".into())),
                Err(crate::protocol::TtlvError::TruncatedField { offset: 3 }.into()),
                Ok(true),
            ]),
            events: events.clone(),
        };
        let pacer = RecordingPacer {
            events: events.clone(),
            ..RecordingPacer::default()
        };

        let found = discover_lan_devices_with_pacer(&devices, &scanner, &authenticator, &pacer)
            .await
            .unwrap();

        // Literal 100 ms waits precede every handshake, candidate-local
        // transport/TTLV failures continue, and a match stops the scan.
        assert_eq!(*attempts.lock().unwrap(), candidates[..4].to_vec());
        assert_eq!(
            *pacer.delays.lock().unwrap(),
            vec![Duration::from_millis(100); 4]
        );
        assert_eq!(
            *events.lock().unwrap(),
            vec![
                "wait".to_owned(),
                format!("attempt:{}", candidates[0]),
                "wait".to_owned(),
                format!("attempt:{}", candidates[1]),
                "wait".to_owned(),
                format!("attempt:{}", candidates[2]),
                "wait".to_owned(),
                format!("attempt:{}", candidates[3]),
            ]
        );
        assert_eq!(
            found,
            vec![("dk-1".into(), IpAddr::V4(Ipv4Addr::new(192, 168, 1, 13)))]
        );
    }
}
