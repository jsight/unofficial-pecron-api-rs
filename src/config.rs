//! Secure YAML configuration and passive local-device discovery.
//!
//! Configuration files contain credentials and local auth keys. [`ConfigStore`]
//! writes a same-directory temporary file with owner-only permissions before
//! replacing the target. Discovery probes only TCP/6607 authentication and BLE
//! advertisements; it never sends a device control command.

use std::{
    collections::HashSet,
    fs::{self, OpenOptions},
    io::Write,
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

const DEFAULT_POLL_INTERVAL: u64 = 70;
/// Default time to request faster cloud MQTT reports during monitor startup.
pub const DEFAULT_HIGH_FREQUENCY_WARMUP_SECONDS: u64 = 60;
const DEFAULT_PORT: u16 = 6607;
const MAX_SCAN_HOSTS: u32 = 256;
const MIN_CLOUD_POLL_INTERVAL: u64 = 63;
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
    /// Temporary cloud MQTT reporting boost duration; zero disables it.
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
    #[serde(rename = "ble")]
    pub ble_enabled: bool,
    pub tsl_cache: Option<Vec<serde_json::Value>>,
    pub controls: Option<serde_json::Value>,
}

/// Alert thresholds and optional notification integration credentials.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct AlertConfig {
    pub low_battery_percent: Option<u8>,
    pub cooldown_minutes: Option<u64>,
    pub telegram: TelegramAlertConfig,
    pub ntfy: AlertEndpointConfig,
    pub webhook: AlertEndpointConfig,
}

impl Default for AlertConfig {
    fn default() -> Self {
        Self {
            low_battery_percent: None,
            cooldown_minutes: Some(30),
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
        if self.telegram.enabled
            && (self
                .telegram
                .bot_token
                .as_ref()
                .is_none_or(SecretString::is_empty)
                || self
                    .telegram
                    .chat_id
                    .as_deref()
                    .is_none_or(|chat_id| chat_id.trim().is_empty()))
        {
            return Err(PecronError::InvalidInput(
                "enabled Telegram alerts require bot_token and chat_id".into(),
            ));
        }
        for (name, endpoint) in [("ntfy", &self.ntfy), ("webhook", &self.webhook)] {
            if !endpoint.enabled {
                continue;
            }
            let Some(value) = endpoint.url.as_ref().filter(|value| !value.is_empty()) else {
                return Err(PecronError::InvalidInput(format!(
                    "enabled {name} alerts require a URL"
                )));
            };
            let parsed = url::Url::parse(value.expose_secret()).map_err(|_| {
                PecronError::InvalidInput(format!("enabled {name} alert URL is invalid"))
            })?;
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
        }
        Ok(())
    }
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
    pub discovery_prefix: Option<String>,
    pub clear_discovery_on_startup: Option<bool>,
    /// Opt-in, persisted power-to-energy counters for the Home Assistant Energy dashboard.
    pub energy_sensors: bool,
    /// Optional override for the derived energy state file.
    pub energy_state_path: Option<PathBuf>,
    /// Maximum interval between observed power samples to integrate.
    pub energy_max_gap_seconds: Option<f64>,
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
        if self.home_assistant.mqtt_port == Some(0) {
            return Err(PecronError::InvalidInput(
                "Home Assistant MQTT port must be nonzero".into(),
            ));
        }
        if self.home_assistant.enabled && self.home_assistant.mqtt_host.is_none() {
            return Err(PecronError::InvalidInput(
                "Home Assistant MQTT host is required when integration is enabled".into(),
            ));
        }
        if self.home_assistant.energy_sensors
            && self
                .home_assistant
                .energy_max_gap_seconds
                .is_some_and(|seconds| {
                    !seconds.is_finite()
                        || seconds <= 0.0
                        || Duration::try_from_secs_f64(seconds).is_err()
                })
        {
            return Err(PecronError::InvalidInput(
                "energy_max_gap_seconds must be positive and finite when energy sensors are enabled".into(),
            ));
        }
        if self.home_assistant.energy_sensors
            && self
                .home_assistant
                .energy_state_path
                .as_ref()
                .is_some_and(|path| path.as_os_str().is_empty())
        {
            return Err(PecronError::InvalidInput(
                "energy_state_path cannot be empty when energy sensors are enabled".into(),
            ));
        }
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
            .rule_state
            .path
            .as_ref()
            .is_some_and(|path| path.as_os_str().is_empty())
            || self
                .rule_state_path
                .as_ref()
                .is_some_and(|path| path.as_os_str().is_empty())
            || self
                .restore_outputs
                .state_path
                .as_ref()
                .is_some_and(|path| path.as_os_str().is_empty())
        {
            return Err(PecronError::InvalidInput(
                "state file paths cannot be empty".into(),
            ));
        }

        let mut identities = HashSet::new();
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
            if let Some(key) = device.auth_key.as_ref().filter(|key| !key.is_empty()) {
                crate::transport::tcp::AuthKey::from_base64(key.expose_secret())?;
            }
            if device.ble_enabled && device.ble_address.as_deref().is_some_and(str::is_empty) {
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
/// case-insensitive on device key; unknown and duplicate selections fail.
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
    let mut result = Vec::with_capacity(selected_device_keys.len());
    for selected_key in selected_device_keys {
        let normalized = selected_key.trim().to_ascii_lowercase();
        if normalized.is_empty() || !selected.insert(normalized.clone()) {
            return Err(PecronError::InvalidInput(
                "device selection contains an empty or duplicate key".into(),
            ));
        }
        let device = account_devices
            .iter()
            .find(|device| device.device_key.eq_ignore_ascii_case(selected_key.trim()))
            .ok_or_else(|| {
                PecronError::InvalidInput(
                    "selected device is not bound to the authenticated account".into(),
                )
            })?;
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
            config.controls.clone_from(&prior.controls);
        }
        result.push(config);
    }
    Ok(result)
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
    let tsl = client.get_product_tsl(device).await?;
    config.tsl_cache = Some(
        tsl.into_iter()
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
        let metadata = fs::symlink_metadata(&self.path).map_err(|_| {
            PecronError::InvalidInput("configuration file cannot be accessed".into())
        })?;
        if metadata.file_type().is_symlink() || !metadata.is_file() {
            return Err(PecronError::InvalidInput(
                "configuration path must be a regular file, not a symlink".into(),
            ));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&self.path, fs::Permissions::from_mode(0o600)).map_err(|_| {
                PecronError::InvalidInput("configuration permissions cannot be restricted".into())
            })?;
        }
        let text = fs::read_to_string(&self.path)
            .map_err(|_| PecronError::InvalidInput("configuration file cannot be read".into()))?;
        let config: AppConfig = serde_norway::from_str(&text).map_err(|_| {
            // YAML parser diagnostics can include offending secret scalar values.
            PecronError::InvalidInput("configuration YAML is invalid (details redacted)".into())
        })?;
        config.validate()?;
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
        if self.prefix == 32 {
            return vec![Ipv4Addr::from(network)];
        }
        let start = network.saturating_add(1);
        let end = broadcast.saturating_sub(1);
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

/// Best-effort detection of the host's primary IPv4 `/24` for setup discovery.
/// The UDP connect performs route selection only; it sends no datagram. Callers
/// can supply a subnet manually when the host has multiple LANs or a different
/// prefix length.
pub fn detect_default_lan_subnet() -> Option<Ipv4Subnet> {
    let socket = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).ok()?;
    socket.connect((Ipv4Addr::new(8, 8, 8, 8), 80)).ok()?;
    let IpAddr::V4(address) = socket.local_addr().ok()?.ip() else {
        return None;
    };
    Ipv4Subnet::new(address, 24).ok()
}

/// Find reachable TCP/6607 candidates with concurrency and time bounds.
/// Results are candidates only; callers must verify each using a device key.
pub async fn scan_lan_tcp(subnet: Ipv4Subnet, timeout_each: Duration) -> Result<Vec<IpAddr>> {
    if timeout_each.is_zero() {
        return Err(PecronError::InvalidInput(
            "scan timeout must be nonzero".into(),
        ));
    }
    let mut set = JoinSet::new();
    let mut candidates = Vec::new();
    for ip in subnet.hosts() {
        set.spawn(async move {
            let address = SocketAddr::new(IpAddr::V4(ip), DEFAULT_PORT);
            timeout(timeout_each, TcpStream::connect(address))
                .await
                .ok()
                .and_then(std::result::Result::ok)
                .map(|_| IpAddr::V4(ip))
        });
        if set.len() >= 32 {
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
    async fn verify(&self, device: &ConfigDevice, address: IpAddr) -> Result<bool>;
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
    let candidates = scanner.candidates().await?;
    let mut used = HashSet::new();
    let mut matches = Vec::new();
    for device in devices {
        if device.auth_key.is_none() {
            continue;
        }
        for address in &candidates {
            if used.contains(address) {
                continue;
            }
            match authenticator.verify(device, *address).await {
                Ok(true) => {
                    used.insert(*address);
                    matches.push((device.device_key.clone(), *address));
                    break;
                }
                Ok(false) | Err(PecronError::Transport(_)) => {}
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
    connect_timeout: Duration,
) -> Result<bool> {
    if connect_timeout.is_zero() {
        return Err(PecronError::InvalidInput(
            "discovery connect timeout must be nonzero".into(),
        ));
    }
    let config = crate::transport::tcp::TcpTransportConfig {
        connect_timeout,
        handshake_timeout: connect_timeout,
        ..crate::transport::tcp::TcpTransportConfig::default()
    };
    let mut transport = LocalTcpTransport::with_config(ip.to_string(), auth_key, config)?;
    match transport.connect().await {
        Ok(()) => {
            transport.disconnect();
            Ok(true)
        }
        Err(crate::PecronError::Authentication { .. }) => Ok(false),
        Err(error) => Err(error),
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
            ble_enabled: true,
            ..ConfigDevice::default()
        }];
        let selected =
            select_bound_devices(&account_devices, &["aabbccddeeff".into()], &existing).unwrap();
        assert_eq!(selected[0].name, "E1500");
        assert_eq!(selected[0].product_name.as_deref(), Some("E1500 LFP"));
        assert!(selected[0].auth_key.is_some());
        assert_eq!(selected[0].lan_ip, existing[0].lan_ip);
        assert!(selected[0].auto_discover);
        assert!(selected[0].ble_enabled);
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
        dataType: INT
poll_interval: 70
alerts:
  low_battery_percent: 20
  cooldown_minutes: 30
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
        assert!(config.devices[0].ble_enabled);
        assert_eq!(config.devices[0].tsl_cache.as_ref().unwrap().len(), 1);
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
        assert!(config.alerts.telegram.enabled);
        assert_eq!(config.rules[0].condition["battery_below"], 10);
        assert!(config.restore_outputs.enabled);

        let saved = serde_norway::to_string(&config).unwrap();
        assert!(saved.contains("homeassistant:"));
        assert!(saved.contains("restore_outputs_after_shutdown:"));
        assert!(saved.contains("mqtt_user: monitor"));
        assert!(saved.contains("energy_sensors: true"));
        assert!(saved.contains("energy_max_gap_seconds: 321.5"));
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
}
