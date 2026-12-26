//! Runtime configuration and health contracts for the optional Home
//! Assistant add-on binary.
//!
//! Supervisor options are parsed in memory and copied to an owner-only config
//! file under `/data`; this module never logs the options or their secrets.

use std::{
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use serde::{Deserialize, Serialize};

use crate::{AppConfig, ConfigStore, PecronError, Result, SecretString, TransportMode};

static HEALTH_TEMP_ID: AtomicU64 = AtomicU64::new(0);
const MIN_ADDON_POLL_INTERVAL_SECONDS: u64 = 5;
const MAX_ADDON_POLL_INTERVAL_SECONDS: u64 = 3_600;
const DEFAULT_HEALTH_POLL_INTERVAL_SECONDS: u64 = 70;
const DEFAULT_HEALTH_MAX_AGE_SECONDS: u64 = 300;
const HEALTH_CYCLE_GRACE_SECONDS: u64 = 60;

fn default_health_poll_interval_seconds() -> u64 {
    DEFAULT_HEALTH_POLL_INTERVAL_SECONDS
}

/// Supervisor options validated before any cloud or device connection starts.
#[derive(Debug)]
pub struct AddonOptions {
    config: AppConfig,
}

impl AddonOptions {
    /// Parse Home Assistant Supervisor's JSON options without reflecting
    /// malformed input (which may contain a password) into the error.
    pub fn parse_json(bytes: &[u8]) -> Result<Self> {
        Self::parse_json_inner(bytes, None)
    }

    /// Parse Supervisor runtime options, disabling and reporting invalid alert
    /// destinations without interrupting otherwise valid monitoring.
    pub fn parse_json_for_monitoring(
        bytes: &[u8],
        mut report_invalid_destination: impl FnMut(&PecronError),
    ) -> Result<Self> {
        Self::parse_json_inner(bytes, Some(&mut report_invalid_destination))
    }

    fn parse_json_inner(
        bytes: &[u8],
        report_invalid_destination: Option<&mut dyn FnMut(&PecronError)>,
    ) -> Result<Self> {
        let mut value: serde_json::Value = serde_json::from_slice(bytes).map_err(|_| {
            PecronError::InvalidInput(
                "Supervisor options JSON is invalid (details redacted)".into(),
            )
        })?;
        validate_option_keys(&value)?;
        normalize_json_device_options(&mut value)?;
        normalize_json_rule_options(&mut value)?;
        let mut config: AppConfig = serde_json::from_value(value).map_err(|_| {
            PecronError::InvalidInput(
                "Supervisor options do not match the supported schema (details redacted)".into(),
            )
        })?;
        for rule in &config.rules {
            crate::rules::validate_rule_config(rule).map_err(|_| {
                PecronError::InvalidInput(
                    "Supervisor automation rule is invalid (details redacted)".into(),
                )
            })?;
        }
        if let Some(report) = report_invalid_destination {
            config.alerts.disable_invalid_destinations(report);
        }
        config.validate()?;
        if !(MIN_ADDON_POLL_INTERVAL_SECONDS..=MAX_ADDON_POLL_INTERVAL_SECONDS)
            .contains(&config.poll_interval)
        {
            return Err(PecronError::InvalidInput(
                "Supervisor poll_interval must be between 5 and 3600 seconds".into(),
            ));
        }
        if !config.home_assistant.enabled {
            return Err(PecronError::InvalidInput(
                "Home Assistant MQTT discovery must be enabled for this add-on".into(),
            ));
        }
        if config.devices.is_empty() {
            return Err(PecronError::InvalidInput(
                "at least one Pecron device must be configured".into(),
            ));
        }
        let mqtt = &mut config.home_assistant;
        if mqtt
            .mqtt_host
            .as_deref()
            .is_none_or(|host| host.trim().is_empty())
        {
            return Err(PecronError::InvalidInput(
                "Home Assistant MQTT host is required".into(),
            ));
        }
        // Upstream only enables broker authentication with a nonempty
        // username. Avoid persisting an orphan password we will never send.
        if mqtt.mqtt_username.as_deref().is_none_or(str::is_empty) {
            mqtt.mqtt_username = None;
            mqtt.mqtt_password = None;
        }
        if requires_cloud_credentials(config.transport)
            && !(config
                .email
                .as_ref()
                .is_some_and(|email| !email.trim().is_empty())
                && config
                    .password
                    .as_ref()
                    .is_some_and(|password| !password.is_empty()))
        {
            return Err(PecronError::InvalidInput(
                "the selected transport requires Pecron cloud credentials".into(),
            ));
        }
        if matches!(config.transport, TransportMode::BleOnly)
            && config
                .devices
                .iter()
                .any(|device| device.auth_key.as_ref().is_none_or(SecretString::is_empty))
        {
            return Err(PecronError::InvalidInput(
                "BLE-only mode requires an existing local auth key for every device".into(),
            ));
        }
        Ok(Self { config })
    }

    /// Borrow the validated application configuration.
    pub fn config(&self) -> &AppConfig {
        &self.config
    }

    /// Store a private copy of runtime options and default persistent state
    /// paths below the add-on's durable data directory.
    pub fn persist_private_config(&self, data_dir: &Path) -> Result<PathBuf> {
        let mut config = self.config.clone();
        if config.home_assistant.energy_state_path.is_none() {
            config.home_assistant.energy_state_path = Some(data_dir.join("energy-state.json"));
        }
        if config.rule_state.path.is_none() && config.rule_state_path.is_none() {
            config.rule_state.path = Some(data_dir.join("rule-state.json"));
        }
        if config.restore_outputs.state_path.is_none() {
            config.restore_outputs.state_path = Some(data_dir.join("output-state.json"));
        }
        let path = data_dir.join("config.yaml");
        ConfigStore::new(&path).save(&config)?;
        Ok(path)
    }
}

fn normalize_json_device_options(value: &mut serde_json::Value) -> Result<()> {
    let Some(devices) = value
        .get_mut("devices")
        .and_then(serde_json::Value::as_array_mut)
    else {
        return Ok(());
    };
    for device in devices {
        let Some(object) = device.as_object_mut() else {
            continue;
        };
        for (option_key, config_key, expected_array) in [
            ("tsl_cache_json", "tsl_cache", true),
            ("controls_json", "controls", false),
        ] {
            let Some(encoded) = object.remove(option_key) else {
                continue;
            };
            if object.contains_key(config_key) {
                return Err(PecronError::InvalidInput(
                    "Supervisor options contain conflicting device settings".into(),
                ));
            }
            let encoded = encoded.as_str().ok_or_else(|| {
                PecronError::InvalidInput(
                    "JSON text device setting must be provided as text".into(),
                )
            })?;
            if encoded.trim().is_empty() {
                continue;
            }
            let decoded: serde_json::Value = serde_json::from_str(encoded).map_err(|_| {
                PecronError::InvalidInput(
                    "JSON text device setting is invalid (details redacted)".into(),
                )
            })?;
            if expected_array && !decoded.is_array() || !expected_array && !decoded.is_object() {
                return Err(PecronError::InvalidInput(
                    "JSON text device setting has the wrong shape".into(),
                ));
            }
            object.insert(config_key.to_owned(), decoded);
        }
    }
    Ok(())
}

fn normalize_json_rule_options(value: &mut serde_json::Value) -> Result<()> {
    let Some(object) = value.as_object_mut() else {
        return Ok(());
    };
    let Some(encoded) = object.remove("rules_json") else {
        return Ok(());
    };
    let encoded = encoded.as_str().ok_or_else(|| {
        PecronError::InvalidInput("Supervisor rules_json must be provided as text".into())
    })?;
    let rules = if encoded.trim().is_empty() {
        serde_json::Value::Array(Vec::new())
    } else {
        serde_json::from_str(encoded).map_err(|_| {
            PecronError::InvalidInput(
                "Supervisor automation rules JSON is invalid (details redacted)".into(),
            )
        })?
    };
    let rules = rules.as_array().ok_or_else(|| {
        PecronError::InvalidInput("Supervisor automation rules must be a JSON array".into())
    })?;
    const ALLOWED_RULE_FIELDS: &[&str] = &[
        "name",
        "device_key",
        "condition",
        "action",
        "cooldown_minutes",
    ];
    for rule in rules {
        let Some(fields) = rule.as_object() else {
            return Err(PecronError::InvalidInput(
                "Supervisor automation rule must be an object".into(),
            ));
        };
        if fields
            .keys()
            .any(|field| !ALLOWED_RULE_FIELDS.contains(&field.as_str()))
        {
            return Err(PecronError::InvalidInput(
                "Supervisor automation rule has an unsupported field".into(),
            ));
        }
    }
    object.insert("rules".into(), serde_json::Value::Array(rules.clone()));
    Ok(())
}

fn validate_option_keys(value: &serde_json::Value) -> Result<()> {
    fn keys(value: &serde_json::Value, allowed: &[&str]) -> Result<()> {
        let Some(object) = value.as_object() else {
            return Ok(());
        };
        if object.keys().any(|key| !allowed.contains(&key.as_str())) {
            return Err(PecronError::InvalidInput(
                "Supervisor options contain an unsupported setting".into(),
            ));
        }
        Ok(())
    }

    keys(
        value,
        &[
            "email",
            "password",
            "region",
            "transport",
            "poll_interval",
            "cloud_retry_interval",
            "mqtt_reconnect_interval",
            "high_frequency_warmup_seconds",
            "high_freq_warmup_seconds",
            "devices",
            "rules_json",
            "restore_outputs_after_shutdown",
            "homeassistant",
            "alerts",
        ],
    )?;
    if let Some(restore) = value.get("restore_outputs_after_shutdown") {
        keys(
            restore,
            &[
                "enabled",
                "shutdown_threshold_pct",
                "shutdown_threshold_voltage",
                "minimum_offline_seconds",
                "retry_interval_seconds",
                "retry_timeout_seconds",
                "snapshot_max_age_seconds",
            ],
        )?;
    }
    if let Some(devices) = value.get("devices").and_then(serde_json::Value::as_array) {
        for device in devices {
            keys(
                device,
                &[
                    "product_key",
                    "device_key",
                    "name",
                    "product_name",
                    "model",
                    "auth_key",
                    "lan_ip",
                    "ble_address",
                    "ble",
                    "tsl_cache_json",
                    "controls_json",
                    "tsl_cache",
                    "controls",
                ],
            )?;
        }
    }
    if let Some(homeassistant) = value.get("homeassistant") {
        keys(
            homeassistant,
            &[
                "enabled",
                "mqtt_host",
                "mqtt_port",
                "mqtt_tls",
                "mqtt_user",
                "mqtt_username",
                "mqtt_password",
                "retry_interval",
                "discovery_prefix",
                "clear_discovery_on_startup",
                "stale_after_seconds",
                "energy_sensors",
                "energy_state_path",
                "energy_max_gap_seconds",
            ],
        )?;
    }
    if let Some(alerts) = value.get("alerts") {
        keys(
            alerts,
            &[
                "low_battery_percent",
                "cooldown_minutes",
                "recovery_notifications",
                "telegram",
                "ntfy",
                "webhook",
            ],
        )?;
        if let Some(telegram) = alerts.get("telegram") {
            keys(telegram, &["enabled", "bot_token", "chat_id"])?;
        }
        for channel in ["ntfy", "webhook"] {
            if let Some(endpoint) = alerts.get(channel) {
                keys(endpoint, &["enabled", "url"])?;
            }
        }
    }
    Ok(())
}

fn requires_cloud_credentials(mode: TransportMode) -> bool {
    matches!(
        mode,
        TransportMode::CloudOnly | TransportMode::RestOnly | TransportMode::MqttOnly
    )
}

/// Secret-free state written for the container's healthcheck and log report.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AddonHealth {
    /// Whether a monitor cycle completed successfully.
    pub healthy: bool,
    /// Milliseconds since the Unix epoch when the cycle completed.
    pub updated_at_unix_ms: u64,
    /// Validated Supervisor cadence used for this managed monitor runtime.
    /// Older health snapshots without this field use the 70-second default.
    #[serde(default = "default_health_poll_interval_seconds")]
    pub poll_interval_seconds: u64,
    /// Number of configured devices in the latest cycle.
    pub device_count: usize,
    /// Number of devices without current telemetry.
    pub unavailable_count: usize,
    /// Sanitized class for the most recent service-level error.
    pub error_class: Option<String>,
}

impl AddonHealth {
    /// Default healthcheck age bound: at least five minutes, or one configured
    /// poll interval plus a bounded minute for completing/scheduling the next
    /// monitor cycle, whichever is longer.
    pub fn default_health_max_age(&self) -> Duration {
        Duration::from_secs(
            self.poll_interval_seconds
                .saturating_add(HEALTH_CYCLE_GRACE_SECONDS)
                .max(DEFAULT_HEALTH_MAX_AGE_SECONDS),
        )
    }

    /// Whether a health snapshot is recent enough for the container check.
    pub fn is_fresh(&self, now_unix_ms: u64, max_age: Duration) -> bool {
        let Some(age_ms) = now_unix_ms.checked_sub(self.updated_at_unix_ms) else {
            return false;
        };
        self.healthy && age_ms <= max_age.as_millis().try_into().unwrap_or(u64::MAX)
    }

    /// Atomically write a private, secret-free health snapshot.
    pub fn write_private(&self, path: &Path) -> Result<()> {
        if !(MIN_ADDON_POLL_INTERVAL_SECONDS..=MAX_ADDON_POLL_INTERVAL_SECONDS)
            .contains(&self.poll_interval_seconds)
        {
            return Err(PecronError::InvalidInput(
                "health snapshot poll interval is invalid".into(),
            ));
        }
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        fs::create_dir_all(parent).map_err(|_| {
            PecronError::InvalidInput("health data directory cannot be created".into())
        })?;
        if fs::symlink_metadata(path).is_ok_and(|metadata| metadata.file_type().is_symlink()) {
            return Err(PecronError::InvalidInput(
                "health path must not be a symlink".into(),
            ));
        }
        let id = HEALTH_TEMP_ID.fetch_add(1, Ordering::Relaxed);
        let file_name = path.file_name().unwrap_or_default().to_string_lossy();
        let temporary =
            path.with_file_name(format!(".{file_name}.{}.{}.tmp", std::process::id(), id));
        let bytes = serde_json::to_vec(self)?;
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let result = (|| {
            let mut file = options.open(&temporary).map_err(|_| {
                PecronError::InvalidInput("health snapshot cannot be created".into())
            })?;
            file.write_all(&bytes).map_err(|_| {
                PecronError::InvalidInput("health snapshot cannot be written".into())
            })?;
            file.sync_all().map_err(|_| {
                PecronError::InvalidInput("health snapshot cannot be synced".into())
            })?;
            drop(file);
            fs::rename(&temporary, path).map_err(|_| {
                PecronError::InvalidInput("health snapshot cannot be replaced".into())
            })?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(path, fs::Permissions::from_mode(0o600)).map_err(|_| {
                    PecronError::InvalidInput("health permissions cannot be restricted".into())
                })?;
            }
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(temporary);
        }
        result
    }

    /// Load health state and reject missing, invalid, symlink, or stale files.
    pub fn read_fresh(path: &Path, now_unix_ms: u64, max_age: Duration) -> Result<Self> {
        let health = Self::read_private(path)?;
        if !health.is_fresh(now_unix_ms, max_age) {
            return Err(PecronError::InvalidInput(
                "add-on health snapshot is stale or unhealthy".into(),
            ));
        }
        Ok(health)
    }

    /// Apply the executable healthcheck's cadence-aware default, or its
    /// explicit positive max-age override, to a persisted heartbeat.
    pub fn read_fresh_for_healthcheck(
        path: &Path,
        now_unix_ms: u64,
        max_age_override: Option<Duration>,
    ) -> Result<Self> {
        let health = Self::read_private(path)?;
        let max_age = max_age_override.unwrap_or_else(|| health.default_health_max_age());
        if !health.is_fresh(now_unix_ms, max_age) {
            return Err(PecronError::InvalidInput(
                "add-on health snapshot is stale or unhealthy".into(),
            ));
        }
        Ok(health)
    }

    fn read_private(path: &Path) -> Result<Self> {
        let metadata = fs::symlink_metadata(path)
            .map_err(|_| PecronError::InvalidInput("health snapshot is unavailable".into()))?;
        if metadata.file_type().is_symlink() || !metadata.is_file() {
            return Err(PecronError::InvalidInput(
                "health snapshot must be a regular file".into(),
            ));
        }
        let health: Self = serde_json::from_slice(
            &fs::read(path)
                .map_err(|_| PecronError::InvalidInput("health snapshot cannot be read".into()))?,
        )
        .map_err(|_| PecronError::InvalidInput("health snapshot is invalid".into()))?;
        if !(MIN_ADDON_POLL_INTERVAL_SECONDS..=MAX_ADDON_POLL_INTERVAL_SECONDS)
            .contains(&health.poll_interval_seconds)
        {
            return Err(PecronError::InvalidInput(
                "health snapshot poll interval is invalid".into(),
            ));
        }
        Ok(health)
    }
}

#[cfg(test)]
mod tests {
    use std::{fs, time::Duration};

    use serde_json::json;

    use super::{AddonHealth, AddonOptions};
    use crate::{ConfigStore, PecronError};

    fn local_options() -> serde_json::Value {
        json!({
            "region": "na",
            "transport": "local_only",
            "poll_interval": 5,
            "devices": [{
                "product_key": "P1",
                "device_key": "D1",
                "name": "Garage",
                "auth_key": "MDEyMzQ1Njc4OWFiY2RlZg==",
                "tsl_cache": [{
                    "code": "ac_switch_hm",
                    "name": "AC",
                    "data_type": "BOOL",
                    "sub_type": "RW",
                    "writable": true
                }]
            }],
            "homeassistant": {
                "enabled": true,
                "mqtt_host": "core-mosquitto",
                "mqtt_port": 1883,
                "stale_after_seconds": 600
            }
        })
    }

    #[test]
    fn home_assistant_mqtt_reconnect_validates_supervisor_option_and_defaults() {
        let mut options = local_options();
        let interval = |options: &serde_json::Value| {
            let parsed = AddonOptions::parse_json(&serde_json::to_vec(options).unwrap())?;
            crate::HomeAssistantMqttConfig::from_app_config(&parsed.config().home_assistant)
                .map(|config| config.retry_interval)
        };
        assert_eq!(interval(&options).unwrap(), Duration::from_secs(60));
        options["homeassistant"]["retry_interval"] = json!(47);
        assert_eq!(interval(&options).unwrap(), Duration::from_secs(47));
        options["homeassistant"]["retry_interval"] = json!(0);
        assert!(
            interval(&options)
                .unwrap_err()
                .to_string()
                .contains("retry_interval")
        );
        options["homeassistant"]["retry_interval"] = json!(-1);
        assert!(interval(&options).is_err());
    }

    #[tokio::test]
    async fn managed_invalid_alert_channel_does_not_disable_monitor_or_valid_channels_addon() {
        use std::sync::{Arc, Mutex};

        use crate::{
            AlertChannel, AlertConfig, AlertDeliveryError, AlertManager, AlertNotification,
            AlertSender,
        };

        #[derive(Default)]
        struct RecordingSender(Mutex<Vec<AlertChannel>>);

        #[async_trait::async_trait]
        impl AlertSender for RecordingSender {
            async fn send(
                &self,
                _config: &AlertConfig,
                channel: AlertChannel,
                _notification: &AlertNotification,
            ) -> Result<(), AlertDeliveryError> {
                self.0.lock().unwrap().push(channel);
                Ok(())
            }
        }

        let valid_endpoint = json!({"enabled":true, "url":"https://alerts.example.invalid/valid"});
        let cases = [
            (
                json!({
                    "telegram":{"enabled":true,"bot_token":"private-bot-token"},
                    "ntfy":{"enabled":true},
                    "webhook":valid_endpoint,
                }),
                vec!["Telegram", "ntfy"],
                AlertChannel::Webhook,
            ),
            (
                json!({
                    "telegram":{"enabled":true,"chat_id":"2000"},
                    "ntfy":valid_endpoint,
                    "webhook":{"enabled":true},
                }),
                vec!["Telegram", "webhook"],
                AlertChannel::Ntfy,
            ),
            (
                json!({
                    "telegram":{"enabled":true,"bot_token":"private-bot-token","chat_id":"2000"},
                    "ntfy":{"enabled":true,"url":"ftp://alerts.example.invalid/private-url"},
                    "webhook":{"enabled":true,"url":"https://operator:private-url@alerts.example.invalid/"},
                }),
                vec!["ntfy", "webhook"],
                AlertChannel::Telegram,
            ),
        ];
        for (alert_options, channels_reported, expected_channel) in cases {
            let mut options = local_options();
            options["alerts"] = alert_options;
            let bytes = serde_json::to_vec(&options).unwrap();
            assert!(AddonOptions::parse_json(&bytes).is_err());
            let mut warnings = Vec::new();
            let addon = AddonOptions::parse_json_for_monitoring(&bytes, |error| {
                warnings.push(error.to_string());
            })
            .unwrap();
            assert_eq!(addon.config().devices.len(), 1);
            assert_eq!(warnings.len(), channels_reported.len());
            for (warning, channel) in warnings.iter().zip(channels_reported) {
                assert!(warning.contains(channel));
                assert!(!warning.contains("private-"));
                assert!(!warning.contains("alerts.example.invalid"));
            }
            let directory =
                std::env::temp_dir().join(format!("pecron-addon-alerts-{}", uuid::Uuid::new_v4()));
            let path = addon.persist_private_config(&directory).unwrap();
            let mut config = ConfigStore::new(path).load().unwrap();
            fs::remove_dir_all(directory).unwrap();
            config.alerts.cooldown_minutes = Some(1);
            let delivery = Arc::new(RecordingSender::default());
            let mut manager = AlertManager::with_sender(config.alerts, delivery.clone()).unwrap();
            for (time, expected) in [(10_000.0, true), (10_060.0, false), (10_061.0, true)] {
                let report = manager
                    .observe_at("D1", None, 10.0, Some(51.2), Some(0), time)
                    .await
                    .unwrap();
                assert_eq!(report.notification.is_some(), expected);
            }
            assert_eq!(
                *delivery.0.lock().unwrap(),
                [expected_channel, expected_channel]
            );

            options["alerts"]["low_battery_percent"] = json!(101);
            let bytes = serde_json::to_vec(&options).unwrap();
            assert!(AddonOptions::parse_json_for_monitoring(&bytes, |_| {}).is_err());
        }
    }

    #[test]
    fn addon_options_accept_local_mode_and_reject_missing_service_prerequisites() {
        let bytes = serde_json::to_vec(&local_options()).unwrap();
        assert!(AddonOptions::parse_json(&bytes).is_ok());

        let mut options = local_options();
        options["homeassistant"]["enabled"] = json!(false);
        assert!(AddonOptions::parse_json(&serde_json::to_vec(&options).unwrap()).is_err());

        let mut options = local_options();
        options["devices"] = json!([]);
        assert!(AddonOptions::parse_json(&serde_json::to_vec(&options).unwrap()).is_err());

        let mut options = local_options();
        options["homeassistant"]["mqtt_password"] = json!("orphan-password");
        let parsed = AddonOptions::parse_json(&serde_json::to_vec(&options).unwrap()).unwrap();
        assert!(parsed.config().home_assistant.mqtt_username.is_none());
        assert!(parsed.config().home_assistant.mqtt_password.is_none());
    }

    #[test]
    fn addon_cloud_recovery_interval_is_configurable() {
        let mut options = local_options();
        let defaults = AddonOptions::parse_json(&serde_json::to_vec(&options).unwrap()).unwrap();
        assert_eq!(defaults.config().cloud_retry_interval, 300);

        for seconds in [0, 600] {
            options["cloud_retry_interval"] = json!(seconds);
            let parsed = AddonOptions::parse_json(&serde_json::to_vec(&options).unwrap()).unwrap();
            assert_eq!(parsed.config().cloud_retry_interval, seconds);
        }
    }

    #[test]
    fn mqtt_connack_rebuild_honors_configured_boundary_in_supervisor_options() {
        let mut options = local_options();
        let defaults = AddonOptions::parse_json(&serde_json::to_vec(&options).unwrap()).unwrap();
        assert_eq!(defaults.config().mqtt_reconnect_interval, 60);
        for seconds in [0, 7, 120] {
            options["mqtt_reconnect_interval"] = json!(seconds);
            let parsed = AddonOptions::parse_json(&serde_json::to_vec(&options).unwrap()).unwrap();
            assert_eq!(parsed.config().mqtt_reconnect_interval, seconds);
        }
    }

    #[test]
    fn addon_reporting_warmup_cleans_up_before_cloud_shutdown_options_validate() {
        let mut options = local_options();
        let parse = |options: &serde_json::Value| {
            AddonOptions::parse_json(&serde_json::to_vec(options).unwrap())
        };
        assert_eq!(
            parse(&options)
                .unwrap()
                .config()
                .high_frequency_warmup_seconds,
            60
        );
        for seconds in [0, 45, 3_600] {
            options["high_frequency_warmup_seconds"] = json!(seconds);
            assert_eq!(
                parse(&options)
                    .unwrap()
                    .config()
                    .high_frequency_warmup_seconds,
                seconds
            );
        }
        options["high_frequency_warmup_seconds"] = json!(3_601);
        assert!(parse(&options).is_err());
        options["high_freq_warmup_seconds"] = json!(0);
        assert!(parse(&options).is_err());
        options
            .as_object_mut()
            .unwrap()
            .remove("high_frequency_warmup_seconds");
        assert_eq!(
            parse(&options)
                .unwrap()
                .config()
                .high_frequency_warmup_seconds,
            0
        );
    }

    #[test]
    fn addon_poll_interval_matches_the_supervisor_schema_bounds() {
        let mut options = local_options();
        options["poll_interval"] = json!(5);
        assert!(AddonOptions::parse_json(&serde_json::to_vec(&options).unwrap()).is_ok());

        options["poll_interval"] = json!(3_600);
        assert!(AddonOptions::parse_json(&serde_json::to_vec(&options).unwrap()).is_ok());

        options["poll_interval"] = json!(4);
        assert!(AddonOptions::parse_json(&serde_json::to_vec(&options).unwrap()).is_err());

        options["poll_interval"] = json!(3_601);
        assert!(AddonOptions::parse_json(&serde_json::to_vec(&options).unwrap()).is_err());
    }

    #[test]
    fn addon_options_require_credentials_only_for_cloud_only_modes() {
        let mut options = local_options();
        options["transport"] = json!("rest_only");
        options["poll_interval"] = json!(70);
        let error = AddonOptions::parse_json(&serde_json::to_vec(&options).unwrap()).unwrap_err();
        assert!(
            matches!(error, PecronError::InvalidInput(message) if message.contains("cloud credentials"))
        );

        options["email"] = json!("operator@example.test");
        options["password"] = json!("password-secret");
        let addon = AddonOptions::parse_json(&serde_json::to_vec(&options).unwrap()).unwrap();
        assert!(!format!("{addon:?}").contains("password-secret"));
    }

    #[test]
    fn private_config_and_health_files_stay_under_the_data_dir() {
        let data = std::env::temp_dir().join(format!("pecron-addon-unit-{}", std::process::id()));
        let _ = fs::remove_dir_all(&data);
        let addon =
            AddonOptions::parse_json(&serde_json::to_vec(&local_options()).unwrap()).unwrap();
        let config_path = addon.persist_private_config(&data).unwrap();
        let loaded = ConfigStore::new(&config_path).load().unwrap();
        assert_eq!(
            loaded.home_assistant.energy_state_path,
            Some(data.join("energy-state.json"))
        );
        assert_eq!(loaded.home_assistant.stale_after_seconds, Some(600.0));
        assert_eq!(loaded.rule_state.path, Some(data.join("rule-state.json")));
        assert_eq!(
            loaded.restore_outputs.state_path,
            Some(data.join("output-state.json"))
        );

        let health = AddonHealth {
            healthy: true,
            updated_at_unix_ms: 1_000,
            poll_interval_seconds: 5,
            device_count: 1,
            unavailable_count: 0,
            error_class: None,
        };
        let health_path = data.join("health.json");
        health.write_private(&health_path).unwrap();
        assert!(AddonHealth::read_fresh(&health_path, 2_000, Duration::from_secs(2)).is_ok());
        assert!(AddonHealth::read_fresh(&health_path, 5_000, Duration::from_secs(2)).is_err());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&health_path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        fs::remove_dir_all(data).unwrap();
    }
}
