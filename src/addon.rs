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

/// Supervisor options validated before any cloud or device connection starts.
#[derive(Debug)]
pub struct AddonOptions {
    config: AppConfig,
}

impl AddonOptions {
    /// Parse Home Assistant Supervisor's JSON options without reflecting
    /// malformed input (which may contain a password) into the error.
    pub fn parse_json(bytes: &[u8]) -> Result<Self> {
        let mut value: serde_json::Value = serde_json::from_slice(bytes).map_err(|_| {
            PecronError::InvalidInput(
                "Supervisor options JSON is invalid (details redacted)".into(),
            )
        })?;
        validate_option_keys(&value)?;
        normalize_json_device_options(&mut value)?;
        let config: AppConfig = serde_json::from_value(value).map_err(|_| {
            PecronError::InvalidInput(
                "Supervisor options do not match the supported schema (details redacted)".into(),
            )
        })?;
        config.validate()?;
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
        let mqtt = &config.home_assistant;
        if mqtt
            .mqtt_host
            .as_deref()
            .is_none_or(|host| host.trim().is_empty())
        {
            return Err(PecronError::InvalidInput(
                "Home Assistant MQTT host is required".into(),
            ));
        }
        if mqtt
            .mqtt_username
            .as_ref()
            .is_some_and(|user| user.is_empty())
            || mqtt
                .mqtt_password
                .as_ref()
                .is_some_and(SecretString::is_empty)
            || mqtt.mqtt_username.is_some() != mqtt.mqtt_password.is_some()
        {
            return Err(PecronError::InvalidInput(
                "Home Assistant MQTT username and password must be configured together".into(),
            ));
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
            "devices",
            "homeassistant",
            "alerts",
        ],
    )?;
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
                "discovery_prefix",
                "clear_discovery_on_startup",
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
    /// Number of configured devices in the latest cycle.
    pub device_count: usize,
    /// Number of devices without current telemetry.
    pub unavailable_count: usize,
    /// Sanitized class for the most recent service-level error.
    pub error_class: Option<String>,
}

impl AddonHealth {
    /// Whether a health snapshot is recent enough for the container check.
    pub fn is_fresh(&self, now_unix_ms: u64, max_age: Duration) -> bool {
        self.healthy
            && now_unix_ms.saturating_sub(self.updated_at_unix_ms)
                <= max_age.as_millis().try_into().unwrap_or(u64::MAX)
    }

    /// Atomically write a private, secret-free health snapshot.
    pub fn write_private(&self, path: &Path) -> Result<()> {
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
        if !health.is_fresh(now_unix_ms, max_age) {
            return Err(PecronError::InvalidInput(
                "add-on health snapshot is stale or unhealthy".into(),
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
                "mqtt_port": 1883
            }
        })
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
        assert_eq!(loaded.rule_state.path, Some(data.join("rule-state.json")));
        assert_eq!(
            loaded.restore_outputs.state_path,
            Some(data.join("output-state.json"))
        );

        let health = AddonHealth {
            healthy: true,
            updated_at_unix_ms: 1_000,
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
