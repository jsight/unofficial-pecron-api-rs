use std::{fs, path::PathBuf, time::Duration};

use serde_json::{Value, json};
use unofficial_pecron_api_rs::{AddonHealth, AddonOptions, ConfigStore};

fn temporary_path(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "pecron-addon-contract-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ))
}

fn supervisor_options() -> Value {
    let manifest: Value = serde_norway::from_str(
        &fs::read_to_string("config.yaml").expect("root Supervisor manifest exists"),
    )
    .expect("Supervisor manifest is valid YAML");
    let mut options = manifest["options"].clone();
    options["homeassistant"]["mqtt_host"] = json!("192.0.2.10");
    options["devices"] = json!([{
        "product_key": "synthetic-product",
        "device_key": "synthetic-device",
        "name": "Test station",
        "lan_ip": "192.0.2.11",
        "auth_key": "MDEyMzQ1Njc4OWFiY2RlZg=="
    }]);
    options
}

#[test]
fn supervisor_defaults_validate_through_the_runtime_options_parser() {
    let options = supervisor_options();
    let addon = AddonOptions::parse_json(&serde_json::to_vec(&options).unwrap()).unwrap();
    assert_eq!(addon.config().devices.len(), 1);
    assert_eq!(
        addon.config().home_assistant.mqtt_host.as_deref(),
        Some("192.0.2.10")
    );
    assert!(addon.config().home_assistant.enabled);
    assert!(!addon.config().alerts.recovery_notifications);
    assert!(!addon.config().restore_outputs.enabled);

    let schema = fs::read_to_string("config.yaml").unwrap();
    for required_runtime_contract in [
        "password: \"password?\"",
        "mqtt_password: \"password?\"",
        "auth_key: \"password?\"",
        "host_network: true",
        "host_dbus: true",
        "type: data",
        "recovery_notifications: bool",
        "rules_json: \"str?\"",
    ] {
        assert!(
            schema.contains(required_runtime_contract),
            "{required_runtime_contract}"
        );
    }

    let translations: Value = serde_norway::from_str(
        &fs::read_to_string("translations/en.yaml").expect("English app translations exist"),
    )
    .expect("Home Assistant app translations parse as YAML");
    assert_eq!(
        translations["configuration"]["devices"]["name"],
        "Pecron stations"
    );
    assert!(
        translations["configuration"]["homeassistant"]["fields"]["mqtt_tls"]["name"].is_string()
    );
    assert_eq!(
        translations["configuration"]["alerts"]["fields"]["recovery_notifications"]["name"],
        "Enable battery recovery notifications (optional extension)"
    );
    assert_eq!(
        translations["configuration"]["rules_json"]["name"],
        "Automation rules (JSON)"
    );
}

#[test]
fn managed_ble_explicit_disable_wins_over_saved_address_in_supervisor_options() {
    let manifest: Value = serde_norway::from_str(include_str!("../config.yaml")).unwrap();
    assert_eq!(manifest["schema"]["devices"][0]["ble"], "bool?");

    let mut options = supervisor_options();
    options["devices"][0]["ble_address"] = json!("AA:BB:CC:DD:EE:FF");
    let inherited = AddonOptions::parse_json(&serde_json::to_vec(&options).unwrap()).unwrap();
    assert!(inherited.config().devices[0].uses_ble());

    options["devices"][0]["ble"] = json!(false);
    let disabled = AddonOptions::parse_json(&serde_json::to_vec(&options).unwrap()).unwrap();
    assert!(!disabled.config().devices[0].uses_ble());
}

#[test]
fn supervisor_output_restore_is_opt_in_and_persists_in_private_data() {
    let mut options = supervisor_options();
    options["restore_outputs_after_shutdown"] = json!({
        "enabled": true, "shutdown_threshold_pct": 7,
        "shutdown_threshold_voltage": 43.5, "minimum_offline_seconds": 180,
        "retry_interval_seconds": 20, "retry_timeout_seconds": 240,
        "snapshot_max_age_seconds": 3600
    });
    let add_on = AddonOptions::parse_json(&serde_json::to_vec(&options).unwrap()).unwrap();
    let data = std::env::temp_dir().join(format!("pecron-restore-addon-{}", uuid::Uuid::new_v4()));
    let path = add_on.persist_private_config(&data).unwrap();
    let restored = unofficial_pecron_api_rs::ConfigStore::new(path)
        .load()
        .unwrap()
        .restore_outputs;
    assert!(restored.enabled);
    assert_eq!(restored.shutdown_threshold_pct, Some(7));
    assert_eq!(restored.shutdown_threshold_voltage, Some(43.5));
    assert_eq!(restored.minimum_offline_seconds, Some(180));
    assert_eq!(restored.retry_interval_seconds, Some(20));
    assert_eq!(restored.retry_timeout_seconds, Some(240));
    assert_eq!(restored.snapshot_max_age_seconds, Some(3600));
    assert_eq!(restored.state_path, Some(data.join("output-state.json")));
    fs::remove_dir_all(data).unwrap();

    options["restore_outputs_after_shutdown"]["state_path"] = json!("/tmp/unsupported");
    assert!(AddonOptions::parse_json(&serde_json::to_vec(&options).unwrap()).is_err());
}

#[test]
fn supervisor_json_text_catalog_and_control_overrides_are_typed_and_validated() {
    let mut options = supervisor_options();
    options["devices"][0]["tsl_cache_json"] = json!(
        r#"[{"code":"ac_switch_hm","name":"AC","data_type":"BOOL","sub_type":"RW","writable":true}]"#
    );
    options["devices"][0]["controls_json"] = json!(r#"{"ac_switch_hm":"ac_output"}"#);
    let addon = AddonOptions::parse_json(&serde_json::to_vec(&options).unwrap()).unwrap();
    assert_eq!(
        addon.config().devices[0].tsl_cache.as_ref().unwrap()[0]["code"],
        "ac_switch_hm"
    );
    assert_eq!(
        addon.config().devices[0].controls.as_ref().unwrap()["ac_switch_hm"],
        "ac_output"
    );

    options["devices"][0]["tsl_cache_json"] = json!("synthetic-secret is not JSON");
    let error = AddonOptions::parse_json(&serde_json::to_vec(&options).unwrap()).unwrap_err();
    assert!(!error.to_string().contains("synthetic-secret"));
}

#[test]
fn addon_rules_json_is_validated_and_persisted_privately() {
    let mut options = supervisor_options();
    options.as_object_mut().unwrap().remove("rules_json");
    let omitted = AddonOptions::parse_json(&serde_json::to_vec(&options).unwrap()).unwrap();
    assert!(omitted.config().rules.is_empty());

    let mut blank_options = supervisor_options();
    blank_options["rules_json"] = json!("  \n  ");
    let blank = AddonOptions::parse_json(&serde_json::to_vec(&blank_options).unwrap()).unwrap();
    assert!(blank.config().rules.is_empty());

    let rule_json = r#"[
      {
        "name": "low-battery-disable-ac",
        "device_key": "synthetic-device",
        "condition": {"battery_below": 15},
        "action": {"set_ac": false},
        "cooldown_minutes": 30
      }
    ]"#;
    let mut options = options;
    options["rules_json"] = json!(rule_json);
    let addon = AddonOptions::parse_json(&serde_json::to_vec(&options).unwrap()).unwrap();
    assert_eq!(addon.config().rules.len(), 1);
    assert_eq!(addon.config().rules[0].name, "low-battery-disable-ac");
    assert_eq!(
        serde_json::to_value(&addon.config().rules).unwrap(),
        serde_json::from_str::<Value>(rule_json).unwrap()
    );

    let root = temporary_path("rules-private");
    let config_path = addon.persist_private_config(&root).unwrap();
    let persisted = ConfigStore::new(&config_path).load().unwrap();
    assert_eq!(
        serde_json::to_value(&persisted.rules).unwrap(),
        serde_json::to_value(&addon.config().rules).unwrap()
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(&config_path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    fs::remove_dir_all(root).unwrap();

    for (rules_json, expected_error) in [
        ("synthetic-secret is not JSON", "invalid (details redacted)"),
        (
            r#"[{"name":"low","condition":{},"action":{},"secret_field":"synthetic-secret"}]"#,
            "unsupported field",
        ),
        (
            r#"[{"name":"synthetic-secret","condition":null,"action":{}}]"#,
            "invalid (details redacted)",
        ),
    ] {
        let mut invalid = supervisor_options();
        invalid["rules_json"] = json!(rules_json);
        let error = AddonOptions::parse_json(&serde_json::to_vec(&invalid).unwrap()).unwrap_err();
        assert!(error.to_string().contains(expected_error));
        assert!(!error.to_string().contains("synthetic-secret"));
    }
}

#[test]
fn addon_persists_secrets_privately_and_health_never_contains_them() {
    let root = temporary_path("private-data");
    let mut options = supervisor_options();
    options["email"] = json!("operator@example.test");
    options["password"] = json!("synthetic-account-secret");
    options["devices"][0]["auth_key"] = json!("MDEyMzQ1Njc4OWFiY2RlZg==");
    let addon = AddonOptions::parse_json(&serde_json::to_vec(&options).unwrap()).unwrap();
    let config_path = addon.persist_private_config(&root).unwrap();
    let config = ConfigStore::new(&config_path).load().unwrap();
    assert_eq!(config.email.as_deref(), Some("operator@example.test"));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(&config_path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }

    let health_path = root.join("health.json");
    AddonHealth {
        healthy: true,
        updated_at_unix_ms: 10_000,
        poll_interval_seconds: 70,
        device_count: 1,
        unavailable_count: 0,
        error_class: None,
    }
    .write_private(&health_path)
    .unwrap();
    let health_bytes = fs::read(&health_path).unwrap();
    let health_text = String::from_utf8(health_bytes.clone()).unwrap();
    assert!(!health_text.contains("synthetic-account-secret"));
    assert!(!health_text.contains("operator@example.test"));
    assert_eq!(
        AddonHealth::read_fresh(&health_path, 11_000, Duration::from_secs(2))
            .unwrap()
            .device_count,
        1
    );
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn malformed_and_unimplemented_supervisor_options_are_rejected_without_echoing_values() {
    let malformed = AddonOptions::parse_json(br#"{"password":"synthetic-secret""#).unwrap_err();
    assert!(!malformed.to_string().contains("synthetic-secret"));

    let mut options = supervisor_options();
    options["rules"] = json!([{"name": "ignored-setting", "condition": {}, "action": {}}]);
    let unsupported = AddonOptions::parse_json(&serde_json::to_vec(&options).unwrap()).unwrap_err();
    assert!(unsupported.to_string().contains("unsupported setting"));
}

#[test]
fn image_build_only_copies_runtime_inputs_and_never_the_workspace_or_options() {
    let dockerfile = fs::read_to_string("Dockerfile").unwrap();
    assert!(dockerfile.contains("COPY Cargo.toml Cargo.lock ./"));
    assert!(dockerfile.contains("COPY src ./src"));
    assert!(dockerfile.contains("--no-default-features --features ha-addon"));
    assert!(dockerfile.contains("CFLAGS_aarch64_unknown_linux_musl=\"-mno-outline-atomics\""));
    assert!(!dockerfile.contains("dbus-dev"));
    assert!(!dockerfile.contains("dbus-libs"));
    let manifest = fs::read_to_string("Cargo.toml").unwrap();
    assert!(manifest.contains("\"dep:dbus\""));
    assert!(manifest.contains("features = [\"vendored\"]"));
    assert!(!dockerfile.lines().any(|line| line.trim() == "COPY . ."));
    assert!(!dockerfile.contains("ARG PECRON_PASSWORD"));
    assert!(!dockerfile.contains("ARG MQTT_PASSWORD"));

    let dockerignore = fs::read_to_string(".dockerignore").unwrap();
    let rules: Vec<_> = dockerignore
        .lines()
        .map(str::trim)
        .filter(|rule| !rule.is_empty() && !rule.starts_with('#'))
        .collect();
    assert_eq!(
        rules,
        [
            "**",
            "!Cargo.toml",
            "!Cargo.lock",
            "!README.md",
            "!Dockerfile",
            "!Dockerfile.cli",
            "!src/",
            "!src/**",
            "!rootfs/",
            "!rootfs/**",
        ]
    );
}
