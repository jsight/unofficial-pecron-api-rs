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

    let schema = fs::read_to_string("config.yaml").unwrap();
    for required_runtime_contract in [
        "password: \"password?\"",
        "mqtt_password: \"password?\"",
        "auth_key: \"password?\"",
        "host_network: true",
        "host_dbus: true",
        "type: data",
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
    for excluded in [
        ".env",
        ".env.*",
        "options.json",
        "config.local.yaml",
        "health.json",
    ] {
        assert!(
            dockerignore.lines().any(|line| line == excluded),
            "{excluded}"
        );
    }
}
