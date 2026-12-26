use std::{
    fs,
    path::PathBuf,
    process::{Command, Output},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use async_trait::async_trait;
use serde_json::json;
use unofficial_pecron_api_rs::{
    AppConfig, BackendWrite, ConfigDevice, ConfigStore, ControlBackend, ControlRouter,
    ControlVerification, Device, DeviceStatus, DeviceTelemetry, ManagedRuleRuntime, MonitorQuality,
    MonitorSnapshot, PropertyValue, Result, RoutedRuleExecutor, RuleConfig, RuleDevice,
    SecretString, TransportKind, TransportMode, TslProperty,
};

static TEMP_ID: AtomicU64 = AtomicU64::new(0);

struct TempConfig {
    directory: PathBuf,
    path: PathBuf,
}

impl TempConfig {
    fn new() -> Self {
        let directory = std::env::temp_dir().join(format!(
            "pecron-cli-contract-{}-{}",
            std::process::id(),
            TEMP_ID.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&directory).unwrap();
        let path = directory.join("config.yaml");
        Self { directory, path }
    }

    fn save(&self, config: &AppConfig) {
        ConfigStore::new(&self.path).save(config).unwrap();
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pecron"));
        command.arg("--config").arg(&self.path);
        command
    }

    fn hardware_validator(&self, config_json: &str) -> Command {
        fs::write(&self.path, config_json).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_pecron-validate-hardware"));
        command
            .env("PECRON_HARDWARE_CONFIG", &self.path)
            .env_remove("PECRON_HARDWARE_JSON");
        command
    }

    fn hardware_validator_with_missing_file(&self) -> Command {
        let missing = self.directory.join("missing-hardware.json");
        let mut command = Command::new(env!("CARGO_BIN_EXE_pecron-validate-hardware"));
        command
            .env("PECRON_HARDWARE_CONFIG", missing)
            .env_remove("PECRON_HARDWARE_JSON");
        command
    }

    fn hardware_validator_with_unreadable_path(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pecron-validate-hardware"));
        command
            .env("PECRON_HARDWARE_CONFIG", &self.directory)
            .env_remove("PECRON_HARDWARE_JSON");
        command
    }

    fn hardware_validator_with_empty_path_override(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pecron-validate-hardware"));
        command
            .env("PECRON_HARDWARE_CONFIG", "")
            .env_remove("PECRON_HARDWARE_JSON");
        command
    }
}

impl Drop for TempConfig {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.directory);
    }
}

fn run(command: &mut Command) -> Output {
    command.output().unwrap()
}

#[test]
fn help_and_shell_completion_expose_the_operator_surface() {
    let help = run(Command::new(env!("CARGO_BIN_EXE_pecron")).arg("--help"));
    assert!(help.status.success());
    let help = String::from_utf8(help.stdout).unwrap();
    for command in [
        "status",
        "monitor",
        "setup",
        "config",
        "diagnose",
        "controls",
        "set",
        "probe",
        "completion",
    ] {
        assert!(help.contains(command), "missing {command} in --help");
    }
    #[cfg(feature = "tui")]
    assert!(help.contains("tui"), "missing optional TUI in --help");

    let completion = run(Command::new(env!("CARGO_BIN_EXE_pecron")).args(["completion", "fish"]));
    assert!(completion.status.success());
    let completion = String::from_utf8(completion.stdout).unwrap();
    assert!(completion.contains("pecron"));
    assert!(completion.contains("diagnose"));
    assert!(completion.contains("-l yes"));
    #[cfg(feature = "tui")]
    assert!(completion.contains(" tui "));
}

#[cfg(feature = "tui")]
#[test]
fn tui_help_exposes_refresh_override_without_starting_a_connection() {
    let output = run(Command::new(env!("CARGO_BIN_EXE_pecron")).args(["tui", "--help"]));
    assert!(output.status.success());
    let help = String::from_utf8(output.stdout).unwrap();
    assert!(help.contains("refresh-seconds"));
    assert!(help.contains("configured monitor refresh cadence"));
}

#[test]
fn interactive_setup_does_not_wait_for_prompts_on_nonterminal_stdin() {
    let temp = TempConfig::new();
    let output = run(temp.command().arg("setup"));
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("setup prompts require a terminal"));
}

#[test]
fn config_commands_validate_cached_local_tsl_and_redact_secrets() {
    let temp = TempConfig::new();
    let mut config = AppConfig {
        email: Some("operator@example.test".into()),
        password: Some(SecretString::new("cloud-password-should-not-print")),
        transport: TransportMode::LocalOnly,
        ..AppConfig::default()
    };
    config.devices.push(ConfigDevice {
        product_key: "PRODUCT".into(),
        device_key: "DEVICE-1".into(),
        name: "Garage station".into(),
        auth_key: Some(SecretString::new("MDEyMzQ1Njc4OWFiY2RlZg==")),
        tsl_cache: Some(vec![json!({
            "code": "ac_switch_hm",
            "name": "AC output",
            "data_type": "BOOL",
            "sub_type": "RW",
            "writable": true
        })]),
        ..ConfigDevice::default()
    });
    config.alerts.telegram.bot_token = Some(SecretString::new("telegram-token-should-not-print"));
    temp.save(&config);

    let validate = run(temp.command().args(["config", "validate"]));
    assert!(
        validate.status.success(),
        "{}",
        String::from_utf8_lossy(&validate.stderr)
    );

    let show = run(temp.command().args(["--json", "config", "show"]));
    assert!(show.status.success());
    let rendered = String::from_utf8(show.stdout).unwrap();
    for secret in [
        "cloud-password-should-not-print",
        "MDEyMzQ1Njc4OWFiY2RlZg==",
        "telegram-token-should-not-print",
    ] {
        assert!(!rendered.contains(secret));
    }
    assert!(rendered.contains("[REDACTED]"));

    let tsl = run(temp.command().args(["--json", "tsl", "--writable"]));
    assert!(
        tsl.status.success(),
        "{}",
        String::from_utf8_lossy(&tsl.stderr)
    );
    let tsl: serde_json::Value = serde_json::from_slice(&tsl.stdout).unwrap();
    assert_eq!(tsl[0]["device"], "Garage station");
    assert_eq!(tsl[0]["properties"][0]["code"], "ac_switch_hm");

    let controls = run(temp.command().args(["--json", "controls"]));
    assert!(controls.status.success());
    let controls: serde_json::Value = serde_json::from_slice(&controls.stdout).unwrap();
    assert_eq!(controls[0]["writable_count"], 1);

    // Exercise the real diagnostic subprocess without allowing the LocalOnly
    // config's missing LAN address to trigger host-subnet discovery. This test
    // checks serialized configuration/redaction, not transport discovery.
    let diagnose = run(temp
        .command()
        .args(["--mode", "ble", "--no-ble", "--json", "diagnose"]));
    assert!(diagnose.status.success());
    let diagnose_text = String::from_utf8(diagnose.stdout).unwrap();
    assert!(!diagnose_text.contains("MDEyMzQ1Njc4OWFiY2RlZg=="));
    let diagnose: serde_json::Value = serde_json::from_str(&diagnose_text).unwrap();
    assert_eq!(diagnose["devices"][0]["local_auth_key_configured"], true);
    assert_eq!(diagnose["devices"][0]["lan_ip_configured"], false);
}

#[test]
fn hardware_config_validator_lists_every_entry_with_redacted_secrets_and_count() {
    let temp = TempConfig::new();
    let input = r#"[
      {"device_key":"Z-DEVICE","auth_key":"AAECAwQFBgcICQoLDA0ODw==","lan_ip":"192.168.1.61","model":"E300LFP","product_key":"prod-5519","controls":{"ac_output":{"id":321,"type":"bool"},"auth_key":"nested-auth-secret","nested":{"product_key":"nested-product-secret"},"credential_note":"AAECAwQFBgcICQoLDA0ODw==","operator_note":"prod-5519","other_device_auth":"AQECAwQFBgcICQoLDA0ODw==","other_device_product":"second-product-secret","embedded_json":"{\"note\":\"\\u0041AECAwQFBgcICQoLDA0ODw==\"}","AAECAwQFBgcICQoLDA0ODw==":"credential-key-field","prod-5519":"credential-product-field","[REDACTED]":"literal-marker"}},
      {"device_key":"A-DEVICE","auth_key":"AQECAwQFBgcICQoLDA0ODw==","lan_ip":"192.168.1.62","model":"E1500LFP","product_key":"second-product-secret"}
    ]"#;
    let output = run(&mut temp.hardware_validator(input));
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let stdout = String::from_utf8(output.stdout).unwrap();
    let (json_output, summary) = stdout.split_once("\n\nValidated ").unwrap();
    let devices: serde_json::Value = serde_json::from_str(json_output).unwrap();
    assert_eq!(devices.as_array().unwrap().len(), 2);
    assert_eq!(devices[0]["device_key"], "Z-DEVICE");
    assert_eq!(devices[0]["auth_key"], "[REDACTED]");
    assert_eq!(devices[0]["product_key"], "[REDACTED]");
    assert_eq!(devices[0]["controls"]["ac_output"]["id"], 321);
    assert_eq!(devices[0]["controls"]["auth_key"], "[REDACTED]");
    assert_eq!(
        devices[0]["controls"]["nested"]["product_key"],
        "[REDACTED]"
    );
    assert_eq!(devices[0]["controls"]["credential_note"], "[REDACTED]");
    assert_eq!(devices[0]["controls"]["operator_note"], "[REDACTED]");
    assert_eq!(devices[0]["controls"]["other_device_auth"], "[REDACTED]");
    assert_eq!(devices[0]["controls"]["other_device_product"], "[REDACTED]");
    let control_values = devices[0]["controls"].as_object().unwrap();
    assert_eq!(
        control_values.len(),
        11,
        "redacting keys must not drop metadata"
    );
    for expected in [
        "credential-key-field",
        "credential-product-field",
        "literal-marker",
    ] {
        assert!(
            control_values.values().any(|value| value == expected),
            "expected to retain metadata value {expected:?}: {control_values:#?}"
        );
    }
    let embedded: serde_json::Value =
        serde_json::from_str(devices[0]["controls"]["embedded_json"].as_str().unwrap()).unwrap();
    assert_eq!(embedded["note"], "[REDACTED]");
    assert_eq!(devices[1]["device_key"], "A-DEVICE");
    assert_eq!(devices[1]["lan_ip"], "192.168.1.62");
    assert!(summary.starts_with("2 hardware device configuration(s)."));
    for secret in [
        "AAECAwQFBgcICQoLDA0ODw==",
        "AQECAwQFBgcICQoLDA0ODw==",
        "prod-5519",
        "nested-auth-secret",
        "nested-product-secret",
        "second-product-secret",
    ] {
        assert!(!stdout.contains(secret));
        assert!(!String::from_utf8_lossy(&output.stderr).contains(secret));
    }

    let selected = run(temp.hardware_validator(input).arg("Z-DEVICE"));
    assert!(selected.status.success());
    let selected_stdout = String::from_utf8(selected.stdout).unwrap();
    assert!(selected_stdout.contains("1 hardware device configuration(s)."));
    assert!(!selected_stdout.contains("AQECAwQFBgcICQoLDA0ODw=="));
    assert!(!selected_stdout.contains("second-product-secret"));

    let disabled_secrets = r#"{"devices":[
      {"enabled":true,"device_key":"ACTIVE","model":"E300LFP","auth_key_base64":"AAECAwQFBgcICQoLDA0ODw==","lan_ip":"192.168.1.61","controls":{"disabled_auth":"disabled-auth-secret","disabled_product":"disabled-product-secret"}},
      {"enabled":false,"device_key":"DISABLED","auth_key_base64":"  disabled-auth-secret  ","product_key":"  disabled-product-secret  "}
    ]}"#;
    let disabled = run(temp.hardware_validator(disabled_secrets).arg("ACTIVE"));
    assert!(disabled.status.success());
    let disabled_stdout = String::from_utf8(disabled.stdout).unwrap();
    assert!(!disabled_stdout.contains("disabled-auth-secret"));
    assert!(!disabled_stdout.contains("disabled-product-secret"));
    let disabled_output: serde_json::Value =
        serde_json::from_str(disabled_stdout.split("\n\nValidated ").next().unwrap()).unwrap();
    assert_eq!(
        disabled_output[0]["controls"]["disabled_auth"],
        "[REDACTED]"
    );
    assert_eq!(
        disabled_output[0]["controls"]["disabled_product"],
        "[REDACTED]"
    );
}

#[test]
fn hardware_config_validator_filters_exact_device_keys_and_reports_sorted_no_match() {
    let temp = TempConfig::new();
    let input = r#"{"devices":[
      {"enabled":true,"device_key":"Z-DEVICE","auth_key_base64":"AAECAwQFBgcICQoLDA0ODw==","lan_ip":"192.168.1.61","model":"E300LFP"},
      {"enabled":true,"device_key":"A-DEVICE","auth_key_base64":"AQECAwQFBgcICQoLDA0ODw==","ble_address":"AA:BB:CC:DD:EE:FF","model":"E1500LFP"}
    ]}"#;
    let output = run(temp.hardware_validator(input).arg("A-DEVICE"));
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    let (json_output, summary) = stdout.split_once("\n\nValidated ").unwrap();
    let devices: serde_json::Value = serde_json::from_str(json_output).unwrap();
    assert_eq!(devices.as_array().unwrap().len(), 1);
    assert_eq!(devices[0]["device_key"], "A-DEVICE");
    assert!(summary.starts_with("1 hardware device configuration(s)."));

    let dash_leading_key = r#"[{"device_key":"-DEVICE","auth_key":"AAECAwQFBgcICQoLDA0ODw==","lan_ip":"192.168.1.61","model":"E300LFP"}]"#;
    let output = run(temp.hardware_validator(dash_leading_key).arg("-DEVICE"));
    assert!(output.status.success());
    assert!(
        String::from_utf8(output.stdout)
            .unwrap()
            .contains("\"device_key\": \"-DEVICE\"")
    );

    let output = run(temp.hardware_validator(input).args(["z-device", "E300LFP"]));
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        "No configured devices matched: E300LFP, z-device\n"
    );
    assert!(output.stderr.is_empty());

    let credential_filter = run(temp
        .hardware_validator(input)
        .arg("AQECAwQFBgcICQoLDA0ODw=="));
    assert_eq!(credential_filter.status.code(), Some(1));
    assert_eq!(
        String::from_utf8(credential_filter.stdout).unwrap(),
        "No configured devices matched: [REDACTED]\n"
    );

    let config_with_unselected_invalid_row = r#"[
      {"device_key":"A-DEVICE","auth_key":"AAECAwQFBgcICQoLDA0ODw==","lan_ip":"192.168.1.61","model":"E300LFP"},
      {"device_key":"Z-DEVICE","auth_key":"must-stay-private"}
    ]"#;
    let output = run(temp
        .hardware_validator(config_with_unselected_invalid_row)
        .arg("A-DEVICE"));
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("invalid hardware test configuration"));
    assert!(!stderr.contains("must-stay-private"));
}

#[test]
fn hardware_config_validator_errors_are_clear_and_never_echo_auth_material() {
    let temp = TempConfig::new();
    let missing = run(&mut temp.hardware_validator_with_missing_file());
    assert_eq!(missing.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&missing.stderr).contains("could not read hardware test config")
    );

    let unreadable = run(&mut temp.hardware_validator_with_unreadable_path());
    assert_eq!(unreadable.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&unreadable.stderr).contains("could not read hardware test config")
    );

    let empty_path = run(&mut temp.hardware_validator_with_empty_path_override());
    assert_eq!(empty_path.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&empty_path.stderr)
            .contains("PECRON_HARDWARE_CONFIG must not be empty")
    );

    let malformed = r#"[{"device_key":"E3800-DEVICE","auth_key":"secret-auth-validator"}]"#;
    let invalid = run(&mut temp.hardware_validator(malformed));
    assert_eq!(invalid.status.code(), Some(1));
    let stderr = String::from_utf8(invalid.stderr).unwrap();
    assert!(stderr.contains("invalid hardware test configuration"));
    assert!(!stderr.contains("secret-auth-validator"));
    assert!(!String::from_utf8_lossy(&invalid.stdout).contains("secret-auth-validator"));
}

#[test]
fn hardware_config_validator_help_describes_the_local_only_filter() {
    let output = run(Command::new(env!("CARGO_BIN_EXE_pecron-validate-hardware")).arg("--help"));
    assert!(output.status.success());
    let help = String::from_utf8(output.stdout).unwrap();
    assert!(help.contains("DEVICE_KEY"));
    assert!(help.contains("without connecting"));
}

#[test]
fn noninteractive_control_write_requires_explicit_confirmation_before_network() {
    let output = run(Command::new(env!("CARGO_BIN_EXE_pecron")).args([
        "--mode", "local", "set", "--device", "DEVICE-1", "--ac", "on",
    ]));
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("require --yes"));
}

#[test]
fn confirmed_write_still_rejects_ambiguous_device_matches_before_transport_setup() {
    let temp = TempConfig::new();
    let mut config = AppConfig {
        transport: TransportMode::LocalOnly,
        ..AppConfig::default()
    };
    for key in ["DEVICE-1", "DEVICE-2"] {
        config.devices.push(ConfigDevice {
            product_key: "PRODUCT".into(),
            device_key: key.into(),
            name: "Garage station".into(),
            ..ConfigDevice::default()
        });
    }
    temp.save(&config);

    let output = run(temp.command().args([
        "--mode", "local", "--device", "garage", "--yes", "set", "--ac", "on",
    ]));
    assert_eq!(output.status.code(), Some(1));
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(error.contains("must select one device"));
    assert!(!error.contains("credentials are required"));
}

struct RuleRuntimeBackend(Arc<Mutex<Vec<(String, String, bool)>>>);

#[async_trait]
impl ControlBackend for RuleRuntimeBackend {
    fn kind(&self) -> TransportKind {
        TransportKind::Wifi
    }

    fn supports(&self, device: &Device, property: &TslProperty, value: &PropertyValue) -> bool {
        device.device_key == "RULE-RUNTIME-DEVICE"
            && matches!(property.code.as_str(), "ac_switch_hm" | "dc_switch_hm")
            && property.writable
            && matches!(value, PropertyValue::Bool(_))
    }

    async fn write(
        &self,
        device: &Device,
        property: &TslProperty,
        value: &PropertyValue,
        _verify: bool,
    ) -> Result<BackendWrite> {
        let PropertyValue::Bool(value) = value else {
            return Ok(BackendWrite::Unavailable);
        };
        self.0
            .lock()
            .unwrap()
            .push((device.device_key.clone(), property.code.clone(), *value));
        Ok(BackendWrite::Applied {
            verification: ControlVerification::Verified,
            ticket: None,
        })
    }
}

fn rule_runtime_status(with_fresh_observation: bool) -> DeviceStatus {
    let raw = json!({
        "battery_percentage": 20,
        "host_packet_data_jdb": {"host_packet_voltage": 52.1},
        "total_output_power": 120
    });
    let telemetry = DeviceTelemetry::from_json(&raw).unwrap();
    let fresh_observations = with_fresh_observation.then(|| {
        vec![
            unofficial_pecron_api_rs::transport::selection::FreshTelemetryObservation {
                source: TransportKind::CloudRest,
                telemetry: telemetry.clone(),
                accumulated_telemetry: None,
                mqtt_sequence: None,
                observed_at: tokio::time::Instant::now(),
                ..Default::default()
            },
        ]
    });
    DeviceStatus {
        device_key: "RULE-RUNTIME-DEVICE".into(),
        device_name: "Rule runtime test".into(),
        product_name: "E1000LFP".into(),
        model: "E1000LFP".into(),
        source: Some(TransportKind::CloudRest),
        cloud_availability: None,
        quality: MonitorQuality::Telemetry,
        observed_age_seconds: Some(0),
        telemetry: Some(telemetry),
        fresh_observations,
        mqtt_resync: None,
        mqtt_ingress_resync: None,
        mqtt_gap_generation: None,
        source_outcomes: Vec::new(),
        battery_capacity_wh: None,
        net_battery_power_w: None,
        discharge_time_minutes: None,
        discharge_time_unreliable_from_local: false,
        charge_time_minutes: None,
        estimated_empty_minutes: None,
        estimated_full_minutes: None,
        charging_packs: Vec::new(),
    }
}

fn rule_runtime_property(code: &str) -> TslProperty {
    TslProperty {
        datapoint_id: None,
        code: code.into(),
        name: code.into(),
        data_type: "BOOL".into(),
        sub_type: "RW".into(),
        writable: true,
        specs: None,
        enum_values: Vec::new(),
        int_spec: None,
    }
}

#[tokio::test]
async fn configured_rules_run_in_monitor_lifecycle() {
    let writes = Arc::new(Mutex::new(Vec::new()));
    let router = Arc::new(ControlRouter::new(vec![Arc::new(RuleRuntimeBackend(
        writes.clone(),
    ))]));
    let device = Device {
        device_key: "RULE-RUNTIME-DEVICE".into(),
        product_key: "RULE-RUNTIME-PRODUCT".into(),
        ..Device::default()
    };
    let properties = vec![
        rule_runtime_property("ac_switch_hm"),
        rule_runtime_property("dc_switch_hm"),
    ];
    let mut action_executor = RoutedRuleExecutor::new(router);
    action_executor.register_device(device.clone(), properties);

    let mut config = AppConfig::default();
    config.rule_state.path = Some(std::env::temp_dir().join(format!(
        "pecron-rule-runtime-state-{}.json",
        std::process::id()
    )));
    config.rules = vec![
        RuleConfig {
            name: "startup output".into(),
            condition: json!({"init": true, "battery_below": 30}),
            action: json!({"set_dc": false}),
            cooldown_minutes: Some(0),
            ..RuleConfig::default()
        },
        RuleConfig {
            name: "low battery output".into(),
            condition: json!({"output_power_above": 100}),
            action: json!({"set_ac": false}),
            cooldown_minutes: Some(0),
            ..RuleConfig::default()
        },
    ];
    let mut runtime = ManagedRuleRuntime::from_config(
        &config,
        Arc::new(action_executor),
        vec![RuleDevice::new(
            device.device_key.clone(),
            ["ac_switch_hm".to_owned(), "dc_switch_hm".to_owned()],
        )],
    )
    .unwrap()
    .unwrap();

    let startup_telemetry = std::collections::HashMap::from([(
        device.device_key.clone(),
        DeviceTelemetry::from_json(&json!({
            "battery_percentage": 20,
            "host_packet_data_jdb": {"host_packet_voltage": 52.1},
        }))
        .unwrap(),
    )]);
    assert_eq!(
        runtime
            .initialize_with_telemetry(&startup_telemetry, 100.0, "07:00")
            .await
            .len(),
        1
    );
    assert!(runtime.initialize(101.0, "07:01").await.is_empty());
    let snapshot = MonitorSnapshot {
        collected_at_unix_ms: 1,
        arrival_id_cutoff: None,
        devices: vec![rule_runtime_status(true)],
    };
    assert_eq!(
        runtime
            .observe_snapshot(&snapshot, 102.0, "07:02")
            .await
            .len(),
        1
    );

    // A later managed poll with cached telemetry and no fresh source event is
    // unrelated to the observation that already drove the rule.
    let cached_snapshot = MonitorSnapshot {
        collected_at_unix_ms: 2,
        arrival_id_cutoff: None,
        devices: vec![rule_runtime_status(false)],
    };
    assert!(
        runtime
            .observe_snapshot(&cached_snapshot, 103.0, "07:03")
            .await
            .is_empty()
    );
    assert_eq!(
        *writes.lock().unwrap(),
        vec![
            ("RULE-RUNTIME-DEVICE".into(), "dc_switch_hm".into(), false),
            ("RULE-RUNTIME-DEVICE".into(), "ac_switch_hm".into(), false),
        ]
    );
}
