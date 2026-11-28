use std::{
    fs,
    path::PathBuf,
    process::{Command, Output},
    sync::atomic::{AtomicU64, Ordering},
};

use serde_json::json;
use unofficial_pecron_api_rs::{AppConfig, ConfigDevice, ConfigStore, SecretString, TransportMode};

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

    let diagnose = run(temp.command().args(["--json", "diagnose"]));
    assert!(diagnose.status.success());
    let diagnose_text = String::from_utf8(diagnose.stdout).unwrap();
    assert!(!diagnose_text.contains("MDEyMzQ1Njc4OWFiY2RlZg=="));
    let diagnose: serde_json::Value = serde_json::from_str(&diagnose_text).unwrap();
    assert_eq!(diagnose["devices"][0]["local_auth_key_configured"], true);
    assert_eq!(diagnose["devices"][0]["lan_ip_configured"], false);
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
