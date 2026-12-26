//! Hardware-free equivalent of upstream `tests/hardware/validate_config.py`.
//! This utility shares the exact loader and schema used by the opt-in hardware
//! test targets and never opens a transport.

#[path = "config.rs"]
#[allow(dead_code)]
mod config;

use std::{collections::BTreeSet, process::ExitCode};

use clap::Parser;
use serde_json::{Map, Value, json};

#[derive(Debug, Parser)]
#[command(
    name = "pecron-validate-hardware",
    about = "Validate local hardware-test configuration without connecting"
)]
struct Args {
    /// Restrict output to exact configured device_key values.
    #[arg(value_name = "DEVICE_KEY", allow_hyphen_values = true)]
    device_keys: Vec<String>,
}

fn main() -> ExitCode {
    run(Args::parse())
}

fn run(args: Args) -> ExitCode {
    let config = match config::HardwareConfig::load() {
        Ok(config) => config,
        Err(error) => {
            eprintln!("Error: {error}");
            return ExitCode::FAILURE;
        }
    };
    let configured_secrets = config.configured_secret_strings();
    let requested = requested_keys(args.device_keys);
    let selected = config
        .enabled_devices()
        .filter(|device| requested.is_empty() || requested.contains(device.device_key()))
        .collect::<Vec<_>>();

    if !requested.is_empty() && selected.is_empty() {
        let message = format!(
            "No configured devices matched: {}",
            requested.into_iter().collect::<Vec<_>>().join(", ")
        );
        let mut message = Value::String(message);
        redact_configured_secret_values(&mut message, &configured_secrets);
        println!(
            "{}",
            message.as_str().expect("no-match output remains text")
        );
        return ExitCode::FAILURE;
    }

    let output = selected
        .iter()
        .map(|device| redacted_device(device))
        .collect::<Vec<_>>();
    let mut output = unofficial_pecron_api_rs::diagnostics::redact_sensitive_value(&json!(output));
    redact_configured_secret_values(&mut output, &configured_secrets);
    match serde_json::to_string_pretty(&output) {
        Ok(rendered) => println!("{rendered}"),
        Err(_) => {
            eprintln!("Error: hardware configuration could not be rendered");
            return ExitCode::FAILURE;
        }
    }
    println!(
        "\nValidated {} hardware device configuration(s).",
        selected.len()
    );
    ExitCode::SUCCESS
}

fn requested_keys(device_keys: Vec<String>) -> BTreeSet<String> {
    device_keys.into_iter().collect()
}

fn redacted_device(device: &config::HardwareDevice) -> Value {
    let mut fields = Map::new();
    fields.insert("auth_key".into(), json!("[REDACTED]"));
    fields.insert("device_key".into(), json!(device.device_key()));
    fields.insert("model".into(), json!(device.model()));
    if let Some(lan_ip) = device.lan_ip() {
        fields.insert("lan_ip".into(), json!(lan_ip));
    }
    if let Some(ble_address) = device.ble_address() {
        fields.insert("ble_address".into(), json!(ble_address));
    }
    if let Some(product_key) = device.product_key() {
        fields.insert(
            "product_key".into(),
            if product_key.is_null() {
                Value::Null
            } else {
                json!("[REDACTED]")
            },
        );
    }
    if let Some(controls) = device.controls() {
        fields.insert("controls".into(), controls.clone());
    }
    Value::Object(fields)
}

fn redact_configured_secret_values(value: &mut Value, secrets: &[String]) {
    match value {
        Value::String(text) => {
            if text.trim_start().starts_with('{') || text.trim_start().starts_with('[') {
                if let Ok(mut parsed) = serde_json::from_str::<Value>(text) {
                    let original = parsed.clone();
                    redact_configured_secret_values(&mut parsed, secrets);
                    if parsed != original {
                        *text = serde_json::to_string(&parsed)
                            .expect("serializing a JSON value cannot fail");
                        return;
                    }
                }
            }
            for secret in secrets {
                if !secret.is_empty() {
                    *text = text.replace(secret, "[REDACTED]");
                }
            }
        }
        Value::Array(values) => {
            for value in values {
                redact_configured_secret_values(value, secrets);
            }
        }
        Value::Object(fields) => {
            let original = std::mem::take(fields);
            let mut sanitized = Map::new();
            for (mut key, mut value) in original {
                for secret in secrets {
                    if !secret.is_empty() {
                        key = key.replace(secret, "[REDACTED]");
                    }
                }
                redact_configured_secret_values(&mut value, secrets);
                let base = key.clone();
                let mut suffix = 2usize;
                while sanitized.contains_key(&key) {
                    key = format!("{base}#{suffix}");
                    suffix += 1;
                }
                sanitized.insert(key, value);
            }
            *fields = sanitized;
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positional_device_key_arguments_parse_without_changing_exact_values() {
        let none = Args::try_parse_from(["pecron-validate-hardware"]).unwrap();
        assert!(none.device_keys.is_empty());

        let selected =
            Args::try_parse_from(["pecron-validate-hardware", "E3800-DEVICE", "e1500-device"])
                .unwrap();
        assert_eq!(selected.device_keys, ["E3800-DEVICE", "e1500-device"]);

        let leading_hyphen = Args::try_parse_from(["pecron-validate-hardware", "-DEVICE"])
            .expect("device keys beginning with a hyphen are positional values");
        assert_eq!(leading_hyphen.device_keys, ["-DEVICE"]);
    }

    #[test]
    fn requested_keys_are_exact_and_sorted_for_no_match_reporting() {
        let keys = requested_keys(vec![
            "Z-DEVICE".into(),
            "A-DEVICE".into(),
            "Z-DEVICE".into(),
        ]);
        assert_eq!(
            keys.into_iter().collect::<Vec<_>>(),
            ["A-DEVICE", "Z-DEVICE"]
        );
    }

    #[test]
    fn no_requested_keys_means_all_configured_devices() {
        assert!(requested_keys(Vec::new()).is_empty());
    }
}
