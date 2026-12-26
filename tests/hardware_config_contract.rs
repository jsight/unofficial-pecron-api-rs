#[path = "hardware/config.rs"]
#[allow(dead_code)]
mod config;

use std::{
    ffi::OsStr,
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

static SCRATCH_ID: AtomicU64 = AtomicU64::new(0);

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new() -> Self {
        let id = SCRATCH_ID.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "pecron-hardware-config-contract-{}-{id}",
            std::process::id()
        ));
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

const VALID_WIFI: &str = r#"{
  "devices": [{
    "enabled": true,
    "device_key": "fixture-device",
    "model": "E300LFP",
    "auth_key_base64": "AAECAwQFBgcICQoLDA0ODw==",
    "lan_ip": "192.168.1.60"
  }]
}"#;

#[test]
fn hardware_config_contract_parses_valid_wifi_and_ble_without_connecting() {
    let wifi = config::HardwareConfig::from_json(VALID_WIFI).unwrap();
    let device = wifi.enabled_devices().next().unwrap();
    assert_eq!(device.device_key(), "fixture-device");
    assert_eq!(device.model(), "E300LFP");
    assert_eq!(device.lan_ip(), Some("192.168.1.60"));
    assert_eq!(device.ble_address(), None);

    let ble = config::HardwareConfig::from_json(
        r#"{"devices":[{"enabled":true,"device_key":"fixture-device","model":"E300LFP","auth_key_base64":"AAECAwQFBgcICQoLDA0ODw==","ble_address":"AA:BB:CC:DD:EE:FF"}]}"#,
    )
    .unwrap();
    assert_eq!(
        ble.enabled_devices().next().unwrap().ble_address(),
        Some("AA:BB:CC:DD:EE:FF")
    );
}

#[test]
fn hardware_config_rejects_missing_fields_and_bad_addresses_before_connecting() {
    let missing_key = VALID_WIFI.replace("\"device_key\": \"fixture-device\",", "");
    assert_eq!(
        config::HardwareConfig::from_json(&missing_key)
            .expect_err("missing device key is rejected"),
        "enabled device requires a non-empty device_key"
    );

    let bad_ip = VALID_WIFI.replace("192.168.1.60", "not-an-ip-address");
    assert_eq!(
        config::HardwareConfig::from_json(&bad_ip).expect_err("invalid LAN IP is rejected"),
        "lan_ip must be an IP address"
    );

    for public_ip in ["8.8.8.8", "1.1.1.1", "2606:4700:4700::1111"] {
        let public_endpoint = VALID_WIFI.replace("192.168.1.60", public_ip);
        assert_eq!(
            config::HardwareConfig::from_json(&public_endpoint)
                .expect_err("public IP destinations are rejected before connecting"),
            "lan_ip must be a private or link-local unicast address"
        );
    }

    let bad_key = VALID_WIFI.replace("AAECAwQFBgcICQoLDA0ODw==", "not-base64-secret");
    let error =
        config::HardwareConfig::from_json(&bad_key).expect_err("invalid auth key is rejected");
    assert_eq!(error, "auth_key_base64 must be valid Base64");
    assert!(!error.contains("not-base64-secret"));

    let short_key = VALID_WIFI.replace("AAECAwQFBgcICQoLDA0ODw==", "AAECAwQFBgcICQoL");
    assert_eq!(
        config::HardwareConfig::from_json(&short_key)
            .expect_err("wrong-length auth key is rejected"),
        "auth_key_base64 must decode to exactly 16 bytes"
    );

    let second_bad_entry = VALID_WIFI.replace(
        "  }]",
        "  }, {\"enabled\":true,\"device_key\":\"second\",\"model\":\"E300LFP\",\"auth_key_base64\":\"AAECAwQFBgcICQoLDA0ODw==\",\"lan_ip\":\"8.8.8.8\"}]",
    );
    assert_eq!(
        config::HardwareConfig::from_json(&second_bad_entry)
            .expect_err("all enabled entries validate before connecting"),
        "lan_ip must be a private or link-local unicast address"
    );
}

#[test]
fn hardware_config_accepts_and_uses_trimmed_required_values() {
    let whitespace = VALID_WIFI
        .replace("fixture-device", "  fixture-device  ")
        .replace("E300LFP", "  E300LFP  ")
        .replace("AAECAwQFBgcICQoLDA0ODw==", " AAECAwQFBgcICQoLDA0ODw== ")
        .replace("192.168.1.60", " 192.168.1.60 ");
    let parsed = config::HardwareConfig::from_json(&whitespace).unwrap();
    let device = parsed.enabled_devices().next().unwrap();
    assert_eq!(device.device_key(), "fixture-device");
    assert_eq!(device.model(), "E300LFP");
    assert_eq!(device.auth_key_base64(), "AAECAwQFBgcICQoLDA0ODw==");
    assert_eq!(device.lan_ip(), Some("192.168.1.60"));
}

#[test]
fn hardware_config_loads_upstream_lists_and_preserves_optional_fields() {
    let upstream = r#"[
      {
        "device_key": "  fixture-device  ",
        "auth_key": " AAECAwQFBgcICQoLDA0ODw== ",
        "lan_ip": " 192.168.1.60 ",
        "model": " E300LFP ",
        "product_key": "upstream-product-key",
        "controls": {"dc_output": {"id": 321, "type": "bool"}}
      }
    ]"#;
    let parsed = config::HardwareConfig::from_json(upstream).unwrap();
    let device = parsed.enabled_devices().next().unwrap();
    assert_eq!(device.device_key(), "fixture-device");
    assert_eq!(device.model(), "E300LFP");
    assert_eq!(device.lan_ip(), Some("192.168.1.60"));
    assert_eq!(device.auth_key_base64(), "AAECAwQFBgcICQoLDA0ODw==");
    assert_eq!(
        device.product_key(),
        Some(&serde_json::json!("upstream-product-key"))
    );
    assert_eq!(
        device.controls().unwrap()["dc_output"]["id"],
        serde_json::json!(321)
    );

    let debug = format!("{parsed:?}");
    assert!(!debug.contains("AAECAwQFBgcICQoLDA0ODw=="));
    assert!(!debug.contains("upstream-product-key"));
    assert!(!debug.contains("\"dc_output\""));
    assert!(debug.contains("[REDACTED]"));
}

#[test]
fn hardware_config_rejects_unknown_duplicate_empty_and_malformed_schemas() {
    let cases = [
        (
            "unknown Rust wrapper field",
            r#"{"devices":[{"enabled":true,"device_key":"fixture-device","model":"E300LFP","auth_key_base64":"AAECAwQFBgcICQoLDA0ODw==","lan_ip":"192.168.1.60","surprise":1}]}"#,
        ),
        ("wrong field type", r#"{"devices":[{"enabled":"true"}]}"#),
        ("wrong upstream row type", r#"[7]"#),
        (
            "array-shaped upstream row",
            r#"[["fixture-device","AAECAwQFBgcICQoLDA0ODw==","192.168.1.60","E300LFP",null,null]]"#,
        ),
        (
            "array-shaped Rust wrapper row",
            r#"{"devices":[[true,"fixture-device","E300LFP","AAECAwQFBgcICQoLDA0ODw==","192.168.1.60",null,null,null]]}"#,
        ),
        ("empty upstream list", "[]"),
        ("non-object root", "null"),
        (
            "duplicate enabled field cannot change a disabled row",
            r#"{"devices":[{"enabled":false,"enabled":true,"device_key":"fixture-device","model":"E300LFP","auth_key_base64":"AAECAwQFBgcICQoLDA0ODw==","lan_ip":"192.168.1.60"}]}"#,
        ),
        (
            "duplicate top-level devices field",
            r#"{"devices":[],"devices":[]}"#,
        ),
        (
            "duplicate upstream device field",
            r#"[{"device_key":"safe","device_key":"attacker","auth_key":"AAECAwQFBgcICQoLDA0ODw==","lan_ip":"192.168.1.60","model":"E300LFP"}]"#,
        ),
    ];
    for (name, json) in cases {
        assert!(
            config::HardwareConfig::from_json(json).is_err(),
            "{name} must fail"
        );
    }

    let upstream_with_future_field = r#"[{"device_key":"fixture-device","auth_key":"AAECAwQFBgcICQoLDA0ODw==","lan_ip":"192.168.1.60","model":"E300LFP","enabled":false,"future_field":{"ignored":true}}]"#;
    assert_eq!(
        config::HardwareConfig::from_json(upstream_with_future_field)
            .unwrap()
            .enabled_devices()
            .count(),
        1,
        "upstream list rows are enabled regardless of ignored future fields"
    );

    let upstream_null_optional_fields = r#"[{"device_key":"fixture-device","auth_key":"AAECAwQFBgcICQoLDA0ODw==","lan_ip":"192.168.1.60","model":"E300LFP","product_key":null,"controls":null}]"#;
    let parsed_nulls = config::HardwareConfig::from_json(upstream_null_optional_fields).unwrap();
    let null_device = parsed_nulls.enabled_devices().next().unwrap();
    assert_eq!(null_device.product_key(), Some(&serde_json::Value::Null));
    assert_eq!(null_device.controls(), Some(&serde_json::Value::Null));

    for row in [
        r#"[{"auth_key":"AAECAwQFBgcICQoLDA0ODw==","lan_ip":"192.168.1.60"}]"#,
        r#"[{"device_key":"fixture-device","lan_ip":"192.168.1.60"}]"#,
        r#"[{"device_key":"fixture-device","auth_key":"AAECAwQFBgcICQoLDA0ODw=="}]"#,
    ] {
        assert_eq!(
            config::HardwareConfig::from_json(row).unwrap_err(),
            "invalid hardware test configuration"
        );
    }

    let duplicate = VALID_WIFI.replace(
        "  }]",
        "  }, {\"enabled\":true,\"device_key\":\"FIXTURE-DEVICE\",\"model\":\"E300LFP\",\"auth_key_base64\":\"AAECAwQFBgcICQoLDA0ODw==\",\"lan_ip\":\"192.168.1.61\"}]",
    );
    assert_eq!(
        config::HardwareConfig::from_json(&duplicate).unwrap_err(),
        "enabled device_key values must be unique"
    );

    let no_model = r#"[{"device_key":"fixture-device","auth_key":"AAECAwQFBgcICQoLDA0ODw==","lan_ip":"192.168.1.60"}]"#;
    assert_eq!(
        config::HardwareConfig::from_json(no_model).unwrap_err(),
        "enabled device requires a non-empty model"
    );
}

#[test]
fn hardware_config_ignores_disabled_entries_but_preflights_every_enabled_entry() {
    let with_disabled = r#"{"devices":[
      {"enabled":false,"device_key":"  ","model":"","auth_key_base64":"not a key","lan_ip":"bad"},
      {"enabled":true,"device_key":"fixture-device","model":"E300LFP","auth_key_base64":"AAECAwQFBgcICQoLDA0ODw==","lan_ip":"192.168.1.60"}
    ]}"#;
    let parsed = config::HardwareConfig::from_json(with_disabled).unwrap();
    assert_eq!(parsed.enabled_devices().count(), 1);

    let invalid_later_row = VALID_WIFI.replace(
        "  }]",
        "  }, {\"enabled\":true,\"device_key\":\"second\",\"model\":\"E300LFP\",\"auth_key_base64\":\"not-base64-secret\",\"lan_ip\":\"192.168.1.61\"}]",
    );
    let error = config::HardwareConfig::from_json(&invalid_later_row).unwrap_err();
    assert_eq!(error, "auth_key_base64 must be valid Base64");
    assert!(!error.contains("not-base64-secret"));
}

#[test]
fn hardware_config_loader_obeys_inline_precedence_and_empty_inline_fallback() {
    let scratch = ScratchDir::new();
    let file = scratch.path().join("config.json");
    fs::write(&file, VALID_WIFI.replace("fixture-device", "file-device")).unwrap();

    let inline = config::HardwareConfig::load_from_sources(
        Some(VALID_WIFI),
        Some(file.as_os_str()),
        None,
        None,
    )
    .unwrap();
    assert_eq!(
        inline.enabled_devices().next().unwrap().device_key(),
        "fixture-device"
    );

    let empty_inline =
        config::HardwareConfig::load_from_sources(Some(""), Some(file.as_os_str()), None, None)
            .unwrap();
    assert_eq!(
        empty_inline.enabled_devices().next().unwrap().device_key(),
        "file-device"
    );

    let malformed_inline = config::HardwareConfig::load_from_sources(
        Some("not-json-secret"),
        Some(file.as_os_str()),
        None,
        None,
    )
    .unwrap_err();
    assert_eq!(malformed_inline, "invalid hardware test configuration");
    assert!(!malformed_inline.contains("not-json-secret"));
}

#[test]
fn hardware_config_loader_handles_explicit_default_missing_and_unreadable_files() {
    let scratch = ScratchDir::new();
    let explicit = scratch.path().join("explicit.json");
    let default = scratch.path().join("default.json");
    fs::write(&explicit, VALID_WIFI).unwrap();
    fs::write(
        &default,
        VALID_WIFI.replace("fixture-device", "default-device"),
    )
    .unwrap();

    let from_explicit = config::HardwareConfig::load_from_sources(
        None,
        Some(explicit.as_os_str()),
        Some(&default),
        None,
    )
    .unwrap();
    assert_eq!(
        from_explicit.enabled_devices().next().unwrap().device_key(),
        "fixture-device"
    );

    let from_default =
        config::HardwareConfig::load_from_sources(None, None, Some(&default), None).unwrap();
    assert_eq!(
        from_default.enabled_devices().next().unwrap().device_key(),
        "default-device"
    );

    let empty_override =
        config::HardwareConfig::load_from_sources(None, Some(OsStr::new("")), Some(&default), None)
            .unwrap_err();
    assert_eq!(empty_override, "PECRON_HARDWARE_CONFIG must not be empty");

    let missing = scratch.path().join("missing.json");
    let missing_error =
        config::HardwareConfig::load_from_sources(None, Some(missing.as_os_str()), None, None)
            .unwrap_err();
    assert!(missing_error.starts_with("could not read hardware test config at "));

    let missing_default = scratch.path().join("missing-default.json");
    let missing_default_error =
        config::HardwareConfig::load_from_sources(None, None, Some(&missing_default), None)
            .unwrap_err();
    assert!(missing_default_error.starts_with("could not read hardware test config at "));

    let unreadable = config::HardwareConfig::load_from_sources(
        None,
        Some(scratch.path().as_os_str()),
        None,
        None,
    )
    .unwrap_err();
    assert!(unreadable.starts_with("could not read hardware test config at "));

    let no_config = config::HardwareConfig::load_from_sources(None, None, None, None).unwrap_err();
    assert!(no_config.contains("configuration not provided"));
}

#[test]
fn hardware_config_loader_expands_home_paths_and_rejects_malformed_files_safely() {
    let scratch = ScratchDir::new();
    let home = scratch.path().join("home");
    fs::create_dir_all(&home).unwrap();
    let tilde_file = home.join("devices.json");
    fs::write(&tilde_file, VALID_WIFI).unwrap();

    let expanded = config::expand_home(Path::new("~/devices.json"), Some(&home));
    assert_eq!(expanded, tilde_file);
    assert_eq!(config::expand_home(Path::new("~"), Some(&home)), home);
    let missing_user_path = PathBuf::from(format!(
        "~pecron-contract-no-such-user-{}/devices.json",
        std::process::id()
    ));
    assert_eq!(
        config::expand_home(&missing_user_path, Some(&home)),
        missing_user_path
    );
    assert_eq!(
        config::expand_home(Path::new("~//devices.json"), Some(&home)),
        home.join("devices.json")
    );
    let current_user = std::env::var("USER").or_else(|_| std::env::var("USERNAME"));
    let current_home = std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from);
    if let Ok(username) = current_user {
        let named_home_path = PathBuf::from(format!("~{username}/devices.json"));
        if let Some(current_home) = current_home {
            assert_eq!(
                config::expand_home(&named_home_path, Some(&home)),
                current_home.join("devices.json")
            );
        }
        let named_without_home_env = config::expand_home(&named_home_path, None);
        let unqualified_without_home_env = config::expand_home(Path::new("~/devices.json"), None);
        assert_eq!(
            named_without_home_env, unqualified_without_home_env,
            "current account lookup resolves tilde when HOME and USERPROFILE are absent"
        );
    }
    let from_tilde = config::HardwareConfig::load_from_sources(
        None,
        Some(OsStr::new("~/devices.json")),
        None,
        Some(&home),
    )
    .unwrap();
    assert_eq!(
        from_tilde.enabled_devices().next().unwrap().device_key(),
        "fixture-device"
    );

    let malformed = scratch.path().join("malformed.json");
    fs::write(&malformed, r#"{"auth_key":"must-not-leak""#).unwrap();
    let error =
        config::HardwareConfig::load_from_sources(None, Some(malformed.as_os_str()), None, None)
            .unwrap_err();
    assert_eq!(error, "invalid hardware test configuration");
    assert!(!error.contains("must-not-leak"));

    let empty = scratch.path().join("empty.json");
    fs::write(&empty, "").unwrap();
    let empty_error =
        config::HardwareConfig::load_from_sources(None, Some(empty.as_os_str()), None, None)
            .unwrap_err();
    assert_eq!(empty_error, "invalid hardware test configuration");
}

#[cfg(unix)]
#[test]
fn hardware_config_home_fallback_resolves_current_uid_without_identity_environment() {
    if std::env::var_os("HOME").is_some() || std::env::var_os("USERPROFILE").is_some() {
        return;
    }

    let current_uid = unsafe { libc::getuid() };
    let expected_home = fs::read_to_string("/etc/passwd")
        .unwrap()
        .lines()
        .find_map(|entry| {
            let fields = entry.split(':').collect::<Vec<_>>();
            (fields.get(2)?.parse::<libc::uid_t>().ok()? == current_uid)
                .then(|| {
                    fields
                        .get(5)
                        .filter(|home| !home.is_empty())
                        .map(PathBuf::from)
                })
                .flatten()
        })
        .expect("current UID should have a passwd home directory");

    assert_eq!(
        config::expand_home(Path::new("~/devices.json"), None),
        expected_home.join("devices.json")
    );
}

#[test]
fn explicitly_empty_config_environment_override_has_a_pinned_error() {
    if std::env::var_os("PECRON_HARDWARE_CONFIG").as_deref() != Some(OsStr::new("")) {
        return;
    }
    if let Some(inline) = std::env::var_os("PECRON_HARDWARE_JSON") {
        if !inline.is_empty() {
            match inline.into_string() {
                Err(_) => assert_eq!(
                    config::HardwareConfig::load().unwrap_err(),
                    "PECRON_HARDWARE_JSON must be valid UTF-8"
                ),
                Ok(json) => match config::HardwareConfig::from_json(&json) {
                    Ok(expected) => {
                        let loaded = config::HardwareConfig::load().unwrap();
                        assert_eq!(
                            loaded.enabled_devices().next().unwrap().device_key(),
                            expected.enabled_devices().next().unwrap().device_key(),
                            "nonempty inline JSON takes precedence over the empty path override"
                        );
                    }
                    Err(expected_error) => {
                        assert_eq!(
                            config::HardwareConfig::load().unwrap_err(),
                            expected_error,
                            "invalid nonempty inline JSON fails before considering the path override"
                        );
                    }
                },
            }
            return;
        }
    }
    let error = config::HardwareConfig::load().unwrap_err();
    assert_eq!(error, "PECRON_HARDWARE_CONFIG must not be empty");
}

#[test]
fn hardware_config_rejects_ble_format_and_missing_transport() {
    let invalid_ble = r#"{"devices":[{"enabled":true,"device_key":"fixture-device","model":"E300LFP","auth_key_base64":"AAECAwQFBgcICQoLDA0ODw==","ble_address":"not-a-mac"}]}"#;
    assert_eq!(
        config::HardwareConfig::from_json(invalid_ble)
            .expect_err("malformed BLE address is rejected before connecting"),
        "ble_address must contain six hexadecimal bytes separated by colons"
    );

    let no_transport = VALID_WIFI.replace(",\n    \"lan_ip\": \"192.168.1.60\"", "");
    assert_eq!(
        config::HardwareConfig::from_json(&no_transport)
            .expect_err("an enabled device without a local transport is rejected"),
        "enabled device requires lan_ip or ble_address"
    );
}

#[test]
fn disabled_example_devices_never_become_hardware_targets() {
    let config =
        config::HardwareConfig::from_json(include_str!("hardware/hardware-devices.example.json"))
            .expect_err("example config must not connect until a device is enabled");
    assert_eq!(
        config,
        "enable at least one configured hardware device before connecting"
    );
}
