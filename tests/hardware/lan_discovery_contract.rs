#[path = "lan_discovery_harness.rs"]
mod discovery;
#[path = "runner_harness.rs"]
#[allow(dead_code)]
mod runner;

use std::{
    collections::HashMap,
    ffi::OsStr,
    net::{IpAddr, Ipv4Addr},
};

use discovery::{
    ExpectedDevice, exact_ip_failures, parse_explicit_local_subnet,
    validate_explicit_config_sources,
};
use unofficial_pecron_api_rs::{
    ConfigDevice, DeviceAuthenticator, LanScanner, Result, SecretString, async_trait,
    discover_lan_devices,
};

struct InjectedScanner(Vec<IpAddr>);

#[async_trait]
impl LanScanner for InjectedScanner {
    async fn candidates(&self) -> Result<Vec<IpAddr>> {
        Ok(self.0.clone())
    }
}

struct InjectedAuthenticator(HashMap<String, IpAddr>);

#[async_trait]
impl DeviceAuthenticator for InjectedAuthenticator {
    async fn verify(&self, device: &ConfigDevice, address: IpAddr) -> Result<bool> {
        Ok(self
            .0
            .get(&device.device_key)
            .is_some_and(|expected| address == *expected))
    }
}

fn device(key: &str) -> ConfigDevice {
    ConfigDevice {
        device_key: key.to_owned(),
        auth_key: Some(SecretString::new("AAECAwQFBgcICQoLDA0ODw==")),
        ..ConfigDevice::default()
    }
}

fn ip(last_octet: u8) -> IpAddr {
    IpAddr::V4(Ipv4Addr::new(192, 168, 1, last_octet))
}

#[test]
fn lan_discovery_live_scan_requires_a_nonempty_explicit_config_override() {
    assert!(validate_explicit_config_sources(None, None).is_err());
    assert!(validate_explicit_config_sources(Some(OsStr::new("")), None).is_err());
    assert!(validate_explicit_config_sources(None, Some(OsStr::new(""))).is_err());
    assert!(validate_explicit_config_sources(Some(OsStr::new("")), Some(OsStr::new(""))).is_err());

    assert!(validate_explicit_config_sources(Some(OsStr::new("[]")), None).is_ok());
    assert!(validate_explicit_config_sources(None, Some(OsStr::new("devices.local.json"))).is_ok());
    assert!(
        validate_explicit_config_sources(
            Some(OsStr::new("")),
            Some(OsStr::new("devices.local.json"))
        )
        .is_ok()
    );
}

#[test]
fn lan_discovery_subnet_parser_limits_scope_to_private_small_ipv4_networks() {
    assert!(parse_explicit_local_subnet("192.168.1.0/24").is_ok());
    assert!(parse_explicit_local_subnet("169.254.10.0/28").is_ok());
    assert!(parse_explicit_local_subnet("192.168.1.10/32").is_ok());
    assert!(parse_explicit_local_subnet("8.8.8.0/24").is_err());
    assert!(parse_explicit_local_subnet("192.168.0.0/23").is_err());
    assert!(parse_explicit_local_subnet("127.0.0.1/32").is_err());
    assert!(parse_explicit_local_subnet("fd00::1/64").is_err());
    assert!(parse_explicit_local_subnet("192.168.1.0/31").is_err());
    assert!(parse_explicit_local_subnet("192.168.1.0").is_err());
}

#[test]
fn lan_discovery_exact_ip_check_aggregates_wrong_missing_duplicate_and_unknown_results() {
    let expected = vec![
        ExpectedDevice {
            device_key: "device-secret-0001".into(),
            lan_ip: ip(10),
        },
        ExpectedDevice {
            device_key: "device-secret-0002".into(),
            lan_ip: ip(20),
        },
        ExpectedDevice {
            device_key: "device-secret-0003".into(),
            lan_ip: ip(30),
        },
    ];
    let discovered = vec![
        ("device-secret-0001".into(), ip(10)),
        ("device-secret-0002".into(), ip(21)),
        ("unconfigured-secret-0004".into(), ip(40)),
    ];

    let failures = exact_ip_failures(&expected, &discovered);
    assert_eq!(failures.len(), 3);
    assert!(
        failures
            .iter()
            .any(|failure| failure.contains("discovered at"))
    );
    assert!(
        failures
            .iter()
            .any(|failure| failure.contains("not discovered"))
    );
    assert!(
        failures
            .iter()
            .any(|failure| failure.contains("unconfigured"))
    );
    assert!(
        failures
            .iter()
            .all(|failure| !failure.contains("device-secret"))
    );
}

#[test]
fn lan_discovery_duplicate_authenticated_addresses_fail_explicitly() {
    let failures = exact_ip_failures(
        &[ExpectedDevice {
            device_key: "device-secret-0002".into(),
            lan_ip: ip(20),
        }],
        &[
            ("device-secret-0002".into(), ip(20)),
            ("device-secret-0002".into(), ip(21)),
        ],
    );
    assert_eq!(failures.len(), 1);
    assert!(failures[0].contains("multiple discovered addresses"));
}

#[tokio::test]
async fn lan_discovery_injected_scanner_rejects_open_wrong_key_then_matches_exact_ip() {
    let devices = vec![device("device-0001")];
    let expected_ip = ip(10);
    let scanner = InjectedScanner(vec![ip(11), expected_ip]);
    let authenticator = InjectedAuthenticator(HashMap::from([("device-0001".into(), expected_ip)]));

    let discovered = discover_lan_devices(&devices, &scanner, &authenticator)
        .await
        .unwrap();
    assert!(
        exact_ip_failures(
            &[ExpectedDevice {
                device_key: "device-0001".into(),
                lan_ip: expected_ip,
            }],
            &discovered,
        )
        .is_empty()
    );
    assert_eq!(discovered, [("device-0001".into(), expected_ip)]);
}

#[tokio::test]
async fn lan_discovery_injected_multi_device_scan_aggregates_wrong_and_missing_matches() {
    let devices = vec![
        device("device-secret-0001"),
        device("device-secret-0002"),
        device("device-secret-0003"),
    ];
    let scanner = InjectedScanner(vec![ip(11), ip(20), ip(30)]);
    let authenticator = InjectedAuthenticator(HashMap::from([
        ("device-secret-0001".into(), ip(11)),
        ("device-secret-0002".into(), ip(20)),
        // This device authenticates at a different IP, so the configured IP
        // remains missing while the authenticated result is still reported.
        ("device-secret-0003".into(), ip(31)),
    ]));

    let discovered = discover_lan_devices(&devices, &scanner, &authenticator)
        .await
        .unwrap();
    assert_eq!(
        discovered,
        [
            ("device-secret-0001".into(), ip(11)),
            ("device-secret-0002".into(), ip(20)),
        ]
    );
    let expected = [
        ExpectedDevice {
            device_key: "device-secret-0001".into(),
            lan_ip: ip(10),
        },
        ExpectedDevice {
            device_key: "device-secret-0002".into(),
            lan_ip: ip(20),
        },
        ExpectedDevice {
            device_key: "device-secret-0003".into(),
            lan_ip: ip(30),
        },
    ];
    let failures = exact_ip_failures(&expected, &discovered);
    assert_eq!(failures.len(), 2, "all device outcomes are aggregated");
    assert!(
        failures
            .iter()
            .any(|failure| failure.contains("discovered at"))
    );
    assert!(
        failures
            .iter()
            .any(|failure| failure.contains("not discovered"))
    );
    assert!(
        failures
            .iter()
            .all(|failure| !failure.contains("device-secret"))
    );
}

#[test]
fn lan_discovery_missing_device_fails_without_exposing_full_device_key() {
    let failures = exact_ip_failures(
        &[ExpectedDevice {
            device_key: "device-secret-1234".into(),
            lan_ip: ip(60),
        }],
        &[],
    );
    assert_eq!(failures.len(), 1);
    assert!(failures[0].contains("…1234"));
    assert!(!failures[0].contains("device-secret"));
}
