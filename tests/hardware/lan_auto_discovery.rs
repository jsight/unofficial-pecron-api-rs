//! Explicit opt-in LAN scan and authenticated discovery comparison.
//!
//! This target never detects or guesses a subnet. It requires both a local
//! hardware config and an explicit safe IPv4 CIDR in the environment.

#[path = "config.rs"]
#[allow(dead_code)]
mod config;
#[path = "lan_discovery_harness.rs"]
mod discovery;
#[path = "runner_harness.rs"]
#[allow(dead_code)]
mod runner;

use std::{env, net::IpAddr, time::Duration};

use discovery::{
    ExpectedDevice, exact_ip_failures, parse_explicit_local_subnet,
    validate_explicit_config_sources,
};
use runner::redact_device_key;
use unofficial_pecron_api_rs::{
    ConfigDevice, SecretString, TcpDeviceAuthenticator, TcpLanScanner, discover_lan_devices,
};

const CANDIDATE_TIMEOUT: Duration = Duration::from_secs(1);
const AUTHENTICATION_TIMEOUT: Duration = Duration::from_secs(3);

#[tokio::test]
#[ignore = "requires explicit PECRON_HARDWARE_CONFIG/PECRON_HARDWARE_JSON, PECRON_HARDWARE_SUBNET, and reachable local Pecron devices"]
async fn configured_devices_are_discovered_at_their_exact_authenticated_ips() {
    let inline_config = env::var_os("PECRON_HARDWARE_JSON");
    let file_config = env::var_os("PECRON_HARDWARE_CONFIG");
    validate_explicit_config_sources(inline_config.as_deref(), file_config.as_deref())
        .unwrap_or_else(|message| panic!("{message}"));
    let subnet_text = env::var("PECRON_HARDWARE_SUBNET")
        .expect("set PECRON_HARDWARE_SUBNET to a private /24-or-narrower IPv4 CIDR");
    let subnet = parse_explicit_local_subnet(&subnet_text)
        .unwrap_or_else(|message| panic!("invalid PECRON_HARDWARE_SUBNET: {message}"));

    let config = config::HardwareConfig::load().unwrap_or_else(|error| panic!("{error}"));
    let mut devices = Vec::new();
    let mut expected = Vec::new();
    let scan_hosts = subnet
        .hosts()
        .into_iter()
        .map(IpAddr::V4)
        .collect::<Vec<_>>();
    for device in config.enabled_devices() {
        let device_key = device.device_key().to_owned();
        let Some(lan_ip) = device
            .lan_ip()
            .and_then(|value| value.parse::<IpAddr>().ok())
        else {
            panic!(
                "{}: auto-discovery comparison requires a configured expected LAN IP",
                redact_device_key(&device_key)
            );
        };
        assert!(
            scan_hosts.contains(&lan_ip),
            "{}: expected LAN IP is outside the explicitly selected subnet",
            redact_device_key(&device_key)
        );
        expected.push(ExpectedDevice {
            device_key: device_key.clone(),
            lan_ip,
        });
        devices.push(ConfigDevice {
            device_key,
            auth_key: Some(SecretString::new(device.auth_key_base64().to_owned())),
            ..ConfigDevice::default()
        });
    }
    assert!(
        !devices.is_empty(),
        "no enabled hardware devices are configured"
    );

    let scan_scope = subnet.to_string();
    let scanner = TcpLanScanner {
        subnet,
        timeout_each: CANDIDATE_TIMEOUT,
    };
    let authenticator = TcpDeviceAuthenticator {
        timeout: AUTHENTICATION_TIMEOUT,
    };
    let discovered = discover_lan_devices(&devices, &scanner, &authenticator)
        .await
        .unwrap_or_else(|_| {
            panic!("LAN scan or authentication failed; transport details redacted")
        });

    let failures = exact_ip_failures(&expected, &discovered);
    assert!(
        failures.is_empty(),
        "LAN auto-discovery did not match every configured IP: {}",
        failures.join("; ")
    );
    eprintln!(
        "Authenticated discovery matched all {} configured device(s) in {}",
        expected.len(),
        scan_scope
    );
}
