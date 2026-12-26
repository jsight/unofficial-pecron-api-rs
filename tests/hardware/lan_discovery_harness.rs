//! Safe opt-in parsing and exact-IP comparison for LAN discovery.

use std::{
    ffi::OsStr,
    net::{IpAddr, Ipv4Addr},
};

use unofficial_pecron_api_rs::Ipv4Subnet;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpectedDevice {
    pub device_key: String,
    pub lan_ip: IpAddr,
}

/// Require the live target to select a non-empty explicit configuration
/// source. An empty inline value normally means "fall through" to a file in
/// the shared loader, but must not let this opt-in target silently use its
/// development default fixture.
pub fn validate_explicit_config_sources(
    inline_json: Option<&OsStr>,
    config_path: Option<&OsStr>,
) -> Result<(), &'static str> {
    if inline_json.is_some_and(|value| !value.is_empty())
        || config_path.is_some_and(|value| !value.is_empty())
    {
        Ok(())
    } else {
        Err("set a non-empty PECRON_HARDWARE_CONFIG or PECRON_HARDWARE_JSON override")
    }
}

/// Parse a manually supplied scan scope. Live scans never infer a subnet and
/// are restricted to private or link-local IPv4 ranges no wider than /24.
pub fn parse_explicit_local_subnet(input: &str) -> Result<Ipv4Subnet, &'static str> {
    let (address, prefix) = input
        .trim()
        .split_once('/')
        .ok_or("subnet must be an IPv4 CIDR such as 192.168.1.0/24")?;
    let address = address
        .parse::<Ipv4Addr>()
        .map_err(|_| "subnet must contain an IPv4 address")?;
    let prefix = prefix
        .parse::<u8>()
        .map_err(|_| "subnet prefix must be an integer")?;
    let local_scope =
        address.is_private() || (address.octets()[0] == 169 && address.octets()[1] == 254);
    if !local_scope {
        return Err("live LAN discovery accepts only private or link-local IPv4 scope");
    }
    if prefix == 31 {
        return Err("the live LAN discovery fixture excludes /31 subnets");
    }
    Ipv4Subnet::new(address, prefix)
        .map_err(|_| "live LAN discovery is limited to /24 or narrower IPv4 subnets")
}

/// Return redacted aggregate errors when any configured device is missing or
/// discovered at an address different from its configured expected IP.
pub fn exact_ip_failures(
    expected: &[ExpectedDevice],
    discovered: &[(String, IpAddr)],
) -> Vec<String> {
    let mut failures = Vec::new();
    for device in expected {
        let matches = discovered
            .iter()
            .filter(|(device_key, _)| device_key == &device.device_key)
            .collect::<Vec<_>>();
        match matches.as_slice() {
            [] => failures.push(format!(
                "{}: not discovered (expected {})",
                crate::runner::redact_device_key(&device.device_key),
                device.lan_ip
            )),
            [(_, actual)] if *actual == device.lan_ip => {}
            [(_, actual)] => failures.push(format!(
                "{}: discovered at {}, expected {}",
                crate::runner::redact_device_key(&device.device_key),
                actual,
                device.lan_ip
            )),
            _ => failures.push(format!(
                "{}: multiple discovered addresses for one configured device",
                crate::runner::redact_device_key(&device.device_key)
            )),
        }
    }
    for (device_key, _) in discovered {
        if !expected
            .iter()
            .any(|device| device.device_key == *device_key)
        {
            failures.push(format!(
                "{}: discovery returned an unconfigured device",
                crate::runner::redact_device_key(device_key)
            ));
        }
    }
    failures
}
