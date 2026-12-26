//! Explicit opt-in, read-only TCP validation for E3800 and E3800LFP devices.
//!
//! This target is excluded from ordinary test runs by the `hardware-tests`
//! feature and the test is ignored. Run it only with a local config and an
//! explicitly reachable device; see `tests/README.md`.

#[path = "config.rs"]
#[allow(dead_code)]
mod config;
#[path = "e3800_readonly_harness.rs"]
mod harness;
#[path = "runner_harness.rs"]
#[allow(dead_code)]
mod runner;

use harness::{
    FIRST_READ_DELAY, READ_WINDOW, RETRY_DELAY, ReadTiming, SOCKET_TIMEOUT, readings_are_complete,
    validate_tcp,
};
use runner::{
    DeviceCheckOutcome, E3800Candidate, preflight_e3800_targets, redact_device_key, run_devices,
};

#[tokio::test]
#[ignore = "requires an explicitly configured E3800/E3800LFP and a real local device"]
async fn configured_e3800_devices_return_required_readings_read_only() {
    let config = config::HardwareConfig::load().unwrap_or_else(|error| panic!("{error}"));
    let candidates = config
        .enabled_devices()
        .map(|device| E3800Candidate {
            device_key: device.device_key().to_owned(),
            model: device.model().to_owned(),
            lan_ip: device.lan_ip().map(str::to_owned),
            auth_key_base64: Some(device.auth_key_base64().to_owned()),
        })
        .collect::<Vec<_>>();
    let devices = preflight_e3800_targets(candidates).unwrap_or_else(|errors| {
        panic!(
            "E3800 TCP eligibility preflight failed before connecting: {}",
            errors.join("; ")
        )
    });

    // All model/IP eligibility has passed above before this runner can open a
    // socket. A failed device is recorded and later devices are still read.
    let summary = run_devices(
        &devices,
        |device| redact_device_key(&device.device_key),
        |device| {
            Box::pin(async move {
                let result = validate_tcp(
                    device.lan_ip.clone(),
                    &device.auth_key_base64,
                    &device.model,
                    6607,
                    ReadTiming {
                        window: READ_WINDOW,
                        socket_timeout: SOCKET_TIMEOUT,
                        retry_delay: RETRY_DELAY,
                        first_read_delay: FIRST_READ_DELAY,
                    },
                )
                .await;
                match result {
                    Err(_) => {
                        eprintln!(
                            "{} ({}): read-only transport failed; details redacted",
                            redact_device_key(&device.device_key),
                            device.model
                        );
                        DeviceCheckOutcome::failed(1)
                    }
                    Ok(result) if readings_are_complete(&result.readings) => {
                        eprintln!(
                            "{} ({}): required readings succeeded after {} attempt(s)",
                            redact_device_key(&device.device_key),
                            device.model,
                            result.attempts
                        );
                        DeviceCheckOutcome::passed(1)
                    }
                    Ok(result) => {
                        eprintln!(
                            "{} ({}): required readings incomplete after {} attempt(s); values redacted",
                            redact_device_key(&device.device_key),
                            device.model,
                            result.attempts
                        );
                        DeviceCheckOutcome::failed(1)
                    }
                }
            })
        },
    )
    .await;

    assert_eq!(summary.devices_checked, devices.len());
    assert!(
        summary.failed_devices.is_empty(),
        "E3800 read-only validation failed: {}",
        summary.report()
    );
}
