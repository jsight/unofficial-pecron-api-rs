#[path = "config.rs"]
mod config;
#[path = "runner_harness.rs"]
#[allow(dead_code)]
mod runner;

use runner::{DeviceCheckOutcome, redact_device_key, run_devices, status_has_required_values};
use unofficial_pecron_api_rs::{StatusSource, WifiTcpStatusSource};

#[tokio::test]
#[ignore = "requires an explicit local hardware config and a real Pecron device"]
async fn configured_local_transports_return_status_without_writing_controls() {
    let config = config::HardwareConfig::load().unwrap_or_else(|error| panic!("{error}"));
    let devices = config.enabled_devices().collect::<Vec<_>>();
    let summary = run_devices(
        &devices,
        |device| redact_device_key(device.device_key()),
        |device| {
            Box::pin(async move {
                let mut checked_transports = 0;
                let mut passed = true;

                if let Some(lan_ip) = device.lan_ip() {
                    checked_transports += 1;
                    match WifiTcpStatusSource::for_model(
                        lan_ip,
                        device.auth_key_base64(),
                        device.model(),
                    ) {
                        Ok(source) => match source.read_status(device.device_key()).await {
                            Ok(Some(status)) if status_has_required_values(&status.values) => eprintln!(
                                "{}: read-only Wi-Fi status succeeded ({} fields)",
                                redact_device_key(device.device_key()),
                                status.values.len()
                            ),
                            _ => {
                                eprintln!(
                                    "{}: read-only Wi-Fi status failed or required readings are missing; details redacted",
                                    redact_device_key(device.device_key())
                                );
                                passed = false;
                            }
                        },
                        Err(_) => {
                            eprintln!(
                                "{}: invalid Wi-Fi test settings; details redacted",
                                redact_device_key(device.device_key())
                            );
                            passed = false;
                        }
                    }
                }

                if let Some(ble_address) = device.ble_address() {
                    checked_transports += 1;
                    match unofficial_pecron_api_rs::transport::ble::BleTransport::new(
                        device.auth_key_base64(),
                        Some(ble_address.to_owned()),
                        Some(device.device_key().to_owned()),
                    )
                    .await
                    {
                        Ok(mut transport) => {
                            let connect_result = transport.connect().await;
                            let status_result = match connect_result {
                                Ok(()) => transport.read_status().await,
                                Err(error) => Err(error),
                            };
                            // Always close the session, including after a failed status read.
                            transport.disconnect().await;
                            match status_result {
                                Ok(values) if status_has_required_values(&values) => eprintln!(
                                    "{}: read-only BLE status succeeded ({} fields)",
                                    redact_device_key(device.device_key()),
                                    values.len()
                                ),
                                _ => {
                                    eprintln!(
                                        "{}: read-only BLE status failed or required readings are missing; details redacted",
                                        redact_device_key(device.device_key())
                                    );
                                    passed = false;
                                }
                            }
                        }
                        Err(_) => {
                            eprintln!(
                                "{}: could not initialize BLE test transport; details redacted",
                                redact_device_key(device.device_key())
                            );
                            passed = false;
                        }
                    }
                }

                if checked_transports == 0 {
                    eprintln!(
                        "{}: no local transport is configured",
                        redact_device_key(device.device_key())
                    );
                    return DeviceCheckOutcome::failed(0);
                }
                if passed {
                    DeviceCheckOutcome::passed(checked_transports)
                } else {
                    DeviceCheckOutcome::failed(checked_transports)
                }
            })
        },
    )
    .await;

    assert!(
        summary.checks_attempted > 0,
        "no local transport was configured; {}",
        summary.report()
    );
    assert!(
        summary.failed_devices.is_empty(),
        "one or more read-only hardware checks failed: {}",
        summary.report()
    );
}
