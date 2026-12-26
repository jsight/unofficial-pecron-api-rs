use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use serde_json::{Map, Value, json};

use super::*;
use crate::{
    MonitorQuality, SecretString, TslEnumValue, TslIntSpec, transport::selection::SourceOutcome,
};

struct FakeCloud {
    devices: Vec<Device>,
    catalog: Map<String, Value>,
    tsl: Vec<TslProperty>,
    fail: bool,
    device_calls: AtomicUsize,
    catalog_calls: AtomicUsize,
    tsl_calls: AtomicUsize,
}

impl FakeCloud {
    fn successful() -> Self {
        Self {
            devices: vec![Device {
                device_name: "E1500".into(),
                product_key: "product-1".into(),
                device_key: "device-1".into(),
                product_name: "E1500 LFP".into(),
                online: true,
                ..Device::default()
            }],
            catalog: Map::from_iter([("product-1".into(), json!("E1500 LFP"))]),
            tsl: vec![
                TslProperty {
                    datapoint_id: None,
                    code: "zeta_switch".into(),
                    name: "Zeta".into(),
                    data_type: "bool".into(),
                    sub_type: "RW".into(),
                    writable: true,
                    specs: None,
                    enum_values: vec![],
                    int_spec: None,
                },
                TslProperty {
                    datapoint_id: None,
                    code: "alpha_mode".into(),
                    name: "Mode".into(),
                    data_type: "enum".into(),
                    sub_type: "R".into(),
                    writable: false,
                    specs: None,
                    enum_values: vec![TslEnumValue {
                        value: "1".into(),
                        name: "Normal".into(),
                    }],
                    int_spec: Some(TslIntSpec {
                        min: Some("0".into()),
                        max: Some("2".into()),
                        step: Some("1".into()),
                        unit: None,
                    }),
                },
            ],
            fail: false,
            device_calls: AtomicUsize::new(0),
            catalog_calls: AtomicUsize::new(0),
            tsl_calls: AtomicUsize::new(0),
        }
    }

    fn failing() -> Self {
        Self {
            fail: true,
            ..Self::successful()
        }
    }
}

#[async_trait]
impl CloudDiagnosticApi for FakeCloud {
    async fn list_bound_devices(&self) -> Result<Vec<Device>> {
        self.device_calls.fetch_add(1, Ordering::SeqCst);
        if self.fail {
            Err(crate::PecronError::Authentication {
                message: "secret-email@example.invalid access-token=private".into(),
                code: Some(401),
            })
        } else {
            Ok(self.devices.clone())
        }
    }

    async fn product_catalog(&self) -> Result<Map<String, Value>> {
        self.catalog_calls.fetch_add(1, Ordering::SeqCst);
        if self.fail {
            Err(crate::PecronError::Transport(
                "password=private api-token=private".into(),
            ))
        } else {
            Ok(self.catalog.clone())
        }
    }

    async fn product_tsl(&self, _device: &Device) -> Result<Vec<TslProperty>> {
        self.tsl_calls.fetch_add(1, Ordering::SeqCst);
        if self.fail {
            Err(crate::PecronError::RateLimited {
                code: Some(4026),
                message: "refresh-token=private".into(),
                retry_after: None,
            })
        } else {
            Ok(self.tsl.clone())
        }
    }
}

fn configured_device() -> ConfigDevice {
    ConfigDevice {
        product_key: "product-1".into(),
        device_key: "device-1".into(),
        name: "Power station".into(),
        product_name: Some("E1500 LFP".into()),
        auth_key: Some(SecretString::new("AAAAAAAAAAAAAAAAAAAAAA==")),
        lan_ip: Some("192.0.2.55".parse().unwrap()),
        ble_enabled: Some(true),
        ble_address: Some("AA:BB:CC:DD:EE:FF".into()),
        ..ConfigDevice::default()
    }
}

fn configured_app() -> AppConfig {
    let mut config = AppConfig {
        email: Some("operator@example.invalid".into()),
        password: Some(SecretString::new("private-password")),
        ..AppConfig::default()
    };
    config.devices.push(configured_device());
    config
}

fn status_with_sensitive_raw() -> DeviceStatus {
    let raw = Map::from_iter([
        (
            "host_packet_data_jdb".into(),
            json!({
                "host_packet_electric_percentage": 75,
                "host_packet_voltage": 48.0,
                "host_packet_temp": 22,
                "auth_key": "raw-auth-secret"
            }),
        ),
        ("new_firmware_field".into(), json!({"safe": 1})),
        ("email".into(), json!("device-owner@example.invalid")),
    ]);
    DeviceStatus {
        device_key: "device-1".into(),
        device_name: "Power station".into(),
        product_name: "E1500 LFP".into(),
        model: "E1500".into(),
        source: Some(TransportKind::Wifi),
        cloud_availability: None,
        quality: MonitorQuality::Telemetry,
        observed_age_seconds: Some(2),
        telemetry: Some(DeviceTelemetry {
            battery_percentage: Some(75),
            sensors: Map::from_iter([("battery_percent".into(), json!(75))]),
            raw,
            ..DeviceTelemetry::default()
        }),
        fresh_observations: None,
        mqtt_resync: None,
        mqtt_ingress_resync: None,
        mqtt_gap_generation: None,
        source_outcomes: vec![
            SourceOutcome {
                source: TransportKind::Ble,
                attempted: true,
                returned_data: false,
                timed_out: true,
                failed: true,
                attempts: 2,
            },
            SourceOutcome {
                source: TransportKind::Wifi,
                attempted: true,
                returned_data: true,
                timed_out: false,
                failed: false,
                attempts: 1,
            },
        ],
        battery_capacity_wh: Some(1536.0),
        net_battery_power_w: None,
        discharge_time_minutes: None,
        discharge_time_unreliable_from_local: false,
        charge_time_minutes: None,
        estimated_empty_minutes: None,
        estimated_full_minutes: None,
        charging_packs: vec![],
    }
}

#[tokio::test]
async fn offline_status_diagnostics_preserve_local_data_and_cloud_guidance() {
    let mut status = status_with_sensitive_raw();
    status.cloud_availability = Some(crate::CloudAvailabilitySnapshot {
        online: Some(false),
        mqtt_connected: Some(false),
        system_error_code: Some(4021),
        mqtt_ingress_resync: None,
    });
    let report = DiagnosticReport::collect(&configured_app(), None, &[status]).await;
    let device = &report.devices[0];

    assert_eq!(device.online, Some(false));
    assert_eq!(device.selected_transport, Some(TransportKind::Wifi));
    assert_eq!(device.telemetry_quality, Some(MonitorQuality::Telemetry));
    assert!(
        device.recommendations.iter().any(|recommendation| {
            recommendation.contains("local telemetry is still available")
        })
    );
    assert!(
        device
            .recommendations
            .iter()
            .any(|recommendation| recommendation.contains("MQTT is disconnected"))
    );
}

#[tokio::test]
async fn report_checks_pair_catalog_tsl_and_only_reports_secret_presence() {
    let cloud = FakeCloud::successful();
    let config = configured_app();
    let report = DiagnosticReport::collect(&config, Some(&cloud), &[]).await;

    assert!(report.configuration_valid);
    assert_eq!(report.configuration.state, DiagnosticState::Passed);
    assert!(report.account_credentials_configured);
    assert_eq!(report.cloud_account.state, DiagnosticState::Passed);
    assert_eq!(report.cloud_catalog.state, DiagnosticState::Passed);
    let device = &report.devices[0];
    assert_eq!(device.account_binding.state, DiagnosticState::Passed);
    assert_eq!(device.product_catalog.state, DiagnosticState::Passed);
    assert_eq!(device.product_tsl.state, DiagnosticState::Passed);
    assert_eq!(device.catalog_model.as_deref(), Some("E1500 LFP"));
    assert_eq!(device.online, Some(true));
    assert!(device.local_auth_key_configured);
    assert!(device.lan_ip_configured && device.ble_enabled && device.ble_address_configured);
    let controls = device.control_catalog.as_ref().unwrap();
    assert_eq!(controls.property_count, 2);
    assert_eq!(controls.writable_count, 1);
    assert_eq!(controls.read_only_count, 1);
    assert_eq!(controls.enum_count, 1);
    assert_eq!(controls.integer_spec_count, 1);
    assert_eq!(controls.writable_codes(), ["zeta_switch"]);
    assert_eq!(
        controls.properties[0].code, "alpha_mode",
        "control properties have stable code order"
    );
    assert_eq!(cloud.device_calls.load(Ordering::SeqCst), 1);
    assert_eq!(cloud.catalog_calls.load(Ordering::SeqCst), 1);
    assert_eq!(cloud.tsl_calls.load(Ordering::SeqCst), 1);

    let serialized = report.to_json().unwrap();
    for secret in [
        "private-password",
        "AAAAAAAAAAAAAAAAAAAAAA==",
        "operator@example.invalid",
    ] {
        assert!(!serialized.contains(secret));
    }
    assert!(serialized.contains("account_credentials_configured"));
}

#[tokio::test]
async fn report_warns_when_device_key_is_bound_under_another_product() {
    let mut cloud = FakeCloud::successful();
    cloud.devices[0].product_key = "other-product".into();
    let mut config = configured_app();
    config.devices[0].product_key = "product-1".into();
    let report = DiagnosticReport::collect(&config, Some(&cloud), &[]).await;
    let device = &report.devices[0];

    assert_eq!(device.account_binding.state, DiagnosticState::Warning);
    assert_eq!(device.online, Some(true));
    assert_eq!(device.product_catalog.state, DiagnosticState::Passed);
    assert_eq!(device.product_tsl.state, DiagnosticState::Passed);
    assert!(
        device
            .recommendations
            .iter()
            .any(|suggestion| { suggestion.contains("match the product") })
    );
}

#[tokio::test]
async fn cloud_failures_are_sanitized_and_tsl_errors_are_actionable() {
    let cloud = FakeCloud::failing();
    let report = DiagnosticReport::collect(&configured_app(), Some(&cloud), &[]).await;
    assert_eq!(report.cloud_account.state, DiagnosticState::Failed);
    assert!(
        report
            .cloud_account
            .summary
            .contains("authentication failed")
    );
    assert_eq!(report.cloud_catalog.state, DiagnosticState::Failed);
    assert!(
        report
            .cloud_catalog
            .summary
            .contains("could not be reached")
    );
    assert_eq!(report.configuration.state, DiagnosticState::Passed);
    assert_eq!(
        report.devices[0].account_binding.state,
        DiagnosticState::Failed
    );
    assert_eq!(report.devices[0].product_tsl.state, DiagnosticState::Failed);
    assert!(
        report.devices[0]
            .product_tsl
            .summary
            .contains("rate-limited")
    );
    assert!(report.devices[0].control_catalog.is_none());
    assert!(
        report.devices[0]
            .recommendations
            .iter()
            .any(|suggestion| { suggestion.contains("Product TSL could not be read") })
    );
    let serialized = report.to_json().unwrap();
    for secret in ["secret-email", "private", "refresh-token"] {
        assert!(!serialized.contains(secret));
    }
    assert!(!serialized.contains("access-token"));
}

#[tokio::test]
async fn empty_tsl_is_distinguished_from_an_unavailable_tsl_request() {
    let mut cloud = FakeCloud::successful();
    cloud.tsl.clear();
    let report = DiagnosticReport::collect(&configured_app(), Some(&cloud), &[]).await;
    let device = &report.devices[0];

    assert_eq!(device.product_tsl.state, DiagnosticState::Warning);
    let controls = device.control_catalog.as_ref().unwrap();
    assert_eq!(controls.property_count, 0);
    assert!(controls.writable_codes().is_empty());
    assert!(
        device
            .recommendations
            .iter()
            .any(|suggestion| suggestion.contains("TSL is empty"))
    );
}

#[tokio::test]
async fn invalid_configuration_has_a_safe_validation_result() {
    let mut config = configured_app();
    config.poll_interval = 1;
    config.email = Some("  ".into());
    let report = DiagnosticReport::collect(&config, None, &[]).await;

    assert!(!report.configuration_valid);
    assert!(!report.account_credentials_configured);
    assert_eq!(report.configuration.state, DiagnosticState::Failed);
    assert!(
        report
            .configuration
            .summary
            .contains("review device identities and settings")
    );
    let serialized = report.to_json().unwrap();
    assert!(!serialized.contains("private-password"));
    assert!(!serialized.contains("AAAAAAAAAAAAAAAAAAAAAA=="));
}

#[tokio::test]
async fn local_only_report_includes_source_health_and_scrubbed_raw_inspection() {
    let mut config = configured_app();
    config.email = None;
    config.password = None;
    let status = status_with_sensitive_raw();
    let report = DiagnosticReport::collect(&config, None, &[status]).await;
    let device = &report.devices[0];

    assert_eq!(report.cloud_account.state, DiagnosticState::NotChecked);
    assert_eq!(report.cloud_catalog.state, DiagnosticState::NotChecked);
    assert_eq!(report.configuration.state, DiagnosticState::Passed);
    assert_eq!(device.account_binding.state, DiagnosticState::NotChecked);
    assert_eq!(device.product_tsl.state, DiagnosticState::NotChecked);
    assert!(!report.account_credentials_configured);
    assert_eq!(device.selected_transport, Some(TransportKind::Wifi));
    assert_eq!(device.observed_age_seconds, Some(2));
    assert_eq!(device.telemetry_quality, Some(MonitorQuality::Telemetry));
    assert_eq!(device.sources.len(), 2);
    assert!(device.sources[0].attempted && device.sources[0].timed_out);
    assert!(device.sources[0].failed);
    assert!(!device.sources[0].returned_data);
    assert_eq!(device.sources[0].attempts, 2);
    assert!(device.sources[1].attempted && device.sources[1].returned_data);
    let raw = device.raw_inspection.as_ref().unwrap();
    assert_eq!(raw.known_fields[0].value, json!(75));
    assert_eq!(raw.unknown_fields["new_firmware_field"], json!({"safe": 1}));
    assert_eq!(raw.raw["host_packet_data_jdb"]["auth_key"], "[REDACTED]");
    assert_eq!(raw.raw["email"], "[REDACTED]");
    let serialized = report.to_json().unwrap();
    assert!(!serialized.contains("raw-auth-secret"));
    assert!(!serialized.contains("device-owner@example.invalid"));
}

#[tokio::test]
async fn offline_monitor_status_adds_a_reachability_recommendation() {
    let mut status = status_with_sensitive_raw();
    status.source = None;
    status.quality = MonitorQuality::Offline;
    status.telemetry = None;
    status.observed_age_seconds = None;
    let report = DiagnosticReport::collect(&configured_app(), None, &[status]).await;
    let device = &report.devices[0];

    assert_eq!(device.telemetry_quality, Some(MonitorQuality::Offline));
    assert!(device.selected_transport.is_none());
    assert!(device.raw_inspection.is_none());
    assert!(
        device
            .recommendations
            .iter()
            .any(|suggestion| suggestion.contains("No transport returned status"))
    );
}

#[test]
fn sensitive_values_are_redacted_recursively_without_dropping_unknown_data() {
    let value = json!({
        "nested": [
            {"authKey": "secret", "product_key": "product-secret", "deviceKey": "preserved-device-key"},
            {"refresh_token": "refresh-secret", "future_metric": 42}
        ],
        "wrapped_json": "{\"access_token\":\"wrapped-secret\",\"future_metric\":7}",
        "password_hint": "also-redacted",
        "unrelated": "retained"
    });
    let redacted = redact_sensitive_value(&value);
    assert_eq!(redacted["nested"][0]["authKey"], "[REDACTED]");
    assert_eq!(redacted["nested"][0]["product_key"], "[REDACTED]");
    assert_eq!(redacted["nested"][0]["deviceKey"], "preserved-device-key");
    assert_eq!(redacted["nested"][1]["refresh_token"], "[REDACTED]");
    assert_eq!(redacted["nested"][1]["future_metric"], 42);
    assert_eq!(redacted["password_hint"], "[REDACTED]");
    assert_eq!(redacted["unrelated"], "retained");
    let wrapped: Value = serde_json::from_str(redacted["wrapped_json"].as_str().unwrap()).unwrap();
    assert_eq!(wrapped["access_token"], "[REDACTED]");
    assert_eq!(wrapped["future_metric"], 7);
}

#[test]
fn control_catalog_is_stable_and_empty_tsl_is_an_empty_capability_set() {
    let catalog = inspect_controls(&FakeCloud::successful().tsl);
    assert_eq!(catalog.properties[0].code, "alpha_mode");
    assert_eq!(catalog.writable_codes(), ["zeta_switch"]);
    assert_eq!(inspect_controls(&[]).property_count, 0);
    assert!(inspect_controls(&[]).writable_codes().is_empty());
}
