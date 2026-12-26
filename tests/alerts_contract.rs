#[cfg(feature = "cloud-mqtt")]
use std::collections::HashMap;
use std::{
    collections::{HashSet, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use async_trait::async_trait;
use unofficial_pecron_api_rs::transport::selection::FreshTelemetryObservation;
use unofficial_pecron_api_rs::{
    AlertChannel, AlertConfig, AlertDeliveryError, AlertEndpointConfig, AlertFailureKind,
    AlertKind, AlertManager, AlertNotification, AlertSender, ChargingPackStatus, Device,
    DeviceStatus, DeviceTelemetry, Monitor, MonitorDevice, MonitorPolicy, MonitorQuality,
    MonitorSnapshot, PecronError, ReqwestAlertSender, SecretString, SourceObservation,
    StatusSource, TelegramAlertConfig, TransportCoordinator, TransportKind, TransportMode,
    TransportPolicy,
};
#[cfg(feature = "cloud-mqtt")]
use unofficial_pecron_api_rs::{CloudMqttEvent, MqttStatusCache};

#[allow(dead_code)]
mod support;

#[derive(Default)]
struct FakeSender {
    calls: Mutex<Vec<(AlertChannel, AlertNotification)>>,
    failures: Mutex<HashSet<AlertChannel>>,
}

#[async_trait]
impl AlertSender for FakeSender {
    async fn send(
        &self,
        _config: &AlertConfig,
        channel: AlertChannel,
        notification: &AlertNotification,
    ) -> std::result::Result<(), AlertDeliveryError> {
        self.calls
            .lock()
            .unwrap()
            .push((channel, notification.clone()));
        if self.failures.lock().unwrap().contains(&channel) {
            return Err(AlertDeliveryError {
                channel,
                kind: AlertFailureKind::Transport,
            });
        }
        Ok(())
    }
}

fn sender() -> Arc<FakeSender> {
    Arc::new(FakeSender::default())
}

fn manager(config: AlertConfig, delivery: Arc<FakeSender>) -> AlertManager {
    AlertManager::with_sender(config, delivery).unwrap()
}

struct ScriptedLocalSource {
    observations: Mutex<VecDeque<serde_json::Map<String, serde_json::Value>>>,
}

struct QueuedMonitorLocalSource {
    responses: Mutex<VecDeque<Option<serde_json::Map<String, serde_json::Value>>>>,
    next_observed_at_unix_nanos: AtomicU64,
}

#[cfg(feature = "cloud-mqtt")]
struct ScriptedMqttSource {
    observations: Mutex<VecDeque<Option<SourceObservation>>>,
}

#[async_trait]
impl StatusSource for ScriptedLocalSource {
    fn kind(&self) -> TransportKind {
        TransportKind::Wifi
    }

    async fn read_status(
        &self,
        _device_key: &str,
    ) -> unofficial_pecron_api_rs::Result<Option<SourceObservation>> {
        Ok(self
            .observations
            .lock()
            .unwrap()
            .pop_front()
            .map(SourceObservation::now))
    }
}

#[async_trait]
impl StatusSource for QueuedMonitorLocalSource {
    fn kind(&self) -> TransportKind {
        TransportKind::Wifi
    }

    async fn read_status(
        &self,
        _device_key: &str,
    ) -> unofficial_pecron_api_rs::Result<Option<SourceObservation>> {
        Ok(self
            .responses
            .lock()
            .unwrap()
            .pop_front()
            .flatten()
            .map(|values| {
                let mut observation = SourceObservation::now(values);
                observation.observed_at_unix_nanos = self
                    .next_observed_at_unix_nanos
                    .fetch_add(1_000_000_000, Ordering::Relaxed);
                observation
            }))
    }
}

fn monitor_with_local_responses(
    device_key: &str,
    responses: impl IntoIterator<Item = Option<serde_json::Map<String, serde_json::Value>>>,
) -> Monitor {
    let source = Arc::new(QueuedMonitorLocalSource {
        responses: Mutex::new(responses.into_iter().collect()),
        next_observed_at_unix_nanos: AtomicU64::new(1_700_000_000_000_000_000),
    });
    let mut transport_policy =
        TransportPolicy::new(TransportMode::WifiOnly, std::time::Duration::from_secs(1)).unwrap();
    transport_policy.stale_after = std::time::Duration::from_secs(2);
    let coordinator =
        Arc::new(TransportCoordinator::new(transport_policy, "E1500LFP", vec![source]).unwrap());
    let device = Device {
        device_key: device_key.into(),
        product_key: "SYNTHETIC".into(),
        product_name: "E1500LFP".into(),
        ..Device::default()
    };
    Monitor::new(
        MonitorPolicy::new(std::time::Duration::from_secs(1), TransportMode::WifiOnly).unwrap(),
        vec![MonitorDevice::new(device, coordinator)],
    )
    .unwrap()
}

#[cfg(feature = "cloud-mqtt")]
#[async_trait]
impl StatusSource for ScriptedMqttSource {
    fn kind(&self) -> TransportKind {
        TransportKind::CloudMqtt
    }

    async fn read_status(
        &self,
        _device_key: &str,
    ) -> unofficial_pecron_api_rs::Result<Option<SourceObservation>> {
        Ok(self.observations.lock().unwrap().pop_front().flatten())
    }
}

fn config_with_all_channels() -> AlertConfig {
    AlertConfig {
        low_battery_percent: Some(20),
        cooldown_minutes: Some(30),
        recovery_notifications: false,
        telegram: TelegramAlertConfig {
            enabled: true,
            bot_token: Some(SecretString::new("test-token")),
            chat_id: Some("test-chat".into()),
        },
        ntfy: AlertEndpointConfig {
            enabled: true,
            url: Some(SecretString::new("http://ntfy.local/pecron")),
        },
        webhook: AlertEndpointConfig {
            enabled: true,
            url: Some(SecretString::new("https://hooks.example/pecron")),
        },
    }
}

fn snapshot_with_telemetry(
    device_key: &str,
    source: TransportKind,
    frame: serde_json::Value,
) -> MonitorSnapshot {
    snapshot_with_device_telemetry(
        device_key,
        source,
        DeviceTelemetry::from_json(&frame).unwrap(),
    )
}

fn snapshot_with_device_telemetry(
    device_key: &str,
    source: TransportKind,
    telemetry: DeviceTelemetry,
) -> MonitorSnapshot {
    MonitorSnapshot {
        collected_at_unix_ms: 10_000_000,
        arrival_id_cutoff: None,
        devices: vec![DeviceStatus {
            device_key: device_key.into(),
            device_name: device_key.into(),
            product_name: "E1500LFP".into(),
            model: "E1500LFP".into(),
            source: Some(source),
            cloud_availability: None,
            quality: MonitorQuality::Telemetry,
            observed_age_seconds: Some(0),
            telemetry: Some(telemetry),
            fresh_observations: None,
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
        }],
    }
}

fn snapshot_from_coordinated_status(
    device_key: &str,
    status: unofficial_pecron_api_rs::CoordinatedStatus,
) -> MonitorSnapshot {
    let telemetry = status
        .telemetry
        .expect("the scripted local source returns a display sample");
    let source = status.primary_source.unwrap_or(TransportKind::Wifi);
    let mut snapshot = snapshot_with_device_telemetry(device_key, source, telemetry);
    snapshot.devices[0].fresh_observations = Some(status.fresh_observations);
    snapshot
}

fn fresh_observation(
    source: TransportKind,
    telemetry: DeviceTelemetry,
    accumulated_telemetry: Option<DeviceTelemetry>,
    arrival_id: u64,
) -> FreshTelemetryObservation {
    FreshTelemetryObservation {
        source,
        telemetry,
        accumulated_telemetry,
        arrival_id,
        ..FreshTelemetryObservation::default()
    }
}

fn webhook_notification() -> AlertNotification {
    AlertNotification {
        kind: AlertKind::LowBattery,
        device_key: "device-a".into(),
        device_name: "Garage Power".into(),
        battery_percent: 7.0,
        voltage: Some(51.26),
        remain_minutes: Some(125),
        message: "⚠️ Pecron Low Battery Alert\nDevice: Garage Power\nBattery: 7%\nVoltage: 51.3V\nRemaining: 2h 5m".into(),
    }
}

#[tokio::test]
async fn managed_alert_remaining_time_matches_upstream_payload_contract() {
    use TransportKind::{Ble, CloudMqtt, CloudRest, Wifi};
    use serde_json::{Value, json};

    let cases = [
        (CloudMqtt, 10, None, Some(0), "0h 0m"),
        (CloudMqtt, 10, Some(json!(125)), Some(125), "2h 5m"),
        (
            CloudMqtt,
            10,
            Some(json!(65_535)),
            Some(65_535),
            "1092h 15m",
        ),
        (CloudMqtt, 51, Some(json!(5)), Some(5), "0h 5m"),
        (Wifi, 10, Some(json!(0)), Some(0), "0h 0m"),
        (Wifi, 10, Some(json!(-61)), Some(-61), "-2h 59m"),
        (Wifi, 50, Some(json!(5)), Some(5), "0h 5m"),
        (Wifi, 51, Some(json!(5)), Some(-1), "-1h 59m"),
        (Wifi, 51, Some(json!(6)), Some(6), "0h 6m"),
        (Ble, 51, None, Some(-1), "-1h 59m"),
        (Ble, 10, Some(Value::Null), Some(0), "0h 0m"),
        (Ble, 10, Some(json!(true)), Some(1), "0h 1m"),
        (CloudRest, 10, None, Some(0), "0h 0m"),
        (CloudRest, 51, Some(json!(-1)), Some(-1), "-1h 59m"),
        (CloudRest, 51, Some(json!(0)), Some(0), "0h 0m"),
        (CloudMqtt, 10, Some(json!("malformed")), None, "unknown"),
    ];
    for (source, battery, minutes, expected_minutes, expected_text) in cases {
        let mut raw = json!({
            "battery_percentage": battery,
            "host_packet_data_jdb": {"host_packet_voltage": 51.26},
        });
        if let Some(minutes) = &minutes {
            raw["remain_time"] = minutes.clone();
        }
        let reading = if source == CloudRest {
            let mut values = vec![
                json!({"resourceCode":"battery_percentage","resourceValce":battery.to_string(),"dataType":"INT"}),
                json!({"resourceCode":"host_packet_data_jdb","resourceValce":raw["host_packet_data_jdb"].to_string(),"dataType":"STRUCT"}),
            ];
            if let Some(minutes) = minutes {
                values.push(json!({"resourceCode":"remain_time","resourceValce":minutes.to_string(),"dataType":"INT"}));
            }
            DeviceTelemetry::from_api(&values)
        } else {
            DeviceTelemetry::from_json(&raw).unwrap()
        };
        let (address, server) = support::mock_http_once(204, "").await.unwrap();
        let config = AlertConfig {
            low_battery_percent: Some(60),
            webhook: AlertEndpointConfig {
                enabled: true,
                url: Some(SecretString::new(format!("http://{address}/notify"))),
            },
            ..AlertConfig::default()
        };
        let mut manager = AlertManager::new(config).unwrap();
        let mut snapshot = snapshot_with_device_telemetry("test-device", source, reading.clone());
        let accumulated = (source == CloudMqtt).then_some(reading.clone());
        snapshot.devices[0].fresh_observations =
            Some(vec![fresh_observation(source, reading, accumulated, 1)]);
        let notices = manager.observe_snapshot(&snapshot).await;
        let message = format!(
            "⚠️ Pecron Low Battery Alert\nDevice: test-device\nBattery: {battery}%\nVoltage: 51.3V\nRemaining: {expected_text}"
        );
        assert_eq!(
            notices.as_slice(),
            std::slice::from_ref(&message),
            "{source:?}"
        );
        let request = String::from_utf8(server.await.unwrap().unwrap()).unwrap();
        let (_, body) = request.split_once("\r\n\r\n").unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(body).unwrap(),
            json!({
                "device_key": "test-device",
                "battery_percent": battery,
                "voltage": 51.26,
                "remain_minutes": expected_minutes,
                "message": message,
            }),
            "{source:?}"
        );
    }

    let delivery = sender();
    let mut manager = manager(config_with_all_channels(), delivery.clone());
    let sample = DeviceTelemetry::from_json(&json!({
        "battery_percentage": 10, "host_packet_data_jdb": {"host_packet_voltage": 51.26},
    }))
    .unwrap();
    assert_eq!(sample.remain_time, None);
    let snapshot = snapshot_with_device_telemetry("embedding", Wifi, sample);
    assert!(manager.observe_snapshot(&snapshot).await[0].ends_with("Remaining: unknown"));
    let explicit = manager
        .observe_at("explicit", None, 10.0, Some(51.26), None, 10_000.0)
        .await
        .unwrap()
        .notification
        .unwrap();
    assert_eq!(explicit.remain_minutes, None);
    assert!(explicit.message.ends_with("Remaining: unknown"));
}

#[tokio::test]
async fn concrete_webhook_sender_posts_json_and_maps_non_success_without_leaking_response() {
    let (address, server) = support::mock_http_once(503, "webhook-response-secret")
        .await
        .unwrap();
    let config = AlertConfig {
        webhook: AlertEndpointConfig {
            enabled: true,
            url: Some(SecretString::new(format!(
                "http://{address}/notify?token=url-secret"
            ))),
        },
        ..AlertConfig::default()
    };
    let sender = ReqwestAlertSender::new().unwrap();
    let error = sender
        .send(&config, AlertChannel::Webhook, &webhook_notification())
        .await
        .unwrap_err();
    assert_eq!(error.kind, AlertFailureKind::Rejected);
    assert!(!error.to_string().contains("response-secret"));
    assert!(!error.to_string().contains("url-secret"));

    let request = server.await.unwrap().unwrap();
    let request = String::from_utf8(request).unwrap();
    assert!(request.starts_with("POST /notify?token=url-secret HTTP/1.1\r\n"));
    assert!(
        request
            .to_ascii_lowercase()
            .contains("content-type: application/json")
    );
    assert!(request.contains("\"battery_percent\":7"));
    assert!(request.contains("\"device_key\":\"device-a\""));
}

#[tokio::test]
async fn concrete_webhook_sender_accepts_a_successful_response() {
    let (address, server) = support::mock_http_once(204, "").await.unwrap();
    let config = AlertConfig {
        webhook: AlertEndpointConfig {
            enabled: true,
            url: Some(SecretString::new(format!("http://{address}/notify"))),
        },
        ..AlertConfig::default()
    };
    let sender = ReqwestAlertSender::new().unwrap();
    sender
        .send(&config, AlertChannel::Webhook, &webhook_notification())
        .await
        .unwrap();
    let request = server.await.unwrap().unwrap();
    assert!(request.starts_with(b"POST /notify HTTP/1.1\r\n"));
}

#[tokio::test]
async fn concrete_sender_does_not_follow_redirects_to_a_second_host() {
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target_address = target.local_addr().unwrap();
    let source = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source_address = source.local_addr().unwrap();
    let redirect = tokio::spawn(async move {
        let (mut stream, _) = source.accept().await.unwrap();
        let mut request = [0; 4096];
        let _ = stream.read(&mut request).await.unwrap();
        let response = format!(
            "HTTP/1.1 302 Found\r\nLocation: http://{target_address}/stolen\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
        stream.write_all(response.as_bytes()).await.unwrap();
    });

    let config = AlertConfig {
        ntfy: AlertEndpointConfig {
            enabled: true,
            url: Some(SecretString::new(format!("http://{source_address}/notify"))),
        },
        ..AlertConfig::default()
    };
    let sender = ReqwestAlertSender::new().unwrap();
    let result = sender
        .send(&config, AlertChannel::Ntfy, &webhook_notification())
        .await;
    assert_eq!(
        result,
        Err(AlertDeliveryError {
            channel: AlertChannel::Ntfy,
            kind: AlertFailureKind::Rejected,
        })
    );
    redirect.await.unwrap();
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), target.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn test_low_battery_fires_at_and_below_threshold() {
    for battery_percent in [20.0, 19.0, 0.0] {
        let delivery = sender();
        let mut manager =
            AlertManager::with_sender(AlertConfig::default(), delivery.clone()).unwrap();
        let report = manager
            .observe_at(
                "device-a",
                None,
                battery_percent,
                Some(51.2),
                Some(125),
                10_000.0,
            )
            .await
            .unwrap();
        let notification = report.notification.unwrap();
        assert_eq!(notification.kind, AlertKind::LowBattery);
        assert_eq!(notification.device_name, "device-a");
        assert!(
            notification
                .message
                .contains(&format!("Battery: {battery_percent:.0}%"))
        );
        assert!(delivery.calls.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn local_shutdown_zero_frame_does_not_alert() {
    fn snapshot(
        device_key: &str,
        source: TransportKind,
        frame: serde_json::Value,
    ) -> MonitorSnapshot {
        MonitorSnapshot {
            collected_at_unix_ms: 10_000_000,
            arrival_id_cutoff: None,
            devices: vec![DeviceStatus {
                device_key: device_key.into(),
                device_name: device_key.into(),
                product_name: "E1500LFP".into(),
                model: "E1500LFP".into(),
                source: Some(source),
                cloud_availability: None,
                quality: MonitorQuality::Telemetry,
                observed_age_seconds: Some(0),
                telemetry: Some(DeviceTelemetry::from_json(&frame).unwrap()),
                fresh_observations: None,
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
                charging_packs: vec![ChargingPackStatus {
                    index: 0,
                    battery_percentage: None,
                    voltage: None,
                    status: None,
                }],
            }],
        }
    }

    let shutdown_frame = serde_json::json!({
        "battery_percentage": 0,
        "host_packet_data_jdb": {"host_packet_voltage": 47.7},
        "total_input_power": 0,
        "total_output_power": 0,
        "remain_time": 0
    });
    let delivery = sender();
    let mut manager = manager(config_with_all_channels(), delivery.clone());

    // This is the same public snapshot path used by the managed CLI and TUI.
    // A skipped local frame must not consume cooldown or call destinations.
    assert!(
        manager
            .observe_snapshot(&snapshot(
                "device-a",
                TransportKind::Wifi,
                shutdown_frame.clone()
            ))
            .await
            .is_empty()
    );
    assert!(
        manager
            .observe_snapshot(&snapshot(
                "device-a",
                TransportKind::Ble,
                shutdown_frame.clone()
            ))
            .await
            .is_empty()
    );
    // Python's `int(False)` is zero even though the normalized integer sensor
    // deliberately rejects JSON booleans. The local shutdown guard must use
    // the raw source value before the alert parser sees that same SOC.
    let bool_shutdown_frame = serde_json::json!({
        "battery_percentage": false,
        "host_packet_data_jdb": {"host_packet_voltage": 47.7},
        "total_input_power": 0,
        "total_output_power": 0,
        "remain_time": 0
    });
    assert!(
        manager
            .observe_snapshot(&snapshot(
                "device-a",
                TransportKind::Wifi,
                bool_shutdown_frame.clone()
            ))
            .await
            .is_empty()
    );
    assert!(delivery.calls.lock().unwrap().is_empty());

    // Cloud data with the same numeric shape is authoritative and alerts; use
    // the same device key to prove the skipped local frames did not consume
    // its cooldown.
    assert_eq!(
        manager
            .observe_snapshot(&snapshot(
                "device-a",
                TransportKind::CloudMqtt,
                shutdown_frame.clone()
            ))
            .await
            .len(),
        1
    );
    for (device_key, source) in [
        ("rest-device", TransportKind::CloudRest),
        ("powered-device", TransportKind::Wifi),
        ("remaining-device", TransportKind::Ble),
        ("float-power", TransportKind::Wifi),
    ] {
        let frame = match device_key {
            "powered-device" => serde_json::json!({
                "battery_percentage": 0,
                "host_packet_data_jdb": {"host_packet_voltage": 47.7},
                "total_input_power": 0,
                "ac_data_input_hm": {"ac_input_power": 100},
                "total_output_power": 0,
                "remain_time": 0
            }),
            "remaining-device" => serde_json::json!({
                "battery_percentage": 0,
                "host_packet_data_jdb": {"host_packet_voltage": 47.7},
                "total_input_power": 0,
                "total_output_power": 0,
                "remain_time": 1
            }),
            "float-power" => serde_json::json!({
                "battery_percentage": 0,
                "host_packet_data_jdb": {"host_packet_voltage": 47.7},
                "total_input_power": 0,
                "total_output_power": 100.0,
                "remain_time": 0
            }),
            _ => shutdown_frame.clone(),
        };
        assert_eq!(
            manager
                .observe_snapshot(&snapshot(device_key, source, frame))
                .await
                .len(),
            1
        );
    }

    // Upstream defaults absent AC/DC components to zero and applies its
    // fallback only for a positive sum; a negative sum still matches the
    // shutdown placeholder.
    assert!(
        manager
            .observe_snapshot(&snapshot(
                "negative-components",
                TransportKind::Wifi,
                serde_json::json!({
                    "battery_percentage": 0,
                    "voltage": 47.7,
                    "total_input_power": 0,
                    "ac_data_input_hm": {"ac_input_power": -10},
                    "dc_data_input_hm": {"dc_input_power": 5},
                    "total_output_power": 0,
                    "remain_time": 0
                })
            ))
            .await
            .is_empty()
    );
    let calls = delivery.calls.lock().unwrap();
    assert_eq!(calls.len(), 15);
    for device_key in [
        "device-a",
        "rest-device",
        "powered-device",
        "remaining-device",
        "float-power",
    ] {
        assert_eq!(
            calls
                .iter()
                .filter(|(_, notification)| notification.device_key == device_key)
                .count(),
            3,
            "each eligible sample is sent to all three configured channels"
        );
    }
    assert!(
        !calls
            .iter()
            .any(|(_, notification)| { notification.device_key == "negative-components" })
    );
}

#[tokio::test]
async fn snapshot_alerts_wait_for_complete_voltage_and_preserve_cooldown() {
    let delivery = sender();
    let mut manager = manager(config_with_all_channels(), delivery.clone());

    // In monitor.py::_process_data, the comments say to still check alerts for
    // the incomplete and 0.0V cases, but both early returns occur before the
    // normal _check_alerts call sites. The effective behavior is no alert.
    for frame in [
        serde_json::json!({"battery_percentage":10}),
        serde_json::json!({"battery_percentage":10,"voltage":48.2}),
        serde_json::json!({"battery_percentage":10,"host_packet_data_jdb":{"host_packet_voltage":0.0},"total_input_power":0,"total_output_power":0}),
        serde_json::json!({"battery_percentage":10,"voltage":48.2,"host_packet_data_jdb":{"host_packet_voltage":0.0}}),
        serde_json::json!({"battery_percentage":-1,"host_packet_data_jdb":{"host_packet_voltage":0.0},"total_input_power":0,"total_output_power":0}),
    ] {
        assert!(
            manager
                .observe_snapshot(&snapshot_with_telemetry(
                    "device-a",
                    TransportKind::CloudMqtt,
                    frame
                ))
                .await
                .is_empty()
        );
    }
    assert!(delivery.calls.lock().unwrap().is_empty());

    // Zero power and remaining time are valid when voltage is present. This
    // later sample uses the same timestamp: skipped placeholders must not
    // mutate low-device or cooldown state before the first eligible sample.
    let complete_idle = serde_json::json!({
        "battery_percentage":10,
        "voltage":12.3,
        "host_packet_data_jdb":{"host_packet_voltage":48.2},
        "total_input_power":0,
        "total_output_power":0,
        "remain_time":0
    });
    assert_eq!(
        manager
            .observe_snapshot(&snapshot_with_telemetry(
                "device-a",
                TransportKind::CloudMqtt,
                complete_idle.clone()
            ))
            .await
            .len(),
        1
    );
    {
        let calls = delivery.calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert!(calls.iter().all(|(_, notification)| {
            notification.device_key == "device-a" && notification.voltage == Some(48.2)
        }));
    }
    assert!(
        manager
            .observe_snapshot(&snapshot_with_telemetry(
                "device-a",
                TransportKind::CloudMqtt,
                complete_idle
            ))
            .await
            .is_empty()
    );
    assert_eq!(delivery.calls.lock().unwrap().len(), 3);

    let numeric_string = serde_json::json!({
        "battery_percentage":10,
        "host_packet_data_jdb":{"host_packet_voltage":"48.7"},
        "total_input_power":0,
        "total_output_power":0,
        "remain_time":0
    });
    assert_eq!(
        manager
            .observe_snapshot(&snapshot_with_telemetry(
                "device-b",
                TransportKind::CloudMqtt,
                numeric_string
            ))
            .await
            .len(),
        1
    );
    let calls = delivery.calls.lock().unwrap();
    assert_eq!(calls.len(), 6);
    assert!(calls.iter().any(|(_, notification)| {
        notification.device_key == "device-b" && notification.voltage == Some(48.7)
    }));
}

#[tokio::test]
async fn snapshot_alert_zero_check_does_not_conflate_negative_or_non_finite_voltage() {
    let delivery = sender();
    let mut manager = manager(config_with_all_channels(), delivery.clone());

    // DeviceTelemetry normalizes non-positive values out of its public voltage
    // field, but raw negative voltage is not the upstream exact-zero sentinel.
    // Keep that distinction when source data is still available.
    let negative = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_percentage":10,
        "host_packet_data_jdb":{"host_packet_voltage":-1.0}
    }))
    .unwrap();
    assert_eq!(negative.voltage, None);
    assert_eq!(
        manager
            .observe_snapshot(&snapshot_with_telemetry(
                "negative-voltage",
                TransportKind::CloudMqtt,
                serde_json::json!({"battery_percentage":10,"host_packet_data_jdb":{"host_packet_voltage":-1.0}})
            ))
            .await
            .len(),
        1
    );

    // Non-finite source text is invalid input, not an exact-zero placeholder,
    // and cannot change cooldown or call a destination.
    assert!(
        manager
            .observe_snapshot(&snapshot_with_telemetry(
                "non-finite-voltage",
                TransportKind::CloudMqtt,
                serde_json::json!({"battery_percentage":10,"host_packet_data_jdb":{"host_packet_voltage":"NaN"}})
            ))
            .await
            .is_empty()
    );
    assert_eq!(delivery.calls.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn snapshot_alert_accumulates_upstream_nested_voltage_without_changing_normalized_display() {
    let host_without_voltage = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_percentage":10,
        "host_packet_data_jdb":{"host_packet_temp":22}
    }))
    .unwrap();
    let negative_update = DeviceTelemetry::from_json(&serde_json::json!({
        "host_packet_data_jdb":{"host_packet_voltage":-1.0}
    }))
    .unwrap();
    let first_negative = host_without_voltage.merge_partial_with_tsl(&negative_update, &[]);
    assert_eq!(first_negative.voltage, None);
    assert_eq!(
        first_negative.raw["host_packet_data_jdb"]["host_packet_voltage"],
        -1.0
    );

    let host_with_positive_voltage = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_percentage":10,
        "host_packet_data_jdb":{"host_packet_temp":22,"host_packet_voltage":48.2}
    }))
    .unwrap();
    let replaced_by_negative =
        host_with_positive_voltage.merge_partial_with_tsl(&negative_update, &[]);
    assert_eq!(replaced_by_negative.voltage, Some(48.2));
    assert_eq!(
        replaced_by_negative.raw["host_packet_data_jdb"]["host_packet_voltage"],
        -1.0
    );

    let zero_update = DeviceTelemetry::from_json(&serde_json::json!({
        "host_packet_data_jdb":{"host_packet_voltage":0.0}
    }))
    .unwrap();
    let zero_preserves_positive =
        host_with_positive_voltage.merge_partial_with_tsl(&zero_update, &[]);
    assert_eq!(zero_preserves_positive.voltage, Some(48.2));
    assert_eq!(
        zero_preserves_positive.raw["host_packet_data_jdb"]["host_packet_voltage"],
        48.2
    );

    // Upstream's nested accumulator rejects numeric zero as a placeholder,
    // but accepts any nonempty string. Preserve those raw strings for alert
    // eligibility while retaining the prior normalized display reading.
    let string_zero_update = DeviceTelemetry::from_json(&serde_json::json!({
        "host_packet_data_jdb":{"host_packet_voltage":"0.0"}
    }))
    .unwrap();
    let string_zero = host_with_positive_voltage.merge_partial_with_tsl(&string_zero_update, &[]);
    assert_eq!(string_zero.voltage, Some(48.2));
    assert_eq!(
        string_zero.raw["host_packet_data_jdb"]["host_packet_voltage"],
        "0.0"
    );

    let nan_update = DeviceTelemetry::from_json(&serde_json::json!({
        "host_packet_data_jdb":{"host_packet_voltage":"NaN"}
    }))
    .unwrap();
    let string_nan = host_with_positive_voltage.merge_partial_with_tsl(&nan_update, &[]);
    assert_eq!(string_nan.voltage, Some(48.2));
    assert_eq!(
        string_nan.raw["host_packet_data_jdb"]["host_packet_voltage"],
        "NaN"
    );

    let delivery = sender();
    let mut manager = manager(config_with_all_channels(), delivery.clone());
    for (device_key, telemetry, expected_voltage) in [
        ("first-negative", first_negative, -1.0),
        ("replaced-negative", replaced_by_negative, -1.0),
        ("zero-kept-positive", zero_preserves_positive, 48.2),
    ] {
        assert_eq!(
            manager
                .observe_snapshot(&snapshot_with_device_telemetry(
                    device_key,
                    TransportKind::CloudMqtt,
                    telemetry,
                ))
                .await
                .len(),
            1
        );
        assert!(
            delivery
                .calls
                .lock()
                .unwrap()
                .iter()
                .any(|(_, notification)| {
                    notification.device_key == device_key
                        && notification.voltage == Some(expected_voltage)
                })
        );
    }
    assert_eq!(delivery.calls.lock().unwrap().len(), 9);

    // The invalid nonempty strings above must suppress alerts without
    // consuming cooldown. A valid nested update for the same device at the
    // same timestamp becomes the first eligible alert.
    let mut string_manager =
        AlertManager::with_sender(config_with_all_channels(), delivery.clone()).unwrap();
    for (device_key, invalid, valid_voltage) in [
        ("string-zero", string_zero, "48.3"),
        ("string-nan", string_nan, "48.4"),
    ] {
        assert!(
            string_manager
                .observe_snapshot(&snapshot_with_device_telemetry(
                    device_key,
                    TransportKind::CloudMqtt,
                    invalid.clone(),
                ))
                .await
                .is_empty()
        );
        let valid_update = DeviceTelemetry::from_json(&serde_json::json!({
            "host_packet_data_jdb":{"host_packet_voltage":valid_voltage}
        }))
        .unwrap();
        let valid = invalid.merge_partial_with_tsl(&valid_update, &[]);
        assert_eq!(
            string_manager
                .observe_snapshot(&snapshot_with_device_telemetry(
                    device_key,
                    TransportKind::CloudMqtt,
                    valid,
                ))
                .await
                .len(),
            1
        );
    }
    let calls = delivery.calls.lock().unwrap();
    assert!(calls.iter().any(|(_, notification)| {
        notification.device_key == "string-zero" && notification.voltage == Some(48.3)
    }));
    assert!(calls.iter().any(|(_, notification)| {
        notification.device_key == "string-nan" && notification.voltage == Some(48.4)
    }));
}

#[tokio::test]
async fn snapshot_alert_prefers_fresh_display_voltage_after_nested_negative() {
    let host_with_positive = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_percentage":10,
        "host_packet_data_jdb":{"host_packet_temp":22,"host_packet_voltage":48.2}
    }))
    .unwrap();
    let nested_negative = DeviceTelemetry::from_json(&serde_json::json!({
        "host_packet_data_jdb":{"host_packet_voltage":-1.0}
    }))
    .unwrap();
    let after_negative = host_with_positive.merge_partial_with_tsl(&nested_negative, &[]);
    assert_eq!(after_negative.voltage, Some(48.2));
    assert_eq!(
        after_negative.raw["host_packet_data_jdb"]["host_packet_voltage"],
        -1.0
    );

    // A later flat alias is a Rust display compatibility extension. It must
    // refresh both public and sensor voltage without rewriting the nested raw
    // value used by managed alert source selection.
    let fresh_alias = DeviceTelemetry::from_json(&serde_json::json!({"voltage":51.3})).unwrap();
    let after_fresh_alias = after_negative.merge_partial_with_tsl(&fresh_alias, &[]);
    assert_eq!(after_fresh_alias.voltage, Some(51.3));
    assert_eq!(
        after_fresh_alias.sensor("voltage"),
        Some(&serde_json::json!(51.3))
    );
    assert_eq!(
        after_fresh_alias.raw["host_packet_data_jdb"]["host_packet_voltage"],
        -1.0
    );

    // Managed backfill must preserve the display fallback when the selected
    // raw nested value is unusable, including a caller-supplied normalized
    // value whose sensor map is incomplete.
    let backfilled = after_negative.fill_missing_from(&host_with_positive);
    assert_eq!(backfilled.voltage, Some(48.2));
    assert_eq!(backfilled.sensor("voltage"), Some(&serde_json::json!(48.2)));
    let raw_negative_without_display = DeviceTelemetry::from_json(&serde_json::json!({
        "host_packet_data_jdb":{"host_packet_voltage":-1.0}
    }))
    .unwrap();
    let display_from_fallback = raw_negative_without_display.fill_missing_from(&host_with_positive);
    assert_eq!(display_from_fallback.voltage, Some(48.2));
    assert_eq!(
        display_from_fallback.sensor("voltage"),
        Some(&serde_json::json!(48.2))
    );

    // Publicly constructed telemetry can carry a normalized display value
    // without a matching sensor entry. Re-normalizing raw nested negatives
    // must keep those public fields in sync.
    let embedding_value = DeviceTelemetry {
        voltage: Some(44.4),
        raw: serde_json::from_value(serde_json::json!({
            "host_packet_data_jdb":{"host_packet_voltage":-1.0}
        }))
        .unwrap(),
        ..DeviceTelemetry::default()
    };
    let embedding_merged = embedding_value.merge_partial_with_tsl(&DeviceTelemetry::default(), &[]);
    assert_eq!(embedding_merged.voltage, Some(44.4));
    assert_eq!(
        embedding_merged.sensor("voltage"),
        Some(&serde_json::json!(44.4))
    );

    let later_nested = DeviceTelemetry::from_json(&serde_json::json!({
        "host_packet_data_jdb":{"host_packet_voltage":48.9}
    }))
    .unwrap();
    let restored_alert_source = after_fresh_alias.merge_partial_with_tsl(&later_nested, &[]);
    assert_eq!(restored_alert_source.voltage, Some(51.3));
    assert_eq!(
        restored_alert_source.raw["host_packet_data_jdb"]["host_packet_voltage"],
        48.9
    );

    let delivery = sender();
    let mut manager = manager(config_with_all_channels(), delivery.clone());
    assert_eq!(
        manager
            .observe_snapshot(&snapshot_with_device_telemetry(
                "fresh-alias",
                TransportKind::CloudMqtt,
                after_fresh_alias,
            ))
            .await
            .len(),
        1
    );
    assert!(
        delivery.calls.lock().unwrap().iter().all(|(_, notice)| {
            notice.device_key == "fresh-alias" && notice.voltage == Some(-1.0)
        })
    );
    assert_eq!(
        manager
            .observe_snapshot(&snapshot_with_device_telemetry(
                "fresh-alias",
                TransportKind::CloudMqtt,
                restored_alert_source,
            ))
            .await
            .len(),
        0,
        "cooldown follows valid alert delivery even when a later sample repairs nested voltage"
    );
    assert_eq!(delivery.calls.lock().unwrap().len(), 3);

    // Managed alert accumulation intentionally retains unusual nested source
    // values. The flat display alias is a Rust-only extension and must keep
    // its positive-only merge policy so placeholders cannot evict its cache.
    let flat_cache = DeviceTelemetry::from_json(&serde_json::json!({"voltage":48.2})).unwrap();
    for invalid in [
        serde_json::json!(-1.0),
        serde_json::json!("0.0"),
        serde_json::json!("NaN"),
    ] {
        let update = DeviceTelemetry::from_json(&serde_json::json!({"voltage":invalid})).unwrap();
        let preserved = flat_cache.merge_partial_with_tsl(&update, &[]);
        assert_eq!(preserved.voltage, Some(48.2));
        assert_eq!(preserved.raw["voltage"], 48.2);
    }

    // Re-normalizing an accumulated cloud REST map can carry a nonnumeric
    // marker for an unrelated property. It must not erase the prior display
    // fallback after the metadata pass.
    let rest_cached = DeviceTelemetry::from_api(&[
        serde_json::json!({
            "resourceCode":"host_packet_data_jdb",
            "resourceValce":"{\"host_packet_temp\":22,\"host_packet_voltage\":48.2}",
            "dataType":"STRUCT"
        }),
        serde_json::json!({
            "resourceCode":"total_input_power",
            "resourceValce":"not-a-number",
            "dataType":"INT"
        }),
    ]);
    assert_eq!(rest_cached.voltage, Some(48.2));
    assert_eq!(
        rest_cached.sensor("rest_nonnumeric:total_input_power"),
        Some(&serde_json::json!(true))
    );
    let rest_negative = rest_cached.merge_partial_with_tsl(&nested_negative, &[]);
    assert_eq!(rest_negative.voltage, Some(48.2));
    assert_eq!(
        rest_negative.sensor("voltage"),
        Some(&serde_json::json!(48.2))
    );
    assert_eq!(
        rest_negative.raw["host_packet_data_jdb"]["host_packet_voltage"],
        -1.0
    );
    assert_eq!(
        rest_negative.sensor("rest_nonnumeric:total_input_power"),
        Some(&serde_json::json!(true))
    );
}

#[tokio::test]
async fn raw_less_embedded_snapshot_uses_explicit_normalized_voltage() {
    let delivery = sender();
    let mut manager = manager(config_with_all_channels(), delivery.clone());
    let telemetry = DeviceTelemetry {
        battery_percentage: Some(10),
        voltage: Some(47.8),
        ..DeviceTelemetry::default()
    };

    assert_eq!(
        manager
            .observe_snapshot(&snapshot_with_device_telemetry(
                "embedded-device",
                TransportKind::CloudMqtt,
                telemetry,
            ))
            .await
            .len(),
        1
    );
    assert_eq!(delivery.calls.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn snapshot_alert_respects_rest_host_source_type() {
    let rest_text = DeviceTelemetry::from_api(&[
        serde_json::json!({
            "resourceCode":"battery_percentage",
            "resourceValce":"10",
            "dataType":"INT"
        }),
        serde_json::json!({
            "resourceCode":"host_packet_data_jdb",
            "resourceValce":"{\"host_packet_voltage\":48.2}",
            "dataType":"STRING"
        }),
    ]);
    assert_eq!(
        rest_text.sensor("rest_nonnumeric:host_packet_data_jdb"),
        Some(&serde_json::json!(true))
    );
    assert_eq!(rest_text.battery_percentage, Some(10));

    let rest_text_type = DeviceTelemetry::from_api(&[
        serde_json::json!({
            "resourceCode":"battery_percentage",
            "resourceValce":"10",
            "dataType":"INT"
        }),
        serde_json::json!({
            "resourceCode":"host_packet_data_jdb",
            "resourceValce":"{\"host_packet_voltage\":48.25}",
            "dataType":"TEXT"
        }),
    ]);

    let rest_unknown_type = DeviceTelemetry::from_api(&[
        serde_json::json!({
            "resourceCode":"battery_percentage",
            "resourceValce":"10",
            "dataType":"INT"
        }),
        serde_json::json!({
            "resourceCode":"host_packet_data_jdb",
            "resourceValce":"{\"host_packet_voltage\":48.3}",
            "dataType":"FUTURE_STRUCT"
        }),
    ]);
    assert_eq!(
        rest_unknown_type.sensor("rest_nonnumeric:host_packet_data_jdb"),
        Some(&serde_json::json!(true))
    );

    let double_encoded_json = serde_json::to_string(r#"{"host_packet_voltage":48.4}"#).unwrap();
    let rest_double_encoded = DeviceTelemetry::from_api(&[
        serde_json::json!({
            "resourceCode":"battery_percentage",
            "resourceValce":"10",
            "dataType":"INT"
        }),
        serde_json::json!({
            "resourceCode":"host_packet_data_jdb",
            "resourceValce":double_encoded_json,
            "dataType":"STRUCT"
        }),
    ]);
    assert_eq!(
        rest_double_encoded.sensor("rest_nonnumeric:host_packet_data_jdb"),
        Some(&serde_json::json!(true))
    );

    // MQTT/embedded JSON with a serialized nested object is also not the
    // upstream dict-shaped source; managed selection must not decode it.
    let encoded_mqtt_object = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_percentage":10,
        "host_packet_data_jdb":"{\"host_packet_voltage\":48.5}"
    }))
    .unwrap();

    let valid_struct = DeviceTelemetry::from_api(&[
        serde_json::json!({
            "resourceCode":"battery_percentage",
            "resourceValce":"10",
            "dataType":"INT"
        }),
        serde_json::json!({
            "resourceCode":"host_packet_data_jdb",
            "resourceValce":"{\"host_packet_voltage\":48.6}",
            "dataType":"STRUCT"
        }),
    ]);
    assert_eq!(valid_struct.voltage, Some(48.6));

    let native_object = DeviceTelemetry::from_api(&[
        serde_json::json!({
            "resourceCode":"battery_percentage",
            "resourceValce":"10",
            "dataType":"INT"
        }),
        serde_json::json!({
            "resourceCode":"host_packet_data_jdb",
            "resourceValce":{"host_packet_voltage":48.7},
            "dataType":"STRUCT"
        }),
    ]);
    assert_eq!(native_object.voltage, Some(48.7));

    let delivery = sender();
    let mut manager = manager(config_with_all_channels(), delivery.clone());
    for (telemetry, source) in [
        (rest_text, TransportKind::CloudRest),
        (rest_text_type, TransportKind::CloudRest),
        (rest_unknown_type, TransportKind::CloudRest),
        (rest_double_encoded, TransportKind::CloudRest),
        (encoded_mqtt_object, TransportKind::CloudMqtt),
    ] {
        assert!(
            manager
                .observe_snapshot(&snapshot_with_device_telemetry(
                    "typed-source",
                    source,
                    telemetry,
                ))
                .await
                .is_empty()
        );
    }
    assert!(delivery.calls.lock().unwrap().is_empty());

    // Suppressed source shapes do not consume cooldown. The same device at
    // the same collection time alerts once the genuine nested structure
    // arrives, and uses that source voltage in the delivered notice.
    assert_eq!(
        manager
            .observe_snapshot(&snapshot_with_device_telemetry(
                "typed-source",
                TransportKind::CloudRest,
                valid_struct,
            ))
            .await
            .len(),
        1
    );
    assert!(delivery.calls.lock().unwrap().iter().all(|(_, notice)| {
        notice.device_key == "typed-source" && notice.voltage == Some(48.6)
    }));

    assert_eq!(
        manager
            .observe_snapshot(&snapshot_with_device_telemetry(
                "native-source",
                TransportKind::CloudRest,
                native_object,
            ))
            .await
            .len(),
        1
    );
    assert!(delivery.calls.lock().unwrap().iter().any(|(_, notice)| {
        notice.device_key == "native-source" && notice.voltage == Some(48.7)
    }));
}

#[tokio::test]
async fn snapshot_alert_accepts_upstream_voltage_number_grammar() {
    let delivery = sender();
    let mut manager = manager(config_with_all_channels(), delivery.clone());

    for (device_key, voltage_text, expected_voltage) in [
        ("separator-positive", "4_8.6", 48.6),
        ("unicode-positive", "٤٨.٦", 48.6),
        ("separator-negative", "-4_8.6", -48.6),
        ("unicode-negative", "-٤٨.٦", -48.6),
    ] {
        let telemetry = DeviceTelemetry::from_json(&serde_json::json!({
            "battery_percentage":10,
            "host_packet_data_jdb":{"host_packet_voltage":voltage_text}
        }))
        .unwrap();
        assert_eq!(
            manager
                .observe_snapshot(&snapshot_with_device_telemetry(
                    device_key,
                    TransportKind::CloudMqtt,
                    telemetry,
                ))
                .await
                .len(),
            1
        );
        assert!(delivery.calls.lock().unwrap().iter().any(|(_, notice)| {
            notice.device_key == device_key && notice.voltage == Some(expected_voltage)
        }));
    }

    // Python float accepts these forms, then upstream's exact-zero guard
    // suppresses the placeholder. Invalid separators and non-finite numbers
    // are also ineligible. None may consume cooldown for this device.
    for voltage_text in ["0_0.0", "4__8.6", "NaN", "inf"] {
        let telemetry = DeviceTelemetry::from_json(&serde_json::json!({
            "battery_percentage":10,
            "host_packet_data_jdb":{"host_packet_voltage":voltage_text}
        }))
        .unwrap();
        assert!(
            manager
                .observe_snapshot(&snapshot_with_device_telemetry(
                    "cooldown-preserved",
                    TransportKind::CloudMqtt,
                    telemetry,
                ))
                .await
                .is_empty()
        );
    }
    assert_eq!(delivery.calls.lock().unwrap().len(), 12);

    let valid_after_suppression = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_percentage":10,
        "host_packet_data_jdb":{"host_packet_voltage":"٤٨.٦"}
    }))
    .unwrap();
    assert_eq!(
        manager
            .observe_snapshot(&snapshot_with_device_telemetry(
                "cooldown-preserved",
                TransportKind::CloudMqtt,
                valid_after_suppression,
            ))
            .await
            .len(),
        1
    );
    assert_eq!(delivery.calls.lock().unwrap().len(), 15);
}

#[tokio::test]
async fn managed_alert_battery_integer_strings_match_python() {
    let delivery = sender();
    let mut manager = manager(config_with_all_channels(), delivery.clone());

    let collection_time = 10_000_000;
    let mut arrival_id = 50_000;
    let invalid_frames = [
        serde_json::json!({
            "battery_percentage": "1.0",
            "host_packet_data_jdb": {"host_packet_voltage": 48.2}
        }),
        serde_json::json!({
            "battery_percentage": "_10",
            "host_packet_data_jdb": {"host_packet_voltage": 48.2}
        }),
        serde_json::json!({
            "battery_percentage": "10_",
            "host_packet_data_jdb": {"host_packet_voltage": 48.2}
        }),
        serde_json::json!({
            "battery_percentage": "1__0",
            "host_packet_data_jdb": {"host_packet_voltage": 48.2}
        }),
        serde_json::json!({
            "battery_percentage": "²",
            "host_packet_data_jdb": {"host_packet_voltage": 48.2}
        }),
        serde_json::json!({
            "battery_percentage": "ten",
            "host_packet_data_jdb": {"host_packet_voltage": 48.2}
        }),
        serde_json::json!({
            "battery_percentage": 2147483648_i64,
            "host_packet_data_jdb": {"host_packet_voltage": 48.2}
        }),
        // Upstream selects the first non-null path before conversion. A bad
        // nested SOC must not fall through to a valid flat alias.
        serde_json::json!({
            "battery_percentage": "١_٠",
            "host_packet_data_jdb": {
                "host_packet_electric_percentage": "1.0",
                "host_packet_voltage": 48.2
            }
        }),
    ];
    for frame in invalid_frames {
        let telemetry = DeviceTelemetry::from_json(&frame).unwrap();
        let mut snapshot = snapshot_with_device_telemetry(
            "python-battery-integer",
            TransportKind::CloudMqtt,
            telemetry.clone(),
        );
        snapshot.collected_at_unix_ms = collection_time;
        snapshot.devices[0].fresh_observations = Some(vec![fresh_observation(
            TransportKind::CloudMqtt,
            telemetry,
            None,
            arrival_id,
        )]);
        assert!(
            manager.observe_snapshot(&snapshot).await.is_empty(),
            "invalid Python integer input {frame:?} must not alert"
        );
        arrival_id += 1;
    }
    assert!(delivery.calls.lock().unwrap().is_empty());

    let rest_text_soc = DeviceTelemetry::from_api(&[
        serde_json::json!({
            "resourceCode":"battery_percentage",
            "resourceValce":"10",
            "dataType":"STRING"
        }),
        serde_json::json!({
            "resourceCode":"host_packet_data_jdb",
            "resourceValce":"{\"host_packet_voltage\":48.2}",
            "dataType":"STRUCT"
        }),
    ]);
    assert_eq!(
        rest_text_soc.sensor("rest_nonnumeric:battery_percentage"),
        Some(&serde_json::json!(true))
    );
    let mut rest_snapshot = snapshot_with_device_telemetry(
        "python-battery-integer",
        TransportKind::CloudRest,
        rest_text_soc.clone(),
    );
    rest_snapshot.collected_at_unix_ms = collection_time;
    rest_snapshot.devices[0].fresh_observations = Some(vec![fresh_observation(
        TransportKind::CloudRest,
        rest_text_soc,
        None,
        arrival_id,
    )]);
    assert!(
        manager.observe_snapshot(&rest_snapshot).await.is_empty(),
        "a REST property explicitly typed as text cannot use raw parsing to bypass its type marker"
    );
    arrival_id += 1;

    // The valid nested value wins over a conflicting flat alias. It arrives
    // for the same device at the exact timestamp as the invalid inputs above;
    // successful delivery proves they did not silently consume cooldown.
    let nested_unicode = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_percentage": 80,
        "host_packet_data_jdb": {
            "host_packet_electric_percentage": "١_٠",
            "host_packet_voltage": 48.2
        }
    }))
    .unwrap();
    assert_eq!(nested_unicode.battery_percentage, Some(10));
    let mut nested_snapshot = snapshot_with_device_telemetry(
        "python-battery-integer",
        TransportKind::CloudMqtt,
        nested_unicode.clone(),
    );
    nested_snapshot.collected_at_unix_ms = collection_time;
    nested_snapshot.devices[0].fresh_observations = Some(vec![fresh_observation(
        TransportKind::CloudMqtt,
        nested_unicode,
        None,
        arrival_id,
    )]);
    assert_eq!(manager.observe_snapshot(&nested_snapshot).await.len(), 1);

    // The lower-priority flat path is still accepted when the nested SOC is
    // absent, and native JSON integer input retains the existing behavior.
    for (device_key, frame) in [
        (
            "python-battery-flat",
            serde_json::json!({
                "battery_percentage": " ١_٠ ",
                "host_packet_data_jdb": {"host_packet_voltage": 48.2}
            }),
        ),
        (
            "python-battery-native",
            serde_json::json!({
                "battery_percentage": 10,
                "host_packet_data_jdb": {"host_packet_voltage": 48.2}
            }),
        ),
    ] {
        let telemetry = DeviceTelemetry::from_json(&frame).unwrap();
        assert_eq!(telemetry.battery_percentage, Some(10));
        let mut snapshot =
            snapshot_with_device_telemetry(device_key, TransportKind::CloudMqtt, telemetry.clone());
        snapshot.collected_at_unix_ms = collection_time;
        snapshot.devices[0].fresh_observations = Some(vec![fresh_observation(
            TransportKind::CloudMqtt,
            telemetry,
            None,
            arrival_id,
        )]);
        assert_eq!(manager.observe_snapshot(&snapshot).await.len(), 1);
        arrival_id += 1;
    }
    let calls = delivery.calls.lock().unwrap();
    assert_eq!(calls.len(), 9);
    assert!(
        calls
            .iter()
            .all(|(_, notice)| notice.battery_percent == 10.0)
    );
    assert!(
        calls
            .iter()
            .any(|(_, notice)| { notice.device_key == "python-battery-integer" })
    );
    assert!(
        calls
            .iter()
            .any(|(_, notice)| { notice.device_key == "python-battery-flat" })
    );
    assert!(
        calls
            .iter()
            .any(|(_, notice)| { notice.device_key == "python-battery-native" })
    );
}

#[tokio::test]
async fn cached_monitor_state_does_not_repeat_battery_alerts() {
    let delivery = sender();
    let mut config = config_with_all_channels();
    config.recovery_notifications = true;
    let mut manager = manager(config, delivery.clone());

    let low = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_percentage":10,
        "host_packet_data_jdb":{"host_packet_voltage":48.2}
    }))
    .unwrap();
    let low_observation = FreshTelemetryObservation {
        source: TransportKind::CloudMqtt,
        telemetry: low.clone(),
        accumulated_telemetry: Some(low.clone()),
        arrival_id: 1001,
        ..FreshTelemetryObservation::default()
    };
    let mut first_sample = snapshot_with_device_telemetry(
        "cached-alert-device",
        TransportKind::CloudMqtt,
        low.clone(),
    );
    first_sample.devices[0].fresh_observations = Some(vec![low_observation.clone()]);
    assert_eq!(manager.observe_snapshot(&first_sample).await.len(), 1);
    assert_eq!(delivery.calls.lock().unwrap().len(), 3);

    // Cached healthy display data must not clear low-device state and emit a
    // recovery notice. Cache-only samples before/after stale_after and past
    // the cooldown also must not repeat the original low warning, including
    // across an MQTT gap generation.
    let healthy = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_percentage":90,
        "host_packet_data_jdb":{"host_packet_voltage":48.2}
    }))
    .unwrap();
    let mut cached_healthy =
        snapshot_with_device_telemetry("cached-alert-device", TransportKind::CloudMqtt, healthy);
    cached_healthy.devices[0].fresh_observations = Some(Vec::new());
    cached_healthy.devices[0].mqtt_gap_generation = Some(1);
    cached_healthy.collected_at_unix_ms = 10_000_500;
    assert!(manager.observe_snapshot(&cached_healthy).await.is_empty());

    let mut cached_low = snapshot_with_device_telemetry(
        "cached-alert-device",
        TransportKind::CloudMqtt,
        low.clone(),
    );
    cached_low.devices[0].fresh_observations = Some(Vec::new());
    cached_low.devices[0].quality = MonitorQuality::Stale;
    cached_low.devices[0].observed_age_seconds = Some(3_000);
    cached_low.devices[0].mqtt_gap_generation = Some(2);
    cached_low.collected_at_unix_ms = 11_801_000;
    assert!(manager.observe_snapshot(&cached_low).await.is_empty());
    assert_eq!(delivery.calls.lock().unwrap().len(), 3);

    // The same numeric sample is eligible when it is actually observed again
    // after cooldown. Real input also restores the low episode after the
    // cache-only healthy value was ignored.
    let repeated_real_low = FreshTelemetryObservation {
        arrival_id: 1002,
        telemetry: low.clone(),
        accumulated_telemetry: Some(low),
        ..low_observation
    };
    let mut real_low_snapshot = snapshot_with_telemetry(
        "cached-alert-device",
        TransportKind::CloudMqtt,
        serde_json::json!({
            "battery_percentage":10,
            "host_packet_data_jdb":{"host_packet_voltage":48.2}
        }),
    );
    real_low_snapshot.collected_at_unix_ms = 11_801_000;
    real_low_snapshot.devices[0].fresh_observations = Some(vec![repeated_real_low]);
    assert_eq!(manager.observe_snapshot(&real_low_snapshot).await.len(), 1);
    assert_eq!(delivery.calls.lock().unwrap().len(), 6);

    let mut real_recovery = snapshot_with_telemetry(
        "cached-alert-device",
        TransportKind::CloudMqtt,
        serde_json::json!({
            "battery_percentage":90,
            "host_packet_data_jdb":{"host_packet_voltage":48.2}
        }),
    );
    real_recovery.collected_at_unix_ms = 11_802_000;
    real_recovery.devices[0].fresh_observations = Some(vec![FreshTelemetryObservation {
        source: TransportKind::CloudMqtt,
        telemetry: real_recovery.devices[0].telemetry.clone().unwrap(),
        accumulated_telemetry: Some(real_recovery.devices[0].telemetry.clone().unwrap()),
        arrival_id: 1003,
        ..FreshTelemetryObservation::default()
    }]);
    assert_eq!(manager.observe_snapshot(&real_recovery).await.len(), 1);
    assert_eq!(delivery.calls.lock().unwrap().len(), 9);

    // Preserve direct embedding compatibility when provenance is absent.
    let embedded = snapshot_with_telemetry(
        "embedded-cache",
        TransportKind::CloudMqtt,
        serde_json::json!({
            "battery_percentage":10,
            "host_packet_data_jdb":{"host_packet_voltage":48.2}
        }),
    );
    assert_eq!(manager.observe_snapshot(&embedded).await.len(), 1);
    assert_eq!(delivery.calls.lock().unwrap().len(), 12);
}

#[tokio::test(start_paused = true)]
async fn managed_monitor_cache_only_polls_preserve_alert_state() {
    let low = serde_json::json!({
        "battery_percentage": 10,
        "host_packet_data_jdb": {"host_packet_voltage": 48.2}
    })
    .as_object()
    .unwrap()
    .clone();
    let healthy = serde_json::json!({
        "battery_percentage": 90,
        "host_packet_data_jdb": {"host_packet_voltage": 48.2}
    })
    .as_object()
    .unwrap()
    .clone();

    // The monitor itself produces both cache-only snapshots. Their empty
    // provenance must prevent an unchanged cached low reading from repeating
    // after cooldown, before and after the coordinator marks it stale.
    let monitor = monitor_with_local_responses(
        "MONITOR-CACHE-LOW",
        [
            Some(low.clone()),
            None,
            None,
            Some(low.clone()),
            Some(healthy.clone()),
        ],
    );
    let delivery = sender();
    let mut config = config_with_all_channels();
    config.cooldown_minutes = Some(0);
    config.recovery_notifications = true;
    let mut alerts = manager(config, delivery.clone());

    let first = monitor.poll_once().await.unwrap();
    let first_status = &first.devices[0];
    assert_eq!(first_status.quality, MonitorQuality::Telemetry);
    assert_eq!(
        first_status.telemetry.as_ref().unwrap().battery_percentage,
        Some(10)
    );
    assert_eq!(first_status.telemetry.as_ref().unwrap().voltage, Some(48.2));
    assert_eq!(first_status.fresh_observations.as_ref().unwrap().len(), 1);
    assert_eq!(alerts.observe_snapshot(&first).await.len(), 1);
    assert_eq!(delivery.calls.lock().unwrap().len(), 3);

    let first_collected_at = first.collected_at_unix_ms;
    let mut cached_low = monitor.poll_once().await.unwrap();
    let cached_status = &cached_low.devices[0];
    assert_eq!(cached_status.quality, MonitorQuality::Telemetry);
    assert_eq!(
        cached_status.telemetry.as_ref().unwrap().battery_percentage,
        Some(10)
    );
    assert_eq!(
        cached_status.telemetry.as_ref().unwrap().voltage,
        Some(48.2)
    );
    assert!(
        cached_status
            .fresh_observations
            .as_ref()
            .is_some_and(Vec::is_empty)
    );
    assert_eq!(cached_status.mqtt_resync, None);
    assert_eq!(cached_status.mqtt_ingress_resync, None);
    assert_eq!(cached_status.mqtt_gap_generation, None);
    // Advance only collection wall time to prove a cache-only low sample
    // cannot re-alert after the configured cooldown.
    cached_low.collected_at_unix_ms = first_collected_at + 61_000;
    assert!(alerts.observe_snapshot(&cached_low).await.is_empty());
    assert_eq!(delivery.calls.lock().unwrap().len(), 3);

    tokio::time::advance(std::time::Duration::from_secs(3)).await;
    let mut stale_low = monitor.poll_once().await.unwrap();
    let stale_status = &stale_low.devices[0];
    assert_eq!(stale_status.quality, MonitorQuality::Stale);
    assert_eq!(
        stale_status.telemetry.as_ref().unwrap().battery_percentage,
        Some(10)
    );
    assert_eq!(stale_status.telemetry.as_ref().unwrap().voltage, Some(48.2));
    assert!(stale_status.observed_age_seconds.unwrap_or_default() >= 3);
    assert!(
        stale_status
            .fresh_observations
            .as_ref()
            .is_some_and(Vec::is_empty)
    );
    stale_low.collected_at_unix_ms = first_collected_at + 62_000;
    assert!(alerts.observe_snapshot(&stale_low).await.is_empty());
    assert_eq!(delivery.calls.lock().unwrap().len(), 3);

    let repeated_low = monitor.poll_once().await.unwrap();
    let first_event = &first_status.fresh_observations.as_ref().unwrap()[0];
    let repeated_event = &repeated_low.devices[0].fresh_observations.as_ref().unwrap()[0];
    assert!(repeated_event.arrival_id > first_event.arrival_id);
    assert!(repeated_event.observed_at_unix_nanos > first_event.observed_at_unix_nanos);
    assert_eq!(alerts.observe_snapshot(&repeated_low).await.len(), 1);
    assert_eq!(delivery.calls.lock().unwrap().len(), 6);

    let real_healthy = monitor.poll_once().await.unwrap();
    assert_eq!(real_healthy.devices[0].quality, MonitorQuality::Telemetry);
    assert_eq!(
        real_healthy.devices[0]
            .fresh_observations
            .as_ref()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(alerts.observe_snapshot(&real_healthy).await.len(), 1);
    assert_eq!(delivery.calls.lock().unwrap().len(), 9);

    // Keep a real low episode active while another coordinator holds a
    // healthy display snapshot. Cached healthy state must neither emit
    // recovery nor clear the episode; the next real healthy packet must.
    let recovery_key = "MONITOR-CACHE-HEALTHY-RECOVERY";
    let low_monitor = monitor_with_local_responses(recovery_key, [Some(low)]);
    let low_snapshot = low_monitor.poll_once().await.unwrap();
    let recovery_delivery = sender();
    let mut recovery_config = config_with_all_channels();
    recovery_config.cooldown_minutes = Some(0);
    recovery_config.recovery_notifications = true;
    let mut recovery_alerts = manager(recovery_config, recovery_delivery.clone());
    assert_eq!(
        recovery_alerts.observe_snapshot(&low_snapshot).await.len(),
        1
    );
    assert_eq!(recovery_delivery.calls.lock().unwrap().len(), 3);

    let healthy_monitor =
        monitor_with_local_responses(recovery_key, [Some(healthy.clone()), None, Some(healthy)]);
    let primed_healthy = healthy_monitor.poll_once().await.unwrap();
    assert_eq!(
        primed_healthy.devices[0]
            .fresh_observations
            .as_ref()
            .unwrap()
            .len(),
        1
    );
    let mut cached_healthy = healthy_monitor.poll_once().await.unwrap();
    assert_eq!(cached_healthy.devices[0].quality, MonitorQuality::Telemetry);
    assert_eq!(
        cached_healthy.devices[0]
            .telemetry
            .as_ref()
            .unwrap()
            .battery_percentage,
        Some(90)
    );
    assert_eq!(
        cached_healthy.devices[0]
            .telemetry
            .as_ref()
            .unwrap()
            .voltage,
        Some(48.2)
    );
    assert!(
        cached_healthy.devices[0]
            .fresh_observations
            .as_ref()
            .is_some_and(Vec::is_empty)
    );
    cached_healthy.collected_at_unix_ms = low_snapshot.collected_at_unix_ms + 61_000;
    assert!(
        recovery_alerts
            .observe_snapshot(&cached_healthy)
            .await
            .is_empty()
    );
    assert_eq!(recovery_delivery.calls.lock().unwrap().len(), 3);

    let real_healthy = healthy_monitor.poll_once().await.unwrap();
    assert_eq!(
        real_healthy.devices[0]
            .fresh_observations
            .as_ref()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        recovery_alerts.observe_snapshot(&real_healthy).await.len(),
        1
    );
    assert_eq!(recovery_delivery.calls.lock().unwrap().len(), 6);
}

#[tokio::test]
async fn managed_alerts_apply_repeated_explicit_mqtt_soc_after_local_update() {
    let delivery = sender();
    let mut manager = manager(config_with_all_channels(), delivery.clone());
    let mqtt = DeviceTelemetry::from_kv(
        serde_json::json!({"battery_percentage":10})
            .as_object()
            .unwrap(),
    );
    let local = DeviceTelemetry::from_kv(
        serde_json::json!({
            "battery_percentage":80,
            "host_packet_data_jdb":{"host_packet_voltage":48.2}
        })
        .as_object()
        .unwrap(),
    );
    for (source, reading, accumulated, id) in [
        (
            TransportKind::CloudMqtt,
            mqtt.clone(),
            Some(mqtt.clone()),
            1,
        ),
        (TransportKind::Wifi, local, None, 2),
        (TransportKind::CloudMqtt, mqtt.clone(), Some(mqtt), 3),
    ] {
        let mut snapshot =
            snapshot_with_device_telemetry("mqtt-explicit-soc", source, reading.clone());
        snapshot.devices[0].fresh_observations =
            Some(vec![fresh_observation(source, reading, accumulated, id)]);
        let notices = manager.observe_snapshot(&snapshot).await;
        assert_eq!(notices.len(), usize::from(id == 3), "arrival {id}");
    }
    let alerts = delivery.calls.lock().unwrap();
    assert_eq!(alerts.len(), 3);
    assert_eq!(alerts[0].1.battery_percent, 10.0);
    assert_eq!(alerts[0].1.voltage, Some(48.2));
}

#[tokio::test]
async fn managed_alerts_follow_source_sample_shapes() {
    let delivery = sender();
    let mut config = config_with_all_channels();
    config.recovery_notifications = true;
    let mut manager = manager(config, delivery.clone());

    let cached_complete = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_percentage":90,
        "host_packet_data_jdb":{"host_packet_voltage":48.2}
    }))
    .unwrap();
    let local_battery_only = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_percentage":10
    }))
    .unwrap();
    let local_merged_display = cached_complete.merge_partial_with_tsl(&local_battery_only, &[]);
    let mut local_partial = snapshot_with_device_telemetry(
        "source-shaped-device",
        TransportKind::Wifi,
        local_merged_display,
    );
    local_partial.devices[0].fresh_observations = Some(vec![fresh_observation(
        TransportKind::Wifi,
        local_battery_only.clone(),
        None,
        2_001,
    )]);
    assert!(manager.observe_snapshot(&local_partial).await.is_empty());

    // REST/local packets are evaluated in their own raw shape, even when the
    // display view has inherited a positive voltage from another source.
    let rest_battery_only = DeviceTelemetry::from_api(&[serde_json::json!({
        "resourceCode":"battery_percentage",
        "resourceValce":"10",
        "dataType":"INT"
    })]);
    let mut rest_partial = snapshot_with_device_telemetry(
        "source-shaped-device",
        TransportKind::CloudRest,
        local_merged_display_clone(&cached_complete, &rest_battery_only),
    );
    rest_partial.devices[0].fresh_observations = Some(vec![fresh_observation(
        TransportKind::CloudRest,
        rest_battery_only,
        None,
        2_002,
    )]);
    assert!(manager.observe_snapshot(&rest_partial).await.is_empty());

    // A local shutdown frame must be checked before another source's cached
    // voltage or power fields can make the merged display appear complete.
    let local_shutdown = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_percentage":0,
        "total_input_power":0,
        "total_output_power":0,
        "remain_time":0
    }))
    .unwrap();
    let shutdown_display = cached_complete.merge_partial_with_tsl(&local_shutdown, &[]);
    let mut shutdown_snapshot = snapshot_with_device_telemetry(
        "source-shaped-device",
        TransportKind::Wifi,
        shutdown_display,
    );
    shutdown_snapshot.devices[0].fresh_observations = Some(vec![fresh_observation(
        TransportKind::Wifi,
        local_shutdown,
        None,
        2_003,
    )]);
    assert!(
        manager
            .observe_snapshot(&shutdown_snapshot)
            .await
            .is_empty()
    );
    assert!(delivery.calls.lock().unwrap().is_empty());

    // MQTT uses the accumulated view as of each actual packet. A battery-only
    // event can become eligible when its own MQTT accumulator contains the
    // preceding host voltage, matching _on_message's merge-then-process flow.
    let cloud_low_partial = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_percentage":10
    }))
    .unwrap();
    let cloud_low_accumulated = cached_complete.merge_partial_with_tsl(&cloud_low_partial, &[]);
    let mut mqtt_partial = snapshot_with_device_telemetry(
        "source-shaped-device",
        TransportKind::CloudMqtt,
        cloud_low_accumulated.clone(),
    );
    mqtt_partial.devices[0].fresh_observations = Some(vec![fresh_observation(
        TransportKind::CloudMqtt,
        cloud_low_partial,
        Some(cloud_low_accumulated),
        2_004,
    )]);
    assert_eq!(manager.observe_snapshot(&mqtt_partial).await.len(), 1);
    assert_eq!(delivery.calls.lock().unwrap().len(), 3);

    // Preserve every real MQTT event in arrival order within a collection.
    // A low event followed by a healthy event sends the low alert and the
    // configured recovery notice even though the final display is healthy.
    let low_packet = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_percentage":10,
        "host_packet_data_jdb":{"host_packet_voltage":49.1}
    }))
    .unwrap();
    let low_accumulated = cached_complete.merge_partial_with_tsl(&low_packet, &[]);
    let healthy_packet = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_percentage":90,
        "host_packet_data_jdb":{"host_packet_voltage":49.1}
    }))
    .unwrap();
    let healthy_accumulated = low_accumulated.merge_partial_with_tsl(&healthy_packet, &[]);
    let mut two_event_snapshot = snapshot_with_device_telemetry(
        "ordered-events",
        TransportKind::CloudMqtt,
        healthy_accumulated.clone(),
    );
    two_event_snapshot.devices[0].fresh_observations = Some(vec![
        fresh_observation(
            TransportKind::CloudMqtt,
            low_packet,
            Some(low_accumulated),
            2_005,
        ),
        fresh_observation(
            TransportKind::CloudMqtt,
            healthy_packet,
            Some(healthy_accumulated),
            2_006,
        ),
    ]);
    assert_eq!(manager.observe_snapshot(&two_event_snapshot).await.len(), 2);
    {
        let calls = delivery.calls.lock().unwrap();
        assert_eq!(calls.len(), 9);
        assert!(calls.iter().any(|(_, notice)| {
            notice.device_key == "ordered-events" && notice.kind == AlertKind::LowBattery
        }));
        assert!(calls.iter().any(|(_, notice)| {
            notice.device_key == "ordered-events" && notice.kind == AlertKind::BatteryRecovered
        }));
    }

    // Retry/status replay carries the same arrival IDs and cannot re-run the
    // two MQTT state transitions or send duplicate notifications.
    assert!(
        manager
            .observe_snapshot(&two_event_snapshot)
            .await
            .is_empty()
    );
    assert_eq!(delivery.calls.lock().unwrap().len(), 9);
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test(start_paused = true)]
async fn managed_alerts_coordinator_preserves_pre_local_mqtt_event() {
    let local = Arc::new(ScriptedLocalSource {
        observations: Mutex::new(VecDeque::from([
            serde_json::json!({
                "battery_percentage": 80,
                "host_packet_data_jdb": {"host_packet_voltage": 52.8},
                "battery_temp": 22
            })
            .as_object()
            .unwrap()
            .clone(),
            serde_json::json!({
                "battery_percentage": 80,
                "host_packet_data_jdb": {"host_packet_voltage": 52.8},
                "battery_temp": 22
            })
            .as_object()
            .unwrap()
            .clone(),
        ])),
    });
    let mqtt = Arc::new(MqttStatusCache::default());
    let coordinator = TransportCoordinator::new(
        TransportPolicy::new(TransportMode::Automatic, std::time::Duration::from_secs(70)).unwrap(),
        "E1500LFP",
        vec![local, Arc::new(mqtt.subscribe())],
    )
    .unwrap();
    let delivery = sender();
    let mut alerts = manager(config_with_all_channels(), delivery.clone());

    let initial = coordinator.poll("DEVICE-SHARED-ALERT-STATE").await;
    alerts
        .observe_snapshot(&snapshot_from_coordinated_status(
            "DEVICE-SHARED-ALERT-STATE",
            initial,
        ))
        .await;
    assert!(delivery.calls.lock().unwrap().is_empty());

    let delta = serde_json::json!({"battery_percentage": 10});
    assert!(
        mqtt.record_event(&CloudMqttEvent::Telemetry {
            device_key: "DEVICE-SHARED-ALERT-STATE".into(),
            delta: delta.as_object().unwrap().clone(),
            accumulated: delta.as_object().unwrap().clone(),
        })
        .await
    );
    tokio::time::advance(std::time::Duration::from_secs(1)).await;

    let current = coordinator.poll("DEVICE-SHARED-ALERT-STATE").await;
    assert_eq!(
        current.telemetry.as_ref().unwrap().battery_percentage,
        Some(80),
        "the older MQTT delta must not replace the newer local display sample"
    );
    assert_eq!(
        current.fresh_observations.len(),
        2,
        "the real MQTT event must remain available beside the current local packet"
    );
    assert_eq!(
        current.fresh_observations[0].source,
        TransportKind::CloudMqtt,
        "event-time ordering presents the earlier MQTT delta before the later local packet"
    );
    assert_eq!(current.fresh_observations[1].source, TransportKind::Wifi);

    alerts
        .observe_snapshot(&snapshot_from_coordinated_status(
            "DEVICE-SHARED-ALERT-STATE",
            current,
        ))
        .await;
    let calls = delivery.calls.lock().unwrap();
    let low_alerts = calls
        .iter()
        .filter(|(_, notification)| notification.kind == AlertKind::LowBattery)
        .collect::<Vec<_>>();
    assert_eq!(low_alerts.len(), 3, "one low event is sent to each channel");
    assert!(
        low_alerts
            .iter()
            .all(|(_, notification)| notification.voltage == Some(52.8))
    );
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test(start_paused = true)]
async fn managed_alerts_reconcile_newer_mqtt_accumulator_after_ingress_loss() {
    let device_key = "DEVICE-MQTT-ACCUMULATOR-GAP";
    let mqtt_cache = Arc::new(MqttStatusCache::default());
    let mqtt_coordinator = TransportCoordinator::new(
        TransportPolicy::new(TransportMode::MqttOnly, std::time::Duration::from_secs(70)).unwrap(),
        "E1500LFP",
        vec![Arc::new(mqtt_cache.subscribe())],
    )
    .unwrap();

    let low_map = serde_json::json!({
        "battery_percentage": 10,
        "host_packet_data_jdb": {"host_packet_voltage": 48.2}
    })
    .as_object()
    .unwrap()
    .clone();
    assert!(
        mqtt_cache
            .record_event(&CloudMqttEvent::Telemetry {
                device_key: device_key.into(),
                delta: low_map.clone(),
                accumulated: low_map.clone(),
            })
            .await
    );
    let initial = mqtt_coordinator.poll(device_key).await;
    assert_eq!(initial.fresh_observations.len(), 1);
    assert_eq!(initial.fresh_observations[0].mqtt_sequence, Some(1));
    let first_field_versions = initial.fresh_observations[0]
        .mqtt_field_versions
        .as_ref()
        .expect("the MQTT cache stamps accumulated fields");
    assert_eq!(
        first_field_versions["/battery_percentage"].arrival_id,
        initial.fresh_observations[0].arrival_id
    );
    assert_eq!(
        first_field_versions["/host_packet_data_jdb/host_packet_voltage"].arrival_id,
        initial.fresh_observations[0].arrival_id
    );

    let delivery = sender();
    let mut config = config_with_all_channels();
    config.cooldown_minutes = Some(0);
    config.recovery_notifications = true;
    let mut alerts = manager(config, delivery.clone());
    let initial_snapshot = snapshot_from_coordinated_status(device_key, initial);
    assert_eq!(alerts.observe_snapshot(&initial_snapshot).await.len(), 1);
    assert_eq!(delivery.calls.lock().unwrap().len(), 3);
    assert_eq!(
        delivery.calls.lock().unwrap()[0].1.kind,
        AlertKind::LowBattery
    );

    // A newer local voltage becomes authoritative in the shared map without
    // carrying battery SOC, so it cannot itself close the active low episode.
    let local_source = Arc::new(ScriptedLocalSource {
        observations: Mutex::new(VecDeque::from([serde_json::json!({
            "host_packet_data_jdb": {"host_packet_voltage": 52.8},
            "battery_temp": 22
        })
        .as_object()
        .unwrap()
        .clone()])),
    });
    let local_coordinator = TransportCoordinator::new(
        TransportPolicy::new(TransportMode::WifiOnly, std::time::Duration::from_secs(70)).unwrap(),
        "E1500LFP",
        vec![local_source],
    )
    .unwrap();
    let local_snapshot =
        snapshot_from_coordinated_status(device_key, local_coordinator.poll(device_key).await);
    assert!(alerts.observe_snapshot(&local_snapshot).await.is_empty());
    assert_eq!(delivery.calls.lock().unwrap().len(), 3);

    // This healthy callback is deliberately absent from the manager's
    // subscription reads. A later power-only callback carries the cloud
    // accumulator containing SOC 80, as it would after the cache gap.
    let low_accumulated = DeviceTelemetry::from_json(&serde_json::Value::Object(low_map)).unwrap();
    let healthy_delta = serde_json::json!({"battery_percentage": 80});
    let healthy_telemetry =
        low_accumulated.merge_partial(&DeviceTelemetry::from_json(&healthy_delta).unwrap());
    assert!(
        mqtt_cache
            .record_event(&CloudMqttEvent::Telemetry {
                device_key: device_key.into(),
                delta: healthy_delta.as_object().unwrap().clone(),
                accumulated: healthy_telemetry.raw.clone(),
            })
            .await
    );

    let mut accumulated = healthy_telemetry;
    for watts in 1..=256 {
        let delta = serde_json::json!({"total_output_power": watts});
        let update = DeviceTelemetry::from_json(&delta).unwrap();
        accumulated = accumulated.merge_partial_with_tsl(&update, &[]);
        assert!(
            mqtt_cache
                .record_event(&CloudMqttEvent::Telemetry {
                    device_key: device_key.into(),
                    delta: delta.as_object().unwrap().clone(),
                    accumulated: accumulated.raw.clone(),
                })
                .await
        );
    }

    let resynchronized = mqtt_coordinator.poll(device_key).await;
    assert!(
        resynchronized.mqtt_resync.is_some(),
        "the coordinator must report that bounded MQTT history lost events"
    );
    assert!(resynchronized.fresh_observations.is_empty());
    let resync_snapshot = snapshot_from_coordinated_status(device_key, resynchronized);
    assert!(alerts.observe_snapshot(&resync_snapshot).await.is_empty());
    assert_eq!(delivery.calls.lock().unwrap().len(), 3);

    // The next real event after resynchronization is power-only, but its
    // accumulator contains the skipped SOC 80 update.
    let power_delta = serde_json::json!({"total_output_power": 999});
    let power_update = DeviceTelemetry::from_json(&power_delta).unwrap();
    accumulated = accumulated.merge_partial_with_tsl(&power_update, &[]);
    assert!(
        mqtt_cache
            .record_event(&CloudMqttEvent::Telemetry {
                device_key: device_key.into(),
                delta: power_delta.as_object().unwrap().clone(),
                accumulated: accumulated.raw.clone(),
            })
            .await
    );

    let recovered = mqtt_coordinator.poll(device_key).await;
    let latest_event = recovered
        .fresh_observations
        .iter()
        .find(|observation| observation.telemetry.total_output_power == Some(999))
        .expect("the real post-resync power-only packet is delivered");
    assert_eq!(
        latest_event.telemetry.total_output_power,
        Some(999),
        "the retained event itself is power-only"
    );
    assert_eq!(
        latest_event
            .accumulated_telemetry
            .as_ref()
            .and_then(|telemetry| telemetry.battery_percentage),
        Some(80),
        "the event-time accumulator recovers the skipped SOC update"
    );
    let recovered_field_versions = latest_event
        .mqtt_field_versions
        .as_ref()
        .expect("recovered MQTT snapshots retain per-field source stamps");
    assert!(
        recovered_field_versions["/battery_percentage"].arrival_id < latest_event.arrival_id,
        "the skipped SOC retains its original field update time"
    );
    assert_eq!(
        recovered_field_versions["/total_output_power"].arrival_id, latest_event.arrival_id,
        "the current power field has the callback's own update time"
    );

    let recovered_snapshot = snapshot_from_coordinated_status(device_key, recovered);
    assert_eq!(alerts.observe_snapshot(&recovered_snapshot).await.len(), 1);
    {
        let calls = delivery.calls.lock().unwrap();
        assert_eq!(calls.len(), 6, "only low and recovery transitions are sent");
        let recoveries = calls
            .iter()
            .filter(|(_, notification)| notification.kind == AlertKind::BatteryRecovered)
            .collect::<Vec<_>>();
        assert_eq!(recoveries.len(), 3);
        assert!(recoveries.iter().all(|(_, notification)| {
            notification.device_key == device_key && notification.voltage == Some(52.8)
        }));
        assert!(calls.iter().all(|(_, notification)| {
            notification.kind != AlertKind::LowBattery || notification.battery_percent == 10.0
        }));
    }
    assert!(
        alerts
            .observe_snapshot(&recovered_snapshot)
            .await
            .is_empty()
    );
    assert_eq!(delivery.calls.lock().unwrap().len(), 6);
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test(start_paused = true)]
async fn managed_alerts_delayed_mqtt_event_is_processed_once() {
    let local = Arc::new(ScriptedLocalSource {
        observations: Mutex::new(VecDeque::from([
            serde_json::json!({
                "battery_percentage": 80,
                "host_packet_data_jdb": {"host_packet_voltage": 52.8},
                "battery_temp": 22
            })
            .as_object()
            .unwrap()
            .clone(),
            serde_json::json!({
                "battery_percentage": 80,
                "host_packet_data_jdb": {"host_packet_voltage": 52.8},
                "battery_temp": 22
            })
            .as_object()
            .unwrap()
            .clone(),
            serde_json::json!({"ac_switch_hm": 0})
                .as_object()
                .unwrap()
                .clone(),
        ])),
    });
    let delayed_mqtt = Arc::new(ScriptedMqttSource {
        observations: Mutex::new(VecDeque::from([None, None])),
    });
    let coordinator = TransportCoordinator::new(
        TransportPolicy::new(TransportMode::Automatic, std::time::Duration::from_secs(70)).unwrap(),
        "E1500LFP",
        vec![local, delayed_mqtt.clone()],
    )
    .unwrap();
    let delivery = sender();
    let mut alerts = manager(config_with_all_channels(), delivery.clone());
    let device_key = "DEVICE-DELAYED-MQTT-ALERT";

    let first = coordinator.poll(device_key).await;
    let first_local = first.fresh_observations[0].clone();
    alerts
        .observe_snapshot(&snapshot_from_coordinated_status(device_key, first))
        .await;

    tokio::time::advance(std::time::Duration::from_millis(500)).await;
    let delayed = SourceObservation::now(
        serde_json::json!({"battery_percentage": 10})
            .as_object()
            .unwrap()
            .clone(),
    );
    assert!(delayed.arrival_id > first_local.arrival_id);
    tokio::time::advance(std::time::Duration::from_millis(500)).await;

    let newer_local = coordinator.poll(device_key).await;
    let newer_local_id = newer_local.fresh_observations[0].arrival_id;
    assert!(newer_local_id > delayed.arrival_id);
    alerts
        .observe_snapshot(&snapshot_from_coordinated_status(device_key, newer_local))
        .await;
    assert!(delivery.calls.lock().unwrap().is_empty());

    delayed_mqtt
        .observations
        .lock()
        .unwrap()
        .push_back(Some(delayed));

    let late_status = coordinator.poll(device_key).await;
    assert_eq!(
        late_status.telemetry.as_ref().unwrap().battery_percentage,
        Some(80),
        "a delayed MQTT event cannot replace the newer local display sample"
    );
    assert_eq!(late_status.fresh_observations.len(), 2);
    assert!(late_status.fresh_observations[0].alert_only);
    assert_eq!(
        late_status.fresh_observations[0].source,
        TransportKind::CloudMqtt
    );
    assert!(!late_status.fresh_observations[1].alert_only);
    assert_eq!(
        late_status.fresh_observations[1].source,
        TransportKind::Wifi
    );
    let late_snapshot = snapshot_from_coordinated_status(device_key, late_status);
    alerts.observe_snapshot(&late_snapshot).await;
    assert_eq!(delivery.calls.lock().unwrap().len(), 3);
    assert_eq!(
        delivery.calls.lock().unwrap()[0].1.voltage,
        Some(52.8),
        "the late MQTT delta uses voltage accumulated from the prior local event"
    );

    alerts.observe_snapshot(&late_snapshot).await;
    assert_eq!(
        delivery.calls.lock().unwrap().len(),
        3,
        "replaying an alert-only observation does not deliver it twice"
    );
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test(start_paused = true)]
async fn delayed_mqtt_alert_does_not_use_future_local_voltage() {
    let local = Arc::new(ScriptedLocalSource {
        observations: Mutex::new(VecDeque::from([
            serde_json::json!({
                "battery_percentage": 80,
                "battery_temp": 22
            })
            .as_object()
            .unwrap()
            .clone(),
            serde_json::json!({
                "battery_percentage": 80,
                "host_packet_data_jdb": {"host_packet_voltage": 52.8},
                "battery_temp": 22
            })
            .as_object()
            .unwrap()
            .clone(),
            serde_json::json!({"ac_switch_hm": 0})
                .as_object()
                .unwrap()
                .clone(),
            serde_json::json!({"ac_switch_hm": 0})
                .as_object()
                .unwrap()
                .clone(),
        ])),
    });
    let delayed_mqtt = Arc::new(ScriptedMqttSource {
        observations: Mutex::new(VecDeque::from([None, None])),
    });
    let coordinator = TransportCoordinator::new(
        TransportPolicy::new(TransportMode::Automatic, std::time::Duration::from_secs(70)).unwrap(),
        "E1500LFP",
        vec![local, delayed_mqtt.clone()],
    )
    .unwrap();
    let device_key = "DEVICE-DELAYED-MQTT-FUTURE-VOLTAGE";
    let delivery = sender();
    let mut alerts = manager(config_with_all_channels(), delivery.clone());
    let base_event_time = 1_700_000_000_000_000_000_u64;

    let mut first = coordinator.poll(device_key).await;
    assert_eq!(first.fresh_observations.len(), 1);
    first.fresh_observations[0].observed_at_unix_nanos = base_event_time;
    let first_local_id = first.fresh_observations[0].arrival_id;
    alerts
        .observe_snapshot(&snapshot_from_coordinated_status(device_key, first))
        .await;
    assert!(delivery.calls.lock().unwrap().is_empty());

    tokio::time::advance(std::time::Duration::from_millis(500)).await;
    let mut delayed = SourceObservation::now(
        serde_json::json!({"battery_percentage": 10})
            .as_object()
            .unwrap()
            .clone(),
    );
    delayed.observed_at_unix_nanos = base_event_time + 1_000_000_000;
    assert!(delayed.arrival_id > first_local_id);
    tokio::time::advance(std::time::Duration::from_millis(500)).await;

    let mut newer_local = coordinator.poll(device_key).await;
    assert_eq!(newer_local.fresh_observations.len(), 1);
    newer_local.fresh_observations[0].observed_at_unix_nanos = base_event_time + 2_000_000_000;
    let newer_local_id = newer_local.fresh_observations[0].arrival_id;
    assert!(newer_local_id > delayed.arrival_id);
    alerts
        .observe_snapshot(&snapshot_from_coordinated_status(device_key, newer_local))
        .await;
    assert!(delivery.calls.lock().unwrap().is_empty());

    delayed_mqtt
        .observations
        .lock()
        .unwrap()
        .push_back(Some(delayed));
    let late_status = coordinator.poll(device_key).await;
    let delayed_event = late_status
        .fresh_observations
        .iter()
        .find(|observation| observation.source == TransportKind::CloudMqtt)
        .expect("the unseen MQTT callback remains available to alerts");
    assert!(delayed_event.alert_only);
    assert_eq!(
        delayed_event.observed_at_unix_nanos,
        base_event_time + 1_000_000_000
    );
    assert_eq!(
        late_status.telemetry.as_ref().unwrap().voltage,
        Some(52.8),
        "the newer local reading remains the public display state"
    );
    let late_snapshot = snapshot_from_coordinated_status(device_key, late_status);
    assert!(alerts.observe_snapshot(&late_snapshot).await.is_empty());
    assert!(
        delivery.calls.lock().unwrap().is_empty(),
        "the old battery event had no voltage at ingress and cannot borrow the future local value"
    );

    alerts.observe_snapshot(&late_snapshot).await;
    assert!(delivery.calls.lock().unwrap().is_empty());

    let mut newer_mqtt_event = SourceObservation::now(
        serde_json::json!({"battery_percentage": 10})
            .as_object()
            .unwrap()
            .clone(),
    );
    newer_mqtt_event.observed_at_unix_nanos = base_event_time + 3_000_000_000;
    assert!(newer_mqtt_event.arrival_id > newer_local_id);
    delayed_mqtt
        .observations
        .lock()
        .unwrap()
        .push_back(Some(newer_mqtt_event));
    let current = coordinator.poll(device_key).await;
    let current_event = current
        .fresh_observations
        .iter()
        .find(|observation| observation.source == TransportKind::CloudMqtt)
        .expect("a genuinely newer MQTT event is delivered");
    assert!(!current_event.alert_only);
    let current_snapshot = snapshot_from_coordinated_status(device_key, current);
    assert_eq!(alerts.observe_snapshot(&current_snapshot).await.len(), 1);
    {
        let calls = delivery.calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert!(calls.iter().all(|(_, notification)| {
            notification.kind == AlertKind::LowBattery
                && notification.device_key == device_key
                && notification.battery_percent == 10.0
                && notification.voltage == Some(52.8)
        }));
    }
    assert!(alerts.observe_snapshot(&current_snapshot).await.is_empty());
    assert_eq!(delivery.calls.lock().unwrap().len(), 3);
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn managed_alerts_keep_newer_local_soc_over_stale_mqtt_accumulator() {
    use unofficial_pecron_api_rs::transport::selection::MqttFieldVersion;

    let device_key = "DEVICE-MQTT-STALE-SOC-RECOVERY";
    let base = 1_700_000_000_000_000_000_u64;
    let delivery = sender();
    let mut config = config_with_all_channels();
    config.cooldown_minutes = Some(0);
    let mut alerts = manager(config, delivery.clone());

    let low = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_percentage": 10,
        "host_packet_data_jdb": {"host_packet_voltage": 48.2}
    }))
    .unwrap();
    let mut initial =
        fresh_observation(TransportKind::CloudMqtt, low.clone(), Some(low.clone()), 10);
    initial.mqtt_sequence = Some(1);
    initial.observed_at_unix_nanos = base;
    initial.mqtt_field_versions = Some(HashMap::from([
        (
            "/battery_percentage".into(),
            MqttFieldVersion {
                observed_at_unix_nanos: base,
                arrival_id: 10,
            },
        ),
        (
            "/host_packet_data_jdb/host_packet_voltage".into(),
            MqttFieldVersion {
                observed_at_unix_nanos: base,
                arrival_id: 10,
            },
        ),
    ]));
    let mut first = snapshot_with_device_telemetry(device_key, TransportKind::CloudMqtt, low);
    first.devices[0].fresh_observations = Some(vec![initial]);
    assert_eq!(alerts.observe_snapshot(&first).await.len(), 1);
    assert_eq!(delivery.calls.lock().unwrap().len(), 3);

    // The consumer misses a cloud SOC 15 update, then receives a newer local
    // SOC 80 sample. A later power-only cloud packet still carries the older
    // accumulator value. Its field timestamp must not overwrite local SOC.
    let local_healthy = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_percentage": 80,
        "battery_temp": 22
    }))
    .unwrap();
    let mut local = fresh_observation(TransportKind::Wifi, local_healthy.clone(), None, 30);
    local.observed_at_unix_nanos = base + 2_000_000_000;
    let mut local_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::Wifi, local_healthy);
    local_snapshot.devices[0].fresh_observations = Some(vec![local]);
    assert!(alerts.observe_snapshot(&local_snapshot).await.is_empty());

    let stale_accumulator = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_percentage": 15,
        "host_packet_data_jdb": {"host_packet_voltage": 48.2},
        "total_output_power": 4
    }))
    .unwrap();
    let power_only = DeviceTelemetry::from_json(&serde_json::json!({
        "total_output_power": 4
    }))
    .unwrap();
    let mut later = fresh_observation(
        TransportKind::CloudMqtt,
        power_only,
        Some(stale_accumulator.clone()),
        40,
    );
    later.mqtt_sequence = Some(3);
    later.observed_at_unix_nanos = base + 3_000_000_000;
    later.mqtt_field_versions = Some(HashMap::from([
        (
            "/battery_percentage".into(),
            MqttFieldVersion {
                observed_at_unix_nanos: base + 1_000_000_000,
                arrival_id: 20,
            },
        ),
        (
            "/host_packet_data_jdb/host_packet_voltage".into(),
            MqttFieldVersion {
                observed_at_unix_nanos: base,
                arrival_id: 10,
            },
        ),
        (
            "/total_output_power".into(),
            MqttFieldVersion {
                observed_at_unix_nanos: base + 3_000_000_000,
                arrival_id: 40,
            },
        ),
    ]));
    let mut later_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::CloudMqtt, stale_accumulator);
    later_snapshot.devices[0].fresh_observations = Some(vec![later]);
    assert!(alerts.observe_snapshot(&later_snapshot).await.is_empty());
    let calls = delivery.calls.lock().unwrap();
    assert_eq!(calls.len(), 3, "stale accumulated SOC cannot re-alert");
    assert!(calls.iter().all(|(_, notice)| {
        notice.kind == AlertKind::LowBattery && notice.battery_percent == 10.0
    }));
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn alert_only_legacy_accumulator_seeds_missing_soc_for_later_power_event() {
    let device_key = "ALERT-ONLY-LEGACY-ACCUMULATOR";
    let base = 1_700_000_050_000_000_000_u64;
    let delivery = sender();
    let mut alerts = manager(config_with_all_channels(), delivery.clone());

    // The local sample is newer than the delayed MQTT callback and is
    // processed first. It must not make that callback alert-eligible.
    let voltage = DeviceTelemetry::from_json(&serde_json::json!({
        "host_packet_data_jdb": {"host_packet_voltage": 48.2}
    }))
    .unwrap();
    let mut local = fresh_observation(TransportKind::Wifi, voltage.clone(), None, 20);
    local.observed_at_unix_nanos = base + 1_000_000_000;
    let mut local_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::Wifi, voltage);
    local_snapshot.devices[0].fresh_observations = Some(vec![local]);
    assert!(alerts.observe_snapshot(&local_snapshot).await.is_empty());

    // The old unseen callback has power in its delta but carries SOC only in
    // the accumulated view. At its source time it has no voltage, so it is
    // not alert-eligible, but its accumulated SOC must remain available.
    let first_accumulated = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_percentage": 10,
        "total_output_power": 4
    }))
    .unwrap();
    let first_delta = DeviceTelemetry::from_json(&serde_json::json!({
        "total_output_power": 4
    }))
    .unwrap();
    let mut delayed = fresh_observation(
        TransportKind::CloudMqtt,
        first_delta,
        Some(first_accumulated.clone()),
        10,
    );
    delayed.mqtt_sequence = Some(1);
    delayed.observed_at_unix_nanos = base;
    delayed.alert_only = true;
    let mut delayed_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::CloudMqtt, first_accumulated);
    delayed_snapshot.devices[0].fresh_observations = Some(vec![delayed]);
    assert!(alerts.observe_snapshot(&delayed_snapshot).await.is_empty());
    assert!(delivery.calls.lock().unwrap().is_empty());

    // The next distinct power callback has the same accumulated SOC, so
    // diff-only recovery would otherwise see only power and miss the
    // eligible low event.
    let next_accumulated = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_percentage": 10,
        "total_output_power": 5
    }))
    .unwrap();
    let next_delta = DeviceTelemetry::from_json(&serde_json::json!({
        "total_output_power": 5
    }))
    .unwrap();
    let mut next = fresh_observation(
        TransportKind::CloudMqtt,
        next_delta,
        Some(next_accumulated.clone()),
        30,
    );
    next.mqtt_sequence = Some(2);
    next.observed_at_unix_nanos = base + 2_000_000_000;
    let mut next_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::CloudMqtt, next_accumulated);
    next_snapshot.devices[0].fresh_observations = Some(vec![next]);
    assert_eq!(alerts.observe_snapshot(&next_snapshot).await.len(), 1);
    let calls = delivery.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert!(
        calls
            .iter()
            .all(|(_, notice)| { notice.battery_percent == 10.0 && notice.voltage == Some(48.2) })
    );
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn legacy_accumulator_nested_seed_does_not_replace_newer_rest_scalar() {
    let device_key = "LEGACY-ACCUMULATOR-REST-SHAPE";
    let base = 1_700_000_060_000_000_000_u64;
    let delivery = sender();
    let mut alerts = manager(config_with_all_channels(), delivery.clone());

    // A newer REST STRING occupies the whole parent path. Although the text
    // resembles JSON, upstream cannot read a nested voltage from it.
    let rest_scalar = DeviceTelemetry::from_api(&[serde_json::json!({
        "resourceCode": "host_packet_data_jdb",
        "resourceValce": "{\"host_packet_voltage\":48.2}",
        "dataType": "STRING"
    })]);
    let mut rest = fresh_observation(TransportKind::CloudRest, rest_scalar.clone(), None, 20);
    rest.observed_at_unix_nanos = base + 1_000_000_000;
    let mut rest_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::CloudRest, rest_scalar);
    rest_snapshot.devices[0].fresh_observations = Some(vec![rest]);
    assert!(alerts.observe_snapshot(&rest_snapshot).await.is_empty());

    // The delayed T2 callback adds low SOC but carries a nested voltage from
    // its older MQTT accumulator. The REST text is now in historical state;
    // it must remain opaque so the old nested voltage cannot make this event
    // alert-eligible.
    let old_accumulator = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_percentage": 10,
        "host_packet_data_jdb": {"host_packet_voltage": 48.2},
        "total_output_power": 4
    }))
    .unwrap();
    let mut old_event = fresh_observation(
        TransportKind::CloudMqtt,
        DeviceTelemetry::from_json(&serde_json::json!({"total_output_power": 4})).unwrap(),
        Some(old_accumulator.clone()),
        10,
    );
    old_event.mqtt_sequence = Some(1);
    old_event.observed_at_unix_nanos = base + 2_000_000_000;
    old_event.alert_only = true;
    let mut old_snapshot = snapshot_with_device_telemetry(
        device_key,
        TransportKind::CloudMqtt,
        old_accumulator.clone(),
    );
    old_snapshot.devices[0].fresh_observations = Some(vec![old_event]);
    assert!(alerts.observe_snapshot(&old_snapshot).await.is_empty());

    let current_accumulator = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_percentage": 10,
        "host_packet_data_jdb": {"host_packet_voltage": 48.2},
        "total_output_power": 5
    }))
    .unwrap();
    let mut current = fresh_observation(
        TransportKind::CloudMqtt,
        DeviceTelemetry::from_json(&serde_json::json!({"total_output_power": 5})).unwrap(),
        Some(current_accumulator.clone()),
        30,
    );
    current.mqtt_sequence = Some(2);
    current.observed_at_unix_nanos = base + 3_000_000_000;
    let mut current_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::CloudMqtt, current_accumulator);
    current_snapshot.devices[0].fresh_observations = Some(vec![current]);
    assert!(alerts.observe_snapshot(&current_snapshot).await.is_empty());
    assert!(delivery.calls.lock().unwrap().is_empty());
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn legacy_accumulator_scalar_seed_preserves_newer_local_nested_voltage() {
    let device_key = "LEGACY-ACCUMULATOR-LOCAL-SHAPE";
    let base = 1_700_000_070_000_000_000_u64;
    let delivery = sender();
    let mut alerts = manager(config_with_all_channels(), delivery.clone());

    // This positive voltage is newer than the delayed MQTT callback but has
    // already been processed when that callback is released.
    let local_voltage = DeviceTelemetry::from_json(&serde_json::json!({
        "host_packet_data_jdb": {"host_packet_voltage": 48.2}
    }))
    .unwrap();
    let mut local = fresh_observation(TransportKind::Wifi, local_voltage.clone(), None, 20);
    local.observed_at_unix_nanos = base + 2_000_000_000;
    let mut local_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::Wifi, local_voltage);
    local_snapshot.devices[0].fresh_observations = Some(vec![local]);
    assert!(alerts.observe_snapshot(&local_snapshot).await.is_empty());

    // The older cloud accumulator has a scalar at the parent path. It must
    // not erase the newer local nested object while its event-time view still
    // correctly excludes that future voltage.
    let old_accumulator = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_percentage": 10,
        "host_packet_data_jdb": "not-json",
        "total_output_power": 4
    }))
    .unwrap();
    let mut old_event = fresh_observation(
        TransportKind::CloudMqtt,
        DeviceTelemetry::from_json(&serde_json::json!({"total_output_power": 4})).unwrap(),
        Some(old_accumulator.clone()),
        10,
    );
    old_event.mqtt_sequence = Some(1);
    old_event.observed_at_unix_nanos = base + 1_000_000_000;
    old_event.alert_only = true;
    let mut old_snapshot = snapshot_with_device_telemetry(
        device_key,
        TransportKind::CloudMqtt,
        old_accumulator.clone(),
    );
    old_snapshot.devices[0].fresh_observations = Some(vec![old_event]);
    assert!(alerts.observe_snapshot(&old_snapshot).await.is_empty());
    assert!(delivery.calls.lock().unwrap().is_empty());

    let mut current = fresh_observation(
        TransportKind::CloudMqtt,
        DeviceTelemetry::from_json(&serde_json::json!({"total_output_power": 5})).unwrap(),
        Some(
            DeviceTelemetry::from_json(&serde_json::json!({
                "battery_percentage": 10,
                "host_packet_data_jdb": "not-json",
                "total_output_power": 5
            }))
            .unwrap(),
        ),
        30,
    );
    current.mqtt_sequence = Some(2);
    current.observed_at_unix_nanos = base + 3_000_000_000;
    let accumulated = current.accumulated_telemetry.clone().unwrap();
    let mut current_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::CloudMqtt, accumulated);
    current_snapshot.devices[0].fresh_observations = Some(vec![current]);
    assert_eq!(alerts.observe_snapshot(&current_snapshot).await.len(), 1);
    let calls = delivery.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert!(
        calls
            .iter()
            .all(|(_, notice)| { notice.battery_percent == 10.0 && notice.voltage == Some(48.2) })
    );
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn replaced_rest_scalar_order_does_not_block_nested_accumulator_sibling() {
    let device_key = "LEGACY-ACCUMULATOR-REPLACED-REST-SHAPE";
    let base = 1_700_000_080_000_000_000_u64;
    let delivery = sender();
    let mut alerts = manager(config_with_all_channels(), delivery.clone());

    let rest_scalar = DeviceTelemetry::from_api(&[serde_json::json!({
        "resourceCode": "host_packet_data_jdb",
        "resourceValce": "not-json",
        "dataType": "STRING"
    })]);
    let mut rest = fresh_observation(TransportKind::CloudRest, rest_scalar.clone(), None, 10);
    rest.observed_at_unix_nanos = base;
    let mut rest_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::CloudRest, rest_scalar);
    rest_snapshot.devices[0].fresh_observations = Some(vec![rest]);
    assert!(alerts.observe_snapshot(&rest_snapshot).await.is_empty());

    // A newer local object replaces the REST scalar. Its temperature field
    // must retire the obsolete parent-path order without removing this live
    // object from shared state.
    let local_temp = DeviceTelemetry::from_json(&serde_json::json!({
        "host_packet_data_jdb": {"host_packet_temp": 24}
    }))
    .unwrap();
    let mut temp = fresh_observation(TransportKind::Wifi, local_temp.clone(), None, 20);
    temp.observed_at_unix_nanos = base + 1_000_000_000;
    let mut temp_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::Wifi, local_temp);
    temp_snapshot.devices[0].fresh_observations = Some(vec![temp]);
    assert!(alerts.observe_snapshot(&temp_snapshot).await.is_empty());

    // Voltage arrives after the delayed callback's source time but before it
    // is released, so that callback cannot use it. The later power event can.
    let local_voltage = DeviceTelemetry::from_json(&serde_json::json!({
        "host_packet_data_jdb": {"host_packet_voltage": 48.2}
    }))
    .unwrap();
    let mut voltage = fresh_observation(TransportKind::Wifi, local_voltage.clone(), None, 40);
    voltage.observed_at_unix_nanos = base + 3_000_000_000;
    let mut voltage_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::Wifi, local_voltage);
    voltage_snapshot.devices[0].fresh_observations = Some(vec![voltage]);
    assert!(alerts.observe_snapshot(&voltage_snapshot).await.is_empty());

    let delayed_accumulator = DeviceTelemetry::from_json(&serde_json::json!({
        "host_packet_data_jdb": {
            "host_packet_electric_percentage": 10,
            "host_packet_temp": 24
        },
        "total_output_power": 4
    }))
    .unwrap();
    let mut delayed = fresh_observation(
        TransportKind::CloudMqtt,
        DeviceTelemetry::from_json(&serde_json::json!({"total_output_power": 4})).unwrap(),
        Some(delayed_accumulator.clone()),
        30,
    );
    delayed.mqtt_sequence = Some(1);
    delayed.observed_at_unix_nanos = base + 2_000_000_000;
    delayed.alert_only = true;
    let mut delayed_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::CloudMqtt, delayed_accumulator);
    delayed_snapshot.devices[0].fresh_observations = Some(vec![delayed]);
    assert!(alerts.observe_snapshot(&delayed_snapshot).await.is_empty());
    assert!(delivery.calls.lock().unwrap().is_empty());

    let next_accumulator = DeviceTelemetry::from_json(&serde_json::json!({
        "host_packet_data_jdb": {
            "host_packet_electric_percentage": 10,
            "host_packet_temp": 24
        },
        "total_output_power": 5
    }))
    .unwrap();
    let mut next = fresh_observation(
        TransportKind::CloudMqtt,
        DeviceTelemetry::from_json(&serde_json::json!({"total_output_power": 5})).unwrap(),
        Some(next_accumulator.clone()),
        50,
    );
    next.mqtt_sequence = Some(2);
    next.observed_at_unix_nanos = base + 4_000_000_000;
    let mut next_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::CloudMqtt, next_accumulator);
    next_snapshot.devices[0].fresh_observations = Some(vec![next]);
    assert_eq!(alerts.observe_snapshot(&next_snapshot).await.len(), 1);
    let calls = delivery.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert!(
        calls
            .iter()
            .all(|(_, notice)| { notice.battery_percent == 10.0 && notice.voltage == Some(48.2) })
    );
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn legacy_delayed_accumulator_cannot_restore_voltage_across_historical_shape_barrier() {
    let device_key = "LEGACY-DELAYED-REST-SHAPE-BARRIER";
    let base = 1_700_000_085_000_000_000_u64;
    let delivery = sender();
    let mut alerts = manager(config_with_all_channels(), delivery.clone());

    // The last known MQTT voltage predates the REST shape replacement.
    let old_cloud = DeviceTelemetry::from_json(&serde_json::json!({
        "host_packet_data_jdb": {"host_packet_voltage": 48.2}
    }))
    .unwrap();
    let mut old_mqtt = fresh_observation(
        TransportKind::CloudMqtt,
        old_cloud.clone(),
        Some(old_cloud.clone()),
        10,
    );
    old_mqtt.mqtt_sequence = Some(1);
    old_mqtt.observed_at_unix_nanos = base;
    let mut old_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::CloudMqtt, old_cloud);
    old_snapshot.devices[0].fresh_observations = Some(vec![old_mqtt]);
    assert!(alerts.observe_snapshot(&old_snapshot).await.is_empty());

    let rest_scalar = DeviceTelemetry::from_api(&[serde_json::json!({
        "resourceCode": "host_packet_data_jdb",
        "resourceValce": "not-json",
        "dataType": "STRING"
    })]);
    let mut rest = fresh_observation(TransportKind::CloudRest, rest_scalar.clone(), None, 20);
    rest.observed_at_unix_nanos = base + 1_000_000_000;
    let mut rest_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::CloudRest, rest_scalar);
    rest_snapshot.devices[0].fresh_observations = Some(vec![rest]);
    assert!(alerts.observe_snapshot(&rest_snapshot).await.is_empty());

    // A later local object has temperature only. The old cloud voltage must
    // stay erased from the shared view after this scalar-to-object transition.
    let local_temp = DeviceTelemetry::from_json(&serde_json::json!({
        "host_packet_data_jdb": {"host_packet_temp": 24}
    }))
    .unwrap();
    let mut local = fresh_observation(TransportKind::Wifi, local_temp.clone(), None, 30);
    local.observed_at_unix_nanos = base + 2_000_000_000;
    let mut local_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::Wifi, local_temp);
    local_snapshot.devices[0].fresh_observations = Some(vec![local]);
    assert!(alerts.observe_snapshot(&local_snapshot).await.is_empty());

    // This legacy callback has no per-field MQTT stamps. Its own delta carries
    // low SOC, while the unchanged accumulated view still carries the voltage
    // from before REST replaced the containing object. It is released after
    // the newer sources and must not alert from that erased voltage.
    let delayed_accumulator = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_percentage": 10,
        "host_packet_data_jdb": {"host_packet_voltage": 48.2}
    }))
    .unwrap();
    let mut delayed = fresh_observation(
        TransportKind::CloudMqtt,
        DeviceTelemetry::from_json(&serde_json::json!({"battery_percentage": 10})).unwrap(),
        Some(delayed_accumulator.clone()),
        40,
    );
    delayed.mqtt_sequence = Some(2);
    delayed.observed_at_unix_nanos = base + 3_000_000_000;
    delayed.alert_only = true;
    let mut delayed_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::CloudMqtt, delayed_accumulator);
    delayed_snapshot.devices[0].fresh_observations = Some(vec![delayed]);
    assert!(alerts.observe_snapshot(&delayed_snapshot).await.is_empty());
    assert!(delivery.calls.lock().unwrap().is_empty());

    // The rejected inherited voltage must not be stored in live shared state
    // at the delayed carrier's timestamp. A later power-only callback with
    // the unchanged accumulator still cannot resurrect it.
    let next_accumulator = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_percentage": 10,
        "host_packet_data_jdb": {"host_packet_voltage": 48.2},
        "total_output_power": 5
    }))
    .unwrap();
    let mut next = fresh_observation(
        TransportKind::CloudMqtt,
        DeviceTelemetry::from_json(&serde_json::json!({"total_output_power": 5})).unwrap(),
        Some(next_accumulator.clone()),
        50,
    );
    next.mqtt_sequence = Some(3);
    next.observed_at_unix_nanos = base + 4_000_000_000;
    let mut next_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::CloudMqtt, next_accumulator);
    next_snapshot.devices[0].fresh_observations = Some(vec![next]);
    assert!(alerts.observe_snapshot(&next_snapshot).await.is_empty());
    assert!(delivery.calls.lock().unwrap().is_empty());
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn pre_replacement_legacy_soc_cannot_cross_rest_shape_barrier() {
    let device_key = "LEGACY-ACCUMULATOR-REST-BARRIER";
    let base = 1_700_000_090_000_000_000_u64;
    let delivery = sender();
    let mut alerts = manager(config_with_all_channels(), delivery.clone());

    // The old MQTT accumulator has low SOC but no voltage. REST then replaces
    // the whole host object with a nonempty string, and local telemetry later
    // creates a new object containing voltage only.
    let rest_scalar = DeviceTelemetry::from_api(&[serde_json::json!({
        "resourceCode": "host_packet_data_jdb",
        "resourceValce": "not-json",
        "dataType": "STRING"
    })]);
    let mut rest = fresh_observation(TransportKind::CloudRest, rest_scalar.clone(), None, 20);
    rest.observed_at_unix_nanos = base + 1_000_000_000;
    let mut rest_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::CloudRest, rest_scalar);
    rest_snapshot.devices[0].fresh_observations = Some(vec![rest]);
    assert!(alerts.observe_snapshot(&rest_snapshot).await.is_empty());

    let local_voltage = DeviceTelemetry::from_json(&serde_json::json!({
        "host_packet_data_jdb": {"host_packet_voltage": 48.2}
    }))
    .unwrap();
    let mut local = fresh_observation(TransportKind::Wifi, local_voltage.clone(), None, 30);
    local.observed_at_unix_nanos = base + 2_000_000_000;
    let mut local_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::Wifi, local_voltage);
    local_snapshot.devices[0].fresh_observations = Some(vec![local]);
    assert!(alerts.observe_snapshot(&local_snapshot).await.is_empty());

    // Release the T0 power-only event after both later samples. The current
    // view at T0 has no voltage, and its stale accumulated SOC must not be
    // restored across the T1 REST shape replacement.
    let old_accumulator = DeviceTelemetry::from_json(&serde_json::json!({
        "host_packet_data_jdb": {"host_packet_electric_percentage": 10},
        "total_output_power": 4
    }))
    .unwrap();
    let mut delayed = fresh_observation(
        TransportKind::CloudMqtt,
        DeviceTelemetry::from_json(&serde_json::json!({"total_output_power": 4})).unwrap(),
        Some(old_accumulator.clone()),
        10,
    );
    delayed.mqtt_sequence = Some(1);
    delayed.observed_at_unix_nanos = base;
    delayed.alert_only = true;
    let mut delayed_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::CloudMqtt, old_accumulator);
    delayed_snapshot.devices[0].fresh_observations = Some(vec![delayed]);
    assert!(alerts.observe_snapshot(&delayed_snapshot).await.is_empty());

    // The next callback carries the same accumulated SOC, so diff-only
    // recovery must not reintroduce the value erased by the REST replacement.
    let next_accumulator = DeviceTelemetry::from_json(&serde_json::json!({
        "host_packet_data_jdb": {"host_packet_electric_percentage": 10},
        "total_output_power": 5
    }))
    .unwrap();
    let mut next = fresh_observation(
        TransportKind::CloudMqtt,
        DeviceTelemetry::from_json(&serde_json::json!({"total_output_power": 5})).unwrap(),
        Some(next_accumulator.clone()),
        40,
    );
    next.mqtt_sequence = Some(2);
    next.observed_at_unix_nanos = base + 3_000_000_000;
    let mut next_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::CloudMqtt, next_accumulator);
    next_snapshot.devices[0].fresh_observations = Some(vec![next]);
    assert!(alerts.observe_snapshot(&next_snapshot).await.is_empty());
    assert!(delivery.calls.lock().unwrap().is_empty());
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn delayed_mqtt_alerts_use_arrival_ties_and_reconcile_event_time_state() {
    use unofficial_pecron_api_rs::transport::selection::MqttFieldVersion;

    let base = 1_700_000_100_000_000_000_u64;

    // A same-wall-time local voltage with a later arrival is future to the
    // delayed MQTT event and must not make that event eligible.
    let tie_delivery = sender();
    let mut tie_alerts = manager(config_with_all_channels(), tie_delivery.clone());
    for (arrival, frame) in [
        (
            10,
            serde_json::json!({"battery_percentage": 80, "battery_temp": 22}),
        ),
        (
            30,
            serde_json::json!({"host_packet_data_jdb": {"host_packet_voltage": 48.2}}),
        ),
    ] {
        let telemetry = DeviceTelemetry::from_json(&frame).unwrap();
        let mut event = fresh_observation(TransportKind::Wifi, telemetry.clone(), None, arrival);
        event.observed_at_unix_nanos = base;
        let mut snapshot =
            snapshot_with_device_telemetry("DELAYED-TIE", TransportKind::Wifi, telemetry);
        snapshot.devices[0].fresh_observations = Some(vec![event]);
        assert!(tie_alerts.observe_snapshot(&snapshot).await.is_empty());
    }
    let tie_low = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_percentage": 10
    }))
    .unwrap();
    let mut delayed_tie = fresh_observation(
        TransportKind::CloudMqtt,
        tie_low.clone(),
        Some(tie_low.clone()),
        20,
    );
    delayed_tie.mqtt_sequence = Some(1);
    delayed_tie.observed_at_unix_nanos = base;
    delayed_tie.alert_only = true;
    delayed_tie.mqtt_field_versions = Some(HashMap::from([(
        "/battery_percentage".into(),
        MqttFieldVersion {
            observed_at_unix_nanos: base,
            arrival_id: 20,
        },
    )]));
    let mut tie_snapshot =
        snapshot_with_device_telemetry("DELAYED-TIE", TransportKind::CloudMqtt, tie_low);
    tie_snapshot.devices[0].fresh_observations = Some(vec![delayed_tie]);
    assert!(tie_alerts.observe_snapshot(&tie_snapshot).await.is_empty());
    assert!(tie_delivery.calls.lock().unwrap().is_empty());

    // Earlier local SOC is available at MQTT event time, but there is no
    // voltage yet. A later local voltage must not make that delayed event
    // eligible. Its newer MQTT SOC field still wins over the earlier local
    // SOC when a subsequent power-only event can use the voltage.
    let delivery = sender();
    let mut alerts = manager(config_with_all_channels(), delivery.clone());
    let device_key = "DELAYED-MQTT-ACCUMULATOR";
    let local_soc = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_percentage": 80
    }))
    .unwrap();
    let mut local_first = fresh_observation(TransportKind::Wifi, local_soc.clone(), None, 100);
    local_first.observed_at_unix_nanos = base;
    let mut first_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::Wifi, local_soc);
    first_snapshot.devices[0].fresh_observations = Some(vec![local_first]);
    assert!(alerts.observe_snapshot(&first_snapshot).await.is_empty());

    let local_later = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_temp": 24,
        "host_packet_data_jdb": {"host_packet_voltage": 52.8}
    }))
    .unwrap();
    let mut local_second = fresh_observation(TransportKind::Wifi, local_later.clone(), None, 130);
    local_second.observed_at_unix_nanos = base + 2_000_000_000;
    let mut local_second_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::Wifi, local_later);
    local_second_snapshot.devices[0].fresh_observations = Some(vec![local_second]);
    assert!(
        alerts
            .observe_snapshot(&local_second_snapshot)
            .await
            .is_empty()
    );

    let cloud_low =
        DeviceTelemetry::from_json(&serde_json::json!({"battery_percentage": 10})).unwrap();
    let mut delayed = fresh_observation(
        TransportKind::CloudMqtt,
        cloud_low.clone(),
        Some(cloud_low.clone()),
        120,
    );
    delayed.mqtt_sequence = Some(1);
    delayed.observed_at_unix_nanos = base + 1_000_000_000;
    delayed.alert_only = true;
    let mut delayed_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::CloudMqtt, cloud_low.clone());
    delayed_snapshot.devices[0].fresh_observations = Some(vec![delayed]);
    assert!(alerts.observe_snapshot(&delayed_snapshot).await.is_empty());
    assert!(delivery.calls.lock().unwrap().is_empty());

    let power_only =
        DeviceTelemetry::from_json(&serde_json::json!({"total_output_power": 9})).unwrap();
    let accumulated = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_percentage": 10,
        "total_output_power": 9
    }))
    .unwrap();
    let mut current = fresh_observation(
        TransportKind::CloudMqtt,
        power_only,
        Some(accumulated.clone()),
        140,
    );
    current.mqtt_sequence = Some(2);
    current.observed_at_unix_nanos = base + 3_000_000_000;
    let mut current_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::CloudMqtt, accumulated);
    current_snapshot.devices[0].fresh_observations = Some(vec![current]);
    assert_eq!(alerts.observe_snapshot(&current_snapshot).await.len(), 1);
    let calls = delivery.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert!(calls.iter().all(|(_, notice)| {
        notice.kind == AlertKind::LowBattery
            && notice.battery_percent == 10.0
            && notice.voltage == Some(52.8)
    }));
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn delayed_mqtt_history_checkpoint_retains_eligible_local_fields() {
    let device_key = "DELAYED-MQTT-CHECKPOINT";
    let base = 1_700_000_200_000_000_000_u64;
    let delivery = sender();
    let mut alerts = manager(config_with_all_channels(), delivery.clone());

    let local_voltage = DeviceTelemetry::from_json(&serde_json::json!({
        "host_packet_data_jdb": {"host_packet_voltage": 48.2}
    }))
    .unwrap();
    let mut first = fresh_observation(TransportKind::Wifi, local_voltage.clone(), None, 1);
    first.observed_at_unix_nanos = base;
    let mut first_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::Wifi, local_voltage);
    first_snapshot.devices[0].fresh_observations = Some(vec![first]);
    assert!(alerts.observe_snapshot(&first_snapshot).await.is_empty());

    // More source events than the bounded detailed history capacity compact
    // old entries. The checkpoint must retain a still-current voltage for a
    // later event whose source time follows that checkpoint.
    for offset in 1..=520_u64 {
        let telemetry = DeviceTelemetry::from_json(&serde_json::json!({
            "battery_temp": 22
        }))
        .unwrap();
        let arrival = offset + 1;
        let mut event = fresh_observation(TransportKind::Wifi, telemetry.clone(), None, arrival);
        event.observed_at_unix_nanos = base + offset;
        let mut snapshot =
            snapshot_with_device_telemetry(device_key, TransportKind::Wifi, telemetry);
        snapshot.devices[0].fresh_observations = Some(vec![event]);
        assert!(alerts.observe_snapshot(&snapshot).await.is_empty());
    }

    let low = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_percentage": 10
    }))
    .unwrap();
    let mut delayed = fresh_observation(
        TransportKind::CloudMqtt,
        low.clone(),
        Some(low.clone()),
        1_000,
    );
    delayed.mqtt_sequence = Some(1);
    delayed.observed_at_unix_nanos = base + 1_000;
    delayed.alert_only = true;
    let mut delayed_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::CloudMqtt, low);
    delayed_snapshot.devices[0].fresh_observations = Some(vec![delayed]);
    assert_eq!(alerts.observe_snapshot(&delayed_snapshot).await.len(), 1);
    assert_eq!(delivery.calls.lock().unwrap().len(), 3);
    assert!(
        delivery
            .calls
            .lock()
            .unwrap()
            .iter()
            .all(|(_, notice)| { notice.battery_percent == 10.0 && notice.voltage == Some(48.2) })
    );
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn delayed_mqtt_history_keeps_late_local_fields_behind_checkpoint_floor() {
    let device_key = "DELAYED-MQTT-LATE-CHECKPOINT";
    let base = 1_700_000_300_000_000_000_u64;
    let delivery = sender();
    let mut alerts = manager(config_with_all_channels(), delivery.clone());

    // Compact the detailed source history without ever observing a voltage.
    for offset in 1..=520_u64 {
        let telemetry = DeviceTelemetry::from_json(&serde_json::json!({
            "battery_temp": 22
        }))
        .unwrap();
        let mut event = fresh_observation(TransportKind::Wifi, telemetry.clone(), None, offset + 1);
        event.observed_at_unix_nanos = base + offset;
        let mut snapshot =
            snapshot_with_device_telemetry(device_key, TransportKind::Wifi, telemetry);
        snapshot.devices[0].fresh_observations = Some(vec![event]);
        assert!(alerts.observe_snapshot(&snapshot).await.is_empty());
    }

    // This callback is delivered after compaction but its source time is
    // before the checkpoint floor. Its unique voltage must remain available
    // to an MQTT event whose source time follows it but still precedes the
    // checkpoint's latest state.
    let voltage = DeviceTelemetry::from_json(&serde_json::json!({
        "host_packet_data_jdb": {"host_packet_voltage": 48.2}
    }))
    .unwrap();
    let mut delayed_local = fresh_observation(TransportKind::Wifi, voltage.clone(), None, 1_000);
    delayed_local.observed_at_unix_nanos = base + 5;
    let mut local_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::Wifi, voltage);
    local_snapshot.devices[0].fresh_observations = Some(vec![delayed_local]);
    assert!(alerts.observe_snapshot(&local_snapshot).await.is_empty());

    let low = DeviceTelemetry::from_json(&serde_json::json!({
        "battery_percentage": 10
    }))
    .unwrap();
    let mut delayed_mqtt = fresh_observation(
        TransportKind::CloudMqtt,
        low.clone(),
        Some(low.clone()),
        1_001,
    );
    delayed_mqtt.mqtt_sequence = Some(1);
    delayed_mqtt.observed_at_unix_nanos = base + 6;
    delayed_mqtt.alert_only = true;
    let mut mqtt_snapshot =
        snapshot_with_device_telemetry(device_key, TransportKind::CloudMqtt, low);
    mqtt_snapshot.devices[0].fresh_observations = Some(vec![delayed_mqtt]);
    assert_eq!(alerts.observe_snapshot(&mqtt_snapshot).await.len(), 1);
    let calls = delivery.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert!(
        calls
            .iter()
            .all(|(_, notice)| { notice.battery_percent == 10.0 && notice.voltage == Some(48.2) })
    );
}

#[tokio::test]
async fn managed_alert_cooldown_uses_source_event_time() {
    let low_for_soc = |battery_percentage| {
        DeviceTelemetry::from_json(&serde_json::json!({
            "battery_percentage": battery_percentage,
            "host_packet_data_jdb": {"host_packet_voltage": 52.4},
            "battery_temp": 22
        }))
        .unwrap()
    };
    let low = low_for_soc(10);
    let base_nanos = 1_000_000_000_000_000_000_u64;

    let zero_cooldown_sender = sender();
    let mut zero_cooldown_config = config_with_all_channels();
    zero_cooldown_config.cooldown_minutes = Some(0);
    let mut zero_cooldown = manager(zero_cooldown_config, zero_cooldown_sender.clone());
    let mut zero_cooldown_snapshot = snapshot_with_device_telemetry(
        "EVENT-TIME-ZERO-COOLDOWN",
        TransportKind::CloudMqtt,
        low.clone(),
    );
    let first_low = low_for_soc(10);
    let same_time_low = low_for_soc(11);
    let later_low = low_for_soc(12);
    let mut first = fresh_observation(
        TransportKind::CloudMqtt,
        first_low.clone(),
        Some(first_low),
        1,
    );
    first.observed_at_unix_nanos = base_nanos;
    let mut same_time = fresh_observation(
        TransportKind::CloudMqtt,
        same_time_low.clone(),
        Some(same_time_low),
        2,
    );
    same_time.observed_at_unix_nanos = base_nanos;
    let mut later = fresh_observation(
        TransportKind::CloudMqtt,
        later_low.clone(),
        Some(later_low),
        3,
    );
    later.observed_at_unix_nanos = base_nanos + 1_000_000_000;
    zero_cooldown_snapshot.collected_at_unix_ms = base_nanos / 1_000_000 + 1_000;
    zero_cooldown_snapshot.devices[0].fresh_observations = Some(vec![first, same_time, later]);
    zero_cooldown
        .observe_snapshot(&zero_cooldown_snapshot)
        .await;
    let zero_soc_sent = zero_cooldown_sender
        .calls
        .lock()
        .unwrap()
        .iter()
        .map(|(_, notification)| notification.battery_percent)
        .collect::<Vec<_>>();
    assert_eq!(
        zero_soc_sent,
        [10.0, 10.0, 10.0, 12.0, 12.0, 12.0],
        "a distinct event at the same time is suppressed, while a later event passes zero cooldown"
    );

    let exact_boundary_sender = sender();
    let mut exact_boundary_config = config_with_all_channels();
    exact_boundary_config.cooldown_minutes = Some(1);
    let mut exact_boundary = manager(exact_boundary_config, exact_boundary_sender.clone());
    let mut boundary_snapshot = snapshot_with_device_telemetry(
        "EVENT-TIME-POSITIVE-COOLDOWN",
        TransportKind::CloudMqtt,
        low.clone(),
    );
    let start_low = low_for_soc(10);
    let exact_low = low_for_soc(11);
    let past_low = low_for_soc(12);
    let mut at_start = fresh_observation(
        TransportKind::CloudMqtt,
        start_low.clone(),
        Some(start_low),
        10,
    );
    at_start.observed_at_unix_nanos = base_nanos;
    let mut at_exact_boundary = fresh_observation(
        TransportKind::CloudMqtt,
        exact_low.clone(),
        Some(exact_low),
        11,
    );
    at_exact_boundary.observed_at_unix_nanos = base_nanos + 60_000_000_000;
    let mut just_past_boundary = fresh_observation(
        TransportKind::CloudMqtt,
        past_low.clone(),
        Some(past_low),
        12,
    );
    just_past_boundary.observed_at_unix_nanos = base_nanos + 60_001_000_000;
    boundary_snapshot.collected_at_unix_ms = base_nanos / 1_000_000 + 60_002;
    boundary_snapshot.devices[0].fresh_observations =
        Some(vec![at_start, at_exact_boundary, just_past_boundary]);
    exact_boundary.observe_snapshot(&boundary_snapshot).await;
    let boundary_soc_sent = exact_boundary_sender
        .calls
        .lock()
        .unwrap()
        .iter()
        .map(|(_, notification)| notification.battery_percent)
        .collect::<Vec<_>>();
    assert_eq!(
        boundary_soc_sent,
        [10.0, 10.0, 10.0, 12.0, 12.0, 12.0],
        "the exact boundary is suppressed and the event 1ms later is the one sent"
    );

    exact_boundary.observe_snapshot(&boundary_snapshot).await;
    let mut cached = boundary_snapshot.clone();
    cached.devices[0].fresh_observations = Some(Vec::new());
    exact_boundary.observe_snapshot(&cached).await;
    assert_eq!(
        exact_boundary_sender.calls.lock().unwrap().len(),
        6,
        "duplicate event identities and cache-only snapshots do not change cooldown state"
    );

    let fallback_sender = sender();
    let mut fallback_config = config_with_all_channels();
    fallback_config.cooldown_minutes = Some(1);
    let mut fallback = manager(fallback_config, fallback_sender.clone());
    let mut legacy = snapshot_with_device_telemetry(
        "EVENT-TIME-LEGACY-FALLBACK",
        TransportKind::CloudMqtt,
        low.clone(),
    );
    legacy.collected_at_unix_ms = base_nanos / 1_000_000;
    legacy.devices[0].fresh_observations = Some(vec![fresh_observation(
        TransportKind::CloudMqtt,
        low.clone(),
        Some(low),
        20,
    )]);
    fallback.observe_snapshot(&legacy).await;
    assert_eq!(
        fallback_sender.calls.lock().unwrap().len(),
        3,
        "legacy observations without an event timestamp retain snapshot time"
    );

    legacy.collected_at_unix_ms = base_nanos / 1_000_000 + 60_001;
    fallback.observe_snapshot(&legacy).await;
    assert_eq!(
        fallback_sender.calls.lock().unwrap().len(),
        3,
        "a replayed legacy identity remains suppressed after it becomes due"
    );

    let fresh_legacy_low = low_for_soc(12);
    legacy.devices[0].telemetry = Some(fresh_legacy_low.clone());
    legacy.devices[0].fresh_observations = Some(vec![fresh_observation(
        TransportKind::CloudMqtt,
        fresh_legacy_low.clone(),
        Some(fresh_legacy_low),
        21,
    )]);
    fallback.observe_snapshot(&legacy).await;
    let fallback_soc_sent = fallback_sender
        .calls
        .lock()
        .unwrap()
        .iter()
        .map(|(_, notification)| notification.battery_percent)
        .collect::<Vec<_>>();
    assert_eq!(
        fallback_soc_sent,
        [10.0, 10.0, 10.0, 12.0, 12.0, 12.0],
        "the replay does not consume cooldown; a fresh legacy ID at the same fallback time sends"
    );
}

fn local_merged_display_clone(
    previous: &DeviceTelemetry,
    update: &DeviceTelemetry,
) -> DeviceTelemetry {
    previous.merge_partial_with_tsl(update, &[])
}

#[tokio::test]
async fn test_invalid_battery_values_do_not_change_alert_state() {
    let delivery = sender();
    let mut manager = AlertManager::with_sender(AlertConfig::default(), delivery.clone()).unwrap();
    for value in [-1.0, 100.1, f64::NAN, f64::INFINITY] {
        assert!(matches!(
            manager
                .observe_at("device-a", None, value, Some(50.0), Some(30), 10_000.0)
                .await,
            Err(PecronError::InvalidInput(_))
        ));
    }
    let above_threshold = manager
        .observe_at("device-a", None, 20.1, Some(50.0), Some(30), 10_000.0)
        .await
        .unwrap();
    assert!(above_threshold.notification.is_none());
    let report = manager
        .observe_at("device-a", None, 10.0, Some(50.0), Some(30), 10_000.0)
        .await
        .unwrap();
    assert!(report.notification.is_some());
}

#[tokio::test]
async fn test_cooldown_requires_elapsed_time_strictly_greater_than_boundary() {
    let delivery = sender();
    let mut manager = manager(config_with_all_channels(), delivery.clone());
    let first = manager
        .observe_at("device-a", None, 20.0, Some(51.2), Some(125), 10_000.0)
        .await
        .unwrap();
    assert!(first.notification.is_some());
    let at_boundary = manager
        .observe_at("device-a", None, 19.0, Some(51.2), Some(125), 11_800.0)
        .await
        .unwrap();
    assert!(at_boundary.notification.is_none());
    let after_boundary = manager
        .observe_at("device-a", None, 19.0, Some(51.2), Some(125), 11_800.001)
        .await
        .unwrap();
    assert!(after_boundary.notification.is_some());
    assert_eq!(delivery.calls.lock().unwrap().len(), 6);
}

#[tokio::test]
async fn test_cooldown_isolated_per_device() {
    let delivery = sender();
    let mut manager = manager(config_with_all_channels(), delivery.clone());
    let a = manager
        .observe_at("device-a", Some("A"), 10.0, None, None, 10_000.0)
        .await
        .unwrap();
    let b = manager
        .observe_at("device-b", Some("B"), 10.0, None, None, 10_000.0)
        .await
        .unwrap();
    assert!(a.notification.is_some());
    assert!(b.notification.is_some());
    let same_device = manager
        .observe_at("device-a", Some("A"), 9.0, None, None, 10_001.0)
        .await
        .unwrap();
    assert!(same_device.notification.is_none());
    assert_eq!(delivery.calls.lock().unwrap().len(), 6);
}

#[tokio::test]
async fn test_device_name_lookup_fallback_and_upstream_message_format() {
    let delivery = sender();
    let mut manager = manager(config_with_all_channels(), delivery.clone());
    let report = manager
        .observe_at(
            "device-a",
            Some("Garage Power"),
            7.0,
            Some(51.26),
            Some(125),
            10_000.0,
        )
        .await
        .unwrap();
    let notification = report.notification.unwrap();
    assert_eq!(
        notification.message,
        "⚠️ Pecron Low Battery Alert\nDevice: Garage Power\nBattery: 7%\nVoltage: 51.3V\nRemaining: 2h 5m"
    );
    assert_eq!(report.deliveries.len(), 3);
    assert_eq!(
        report
            .deliveries
            .iter()
            .map(|delivery| delivery.channel)
            .collect::<Vec<_>>(),
        [
            AlertChannel::Telegram,
            AlertChannel::Ntfy,
            AlertChannel::Webhook
        ]
    );
}

#[tokio::test]
async fn test_each_destination_failure_is_isolated_and_failed_delivery_starts_cooldown() {
    for failed_channel in [
        AlertChannel::Telegram,
        AlertChannel::Ntfy,
        AlertChannel::Webhook,
    ] {
        let delivery = sender();
        delivery.failures.lock().unwrap().insert(failed_channel);
        let mut manager = manager(config_with_all_channels(), delivery.clone());
        let first = manager
            .observe_at("device-a", None, 5.0, Some(50.0), Some(30), 4_000.0)
            .await
            .unwrap();
        assert_eq!(first.deliveries.len(), 3);
        for outcome in &first.deliveries {
            if outcome.channel == failed_channel {
                assert_eq!(
                    outcome.result,
                    Err(AlertDeliveryError {
                        channel: failed_channel,
                        kind: AlertFailureKind::Transport,
                    })
                );
            } else {
                assert!(outcome.result.is_ok());
            }
        }
        assert_eq!(delivery.calls.lock().unwrap().len(), 3);

        let suppressed = manager
            .observe_at("device-a", None, 4.0, Some(49.9), Some(25), 4_001.0)
            .await
            .unwrap();
        assert!(suppressed.notification.is_none());
        assert_eq!(delivery.calls.lock().unwrap().len(), 3);
    }
}

#[tokio::test]
async fn recovery_notice_fires_once_after_crossing_above_the_low_threshold() {
    let delivery = sender();
    let mut config = config_with_all_channels();
    config.recovery_notifications = true;
    let mut manager = manager(config, delivery.clone());
    let warning = manager
        .observe_at("device-a", None, 20.0, Some(48.0), Some(60), 10_000.0)
        .await
        .unwrap();
    assert_eq!(warning.notification.unwrap().kind, AlertKind::LowBattery);

    let recovery = manager
        .observe_at("device-a", None, 21.0, Some(49.0), Some(90), 10_001.0)
        .await
        .unwrap();
    let recovered = recovery.notification.unwrap();
    assert_eq!(recovered.kind, AlertKind::BatteryRecovered);
    assert!(recovered.message.contains("Pecron Battery Recovered"));
    assert_eq!(recovery.deliveries.len(), 3);

    let repeated = manager
        .observe_at("device-a", None, 22.0, Some(49.1), Some(95), 10_002.0)
        .await
        .unwrap();
    assert!(repeated.notification.is_none());
    assert_eq!(delivery.calls.lock().unwrap().len(), 6);
}

#[tokio::test]
async fn recovery_notification_is_disabled_by_default() {
    // Upstream monitor_alerts.py::_check_alerts only evaluates samples at or
    // below the threshold; tests/unit/test_monitor_alerts.py has no recovery
    // event. Rust keeps its episode bookkeeping internal but must not notify
    // unless the explicit product extension is enabled.
    let delivery = sender();
    // Use the actual Default-derived setting, rather than explicitly writing
    // false, so this catches regressions in legacy config loading/defaults.
    let config = AlertConfig {
        low_battery_percent: Some(20),
        cooldown_minutes: Some(30),
        telegram: TelegramAlertConfig {
            enabled: true,
            bot_token: Some(SecretString::new("test-token")),
            chat_id: Some("test-chat".into()),
        },
        ntfy: AlertEndpointConfig {
            enabled: true,
            url: Some(SecretString::new("http://ntfy.local/pecron")),
        },
        webhook: AlertEndpointConfig {
            enabled: true,
            url: Some(SecretString::new("https://hooks.example/pecron")),
        },
        ..Default::default()
    };
    let mut manager = manager(config, delivery.clone());
    let warning = manager
        .observe_at("device-a", None, 20.0, Some(48.0), Some(60), 10_000.0)
        .await
        .unwrap();
    assert_eq!(warning.notification.unwrap().kind, AlertKind::LowBattery);

    let recovery = manager
        .observe_at("device-a", None, 21.0, Some(49.0), Some(90), 10_001.0)
        .await
        .unwrap();
    assert!(recovery.notification.is_none());
    assert!(recovery.deliveries.is_empty());
    assert_eq!(delivery.calls.lock().unwrap().len(), 3);
}

#[test]
fn alert_endpoint_validation_rejects_unsafe_url_forms_without_echoing_secrets() {
    for url in [
        "file:///etc/passwd",
        "https://user:password@example.test/notify",
        "https://example.test/notify#private-secret",
        "not-a-url?api_key=do-not-echo",
    ] {
        let config = AlertConfig {
            webhook: AlertEndpointConfig {
                enabled: true,
                url: Some(SecretString::new(url)),
            },
            ..AlertConfig::default()
        };
        let error = config.validate().unwrap_err().to_string();
        assert!(!error.contains("password"));
        assert!(!error.contains("private-secret"));
        assert!(!error.contains("do-not-echo"));
    }
}
