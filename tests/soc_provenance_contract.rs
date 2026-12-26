use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use serde_json::{Map, Value, json};
use tokio::sync::Mutex as AsyncMutex;
use unofficial_pecron_api_rs::{
    Device, HaMqttMessage, HaMqttPublisher, HomeAssistantBridge, HomeAssistantMqttConfig, Monitor,
    MonitorDevice, MonitorPolicy, MqttStatusCache, Result, SourceObservation, StatusSource,
    TransportCoordinator, TransportKind, TransportMode, TransportPolicy,
    async_trait as pecron_async_trait,
};

struct ScriptedSource {
    kind: TransportKind,
    observations: AsyncMutex<VecDeque<Option<Value>>>,
}

impl ScriptedSource {
    fn new(kind: TransportKind, observations: impl IntoIterator<Item = Option<Value>>) -> Self {
        Self {
            kind,
            observations: AsyncMutex::new(observations.into_iter().collect()),
        }
    }
}

#[async_trait]
impl StatusSource for ScriptedSource {
    fn kind(&self) -> TransportKind {
        self.kind
    }

    async fn ensure_connected(&self, _device_key: &str) -> Result<()> {
        Ok(())
    }

    async fn read_status(&self, _device_key: &str) -> Result<Option<SourceObservation>> {
        let value = self.observations.lock().await.pop_front().flatten();
        Ok(value.map(|value| {
            SourceObservation::now(
                value
                    .as_object()
                    .cloned()
                    .unwrap_or_else(Map::<String, Value>::new),
            )
        }))
    }
}

#[derive(Default)]
struct RecordingPublisher(Mutex<Vec<HaMqttMessage>>);

#[pecron_async_trait]
impl HaMqttPublisher for RecordingPublisher {
    async fn publish(&self, message: HaMqttMessage) -> Result<()> {
        self.0.lock().unwrap().push(message);
        Ok(())
    }

    async fn publish_confirmed(&self, message: HaMqttMessage) -> Result<()> {
        self.publish(message).await
    }
}

fn value(payload: Value) -> Option<Value> {
    Some(payload)
}

#[tokio::test]
async fn coordinator_preserves_pack_soc_when_merged_host_packets_mirror_battery() {
    let device = Device {
        device_key: "PACK-SOC-TEST".into(),
        product_key: "synthetic-product".into(),
        device_name: "Pack SOC Test".into(),
        product_name: "E3800LFP".into(),
        ..Device::default()
    };
    let wifi = Arc::new(ScriptedSource::new(
        TransportKind::Wifi,
        [
            value(json!({
                "battery_percentage": 85,
                "charging_pack_data_jdb": [
                    {"charging_pack_status": 3, "charging_pack_battery": 80}
                ]
            })),
            value(json!({
                "battery_percentage": 90,
                "host_packet_data_jdb": {
                    "host_packet_voltage": 53.1,
                    "host_packet_electric_percentage": 90
                }
            })),
            value(json!({"total_output_power": 18})),
            value(json!({"battery_percentage": 78, "total_output_power": 20})),
        ],
    ));
    let mqtt = Arc::new(ScriptedSource::new(
        TransportKind::CloudMqtt,
        [
            None,
            None,
            value(json!({
                "battery_percentage": 90,
                "host_packet_data_jdb": {
                    "host_packet_voltage": 53.1,
                    "host_packet_electric_percentage": 90
                }
            })),
            None,
        ],
    ));
    let policy = TransportPolicy::new(TransportMode::Automatic, Duration::from_secs(70)).unwrap();
    let coordinator = Arc::new(
        TransportCoordinator::new(policy, &device.product_name, vec![wifi, mqtt.clone()]).unwrap(),
    );
    let monitor = Monitor::new(
        MonitorPolicy::new(Duration::from_secs(70), TransportMode::Automatic).unwrap(),
        vec![MonitorDevice::new(device.clone(), coordinator)],
    )
    .unwrap();
    let publisher = Arc::new(RecordingPublisher::default());
    let mut bridge = HomeAssistantBridge::new(
        publisher,
        HomeAssistantMqttConfig {
            clear_discovery_on_connect: false,
            ..HomeAssistantMqttConfig::default()
        },
    )
    .unwrap();

    for expected_soc in [85, 85, 85, 78] {
        let snapshot = monitor.poll_once().await.unwrap();
        let status = &snapshot.devices[0];
        bridge.publish_status(&device, status).await.unwrap();
        let state = bridge.cached_state(&device.device_key).unwrap();
        assert_eq!(state["soc_percent"], expected_soc);
    }

    let state = bridge.cached_state(&device.device_key).unwrap();
    assert_eq!(state["host_percent"], 90);
    assert_eq!(state["soc_percent"], 78);
}

#[tokio::test]
async fn unchanged_mqtt_cache_does_not_replay_host_soc_and_battery_only_packets_are_fresh() {
    let device = Device {
        device_key: "STANDALONE-SOC-TEST".into(),
        product_key: "synthetic-product".into(),
        device_name: "Standalone SOC Test".into(),
        product_name: "E1500LFP".into(),
        ..Device::default()
    };
    let wifi = Arc::new(ScriptedSource::new(
        TransportKind::Wifi,
        [
            None,
            value(json!({"battery_percentage": 30})),
            value(json!({"total_output_power": 12})),
        ],
    ));
    let mqtt = Arc::new(MqttStatusCache::default());
    mqtt.record(
        device.device_key.clone(),
        json!({
            "host_packet_data_jdb": {
                "host_packet_voltage": 53.1,
                "host_packet_electric_percentage": 35
            }
        })
        .as_object()
        .unwrap()
        .clone(),
    )
    .await;
    let policy = TransportPolicy::new(TransportMode::Automatic, Duration::from_secs(70)).unwrap();
    let coordinator = Arc::new(
        TransportCoordinator::new(policy, &device.product_name, vec![wifi, mqtt.clone()]).unwrap(),
    );
    let monitor = Monitor::new(
        MonitorPolicy::new(Duration::from_secs(70), TransportMode::Automatic).unwrap(),
        vec![MonitorDevice::new(device.clone(), coordinator)],
    )
    .unwrap();
    let publisher = Arc::new(RecordingPublisher::default());
    let mut bridge = HomeAssistantBridge::new(
        publisher,
        HomeAssistantMqttConfig {
            clear_discovery_on_connect: false,
            ..HomeAssistantMqttConfig::default()
        },
    )
    .unwrap();

    let host_packet = json!({
        "host_packet_data_jdb": {
            "host_packet_voltage": 53.1,
            "host_packet_electric_percentage": 35
        }
    });
    for (cycle, expected_soc) in [35, 30, 30].into_iter().enumerate() {
        if cycle == 1 {
            // A newly received cloud event can still be older than the local
            // packet read later in this poll. Preserve event-time order.
            mqtt.record(
                device.device_key.clone(),
                host_packet.as_object().unwrap().clone(),
            )
            .await;
        }
        let snapshot = monitor.poll_once().await.unwrap();
        let status = &snapshot.devices[0];
        bridge.publish_status(&device, status).await.unwrap();
        let state = bridge.cached_state(&device.device_key).unwrap();
        assert_eq!(state["soc_percent"], expected_soc);
    }
    let final_status = monitor.poll_once().await.unwrap();
    assert!(
        final_status.devices[0]
            .fresh_observations
            .as_ref()
            .is_some_and(|observations| observations
                .iter()
                .all(|observation| { observation.source != TransportKind::CloudMqtt }))
    );
}

#[tokio::test]
async fn multi_packet_local_retry_applies_each_soc_packet_in_arrival_order() {
    let device = Device {
        device_key: "MULTIPACKET-SOC-TEST".into(),
        product_key: "synthetic-product".into(),
        device_name: "Multi-packet SOC Test".into(),
        product_name: "E3800LFP".into(),
        ..Device::default()
    };
    let wifi = Arc::new(ScriptedSource::new(
        TransportKind::Wifi,
        [
            value(json!({
                "battery_percentage": 85,
                "total_output_power": 1,
                "charging_pack_data_jdb": [
                    {"charging_pack_status": 3, "charging_pack_battery": 80}
                ]
            })),
            value(json!({
                "host_packet_data_jdb": {
                    "host_packet_electric_percentage": 90
                }
            })),
            value(json!({"battery_percentage": 78, "total_output_power": 20})),
        ],
    ));
    let mut transport_policy =
        TransportPolicy::new(TransportMode::WifiOnly, Duration::from_secs(70)).unwrap();
    transport_policy.local_retry_window = Duration::from_secs(1);
    transport_policy.local_retry_interval = Duration::from_millis(1);
    let coordinator = Arc::new(
        TransportCoordinator::new(transport_policy, &device.product_name, vec![wifi]).unwrap(),
    );
    let monitor = Monitor::new(
        MonitorPolicy::new(Duration::from_secs(70), TransportMode::WifiOnly).unwrap(),
        vec![MonitorDevice::new(device.clone(), coordinator)],
    )
    .unwrap();
    let publisher = Arc::new(RecordingPublisher::default());
    let mut bridge = HomeAssistantBridge::new(
        publisher,
        HomeAssistantMqttConfig {
            clear_discovery_on_connect: false,
            ..HomeAssistantMqttConfig::default()
        },
    )
    .unwrap();

    let first_snapshot = monitor.poll_once().await.unwrap();
    bridge
        .publish_status(&device, &first_snapshot.devices[0])
        .await
        .unwrap();
    assert_eq!(
        bridge.cached_state(&device.device_key).unwrap()["soc_percent"],
        85
    );
    let snapshot = monitor.poll_once().await.unwrap();
    let status = &snapshot.devices[0];
    let observations = status.fresh_observations.as_ref().unwrap();
    assert_eq!(observations.len(), 2);
    assert_eq!(
        observations[0].telemetry.raw["host_packet_data_jdb"]["host_packet_electric_percentage"],
        90
    );
    assert_eq!(observations[1].telemetry.raw["battery_percentage"], 78);

    bridge.publish_status(&device, status).await.unwrap();
    let state = bridge.cached_state(&device.device_key).unwrap();
    assert_eq!(state["host_percent"], 90);
    assert_eq!(state["soc_percent"], 78);
}

#[tokio::test]
async fn host_soc_is_applied_before_a_later_retry_attaches_an_expansion_pack() {
    let device = Device {
        device_key: "PACK-ATTACH-SOC-TEST".into(),
        product_key: "synthetic-product".into(),
        device_name: "Pack Attach SOC Test".into(),
        product_name: "E3800LFP".into(),
        ..Device::default()
    };
    let wifi = Arc::new(ScriptedSource::new(
        TransportKind::Wifi,
        [
            value(json!({"battery_percentage": 85, "total_output_power": 1})),
            value(json!({
                "host_packet_data_jdb": {
                    "host_packet_electric_percentage": 90
                }
            })),
            value(json!({
                "total_output_power": 12,
                "charging_pack_data_jdb": [
                    {"charging_pack_status": 3, "charging_pack_battery": 80}
                ]
            })),
        ],
    ));
    let mut transport_policy =
        TransportPolicy::new(TransportMode::WifiOnly, Duration::from_secs(70)).unwrap();
    transport_policy.local_retry_window = Duration::from_secs(1);
    transport_policy.local_retry_interval = Duration::from_millis(1);
    let coordinator = Arc::new(
        TransportCoordinator::new(transport_policy, &device.product_name, vec![wifi]).unwrap(),
    );
    let monitor = Monitor::new(
        MonitorPolicy::new(Duration::from_secs(70), TransportMode::WifiOnly).unwrap(),
        vec![MonitorDevice::new(device.clone(), coordinator)],
    )
    .unwrap();
    let publisher = Arc::new(RecordingPublisher::default());
    let mut bridge = HomeAssistantBridge::new(
        publisher,
        HomeAssistantMqttConfig {
            clear_discovery_on_connect: false,
            ..HomeAssistantMqttConfig::default()
        },
    )
    .unwrap();

    let initial = monitor.poll_once().await.unwrap();
    bridge
        .publish_status(&device, &initial.devices[0])
        .await
        .unwrap();
    assert_eq!(
        bridge.cached_state(&device.device_key).unwrap()["soc_percent"],
        85
    );

    let retried = monitor.poll_once().await.unwrap();
    let observations = retried.devices[0].fresh_observations.as_ref().unwrap();
    assert_eq!(observations.len(), 2);
    bridge
        .publish_status(&device, &retried.devices[0])
        .await
        .unwrap();
    let state = bridge.cached_state(&device.device_key).unwrap();
    assert_eq!(state["host_percent"], 90);
    assert_eq!(state["soc_percent"], 90);
    assert_eq!(state["pack_0_status"], "Balanced Charging");
}

#[tokio::test]
#[cfg(feature = "cloud-mqtt")]
async fn detached_pack_does_not_reappear_from_unchanged_mqtt_cache() {
    let device = Device {
        device_key: "PACK-DETACH-SOC-TEST".into(),
        product_key: "synthetic-product".into(),
        device_name: "Pack Detach SOC Test".into(),
        product_name: "E3800LFP".into(),
        ..Device::default()
    };
    let wifi = Arc::new(ScriptedSource::new(
        TransportKind::Wifi,
        [
            None,
            value(json!({
                "battery_percentage": 85,
                "total_output_power": 12,
                "charging_pack_data_jdb": [
                    {"charging_pack_status": 4, "charging_pack_battery": 0}
                ]
            })),
            value(json!({
                "host_packet_data_jdb": {
                    "host_packet_voltage": 53.1,
                    "host_packet_electric_percentage": 90
                }
            })),
            value(json!({
                "host_packet_data_jdb": {
                    "host_packet_voltage": 53.1,
                    "host_packet_electric_percentage": 92
                }
            })),
        ],
    ));
    let mqtt = Arc::new(MqttStatusCache::default());
    mqtt.record(
        device.device_key.clone(),
        json!({
            "battery_percentage": 85,
            "total_output_power": 1,
            "charging_pack_data_jdb": [
                {"charging_pack_status": 3, "charging_pack_battery": 80}
            ]
        })
        .as_object()
        .unwrap()
        .clone(),
    )
    .await;
    let policy = TransportPolicy::new(TransportMode::Automatic, Duration::from_secs(70)).unwrap();
    let coordinator = Arc::new(
        TransportCoordinator::new(policy, &device.product_name, vec![wifi, mqtt.clone()]).unwrap(),
    );
    let monitor = Monitor::new(
        MonitorPolicy::new(Duration::from_secs(70), TransportMode::Automatic).unwrap(),
        vec![MonitorDevice::new(device.clone(), coordinator)],
    )
    .unwrap();
    let publisher = Arc::new(RecordingPublisher::default());
    let mut bridge = HomeAssistantBridge::new(
        publisher,
        HomeAssistantMqttConfig {
            clear_discovery_on_connect: false,
            ..HomeAssistantMqttConfig::default()
        },
    )
    .unwrap();

    for (cycle, expected_soc) in [85, 85, 90, 92].into_iter().enumerate() {
        if cycle == 2 {
            // The MQTT accumulator still contains its old attached-pack value,
            // but this new event only reports power. Provenance must carry the
            // event delta so it does not look like a fresh pack attachment.
            let delta = json!({"total_output_power": 12});
            let accumulated = json!({
                "battery_percentage": 85,
                "total_output_power": 12,
                "charging_pack_data_jdb": [
                    {"charging_pack_status": 3, "charging_pack_battery": 80}
                ]
            });
            let event = unofficial_pecron_api_rs::CloudMqttEvent::Telemetry {
                device_key: device.device_key.clone(),
                delta: delta.as_object().unwrap().clone(),
                accumulated: accumulated.as_object().unwrap().clone(),
            };
            assert!(mqtt.record_event(&event).await);
        }
        let snapshot = monitor.poll_once().await.unwrap();
        bridge
            .publish_status(&device, &snapshot.devices[0])
            .await
            .unwrap();
        let state = bridge.cached_state(&device.device_key).unwrap();
        assert_eq!(state["soc_percent"], expected_soc);
        if cycle == 0 {
            assert_eq!(state["pack_0_status"], "Balanced Charging");
        } else {
            assert!(state["pack_0_status"].is_null());
        }
    }
}

#[tokio::test]
#[cfg(feature = "cloud-mqtt")]
async fn mqtt_cache_replays_all_new_delta_packets_in_order_between_monitor_polls() {
    let device = Device {
        device_key: "MQTT-SPLIT-SOC-TEST".into(),
        product_key: "synthetic-product".into(),
        device_name: "MQTT Split SOC Test".into(),
        product_name: "E1500LFP".into(),
        ..Device::default()
    };
    let mqtt = Arc::new(MqttStatusCache::default());
    let host_packet = |percent| {
        json!({
            "host_packet_data_jdb": {
                "host_packet_voltage": 53.1,
                "host_packet_electric_percentage": percent
            }
        })
    };
    let record_event =
        |delta: Value, accumulated: Value| unofficial_pecron_api_rs::CloudMqttEvent::Telemetry {
            device_key: device.device_key.clone(),
            delta: delta.as_object().unwrap().clone(),
            accumulated: accumulated.as_object().unwrap().clone(),
        };
    assert!(
        mqtt.record_event(&record_event(host_packet(60), host_packet(60)))
            .await
    );
    let policy = TransportPolicy::new(TransportMode::MqttOnly, Duration::from_secs(70)).unwrap();
    let mqtt_reader: Arc<dyn StatusSource> = Arc::new(mqtt.subscribe());
    let coordinator = Arc::new(
        TransportCoordinator::new(policy, &device.product_name, vec![mqtt_reader]).unwrap(),
    );
    let monitor = Monitor::new(
        MonitorPolicy::new(Duration::from_secs(70), TransportMode::MqttOnly).unwrap(),
        vec![MonitorDevice::new(device.clone(), coordinator)],
    )
    .unwrap();
    let publisher = Arc::new(RecordingPublisher::default());
    let mut bridge = HomeAssistantBridge::new(
        publisher,
        HomeAssistantMqttConfig {
            clear_discovery_on_connect: false,
            ..HomeAssistantMqttConfig::default()
        },
    )
    .unwrap();

    for (cycle, expected_soc) in [60, 61, 62].into_iter().enumerate() {
        if cycle == 1 {
            let host61 = host_packet(61);
            assert!(
                mqtt.record_event(&record_event(host61.clone(), host61.clone()))
                    .await
            );
            let power = json!({"total_output_power": 12});
            let mut accumulated = host61.as_object().unwrap().clone();
            accumulated.insert("total_output_power".into(), json!(12));
            assert!(
                mqtt.record_event(&record_event(power, Value::Object(accumulated)))
                    .await
            );
        } else if cycle == 2 {
            let host62 = host_packet(62);
            assert!(
                mqtt.record_event(&record_event(host62.clone(), host62))
                    .await
            );
        }

        let snapshot = monitor.poll_once().await.unwrap();
        if cycle == 1 {
            assert_eq!(
                snapshot.devices[0]
                    .fresh_observations
                    .as_ref()
                    .unwrap()
                    .len(),
                2
            );
        }
        bridge
            .publish_status(&device, &snapshot.devices[0])
            .await
            .unwrap();
        assert_eq!(
            bridge.cached_state(&device.device_key).unwrap()["soc_percent"],
            expected_soc
        );
    }
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test(start_paused = true)]
async fn status_once_keeps_mqtt_resync_across_another_devices_retry() {
    let device_a = Device {
        device_key: "RETRY-RESYNC-A".into(),
        product_key: "synthetic-product".into(),
        device_name: "Retry Resync A".into(),
        product_name: "E1500LFP".into(),
        ..Device::default()
    };
    let device_b = Device {
        device_key: "RETRY-RESYNC-B".into(),
        product_key: "synthetic-product".into(),
        device_name: "Retry Resync B".into(),
        product_name: "E1500LFP".into(),
        ..Device::default()
    };
    let mqtt = Arc::new(MqttStatusCache::default());
    let initial = json!({
        "host_packet_data_jdb": {"host_packet_electric_percentage": 60},
        "charging_pack_data_jdb": [{
            "charging_pack_status": 1,
            "charging_pack_battery": 88
        }]
    });
    let record_event = |device_key: String, delta: Value, accumulated: Value| {
        unofficial_pecron_api_rs::CloudMqttEvent::Telemetry {
            device_key,
            delta: delta.as_object().unwrap().clone(),
            accumulated: accumulated.as_object().unwrap().clone(),
        }
    };
    assert!(
        mqtt.record_event(&record_event(
            device_a.device_key.clone(),
            initial.clone(),
            initial.clone(),
        ))
        .await
    );
    let policy = TransportPolicy::new(TransportMode::Automatic, Duration::from_secs(70)).unwrap();
    let mqtt_source: Arc<dyn StatusSource> = Arc::new(mqtt.subscribe());
    let coordinator_a = Arc::new(
        TransportCoordinator::new(policy.clone(), &device_a.product_name, vec![mqtt_source])
            .unwrap(),
    );
    let wifi_b = Arc::new(ScriptedSource::new(
        TransportKind::Wifi,
        [
            value(json!({"battery_percentage": 45})),
            None,
            value(json!({"total_output_power": 40})),
        ],
    ));
    let coordinator_b =
        Arc::new(TransportCoordinator::new(policy, &device_b.product_name, vec![wifi_b]).unwrap());
    let monitor_policy = MonitorPolicy::new(Duration::from_secs(70), TransportMode::Automatic)
        .unwrap()
        .with_collection_window(Duration::from_secs(2), Duration::from_secs(1))
        .unwrap();
    let monitor = Monitor::new(
        monitor_policy,
        vec![
            MonitorDevice::new(device_a.clone(), coordinator_a),
            MonitorDevice::new(device_b, coordinator_b),
        ],
    )
    .unwrap();
    let initial_snapshot = monitor.poll_once().await.unwrap();
    let publisher = Arc::new(RecordingPublisher::default());
    let mut bridge = HomeAssistantBridge::new(
        publisher,
        HomeAssistantMqttConfig {
            clear_discovery_on_connect: false,
            ..HomeAssistantMqttConfig::default()
        },
    )
    .unwrap();
    bridge
        .publish_status(&device_a, &initial_snapshot.devices[0])
        .await
        .unwrap();
    let prior = bridge.cached_state(&device_a.device_key).unwrap();
    assert_eq!(prior["soc_percent"], 60);
    assert_eq!(prior["pack_0_battery"], 88);

    // The detach packet is lost from the bounded event history when later
    // power deltas overflow it. Its accumulated snapshot is still available,
    // but cannot repair HA's prior state without the resync marker.
    let detach = json!({
        "host_packet_data_jdb": {"host_packet_electric_percentage": 72},
        "charging_pack_data_jdb": [{"charging_pack_status": 4}],
        "total_output_power": 1
    });
    let mut accumulated = detach.clone();
    assert!(
        mqtt.record_event(&record_event(
            device_a.device_key.clone(),
            detach.clone(),
            detach.clone(),
        ))
        .await
    );
    for power in 0..256 {
        accumulated["total_output_power"] = json!(power);
        assert!(
            mqtt.record_event(&record_event(
                device_a.device_key.clone(),
                json!({"total_output_power": power}),
                accumulated.clone(),
            ))
            .await
        );
    }

    let snapshot = monitor.status_once().await.unwrap();
    assert_eq!(
        snapshot.devices[1]
            .telemetry
            .as_ref()
            .and_then(|telemetry| telemetry.total_output_power),
        Some(40),
        "device B's delayed telemetry must complete the retry window",
    );
    let status: unofficial_pecron_api_rs::DeviceStatus =
        serde_json::from_value(serde_json::to_value(&snapshot.devices[0]).unwrap()).unwrap();
    assert_eq!(status.device_key, device_a.device_key);
    assert!(
        status.mqtt_resync.is_some(),
        "the other device's retry must preserve A's lag marker"
    );
    assert!(
        status
            .fresh_observations
            .as_ref()
            .is_some_and(Vec::is_empty)
    );
    bridge.publish_status(&device_a, &status).await.unwrap();
    let state = bridge.cached_state(&device_a.device_key).unwrap();
    for field in [
        "soc_percent",
        "host_percent",
        "pack_0_status",
        "pack_0_battery",
    ] {
        assert!(
            state[field].is_null(),
            "{field} must remain unknown after overflow"
        );
    }
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn mqtt_session_cache_ingress_lag_invalidates_mixed_event_state_and_recovers() {
    let device = Device {
        device_key: "INGRESS-LAG-A".into(),
        product_key: "synthetic-product".into(),
        device_name: "Ingress Lag A".into(),
        product_name: "E1500LFP".into(),
        ..Device::default()
    };
    let other_key = "INGRESS-LAG-B";
    let cache = Arc::new(MqttStatusCache::default());
    let initial = json!({
        "host_packet_data_jdb": {"host_packet_electric_percentage": 60},
        "charging_pack_data_jdb": [{
            "charging_pack_status": 1,
            "charging_pack_battery": 88
        }]
    });
    cache
        .record_event(&unofficial_pecron_api_rs::CloudMqttEvent::Connected)
        .await;
    for device_key in [&device.device_key, other_key] {
        cache
            .record_event(&unofficial_pecron_api_rs::CloudMqttEvent::Online {
                device_key: device_key.into(),
                online: true,
            })
            .await;
    }
    assert!(
        cache
            .record_event(&unofficial_pecron_api_rs::CloudMqttEvent::Telemetry {
                device_key: device.device_key.clone(),
                delta: initial.as_object().unwrap().clone(),
                accumulated: initial.as_object().unwrap().clone(),
            })
            .await
    );

    let status_source: Arc<dyn StatusSource> = Arc::new(cache.subscribe());
    let coordinator = Arc::new(
        TransportCoordinator::new(
            TransportPolicy::new(TransportMode::MqttOnly, Duration::from_secs(70)).unwrap(),
            &device.product_name,
            vec![status_source],
        )
        .unwrap()
        .with_cloud_availability(cache.cloud_availability()),
    );
    let monitor = Monitor::new(
        MonitorPolicy::new(Duration::from_secs(70), TransportMode::MqttOnly).unwrap(),
        vec![MonitorDevice::new(device.clone(), coordinator)],
    )
    .unwrap();
    let publisher = Arc::new(RecordingPublisher::default());
    let mut bridge = HomeAssistantBridge::new(
        publisher,
        HomeAssistantMqttConfig {
            clear_discovery_on_connect: false,
            ..HomeAssistantMqttConfig::default()
        },
    )
    .unwrap();
    let before_gap = monitor.poll_once().await.unwrap();
    bridge
        .publish_status(&device, &before_gap.devices[0])
        .await
        .unwrap();
    let prior = bridge.cached_state(&device.device_key).unwrap();
    assert_eq!(prior["soc_percent"], 60);
    assert_eq!(prior["pack_0_battery"], 88);

    // The broadcast capacity is 128. Sending 131 events before starting the
    // cache bridge drops three mixed events: disconnect, B's offline state,
    // and A's pack-detach/SOC transition. The retained history has no new
    // connection event, one online event for A, and only power deltas for A.
    let (sender, receiver) = tokio::sync::broadcast::channel(128);
    let event = |event: unofficial_pecron_api_rs::CloudMqttEvent| {
        sender
            .send(event)
            .expect("synthetic subscriber remains open");
    };
    event(unofficial_pecron_api_rs::CloudMqttEvent::Disconnected {
        reason: "synthetic dropped disconnect".into(),
    });
    event(unofficial_pecron_api_rs::CloudMqttEvent::Online {
        device_key: other_key.into(),
        online: false,
    });
    let detach = json!({
        "host_packet_data_jdb": {"host_packet_electric_percentage": 72},
        "charging_pack_data_jdb": [{"charging_pack_status": 4}],
        "total_output_power": 1
    });
    event(unofficial_pecron_api_rs::CloudMqttEvent::Telemetry {
        device_key: device.device_key.clone(),
        delta: detach.as_object().unwrap().clone(),
        accumulated: detach.as_object().unwrap().clone(),
    });
    event(unofficial_pecron_api_rs::CloudMqttEvent::Online {
        device_key: device.device_key.clone(),
        online: true,
    });
    event(unofficial_pecron_api_rs::CloudMqttEvent::Acknowledgement {
        device_key: other_key.into(),
        payload: json!({"ack": true}),
    });
    event(unofficial_pecron_api_rs::CloudMqttEvent::Telemetry {
        device_key: other_key.into(),
        delta: json!({"battery_percentage": 45})
            .as_object()
            .unwrap()
            .clone(),
        accumulated: json!({"battery_percentage": 45})
            .as_object()
            .unwrap()
            .clone(),
    });
    let mut accumulated = detach;
    for power in 1..=125 {
        accumulated["total_output_power"] = json!(power);
        event(unofficial_pecron_api_rs::CloudMqttEvent::Telemetry {
            device_key: device.device_key.clone(),
            delta: json!({"total_output_power": power})
                .as_object()
                .unwrap()
                .clone(),
            accumulated: accumulated.as_object().unwrap().clone(),
        });
    }

    let (guidance_sender, mut guidance_receiver) = tokio::sync::mpsc::unbounded_channel();
    let (shutdown_sender, shutdown_receiver) = tokio::sync::watch::channel(false);
    let observer_cache = cache.clone();
    let observer = tokio::spawn(async move {
        observer_cache
            .run_cloud_mqtt_events(receiver, shutdown_receiver, guidance_sender)
            .await;
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if cache
                .read_status(&device.device_key)
                .await
                .ok()
                .flatten()
                .and_then(|observation| observation.values.get("total_output_power").cloned())
                == Some(json!(125))
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cache bridge must recover and ingest retained events");
    let lag_warning = guidance_receiver
        .try_recv()
        .expect("event ingress lag must be visible to the host");
    assert!(lag_warning.contains("fell behind by 3 events"));
    assert!(lag_warning.contains("SOC/pack provenance may be incomplete"));
    assert!(!lag_warning.contains(&device.device_key));

    let retained_snapshot = cache
        .read_status(&device.device_key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        retained_snapshot.values["host_packet_data_jdb"]["host_packet_electric_percentage"], 72,
        "retained accumulated state includes the dropped SOC event"
    );
    assert_eq!(
        retained_snapshot.values["charging_pack_data_jdb"][0]["charging_pack_status"], 4,
        "retained accumulated state includes the dropped pack detach"
    );
    assert_eq!(retained_snapshot.values["total_output_power"], 125);

    let after_gap = monitor.poll_once().await.unwrap();
    let status = &after_gap.devices[0];
    assert_eq!(
        status.mqtt_ingress_resync,
        Some(
            unofficial_pecron_api_rs::transport::selection::MqttIngressResync {
                generation: 1,
                skipped_events: 3,
            }
        )
    );
    assert!(
        status.mqtt_resync.is_none(),
        "the per-device queue stayed below its separate 256-event limit"
    );
    let observations = status.fresh_observations.as_ref().unwrap();
    assert_eq!(observations.len(), 125);
    assert!(observations.iter().all(|observation| {
        observation.source == TransportKind::CloudMqtt
            && !observation
                .telemetry
                .raw
                .contains_key("host_packet_data_jdb")
            && !observation
                .telemetry
                .raw
                .contains_key("charging_pack_data_jdb")
    }));
    bridge.publish_status(&device, status).await.unwrap();
    let state = bridge.cached_state(&device.device_key).unwrap();
    for field in [
        "soc_percent",
        "host_percent",
        "pack_0_status",
        "pack_0_battery",
    ] {
        assert!(
            state[field].is_null(),
            "{field} must not be reanimated by accumulated state"
        );
    }

    let availability = cache
        .cloud_availability()
        .snapshot(other_key)
        .await
        .unwrap();
    assert_eq!(
        availability.online, None,
        "the dropped B offline event leaves availability unknown"
    );
    assert_eq!(
        availability.mqtt_connected, None,
        "the dropped disconnect leaves broker connectivity unknown until a new connection event"
    );
    assert_eq!(availability.mqtt_ingress_resync.unwrap().skipped_events, 3);

    let quiet_reader: Arc<dyn StatusSource> = Arc::new(cache.subscribe());
    let quiet = TransportCoordinator::new(
        TransportPolicy::new(TransportMode::MqttOnly, Duration::from_secs(70)).unwrap(),
        "E1500LFP",
        vec![quiet_reader],
    )
    .unwrap()
    .with_cloud_availability(cache.cloud_availability())
    .poll("QUIET-DEVICE")
    .await;
    assert!(quiet.telemetry.is_none());
    assert_eq!(quiet.mqtt_ingress_resync.unwrap().skipped_events, 3);
    let quiet_availability = quiet.cloud_availability.unwrap();
    assert_eq!(quiet_availability.online, None);
    assert!(quiet_availability.mqtt_ingress_resync.is_some());

    sender
        .send(unofficial_pecron_api_rs::CloudMqttEvent::Connected)
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if cache
                .cloud_availability()
                .snapshot(other_key)
                .await
                .is_some_and(|state| state.mqtt_connected == Some(true))
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("an authoritative post-gap connection event restores connectivity");

    let recovered = json!({
        "host_packet_data_jdb": {"host_packet_electric_percentage": 80},
        "charging_pack_data_jdb": [{
            "charging_pack_status": 1,
            "charging_pack_battery": 90
        }],
        "total_output_power": 124
    });
    sender
        .send(unofficial_pecron_api_rs::CloudMqttEvent::Telemetry {
            device_key: device.device_key.clone(),
            delta: recovered.as_object().unwrap().clone(),
            accumulated: recovered.as_object().unwrap().clone(),
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if cache
                .read_status(&device.device_key)
                .await
                .ok()
                .flatten()
                .and_then(|observation| {
                    observation.values["host_packet_data_jdb"]["host_packet_electric_percentage"]
                        .as_i64()
                })
                == Some(80)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("fresh telemetry after the gap must resume normal ingestion");
    let recovered_snapshot = monitor.poll_once().await.unwrap();
    let recovered_status = &recovered_snapshot.devices[0];
    assert!(recovered_status.mqtt_ingress_resync.is_none());
    assert_eq!(
        recovered_status.fresh_observations.as_ref().unwrap().len(),
        1
    );
    bridge
        .publish_status(&device, recovered_status)
        .await
        .unwrap();
    let recovered_state = bridge.cached_state(&device.device_key).unwrap();
    assert_eq!(recovered_state["soc_percent"], 80);
    assert_eq!(recovered_state["pack_0_battery"], 90);

    shutdown_sender.send(true).unwrap();
    observer.await.unwrap();
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn mqtt_session_cache_ingress_lag_invalidates_raw_cache_coordinators() {
    let device = Device {
        device_key: "RAW-INGRESS-LAG-A".into(),
        product_key: "synthetic-product".into(),
        device_name: "Raw Ingress Lag A".into(),
        product_name: "E1500LFP".into(),
        ..Device::default()
    };
    let cache = Arc::new(MqttStatusCache::default());
    let initial = json!({
        "host_packet_data_jdb": {"host_packet_electric_percentage": 60},
        "charging_pack_data_jdb": [{
            "charging_pack_status": 1,
            "charging_pack_battery": 88
        }],
        "total_output_power": 10
    });
    cache
        .record_event(&unofficial_pecron_api_rs::CloudMqttEvent::Connected)
        .await;
    cache
        .record_event(&unofficial_pecron_api_rs::CloudMqttEvent::Online {
            device_key: device.device_key.clone(),
            online: true,
        })
        .await;
    cache
        .record_event(&unofficial_pecron_api_rs::CloudMqttEvent::Telemetry {
            device_key: device.device_key.clone(),
            delta: initial.as_object().unwrap().clone(),
            accumulated: initial.as_object().unwrap().clone(),
        })
        .await;

    let make_monitor = |cache: Arc<MqttStatusCache>| {
        let source: Arc<dyn StatusSource> = cache.clone();
        let coordinator = Arc::new(
            TransportCoordinator::new(
                TransportPolicy::new(TransportMode::MqttOnly, Duration::from_secs(70)).unwrap(),
                &device.product_name,
                vec![source],
            )
            .unwrap()
            .with_cloud_availability(cache.cloud_availability()),
        );
        Monitor::new(
            MonitorPolicy::new(Duration::from_secs(70), TransportMode::MqttOnly).unwrap(),
            vec![MonitorDevice::new(device.clone(), coordinator)],
        )
        .unwrap()
    };
    let existing_monitor = make_monitor(cache.clone());
    let publisher = Arc::new(RecordingPublisher::default());
    let mut bridge = HomeAssistantBridge::new(
        publisher,
        HomeAssistantMqttConfig {
            clear_discovery_on_connect: false,
            ..HomeAssistantMqttConfig::default()
        },
    )
    .unwrap();
    let initial_status = existing_monitor.poll_once().await.unwrap();
    assert_eq!(
        initial_status.devices[0]
            .fresh_observations
            .as_ref()
            .unwrap()
            .len(),
        1
    );
    bridge
        .publish_status(&device, &initial_status.devices[0])
        .await
        .unwrap();
    let initial_state = bridge.cached_state(&device.device_key).unwrap();
    assert_eq!(initial_state["soc_percent"], 60);
    assert_eq!(initial_state["pack_0_battery"], 88);

    // The managed broadcast reader drops a disconnect, an online transition,
    // and a telemetry update for A. Its retained 128 events contain only B
    // events, so A's raw cache snapshot remains stale until fresh A telemetry.
    let (sender, receiver) = tokio::sync::broadcast::channel(128);
    let send = |event: unofficial_pecron_api_rs::CloudMqttEvent| {
        sender.send(event).expect("synthetic receiver remains open");
    };
    send(unofficial_pecron_api_rs::CloudMqttEvent::Disconnected {
        reason: "synthetic dropped disconnect".into(),
    });
    send(unofficial_pecron_api_rs::CloudMqttEvent::Online {
        device_key: device.device_key.clone(),
        online: false,
    });
    let dropped = json!({
        "host_packet_data_jdb": {"host_packet_electric_percentage": 72},
        "charging_pack_data_jdb": [{"charging_pack_status": 4}],
        "total_output_power": 11
    });
    send(unofficial_pecron_api_rs::CloudMqttEvent::Telemetry {
        device_key: device.device_key.clone(),
        delta: dropped.as_object().unwrap().clone(),
        accumulated: dropped.as_object().unwrap().clone(),
    });
    send(unofficial_pecron_api_rs::CloudMqttEvent::Online {
        device_key: "RAW-INGRESS-LAG-B".into(),
        online: true,
    });
    send(unofficial_pecron_api_rs::CloudMqttEvent::Telemetry {
        device_key: "RAW-INGRESS-LAG-B".into(),
        delta: json!({"battery_percentage": 45})
            .as_object()
            .unwrap()
            .clone(),
        accumulated: json!({"battery_percentage": 45})
            .as_object()
            .unwrap()
            .clone(),
    });
    for sequence in 0..126 {
        send(unofficial_pecron_api_rs::CloudMqttEvent::Acknowledgement {
            device_key: "RAW-INGRESS-LAG-B".into(),
            payload: json!({"sequence": sequence}),
        });
    }

    let (guidance_sender, _guidance_receiver) = tokio::sync::mpsc::unbounded_channel();
    let (shutdown_sender, shutdown_receiver) = tokio::sync::watch::channel(false);
    let observer_cache = cache.clone();
    let observer = tokio::spawn(async move {
        observer_cache
            .run_cloud_mqtt_events(receiver, shutdown_receiver, guidance_sender)
            .await;
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if cache
                .cloud_availability()
                .mqtt_ingress_resync()
                .await
                .is_some()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("raw cache must publish the global ingress generation");

    let raw_after_gap = cache
        .read_status_with_packets(&device.device_key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(raw_after_gap.ingress_resync.unwrap().generation, 1);
    assert!(raw_after_gap.packets.is_empty());
    assert_eq!(
        raw_after_gap.observation.unwrap().values["host_packet_data_jdb"]["host_packet_electric_percentage"],
        60,
        "the latest accumulated snapshot remains readable"
    );
    let raw_repeated = cache
        .read_status_with_packets(&device.device_key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(raw_repeated.ingress_resync.unwrap().generation, 1);
    assert!(raw_repeated.packets.is_empty());
    assert_eq!(
        cache
            .read_status(&device.device_key)
            .await
            .unwrap()
            .unwrap()
            .values["host_packet_data_jdb"]["host_packet_electric_percentage"],
        60,
        "the compatibility read_status snapshot remains unchanged"
    );

    let quiet_raw = cache
        .read_status_with_packets("RAW-INGRESS-LAG-QUIET")
        .await
        .unwrap()
        .unwrap();
    assert!(quiet_raw.observation.is_none());
    assert!(quiet_raw.packets.is_empty());
    assert_eq!(quiet_raw.ingress_resync.unwrap().generation, 1);
    let quiet_source: Arc<dyn StatusSource> = cache.clone();
    let quiet_coordinator = TransportCoordinator::new(
        TransportPolicy::new(TransportMode::MqttOnly, Duration::from_secs(70)).unwrap(),
        "E1500LFP",
        vec![quiet_source],
    )
    .unwrap()
    .with_cloud_availability(cache.cloud_availability());
    let quiet_status = quiet_coordinator.poll("RAW-INGRESS-LAG-QUIET").await;
    assert!(quiet_status.telemetry.is_none());
    assert!(quiet_status.fresh_observations.is_empty());
    assert_eq!(quiet_status.mqtt_ingress_resync.unwrap().generation, 1);

    let existing_gap = existing_monitor.poll_once().await.unwrap();
    let existing_status = &existing_gap.devices[0];
    assert_eq!(existing_status.mqtt_ingress_resync.unwrap().generation, 1);
    assert!(
        existing_status
            .fresh_observations
            .as_ref()
            .unwrap()
            .is_empty()
    );
    bridge
        .publish_status(&device, existing_status)
        .await
        .unwrap();
    let invalidated = bridge.cached_state(&device.device_key).unwrap();
    assert!(invalidated["soc_percent"].is_null());
    assert!(invalidated["pack_0_battery"].is_null());
    assert!(
        existing_monitor.poll_once().await.unwrap().devices[0]
            .mqtt_ingress_resync
            .is_none(),
        "the coordinator reports a raw source generation only once"
    );

    let new_monitor = make_monitor(cache.clone());
    let new_gap = new_monitor.poll_once().await.unwrap();
    assert_eq!(
        new_gap.devices[0].mqtt_ingress_resync.unwrap().generation,
        1
    );
    assert!(
        new_gap.devices[0]
            .fresh_observations
            .as_ref()
            .unwrap()
            .is_empty()
    );
    bridge
        .publish_status(&device, &new_gap.devices[0])
        .await
        .unwrap();
    assert!(bridge.cached_state(&device.device_key).unwrap()["soc_percent"].is_null());

    let recovered = json!({
        "host_packet_data_jdb": {"host_packet_electric_percentage": 80},
        "charging_pack_data_jdb": [{
            "charging_pack_status": 1,
            "charging_pack_battery": 90
        }],
        "total_output_power": 12
    });
    sender
        .send(unofficial_pecron_api_rs::CloudMqttEvent::Telemetry {
            device_key: device.device_key.clone(),
            delta: recovered.as_object().unwrap().clone(),
            accumulated: recovered.as_object().unwrap().clone(),
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if cache
                .read_status(&device.device_key)
                .await
                .ok()
                .flatten()
                .and_then(|observation| {
                    observation.values["host_packet_data_jdb"]["host_packet_electric_percentage"]
                        .as_i64()
                })
                == Some(80)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("a new raw cache event must resume post-gap delivery");

    let existing_recovered = existing_monitor.poll_once().await.unwrap();
    let existing_recovered_status = &existing_recovered.devices[0];
    assert!(existing_recovered_status.mqtt_ingress_resync.is_none());
    assert_eq!(
        existing_recovered_status
            .fresh_observations
            .as_ref()
            .unwrap()
            .len(),
        1
    );
    bridge
        .publish_status(&device, existing_recovered_status)
        .await
        .unwrap();

    let new_recovered = new_monitor.poll_once().await.unwrap();
    assert!(new_recovered.devices[0].mqtt_ingress_resync.is_none());
    assert_eq!(
        new_recovered.devices[0]
            .fresh_observations
            .as_ref()
            .unwrap()
            .len(),
        1
    );

    let recovered_state = bridge.cached_state(&device.device_key).unwrap();
    assert_eq!(recovered_state["soc_percent"], 80);
    assert_eq!(recovered_state["pack_0_battery"], 90);

    shutdown_sender.send(true).unwrap();
    observer.await.unwrap();
}
