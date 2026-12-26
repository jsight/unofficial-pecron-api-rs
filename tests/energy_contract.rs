use std::{
    fs,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use serde_json::{Value, json};
use unofficial_pecron_api_rs::{
    Device, DeviceStatus, EnergyClock, HaMqttMessage, HaMqttPublisher, HomeAssistantBridge,
    HomeAssistantMqttConfig, MonitorQuality, Result, TransportKind,
    transport::selection::{FreshTelemetryObservation, MqttStatusResync},
};

#[derive(Default)]
struct RecordingPublisher(Mutex<Vec<HaMqttMessage>>);

#[async_trait]
impl HaMqttPublisher for RecordingPublisher {
    async fn publish(&self, message: HaMqttMessage) -> Result<()> {
        self.0.lock().unwrap().push(message);
        Ok(())
    }

    async fn publish_confirmed(&self, message: HaMqttMessage) -> Result<()> {
        self.publish(message).await
    }
}

#[derive(Default)]
struct FakeClock(Mutex<Duration>);

impl FakeClock {
    fn advance(&self, seconds: u64) {
        *self.0.lock().unwrap() += Duration::from_secs(seconds);
    }
}

impl EnergyClock for FakeClock {
    fn now(&self) -> Duration {
        *self.0.lock().unwrap()
    }
}

fn device(key: &str, model: &str) -> Device {
    Device {
        device_name: model.into(),
        product_key: format!("product-{key}"),
        device_key: key.into(),
        product_name: model.into(),
        ..Device::default()
    }
}

fn status(device: &Device, telemetry: &Value, quality: MonitorQuality) -> DeviceStatus {
    DeviceStatus {
        device_key: device.device_key.clone(),
        device_name: device.device_name.clone(),
        product_name: device.product_name.clone(),
        model: device.product_name.clone(),
        source: None,
        cloud_availability: None,
        quality,
        observed_age_seconds: Some(0),
        telemetry: unofficial_pecron_api_rs::DeviceTelemetry::from_json(telemetry),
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
    }
}

fn temp_path(name: &str) -> PathBuf {
    std::env::temp_dir()
        .join(format!("pecron-ha-energy-{}", uuid::Uuid::new_v4()))
        .join(name)
}

#[tokio::test]
async fn energy_discovery_is_opt_in_and_dashboard_compatible_for_pps_models() {
    let target = device("DEV1", "E1500LFP");
    let publisher = Arc::new(RecordingPublisher::default());
    let mut disabled = HomeAssistantBridge::new(
        publisher.clone(),
        HomeAssistantMqttConfig {
            clear_discovery_on_connect: false,
            ..HomeAssistantMqttConfig::default()
        },
    )
    .unwrap();
    disabled.publish_discovery(&target, &[]).await.unwrap();
    {
        let disabled_messages = publisher.0.lock().unwrap();
        assert!(!disabled_messages.iter().any(|message| {
            message.topic.ends_with("_energy/config") && !message.payload.is_empty()
        }));
        for key in ["ac_input_energy", "ac_output_energy", "dc_output_energy"] {
            assert!(disabled_messages.iter().any(|message| {
                message.topic.ends_with(&format!("/{key}/config")) && message.payload.is_empty()
            }));
        }
    }

    let enabled_publisher = Arc::new(RecordingPublisher::default());
    let state_path = temp_path("energy.json");
    let mut enabled = HomeAssistantBridge::new(
        enabled_publisher.clone(),
        HomeAssistantMqttConfig {
            energy_sensors: true,
            energy_state_path: Some(state_path.clone()),
            clear_discovery_on_connect: false,
            ..HomeAssistantMqttConfig::default()
        },
    )
    .unwrap();
    enabled.publish_discovery(&target, &[]).await.unwrap();
    let expected = [
        ("ac_input_energy", "AC Input Energy"),
        ("ac_output_energy", "AC Output Energy"),
        ("dc_output_energy", "DC Output Energy"),
    ];
    for (key, name) in expected {
        let message = enabled_publisher
            .0
            .lock()
            .unwrap()
            .iter()
            .find(|message| message.topic.ends_with(&format!("/{key}/config")))
            .cloned()
            .expect("enabled PPS has the derived energy entity");
        let config: Value = serde_json::from_str(&message.payload).unwrap();
        assert_eq!(config["name"], name);
        assert_eq!(config["device_class"], "energy");
        assert_eq!(config["state_class"], "total_increasing");
        assert_eq!(config["unit_of_measurement"], "kWh");
        assert_eq!(
            config["value_template"],
            format!("{{{{ value_json.{key} }}}}")
        );
    }

    let wb_publisher = Arc::new(RecordingPublisher::default());
    let mut wb = HomeAssistantBridge::new(
        wb_publisher.clone(),
        HomeAssistantMqttConfig {
            energy_sensors: true,
            energy_state_path: Some(temp_path("wb-energy.json")),
            clear_discovery_on_connect: false,
            ..HomeAssistantMqttConfig::default()
        },
    )
    .unwrap();
    wb.publish_discovery(&device("WB1", "WB12200"), &[])
        .await
        .unwrap();
    assert!(!wb_publisher
        .0
        .lock()
        .unwrap()
        .iter()
        .any(|message| message.topic.ends_with("_energy/config") && !message.payload.is_empty()));
    let _ = fs::remove_dir_all(state_path.parent().unwrap());
}

#[tokio::test]
async fn bridge_integrates_only_observed_fresh_power_and_publishes_retained_kwh() {
    let target = device("DEV2", "E3800LFP");
    let publisher = Arc::new(RecordingPublisher::default());
    let clock = Arc::new(FakeClock::default());
    let state_path = temp_path("energy.json");
    let config = HomeAssistantMqttConfig {
        energy_sensors: true,
        energy_state_path: Some(state_path.clone()),
        energy_max_gap: Duration::from_secs(7200),
        clear_discovery_on_connect: false,
        ..HomeAssistantMqttConfig::default()
    };
    let mut bridge =
        HomeAssistantBridge::new_with_energy_clock(publisher.clone(), config, clock.clone())
            .unwrap();

    bridge
        .publish_status(
            &target,
            &status(
                &target,
                &json!({
                    "ac_data_input_hm":{"ac_input_power":1000},
                    "ac_data_output_hm":{"ac_output_power":500},
                    "dc_data_output_hm":{"dc_output_power":100}
                }),
                MonitorQuality::Telemetry,
            ),
        )
        .await
        .unwrap();
    assert_eq!(
        bridge.cached_state(&target.device_key).unwrap()["ac_input_energy"],
        0.0
    );
    clock.advance(3600);
    bridge
        .publish_status(
            &target,
            &status(
                &target,
                &json!({
                    "ac_data_input_hm":{"ac_input_power":1000},
                    "ac_data_output_hm":{"ac_output_power":1000},
                    "dc_data_output_hm":{"dc_output_power":300}
                }),
                MonitorQuality::Telemetry,
            ),
        )
        .await
        .unwrap();
    let state = bridge.cached_state(&target.device_key).unwrap();
    assert_eq!(state["ac_input_energy"], 1.0);
    assert_eq!(state["ac_output_energy"], 0.75);
    assert_eq!(state["dc_output_energy"], 0.2);

    clock.advance(60);
    bridge
        .publish_status(
            &target,
            &status(
                &target,
                &json!({"ac_data_input_hm":{"ac_input_power":null}}),
                MonitorQuality::Telemetry,
            ),
        )
        .await
        .unwrap();
    clock.advance(60);
    bridge
        .publish_status(
            &target,
            &status(
                &target,
                &json!({"ac_data_input_hm":{"ac_input_power":1000}}),
                MonitorQuality::Telemetry,
            ),
        )
        .await
        .unwrap();
    assert_eq!(
        bridge.cached_state(&target.device_key).unwrap()["ac_input_energy"],
        1.0
    );

    let messages = publisher.0.lock().unwrap();
    let state_message = messages
        .iter()
        .rev()
        .find(|message| message.topic == "pecron/DEV2/state")
        .unwrap();
    assert!(state_message.retain);
    let published: Value = serde_json::from_str(&state_message.payload).unwrap();
    assert_eq!(published["ac_input_energy"], 1.0);
    let _ = fs::remove_dir_all(state_path.parent().unwrap());
}

#[tokio::test(start_paused = true)]
async fn sample_fresh_packet_energy() {
    let target = device("PACKETS", "E3800LFP");
    let clock = Arc::new(FakeClock::default());
    let path = temp_path("energy.json");
    let mut bridge = HomeAssistantBridge::new_with_energy_clock(
        Arc::new(RecordingPublisher::default()),
        HomeAssistantMqttConfig {
            energy_sensors: true,
            energy_state_path: Some(path.clone()),
            clear_discovery_on_connect: false,
            ..Default::default()
        },
        clock.clone(),
    )
    .unwrap();

    let base = tokio::time::Instant::now();
    // All packets are already in the past when the bridge sees them. A batch
    // must retain its source spacing even before the first sampling anchor.
    tokio::time::advance(Duration::from_secs(1000)).await;
    let packet = |second, arrival_id, raw: Value, alert_only| FreshTelemetryObservation {
        source: TransportKind::CloudMqtt,
        telemetry: unofficial_pecron_api_rs::DeviceTelemetry::from_json(&raw).unwrap(),
        observed_at: base + Duration::from_secs(second),
        arrival_id,
        alert_only,
        ..Default::default()
    };
    let merged = json!({"ac_input_power":1000,"battery_percentage":65});
    let aggregate = |observations| {
        let mut cached = status(&target, &merged, MonitorQuality::Telemetry);
        cached.fresh_observations = observations;
        cached
    };
    let total = |bridge: &HomeAssistantBridge<RecordingPublisher>| {
        bridge.cached_state(&target.device_key).unwrap()["ac_input_energy"]
            .as_f64()
            .unwrap()
    };

    bridge
        .publish_status(
            &target,
            &aggregate(Some(vec![packet(
                0,
                1,
                json!({"ac_input_power":1000}),
                false,
            )])),
        )
        .await
        .unwrap();
    bridge
        .publish_status(
            &target,
            &aggregate(Some(vec![packet(
                100,
                2,
                json!({"battery_percentage":65}),
                false,
            )])),
        )
        .await
        .unwrap();
    bridge
        .publish_status(&target, &aggregate(Some(Vec::new())))
        .await
        .unwrap();
    bridge
        .publish_status(
            &target,
            &aggregate(Some(vec![packet(
                150,
                3,
                json!({"ac_input_power":8000}),
                true,
            )])),
        )
        .await
        .unwrap();
    bridge
        .publish_status(
            &target,
            &aggregate(Some(vec![packet(
                200,
                4,
                json!({"ac_input_power":0}),
                false,
            )])),
        )
        .await
        .unwrap();
    assert_eq!(total(&bridge), 0.027777778);

    bridge
        .publish_status(
            &target,
            &aggregate(Some(vec![packet(
                250,
                5,
                json!({"ac_input_power":null}),
                false,
            )])),
        )
        .await
        .unwrap();
    let batch = vec![
        packet(500, 8, json!({"ac_input_power":0}), false),
        packet(
            400,
            7,
            json!({"ac_data_input_hm":{"ac_input_power":null},"ac_input_power":1000}),
            false,
        ),
        packet(300, 6, json!({"ac_input_power":1000}), false),
    ];
    bridge
        .publish_status(&target, &aggregate(Some(batch.clone())))
        .await
        .unwrap();
    assert_eq!(total(&bridge), 0.069444444);
    bridge
        .publish_status(&target, &aggregate(Some(batch)))
        .await
        .unwrap();
    assert_eq!(
        total(&bridge),
        0.069444444,
        "replayed observations cannot add energy"
    );

    clock.advance(600);
    let mut resync = aggregate(None);
    resync.mqtt_resync = Some(MqttStatusResync {
        skipped_packets: 2,
        sequence: None,
    });
    bridge.publish_status(&target, &resync).await.unwrap();
    bridge
        .publish_status(
            &target,
            &aggregate(Some(vec![packet(
                700,
                9,
                json!({"ac_input_power":1000}),
                false,
            )])),
        )
        .await
        .unwrap();
    assert_eq!(
        total(&bridge),
        0.069444444,
        "a cache gap cannot restore missing samples"
    );
    bridge
        .publish_status(
            &target,
            &aggregate(Some(vec![packet(
                800,
                10,
                json!({"ac_input_power":1000}),
                false,
            )])),
        )
        .await
        .unwrap();
    assert_eq!(total(&bridge), 0.097222222);
    let _ = fs::remove_dir_all(path.parent().unwrap());
}

#[tokio::test(start_paused = true)]
async fn sample_fresh_packet_energy_retries_dirty_packet_without_integrating_twice() {
    let target = device("RETRY", "E300LFP");
    let path = temp_path("energy.json");
    fs::create_dir_all(&path).unwrap();
    let mut bridge = HomeAssistantBridge::new_with_energy_clock(
        Arc::new(RecordingPublisher::default()),
        HomeAssistantMqttConfig {
            energy_sensors: true,
            energy_state_path: Some(path.clone()),
            clear_discovery_on_connect: false,
            ..Default::default()
        },
        Arc::new(FakeClock::default()),
    )
    .unwrap();
    let origin = tokio::time::Instant::now();
    let report = |seconds, sequence| {
        let mut status = status(
            &target,
            &json!({"ac_input_power":1000}),
            MonitorQuality::Telemetry,
        );
        status.fresh_observations = Some(vec![FreshTelemetryObservation {
            source: TransportKind::CloudMqtt,
            telemetry: status.telemetry.clone().unwrap(),
            observed_at: origin + Duration::from_secs(seconds),
            arrival_id: sequence,
            ..Default::default()
        }]);
        status
    };
    bridge.publish_status(&target, &report(0, 1)).await.unwrap();
    let second = report(100, 2);
    assert!(bridge.publish_status(&target, &second).await.is_err());
    assert_eq!(
        bridge.cached_state(&target.device_key).unwrap()["ac_input_energy"],
        0.0
    );

    fs::remove_dir(&path).unwrap();
    bridge.publish_status(&target, &second).await.unwrap();
    bridge.publish_status(&target, &second).await.unwrap();
    assert_eq!(
        bridge.cached_state(&target.device_key).unwrap()["ac_input_energy"],
        0.027777778
    );
    let persisted: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert!(
        (persisted["devices"]["RETRY"]["ac_input"].as_f64().unwrap() - 1.0 / 36.0).abs() < 1e-12
    );

    fs::remove_file(&path).unwrap();
    fs::create_dir(&path).unwrap();
    let third = report(200, 3);
    assert!(bridge.publish_status(&target, &third).await.is_err());
    fs::remove_dir(&path).unwrap();
    let mut dc_only = report(300, 4);
    dc_only.fresh_observations.as_mut().unwrap()[0].telemetry =
        unofficial_pecron_api_rs::DeviceTelemetry::from_json(&json!({"dc_output_power":50}))
            .unwrap();
    bridge.publish_status(&target, &dc_only).await.unwrap();
    let state = bridge.cached_state(&target.device_key).unwrap();
    assert_eq!(
        state["ac_input_energy"], 0.055555556,
        "a later DC-only sample reports previously pending AC energy"
    );
    assert_eq!(state["dc_output_energy"], 0.0);
    bridge.publish_status(&target, &third).await.unwrap();
    assert_eq!(
        bridge.cached_state(&target.device_key).unwrap()["ac_input_energy"],
        0.055555556
    );
    fs::remove_dir_all(path.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn publishes_python_rounded_finite_energy() {
    let target = device("ROUND", "E300LFP");
    let path = temp_path("energy.json");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(
        &path,
        br#"{"devices":{"ROUND":{"ac_input":0.0009765625,"dc_output":1e308}}}"#,
    )
    .unwrap();
    let publisher = Arc::new(RecordingPublisher::default());
    let mut bridge = HomeAssistantBridge::new(
        publisher.clone(),
        HomeAssistantMqttConfig {
            energy_sensors: true,
            energy_state_path: Some(path.clone()),
            clear_discovery_on_connect: false,
            ..Default::default()
        },
    )
    .unwrap();
    bridge
        .publish_status(
            &target,
            &status(
                &target,
                &json!({"ac_input_power":15,"dc_output_power":10}),
                MonitorQuality::Telemetry,
            ),
        )
        .await
        .unwrap();
    let messages = publisher.0.lock().unwrap();
    let retained = messages
        .iter()
        .rev()
        .find(|message| message.topic == "pecron/ROUND/state")
        .unwrap();
    assert!(retained.retain);
    let payload: Value = serde_json::from_str(&retained.payload).unwrap();
    assert_eq!(payload["ac_input_energy"], 0.000976562);
    assert_eq!(payload["dc_output_energy"].as_f64(), Some(1e308));
    fs::remove_dir_all(path.parent().unwrap()).unwrap();
}

#[tokio::test]
async fn stale_telemetry_does_not_advance_persisted_energy() {
    let target = device("DEV3", "E3800LFP");
    let publisher = Arc::new(RecordingPublisher::default());
    let clock = Arc::new(FakeClock::default());
    let state_path = temp_path("stale-energy.json");
    let mut bridge = HomeAssistantBridge::new_with_energy_clock(
        publisher,
        HomeAssistantMqttConfig {
            energy_sensors: true,
            energy_state_path: Some(state_path.clone()),
            energy_max_gap: Duration::from_secs(7200),
            ..HomeAssistantMqttConfig::default()
        },
        clock.clone(),
    )
    .unwrap();
    bridge
        .publish_status(
            &target,
            &status(
                &target,
                &json!({"ac_data_input_hm":{"ac_input_power":1000}}),
                MonitorQuality::Telemetry,
            ),
        )
        .await
        .unwrap();
    clock.advance(3600);
    bridge
        .publish_status(
            &target,
            &status(
                &target,
                &json!({"ac_data_input_hm":{"ac_input_power":9000}}),
                MonitorQuality::Stale,
            ),
        )
        .await
        .unwrap();
    assert_eq!(
        bridge.cached_state(&target.device_key).unwrap()["ac_input_energy"],
        0.0
    );
    clock.advance(60);
    bridge
        .publish_status(
            &target,
            &status(
                &target,
                &json!({"ac_data_input_hm":{"ac_input_power":1000}}),
                MonitorQuality::Telemetry,
            ),
        )
        .await
        .unwrap();
    assert_eq!(
        bridge.cached_state(&target.device_key).unwrap()["ac_input_energy"],
        1.016666667
    );
    let _ = fs::remove_dir_all(state_path.parent().unwrap());
}
