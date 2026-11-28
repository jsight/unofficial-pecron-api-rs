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
    HomeAssistantMqttConfig, MonitorQuality, Result,
};

#[derive(Default)]
struct RecordingPublisher(Mutex<Vec<HaMqttMessage>>);

#[async_trait]
impl HaMqttPublisher for RecordingPublisher {
    async fn publish(&self, message: HaMqttMessage) -> Result<()> {
        self.0.lock().unwrap().push(message);
        Ok(())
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
