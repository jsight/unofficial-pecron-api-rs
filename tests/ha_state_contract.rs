use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{Map, Value};
use unofficial_pecron_api_rs::{
    Device, DeviceStatus, HaMqttMessage, HaMqttPublisher, HomeAssistantBridge,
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

fn target_device() -> Device {
    Device {
        device_name: "E3800LFP".into(),
        product_key: "product-DEV1".into(),
        device_key: "DEV1".into(),
        product_name: "E3800LFP".into(),
        ..Device::default()
    }
}

fn status(target: &Device, raw: &Value) -> DeviceStatus {
    DeviceStatus {
        device_key: target.device_key.clone(),
        device_name: target.device_name.clone(),
        product_name: target.product_name.clone(),
        model: target.product_name.clone(),
        source: None,
        cloud_availability: None,
        quality: MonitorQuality::Telemetry,
        observed_age_seconds: Some(0),
        telemetry: unofficial_pecron_api_rs::DeviceTelemetry::from_json(raw),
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

fn normalized_state(bridge: &HomeAssistantBridge<RecordingPublisher>, device_key: &str) -> Value {
    let mut state = Value::Object(bridge.cached_state(device_key).unwrap().clone());
    let object = state.as_object_mut().unwrap();
    object.remove("quality");
    object.remove("source");
    object.remove("observed_age_seconds");
    state
}

#[tokio::test]
async fn comprehensive_state_normalization_matches_upstream_contract() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/ha_discovery/state_full.json"))
            .expect("upstream state fixture parses");
    let target = target_device();
    let publisher = Arc::new(RecordingPublisher::default());
    let mut bridge = HomeAssistantBridge::new(
        publisher.clone(),
        HomeAssistantMqttConfig {
            clear_discovery_on_connect: false,
            ..HomeAssistantMqttConfig::default()
        },
    )
    .unwrap();
    bridge
        .publish_status(&target, &status(&target, &fixture["input"]))
        .await
        .unwrap();

    let actual = normalized_state(&bridge, &target.device_key);
    // The Rust bridge adds source-quality and freshness metadata for honest
    // availability. The upstream normalizer's state payload contract is the
    // remaining normalized sensor map.
    assert_eq!(actual, fixture["expected_state"]);

    let messages = publisher.0.lock().unwrap();
    let last_state = messages
        .iter()
        .rev()
        .find(|message| message.topic == "pecron/DEV1/state")
        .expect("state publication exists");
    let mut published: Map<String, Value> = serde_json::from_str(&last_state.payload).unwrap();
    published.remove("quality");
    published.remove("source");
    published.remove("observed_age_seconds");
    assert_eq!(published, *actual.as_object().unwrap());
}

#[tokio::test]
async fn partial_state_updates_match_upstream_cache_merge_contract() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/ha_discovery/state_full.json"))
            .expect("upstream state fixture parses");
    let target = target_device();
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
        .publish_status(&target, &status(&target, &fixture["input"]))
        .await
        .unwrap();
    bridge
        .publish_status(&target, &status(&target, &fixture["partial_input"]))
        .await
        .unwrap();

    assert_eq!(
        normalized_state(&bridge, &target.device_key),
        fixture["partial_expected_state"]
    );
}
