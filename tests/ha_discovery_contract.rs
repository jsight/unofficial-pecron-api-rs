use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{Map, Value, json};
use unofficial_pecron_api_rs::{
    Device, HaMqttMessage, HaMqttPublisher, HomeAssistantBridge, HomeAssistantMqttConfig, Result,
    TslIntSpec, TslProperty,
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

fn property(
    code: &str,
    data_type: &str,
    writable: bool,
    int_spec: Option<TslIntSpec>,
) -> TslProperty {
    TslProperty {
        code: code.into(),
        name: code.into(),
        data_type: data_type.into(),
        sub_type: if writable { "RW" } else { "R" }.into(),
        writable,
        specs: None,
        enum_values: Vec::new(),
        int_spec,
    }
}

fn catalog_tsl(all_capabilities: bool) -> Vec<TslProperty> {
    let mut properties = vec![
        property("ac_switch_hm", "BOOL", true, None),
        property("dc_switch_hm", "BOOL", true, None),
        property("ups_status_hm", "BOOL", true, None),
        // Auto-dim was advertised unconditionally upstream. The Rust bridge
        // requires explicit writable TSL before exposing its command topic.
        property("auto_light_flag_as", "BOOL", true, None),
    ];
    if all_capabilities {
        properties.extend([
            property("battery_temp", "INT", false, None),
            property("charging_plate_temp", "INT", false, None),
            property("inverter_temp", "INT", false, None),
            property("eco_quite_mode_as", "BOOL", true, None),
            property("device_touch_locking_as", "BOOL", true, None),
            property(
                "ac_charging_power_ios",
                "INT",
                true,
                Some(TslIntSpec {
                    min: Some("0".into()),
                    max: Some("10".into()),
                    step: Some("1".into()),
                    unit: None,
                }),
            ),
            property(
                "ups_start_charge_value_as",
                "INT",
                true,
                Some(TslIntSpec {
                    min: Some("30".into()),
                    max: Some("100".into()),
                    step: Some("10".into()),
                    unit: None,
                }),
            ),
            property("device_standy_times_as", "INT", false, None),
            property("total_energy", "FLOAT", false, None),
        ]);
    }
    properties
}

fn normalize_device_key(value: &mut Value, key: &str) {
    match value {
        Value::String(text) => *text = text.replace(key, "$DEVICE_KEY"),
        Value::Array(values) => {
            for value in values {
                normalize_device_key(value, key);
            }
        }
        Value::Object(values) => {
            for value in values.values_mut() {
                normalize_device_key(value, key);
            }
        }
        _ => {}
    }
}

fn expected_device(key: &str, model: &str) -> Value {
    json!({
        "identifiers": [format!("pecron_{key}")],
        "name": format!("Pecron {model} ({key})"),
        "manufacturer": "Pecron",
        "model": model,
        "serial_number": key,
    })
}

async fn verify_catalog(name: &str, key: &str, model: &str, all_capabilities: bool) {
    let catalog: Value = serde_json::from_str(include_str!("fixtures/ha_discovery/catalog.json"))
        .expect("checked-in upstream catalog fixture parses");
    let device = Device {
        device_name: model.into(),
        product_key: format!("product-{key}"),
        device_key: key.into(),
        product_name: model.into(),
        ..Device::default()
    };
    let publisher = Arc::new(RecordingPublisher::default());
    let bridge = HomeAssistantBridge::new(
        publisher.clone(),
        HomeAssistantMqttConfig {
            clear_discovery_on_connect: false,
            ..HomeAssistantMqttConfig::default()
        },
    )
    .unwrap();
    let mut bridge = bridge;
    bridge
        .publish_discovery(&device, &catalog_tsl(all_capabilities))
        .await
        .unwrap();

    let expected_refs: std::collections::BTreeSet<String> = catalog["catalogs"][name]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value.as_str().unwrap().to_owned())
        .collect();
    let expected_configs = catalog["configs"].as_object().unwrap();
    let messages = publisher.0.lock().unwrap();
    let mut actual_refs = std::collections::BTreeSet::new();
    let mut actual_configs = Map::new();
    let mut actual_stale = std::collections::BTreeSet::new();
    for message in messages.iter() {
        if message.payload.is_empty() {
            let without_prefix = message.topic.strip_prefix("homeassistant/").unwrap();
            let (component, path) = without_prefix.split_once('/').unwrap();
            if let Some(entity) = path.strip_prefix(&format!("pecron_{key}/")) {
                actual_stale.insert(format!(
                    "{component}/{}",
                    entity.trim_end_matches("/config")
                ));
            }
            continue;
        }
        let without_prefix = message.topic.strip_prefix("homeassistant/").unwrap();
        let (component, path) = without_prefix.split_once('/').unwrap();
        let entity = path.strip_prefix(&format!("pecron_{key}/")).unwrap();
        let reference = format!("{component}/{}", entity.trim_end_matches("/config"));
        actual_refs.insert(reference.clone());
        let mut payload: Value = serde_json::from_str(&message.payload).unwrap();
        let device_info = payload.as_object_mut().unwrap().remove("device").unwrap();
        assert_eq!(device_info, expected_device(key, model), "{reference}");
        let object = payload.as_object_mut().unwrap();
        // Availability is an intentional addition to the upstream catalog.
        object.remove("availability_topic");
        object.remove("payload_available");
        object.remove("payload_not_available");
        normalize_device_key(&mut payload, key);
        actual_configs.insert(reference, payload);
    }
    assert_eq!(actual_refs, expected_refs, "catalog refs for {name}");
    assert_eq!(actual_configs.len(), expected_refs.len());
    for reference in &expected_refs {
        let expected = expected_configs.get(reference).unwrap();
        assert_eq!(
            actual_configs.get(reference).unwrap(),
            expected,
            "{reference}"
        );
    }
    let expected_stale: std::collections::BTreeSet<String> = catalog["stale"][name]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value.as_str().unwrap().to_owned())
        .collect();
    assert_eq!(actual_stale, expected_stale, "stale refs for {name}");

    let expected_commands: std::collections::BTreeSet<String> = if all_capabilities {
        [
            format!("pecron/{key}/ac/set"),
            format!("pecron/{key}/dc/set"),
            format!("pecron/{key}/ups/set"),
            format!("pecron/{key}/eco_mode/set"),
            format!("pecron/{key}/touch_lock/set"),
            format!("pecron/{key}/ac_charging_power/set"),
            format!("pecron/{key}/ups_charge_threshold/set"),
            format!("pecron/{key}/auto_light_flag_as/set"),
        ]
        .into_iter()
        .collect()
    } else {
        [
            format!("pecron/{key}/ac/set"),
            format!("pecron/{key}/dc/set"),
            format!("pecron/{key}/ups/set"),
            format!("pecron/{key}/auto_light_flag_as/set"),
        ]
        .into_iter()
        .collect()
    };
    assert_eq!(
        bridge
            .command_topics(&device.device_key)
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>(),
        expected_commands
    );
}

#[tokio::test]
async fn all_capability_discovery_matches_upstream_golden_catalog() {
    verify_catalog("all_capabilities", "E3800-CATALOG", "E3800LFP", true).await;
}

#[tokio::test]
async fn minimal_discovery_matches_upstream_golden_catalog() {
    verify_catalog("minimal", "E1500-CATALOG", "E1500LFP", false).await;
}
