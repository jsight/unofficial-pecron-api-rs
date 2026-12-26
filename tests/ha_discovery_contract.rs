use std::{
    collections::{BTreeSet, HashMap},
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use serde_json::{Map, Value, json};
use unofficial_pecron_api_rs::{
    Device, DeviceStatus, DeviceTelemetry, HaMqttMessage, HaMqttPublisher, HomeAssistantBridge,
    HomeAssistantMqttConfig, MonitorQuality, Result, TslIntSpec, TslProperty,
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

fn property(
    code: &str,
    data_type: &str,
    writable: bool,
    int_spec: Option<TslIntSpec>,
) -> TslProperty {
    TslProperty {
        datapoint_id: None,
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
        property("battery_percentage", "INT", false, None),
        property("voltage", "FLOAT", false, None),
        property("total_input_power", "INT", false, None),
        property("total_output_power", "INT", false, None),
        property("ac_switch_hm", "BOOL", true, None),
        property("dc_switch_hm", "BOOL", true, None),
        property("ups_status_hm", "BOOL", true, None),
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

fn status_for(device: &Device, raw: &Value) -> DeviceStatus {
    DeviceStatus {
        device_key: device.device_key.clone(),
        device_name: device.device_name.clone(),
        product_name: device.product_name.clone(),
        model: device.product_name.clone(),
        source: None,
        cloud_availability: None,
        quality: MonitorQuality::Telemetry,
        observed_age_seconds: Some(0),
        telemetry: DeviceTelemetry::from_json(raw),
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
        if reference.starts_with("switch/") || reference.starts_with("select/") {
            assert!(
                actual_configs[reference].get("command_topic").is_some(),
                "writable HA entity lacks a command topic: {reference}"
            );
        }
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
    // Both original catalog inputs omit auto-dim from TSL. Discovery still
    // includes it, and the Rust bridge rejects a write without TSL metadata.
    let auto_dim_topic = format!("pecron/{key}/auto_light_flag_as/set");
    let error = bridge.parse_command(&auto_dim_topic, "ON").unwrap_err();
    assert!(
        error
            .to_string()
            .contains("command TSL property disappeared")
    );
}

fn catalog_refs(catalog: &Value, field: &str, name: &str) -> BTreeSet<String> {
    catalog[field][name]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value.as_str().unwrap().to_owned())
        .collect()
}

fn config_topic(reference: &str, key: &str) -> String {
    let (component, entity) = reference.split_once('/').unwrap();
    format!("homeassistant/{component}/pecron_{key}/{entity}/config")
}

fn render_select_contract(template: &str, field: &str, state: &Value, multiplier: i64) -> String {
    assert!(template.contains(&format!("value_json.{field} | default(none)")));
    assert!(template.contains("{% if value is not none %}"));
    assert!(template.ends_with("{% endif %}"));
    let Some(value) = state.get(field).filter(|value| !value.is_null()) else {
        return String::new();
    };
    let number = value
        .as_i64()
        .or_else(|| value.as_str()?.parse::<i64>().ok())
        .expect("select state is an integer or numeric string");
    format!("{}%", number * multiplier)
}

#[tokio::test]
async fn select_templates_keep_options_for_missing_null_and_numeric_states() {
    let device = Device {
        device_name: "E3800LFP".into(),
        product_key: "product-SELECT".into(),
        device_key: "SELECT".into(),
        product_name: "E3800LFP".into(),
        ..Device::default()
    };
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
        .publish_discovery(&device, &catalog_tsl(true))
        .await
        .unwrap();

    let messages = publisher.0.lock().unwrap();
    let mut configs = Map::new();
    for message in messages
        .iter()
        .filter(|message| !message.payload.is_empty())
    {
        if message.topic.contains("/select/pecron_SELECT/") {
            let entity = message
                .topic
                .strip_prefix("homeassistant/select/pecron_SELECT/")
                .unwrap()
                .trim_end_matches("/config");
            configs.insert(
                entity.to_owned(),
                serde_json::from_str(&message.payload).unwrap(),
            );
        }
    }
    drop(messages);

    let power_values = [(json!("10"), "100%"), (json!(0), "0%"), (json!("5"), "50%")];
    let threshold_values = [
        (json!("100"), "100%"),
        (json!(30), "30%"),
        (json!("70"), "70%"),
    ];
    let cases = [
        (
            "ac_charging_power",
            "ac_charging_power_ios",
            10,
            power_values.as_slice(),
        ),
        (
            "ups_charge_threshold",
            "ups_start_charge_value_as",
            1,
            threshold_values.as_slice(),
        ),
    ];
    for (entity, field, multiplier, values) in cases {
        let config = configs.get(entity).expect("select is discovered");
        let template = config["value_template"].as_str().unwrap();
        let options = config["options"].as_array().unwrap();
        if entity == "ups_charge_threshold" {
            assert!(config.get("unit_of_measurement").is_none());
            assert_eq!(
                template,
                "{% set value = value_json.ups_start_charge_value_as | default(none) %}{% if value is not none %}{{ (value | int) ~ '%' }}{% endif %}"
            );
        } else {
            assert_eq!(
                template,
                "{% set value = value_json.ac_charging_power_ios | default(none) %}{% if value is not none %}{{ (value | int * 10) ~ '%' }}{% endif %}"
            );
        }
        assert_eq!(
            render_select_contract(template, field, &json!({}), multiplier),
            ""
        );
        assert_eq!(
            render_select_contract(template, field, &json!({(field): null}), multiplier),
            ""
        );
        for (value, expected) in values {
            let rendered =
                render_select_contract(template, field, &json!({(field): value}), multiplier);
            assert_eq!(rendered, *expected);
            assert!(
                options
                    .iter()
                    .any(|option| option.as_str() == Some(*expected))
            );
        }
    }
}

#[tokio::test]
async fn all_capability_discovery_matches_upstream_golden_catalog() {
    verify_catalog("all_capabilities", "E3800-CATALOG", "E3800LFP", true).await;
}

#[tokio::test]
async fn minimal_discovery_matches_upstream_golden_catalog() {
    verify_catalog("minimal", "E1500-CATALOG", "E1500LFP", false).await;
}

#[tokio::test]
async fn retained_discovery_replay_matches_upstream_catalog() {
    let catalog: Value = serde_json::from_str(include_str!("fixtures/ha_discovery/catalog.json"))
        .expect("checked-in upstream catalog fixture parses");
    let expanded = catalog_refs(&catalog, "catalogs", "all_capabilities");
    let minimal = catalog_refs(&catalog, "catalogs", "minimal");
    assert!(minimal.is_subset(&expanded));
    let added = expanded
        .difference(&minimal)
        .map(String::as_str)
        .collect::<BTreeSet<_>>();
    assert_eq!(
        added,
        BTreeSet::from([
            "select/ac_charging_power",
            "select/ups_charge_threshold",
            "sensor/battery_temp",
            "sensor/charging_plate_temp",
            "sensor/inverter_temp",
            "sensor/standby_timeout",
            "sensor/total_energy",
            "switch/eco_mode",
            "switch/touch_lock",
        ])
    );
    for (name, model, key, all_capabilities) in [
        ("all_capabilities", "E3800LFP", "E3800-CATALOG", true),
        ("minimal", "E1500LFP", "E1500-CATALOG", false),
    ] {
        let device = Device {
            device_name: model.into(),
            product_key: format!("product-{key}"),
            device_key: key.into(),
            product_name: model.into(),
            ..Device::default()
        };
        let publisher = Arc::new(RecordingPublisher::default());
        let mut bridge =
            HomeAssistantBridge::new(publisher.clone(), HomeAssistantMqttConfig::default())
                .unwrap();
        bridge
            .register_device(&device, &catalog_tsl(all_capabilities))
            .unwrap();
        let commands = bridge.command_topics(key);
        assert!(!commands.is_empty());
        assert!(commands.windows(2).all(|pair| pair[0] < pair[1]));
        let active = catalog_refs(&catalog, "catalogs", name);
        let stale = catalog_refs(&catalog, "stale", name);
        for first_pass in [true, false] {
            bridge.publish_connection_discovery().await.unwrap();
            let messages = std::mem::take(&mut *publisher.0.lock().unwrap());
            let mut by_topic: HashMap<&str, Vec<&str>> = HashMap::new();
            for message in &messages {
                assert!(message.retain && message.qos == 1);
                by_topic
                    .entry(&message.topic)
                    .or_default()
                    .push(&message.payload);
            }
            assert_eq!(by_topic.len(), active.len() + stale.len());
            for reference in &active {
                let topic = config_topic(reference, key);
                let publishes = &by_topic[topic.as_str()];
                assert_eq!(publishes.len(), if first_pass { 2 } else { 1 }, "{topic}");
                if first_pass {
                    assert_eq!(publishes[0], "", "{topic}");
                }
                let mut payload: Value = serde_json::from_str(publishes.last().unwrap()).unwrap();
                assert_eq!(
                    payload.as_object_mut().unwrap().remove("device").unwrap(),
                    expected_device(key, model)
                );
                normalize_device_key(&mut payload, key);
                assert_eq!(payload, catalog["configs"][reference]);
            }
            for reference in &stale {
                assert_eq!(by_topic[config_topic(reference, key).as_str()], [""]);
            }
            assert_eq!(bridge.command_topics(key), commands);
        }
    }
}

#[tokio::test]
async fn ha_wb12200_catalog_matches_device_metadata_and_state_only_beep() {
    let wb = Device {
        device_name: "House Battery".into(),
        product_key: "product-WB".into(),
        device_key: "WB1".into(),
        product_name: "Pecron WB12200".into(),
        ..Default::default()
    };
    let pps = Device {
        device_name: "WB Garage".into(),
        product_key: "product-PPS".into(),
        device_key: "PPS1".into(),
        product_name: "E3800LFP".into(),
        ..Default::default()
    };
    let publisher = Arc::new(RecordingPublisher::default());
    let mut bridge = HomeAssistantBridge::new(
        publisher.clone(),
        HomeAssistantMqttConfig {
            clear_discovery_on_connect: false,
            ..Default::default()
        },
    )
    .unwrap();
    bridge.publish_discovery(&wb, &[]).await.unwrap();
    let mut pps_metadata = catalog_tsl(true);
    pps_metadata.push(property("beep_voice_us", "BOOL", true, None));
    bridge.publish_discovery(&pps, &pps_metadata).await.unwrap();

    let golden = [
        (
            "sensor",
            "charging_limit_voltage",
            "Charging Limit Voltage",
            "charging_limit_voltage",
            "mdi:battery-charging-high",
            Some("voltage"),
            None,
            "diagnostic",
        ),
        (
            "sensor",
            "discharge_limit_voltage",
            "Discharge Limit Voltage",
            "discharge_limiting_voltage",
            "mdi:battery-low",
            Some("voltage"),
            None,
            "diagnostic",
        ),
        (
            "sensor",
            "charging_current_limit",
            "Charging Current Limit",
            "charging_current_limit",
            "mdi:current-dc",
            Some("current"),
            Some("A"),
            "diagnostic",
        ),
        (
            "sensor",
            "discharge_current_limit",
            "Discharge Current Limit",
            "discharge_limiting_current",
            "mdi:current-dc",
            Some("current"),
            Some("A"),
            "diagnostic",
        ),
        (
            "sensor",
            "battery_heating",
            "Battery Heating Mode",
            "battery_heating_mode",
            "mdi:radiator",
            None,
            None,
            "diagnostic",
        ),
        (
            "binary_sensor",
            "beep",
            "Beep/Voice Alert",
            "beep_voice_us",
            "mdi:volume-high",
            None,
            None,
            "diagnostic",
        ),
        (
            "sensor",
            "fault_alarm",
            "Fault Alarm",
            "FAULT_ALARM_ENUM",
            "mdi:alert-circle",
            None,
            None,
            "diagnostic",
        ),
    ];
    {
        let messages = publisher.0.lock().unwrap();
        for (component, key, name, field, icon, class, unit, category) in golden {
            let topic = format!("homeassistant/{component}/pecron_WB1/{key}/config");
            let message = messages
                .iter()
                .find(|message| message.topic == topic && !message.payload.is_empty())
                .unwrap();
            assert!(message.retain);
            let actual: Value = serde_json::from_str(&message.payload).unwrap();
            let mut expected = json!({
                "name":name,"unique_id":format!("pecron_WB1_{key}"),"icon":icon,"entity_category":category,
                "state_topic":"pecron/WB1/state","value_template":format!("{{{{ value_json.{field} }}}}"),
                "availability_mode":"all","availability":[{"topic":"pecron/bridge/availability"},{"topic":"pecron/WB1/availability"}],
                "device":{"identifiers":["pecron_WB1"],"name":"Pecron House Battery (WB1)","manufacturer":"Pecron","model":"Pecron WB12200","serial_number":"WB1"},
            });
            if let Some(class) = class {
                expected["device_class"] = json!(class);
            }
            if let Some(unit) = unit {
                expected["unit_of_measurement"] = json!(unit);
            }
            if component == "binary_sensor" {
                expected["payload_off"] = json!("OFF");
                expected["payload_on"] = json!("ON");
            }
            assert_eq!(actual, expected, "{key}");
            let pps_topic = format!("homeassistant/{component}/pecron_PPS1/{key}/config");
            assert!(
                messages
                    .iter()
                    .all(|message| message.topic != pps_topic || message.payload.is_empty())
            );
        }
        assert!(messages.iter().any(|message| message.topic
            == "homeassistant/sensor/pecron_PPS1/ac_output/config"
            && !message.payload.is_empty()));
    }
    bridge
        .publish_discovery(&wb, &[property("beep_voice_us", "BOOL", true, None)])
        .await
        .unwrap();
    for key in ["WB1", "PPS1"] {
        let beep = format!("pecron/{key}/beep/set");
        assert!(!bridge.command_topics(key).contains(&beep));
        assert!(bridge.parse_command(&beep, "ON").is_err());
    }
    bridge.publish_status(&wb, &status_for(&wb, &json!({"beep_voice_us":true,"discharge_limiting_voltage":2,"charging_current_limit":1}))).await.unwrap();
    let state = bridge.cached_state("WB1").unwrap();
    assert_eq!(state["beep_voice_us"], "ON");
    assert_eq!(state["discharge_limiting_voltage"], "11.2V");
    assert_eq!(state["charging_current_limit"], "60A");
}

#[tokio::test]
async fn ha_wb12200_beep_binary_sensor_matches_schema() {
    // Home Assistant 2026.12.2 documents this discovery topic and requires
    // state_topic for the binary sensor; the legacy switch needs a command.
    // https://www.home-assistant.io/integrations/binary_sensor.mqtt/
    // https://www.home-assistant.io/integrations/switch.mqtt/#command_topic
    let legacy = "homeassistant/switch/pecron_WB2/beep/config";
    let replacement = "homeassistant/binary_sensor/pecron_WB2/beep/config";
    let mut retained = HashMap::from([(
        legacy.to_owned(),
        String::from(r#"{"unique_id":"pecron_WB2_beep","command_topic":"pecron/WB2/beep/set"}"#),
    )]);
    let target = Device {
        device_key: "WB2".into(),
        product_key: "PK-WB2".into(),
        product_name: "WB12200".into(),
        ..Default::default()
    };
    let publisher = Arc::new(RecordingPublisher::default());
    let mut bridge =
        HomeAssistantBridge::new(publisher.clone(), HomeAssistantMqttConfig::default()).unwrap();
    bridge
        .register_device(&target, &[property("beep_voice_us", "BOOL", true, None)])
        .unwrap();

    for _ in 0..2 {
        bridge.publish_connection_discovery().await.unwrap();
        bridge.on_connected_after_discovery().await.unwrap();
        let messages = std::mem::take(&mut *publisher.0.lock().unwrap());
        let cleared = messages
            .iter()
            .position(|message| message.topic == legacy && message.payload.is_empty())
            .unwrap();
        let configured = messages
            .iter()
            .position(|message| message.topic == replacement && !message.payload.is_empty())
            .unwrap();
        assert!(cleared < configured);
        for message in messages {
            if !message.retain {
                continue;
            }
            if message.payload.is_empty() {
                retained.remove(&message.topic);
            } else {
                retained.insert(message.topic, message.payload);
            }
        }
        assert!(!retained.contains_key(legacy));
        let config: Value = serde_json::from_str(&retained[replacement]).unwrap();
        assert_eq!(config["unique_id"], "pecron_WB2_beep");
        assert_eq!(config["state_topic"], "pecron/WB2/state");
        assert_eq!(config["value_template"], "{{ value_json.beep_voice_us }}");
        assert_eq!(config["payload_on"], "ON");
        assert_eq!(config["payload_off"], "OFF");
        assert_eq!(config["availability_mode"], "all");
        assert!(
            config.get("command_topic").is_none()
                && config.get("state_on").is_none()
                && config.get("state_off").is_none()
        );
        assert!(bridge.parse_command("pecron/WB2/beep/set", "ON").is_err());
        assert!(
            !bridge
                .command_topics("WB2")
                .iter()
                .any(|topic| topic == "pecron/WB2/beep/set")
        );
    }

    for (active, expected) in [(true, "ON"), (false, "OFF")] {
        bridge
            .publish_status(
                &target,
                &status_for(&target, &json!({"beep_voice_us":active})),
            )
            .await
            .unwrap();
        let published = publisher
            .0
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|message| message.topic == "pecron/WB2/state")
            .unwrap()
            .clone();
        assert!(published.retain);
        let state: Value = serde_json::from_str(&published.payload).unwrap();
        assert_eq!(state["beep_voice_us"], expected);
    }
}

#[tokio::test]
async fn ha_readonly_ups_discovery_has_binary_sensor_without_command() {
    let device = Device {
        device_name: "E3800LFP".into(),
        product_key: "product-UPS".into(),
        device_key: "UPS".into(),
        product_name: "E3800LFP".into(),
        ..Default::default()
    };
    let publisher = Arc::new(RecordingPublisher::default());
    let mut bridge = HomeAssistantBridge::new(
        publisher.clone(),
        HomeAssistantMqttConfig {
            clear_discovery_on_connect: false,
            ..Default::default()
        },
    )
    .unwrap();
    let readonly = property("ups_status_hm", "BOOL", false, None);
    let writable = property("ups_status_hm", "BOOL", true, None);
    let sensor = "homeassistant/binary_sensor/pecron_UPS/ups/config";
    let switch = "homeassistant/switch/pecron_UPS/ups/config";
    let command = "pecron/UPS/ups/set";

    for (properties, active, stale) in [
        (std::slice::from_ref(&readonly), sensor, switch),
        (std::slice::from_ref(&writable), switch, sensor),
        (std::slice::from_ref(&readonly), sensor, switch),
    ] {
        publisher.0.lock().unwrap().clear();
        bridge.publish_discovery(&device, properties).await.unwrap();
        let messages = publisher.0.lock().unwrap();
        let removed = messages
            .iter()
            .position(|message| {
                message.topic == stale && message.retain && message.payload.is_empty()
            })
            .unwrap();
        let configured = messages
            .iter()
            .position(|message| {
                message.topic == active && message.retain && !message.payload.is_empty()
            })
            .unwrap();
        assert!(
            removed < configured,
            "remove the old component before configuring the replacement"
        );
        assert!(
            messages
                .iter()
                .all(|message| message.topic != stale || message.payload.is_empty())
        );
        let config: Value = serde_json::from_str(&messages[configured].payload).unwrap();
        assert_eq!(config["name"], "UPS Mode");
        assert_eq!(config["unique_id"], "pecron_UPS_ups");
        assert_eq!(config["icon"], "mdi:shield-battery");
        assert_eq!(config["state_topic"], "pecron/UPS/state");
        assert_eq!(config["value_template"], "{{ value_json.ups_mode }}");
        assert_eq!(config["payload_on"], "ON");
        assert_eq!(config["payload_off"], "OFF");
        assert_eq!(config["availability_mode"], "all");
        assert_eq!(
            config["availability"],
            json!([{"topic":"pecron/bridge/availability"},{"topic":"pecron/UPS/availability"}])
        );
        if active == sensor {
            assert!(config.get("command_topic").is_none());
            assert_eq!(config["entity_category"], "diagnostic");
            assert!(
                !bridge
                    .command_topics("UPS")
                    .iter()
                    .any(|topic| topic == command)
            );
            assert!(bridge.parse_command(command, "ON").is_err());
        } else {
            assert_eq!(config["command_topic"], command);
            assert_eq!(config["entity_category"], "config");
            assert!(bridge.parse_command(command, "ON").is_ok());
        }
    }

    for (value, expected) in [(true, "ON"), (false, "OFF")] {
        bridge
            .publish_status(
                &device,
                &status_for(&device, &json!({"ups_status_hm":value})),
            )
            .await
            .unwrap();
        assert_eq!(bridge.cached_state("UPS").unwrap()["ups_mode"], expected);
    }

    let contradictory = TslProperty {
        writable: true,
        ..readonly.clone()
    };
    let bad_access = TslProperty::from_api(
        &json!({"code":"ups_status_hm","dataType":"BOOL","subType":"RW_GARBAGE"}),
    )
    .unwrap();
    assert!(
        bad_access.writable,
        "the discovery guard must reject this despite the generic flag"
    );
    for malformed in [
        Vec::new(),
        vec![contradictory],
        vec![writable, readonly],
        vec![bad_access],
    ] {
        publisher.0.lock().unwrap().clear();
        bridge.publish_discovery(&device, &malformed).await.unwrap();
        assert!(bridge.parse_command(command, "ON").is_err());
        assert!(publisher.0.lock().unwrap().iter().all(|message| {
            (message.topic != sensor && message.topic != switch) || message.payload.is_empty()
        }));
    }
}

#[tokio::test]
async fn bypass_discovery_clears_legacy_switch_and_is_tsl_gated_read_only_sensor() {
    let device = Device {
        device_name: "E3800LFP".into(),
        product_key: "product-BYPASS".into(),
        device_key: "BYPASS".into(),
        product_name: "E3800LFP".into(),
        ..Device::default()
    };
    let publisher = Arc::new(RecordingPublisher::default());
    let mut bridge = HomeAssistantBridge::new(
        publisher.clone(),
        HomeAssistantMqttConfig {
            clear_discovery_on_connect: false,
            ..HomeAssistantMqttConfig::default()
        },
    )
    .unwrap();

    bridge.publish_discovery(&device, &[]).await.unwrap();
    {
        let messages = publisher.0.lock().unwrap();
        let legacy_switch = messages
            .iter()
            .find(|message| message.topic == "homeassistant/switch/pecron_BYPASS/bypass/config")
            .expect("legacy switch discovery is explicitly cleared");
        assert!(legacy_switch.payload.is_empty());
        assert!(!messages.iter().any(|message| {
            message.topic == "homeassistant/binary_sensor/pecron_BYPASS/bypass/config"
                && !message.payload.is_empty()
        }));
    }

    publisher.0.lock().unwrap().clear();
    bridge
        .publish_discovery(&device, &[property("bypass_enable", "BOOL", false, None)])
        .await
        .unwrap();
    let messages = publisher.0.lock().unwrap();
    let binary_sensor = messages
        .iter()
        .find(|message| {
            message.topic == "homeassistant/binary_sensor/pecron_BYPASS/bypass/config"
                && !message.payload.is_empty()
        })
        .expect("bypass TSL property creates a read-only binary sensor");
    let config: Value = serde_json::from_str(&binary_sensor.payload).unwrap();
    assert_eq!(config["value_template"], "{{ value_json.bypass_enable }}");
    assert_eq!(config["payload_on"], "ON");
    assert_eq!(config["payload_off"], "OFF");
    assert_eq!(config["entity_category"], "diagnostic");
    assert!(config.get("command_topic").is_none());
    assert!(messages.iter().any(|message| {
        message.topic == "homeassistant/switch/pecron_BYPASS/bypass/config"
            && message.payload.is_empty()
    }));
}

#[tokio::test]
async fn deferred_port_discovery_matches_upstream_for_all_three_ports() {
    let catalog: Value = serde_json::from_str(include_str!("fixtures/ha_discovery/catalog.json"))
        .expect("checked-in upstream catalog fixture parses");
    let (device, publisher, mut bridge) = deferred_discovery_bridge().await;
    let expected = catalog["deferred_ports"].as_object().unwrap();
    assert_eq!(expected.len(), 9);
    assert_deferred_not_discovered(&publisher, &device.device_key, expected);

    for port in ["dc5521", "gx16mf1", "gx16mf2"] {
        let raw = json!({"dc_data_input_hm": {
            format!("{port}_input_voltage"): 0,
            format!("{port}_input_current"): 0,
            format!("{port}_input_power"): 0,
        }});
        let status = status_for(&device, &raw);
        bridge.publish_status(&device, &status).await.unwrap();
        assert_deferred_discovery_configs(
            &publisher,
            &device,
            expected,
            &format!("sensor/{port}_"),
        );
        bridge.publish_status(&device, &status).await.unwrap();
        assert!(take_discovery_messages(&publisher).is_empty());
    }
}

#[tokio::test]
async fn deferred_pack_discovery_matches_upstream_for_each_attached_slot() {
    let catalog: Value = serde_json::from_str(include_str!("fixtures/ha_discovery/catalog.json"))
        .expect("checked-in upstream catalog fixture parses");
    let (device, publisher, mut bridge) = deferred_discovery_bridge().await;
    let expected = catalog["deferred_packs"].as_object().unwrap();
    assert_eq!(expected.len(), 20);
    assert_deferred_not_discovered(&publisher, &device.device_key, expected);

    for slot in 0..4 {
        let mut packs = vec![json!({"charging_pack_status": 4}); slot];
        packs.push(json!({
            "charging_pack_status": 1,
            "charging_pack_battery": 80 + slot
        }));
        let status = status_for(&device, &json!({"charging_pack_data_jdb": packs}));
        bridge.publish_status(&device, &status).await.unwrap();
        assert_deferred_discovery_configs(
            &publisher,
            &device,
            expected,
            &format!("sensor/pack_{slot}_"),
        );
        bridge.publish_status(&device, &status).await.unwrap();
        assert!(take_discovery_messages(&publisher).is_empty());
    }
}

async fn deferred_discovery_bridge() -> (
    Device,
    Arc<RecordingPublisher>,
    HomeAssistantBridge<RecordingPublisher>,
) {
    let device = Device {
        device_name: "E3800LFP".into(),
        product_key: "product-E3800-DEFERRED".into(),
        device_key: "E3800-DEFERRED".into(),
        product_name: "E3800LFP".into(),
        ..Device::default()
    };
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
        .publish_discovery(&device, &catalog_tsl(true))
        .await
        .unwrap();
    (device, publisher, bridge)
}

fn take_discovery_messages(publisher: &RecordingPublisher) -> Vec<HaMqttMessage> {
    std::mem::take(&mut *publisher.0.lock().unwrap())
        .into_iter()
        .filter(|message| message.topic.ends_with("/config"))
        .collect()
}

fn assert_deferred_not_discovered(
    publisher: &RecordingPublisher,
    key: &str,
    expected: &Map<String, Value>,
) {
    let topics: BTreeSet<_> = expected
        .keys()
        .map(|reference| config_topic(reference, key))
        .collect();
    assert!(
        take_discovery_messages(publisher)
            .iter()
            .all(|message| { message.payload.is_empty() || !topics.contains(&message.topic) })
    );
}

fn assert_deferred_discovery_configs(
    publisher: &RecordingPublisher,
    device: &Device,
    expected: &Map<String, Value>,
    prefix: &str,
) {
    let expected_configs: HashMap<_, _> = expected
        .iter()
        .filter(|(reference, _)| reference.starts_with(prefix))
        .map(|(reference, payload)| (config_topic(reference, &device.device_key), payload))
        .collect();
    let messages = take_discovery_messages(publisher);
    assert_eq!(messages.len(), expected_configs.len(), "{prefix}");
    let mut seen = BTreeSet::new();
    for message in messages {
        assert!(
            seen.insert(message.topic.clone()),
            "duplicate {}",
            message.topic
        );
        assert!(message.retain && message.qos == 1);
        let mut payload: Value = serde_json::from_str(&message.payload).unwrap();
        let info = payload.as_object_mut().unwrap().remove("device").unwrap();
        assert_eq!(
            info,
            expected_device(&device.device_key, &device.product_name),
            "{}",
            message.topic
        );
        normalize_device_key(&mut payload, &device.device_key);
        assert_eq!(
            &payload, expected_configs[&message.topic],
            "{}",
            message.topic
        );
    }
}
