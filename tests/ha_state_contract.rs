use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

use async_trait::async_trait;
use serde_json::{Map, Value, json};
use unofficial_pecron_api_rs::{
    Device, DeviceStatus, HaMqttMessage, HaMqttPublisher, HomeAssistantBridge,
    HomeAssistantMqttConfig, MonitorQuality, Result, TransportKind,
    transport::selection::{FreshTelemetryObservation, MqttStatusResync},
};

struct CaptureLogger;

impl log::Log for CaptureLogger {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        metadata.level() <= log::Level::Info && metadata.target() == "pecron"
    }

    fn log(&self, record: &log::Record<'_>) {
        if self.enabled(record.metadata()) {
            let message = record.args().to_string();
            if message.contains("PACK-LOG-") {
                CAPTURED_LOGS.lock().unwrap().push(message);
            }
        }
    }

    fn flush(&self) {}
}

static CAPTURE_LOGGER: CaptureLogger = CaptureLogger;
static CAPTURED_LOGS: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn start_log_capture() {
    log::set_logger(&CAPTURE_LOGGER).expect("no logger is installed in this integration test");
    log::set_max_level(log::LevelFilter::Info);
    CAPTURED_LOGS.lock().unwrap().clear();
}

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

struct FailOnceDiscoveryPublisher {
    messages: Mutex<Vec<HaMqttMessage>>,
    topic_fragment: &'static str,
    empty_payload: Option<bool>,
    fail_once: AtomicBool,
}

impl FailOnceDiscoveryPublisher {
    fn new(topic_fragment: &'static str, empty_payload: Option<bool>, armed: bool) -> Self {
        Self {
            messages: Mutex::new(Vec::new()),
            topic_fragment,
            empty_payload,
            fail_once: AtomicBool::new(armed),
        }
    }

    fn arm(&self) {
        self.fail_once.store(true, Ordering::Release);
    }
}

#[async_trait]
impl HaMqttPublisher for FailOnceDiscoveryPublisher {
    async fn publish(&self, message: HaMqttMessage) -> Result<()> {
        let matches_payload = self
            .empty_payload
            .is_none_or(|empty| message.payload.is_empty() == empty);
        if message.topic.contains(self.topic_fragment)
            && matches_payload
            && self.fail_once.swap(false, Ordering::AcqRel)
        {
            return Err(unofficial_pecron_api_rs::PecronError::Transport(
                "synthetic first discovery failure".into(),
            ));
        }
        self.messages.lock().unwrap().push(message);
        Ok(())
    }

    async fn publish_confirmed(&self, message: HaMqttMessage) -> Result<()> {
        self.publish(message).await
    }
}

struct SwitchablePackPublisher {
    fail_pack_configs: AtomicBool,
}

impl SwitchablePackPublisher {
    fn new() -> Self {
        Self {
            fail_pack_configs: AtomicBool::new(true),
        }
    }

    fn allow_pack_configs(&self) {
        self.fail_pack_configs.store(false, Ordering::Release);
    }
}

#[async_trait]
impl HaMqttPublisher for SwitchablePackPublisher {
    async fn publish(&self, message: HaMqttMessage) -> Result<()> {
        if self.fail_pack_configs.load(Ordering::Acquire)
            && message.topic.contains("/pack_0_")
            && message.topic.ends_with("/config")
            && !message.payload.is_empty()
        {
            return Err(unofficial_pecron_api_rs::PecronError::Transport(
                "synthetic pack discovery failure".into(),
            ));
        }
        Ok(())
    }

    async fn publish_confirmed(&self, message: HaMqttMessage) -> Result<()> {
        self.publish(message).await
    }
}

fn target_device() -> Device {
    target_device_with_key("DEV1")
}

fn target_device_with_key(key: &str) -> Device {
    Device {
        device_name: "E3800LFP".into(),
        product_key: format!("product-{key}"),
        device_key: key.into(),
        product_name: "E3800LFP".into(),
        ..Device::default()
    }
}

fn status(target: &Device, raw: &Value) -> DeviceStatus {
    status_with_telemetry(
        target,
        unofficial_pecron_api_rs::DeviceTelemetry::from_json(raw),
        None,
    )
}

fn status_with_telemetry(
    target: &Device,
    telemetry: Option<unofficial_pecron_api_rs::DeviceTelemetry>,
    source: Option<TransportKind>,
) -> DeviceStatus {
    DeviceStatus {
        device_key: target.device_key.clone(),
        device_name: target.device_name.clone(),
        product_name: target.product_name.clone(),
        model: target.product_name.clone(),
        source,
        cloud_availability: None,
        quality: MonitorQuality::Telemetry,
        observed_age_seconds: Some(0),
        telemetry,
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

fn status_with_fresh_packet(
    target: &Device,
    merged: Option<unofficial_pecron_api_rs::DeviceTelemetry>,
    source: TransportKind,
    packet: &Value,
) -> DeviceStatus {
    let mut status = status_with_telemetry(target, merged, Some(source));
    status.fresh_observations = Some(vec![FreshTelemetryObservation {
        source,
        telemetry: unofficial_pecron_api_rs::DeviceTelemetry::from_json(packet).unwrap(),
        accumulated_telemetry: None,
        mqtt_sequence: None,
        observed_at: tokio::time::Instant::now(),
        ..Default::default()
    }]);
    status
}

fn status_with_fresh_packets(
    target: &Device,
    source: TransportKind,
    packets: &[Value],
) -> DeviceStatus {
    let merged = packets
        .last()
        .and_then(unofficial_pecron_api_rs::DeviceTelemetry::from_json);
    let mut status = status_with_telemetry(target, merged, Some(source));
    status.fresh_observations = Some(
        packets
            .iter()
            .map(|packet| FreshTelemetryObservation {
                source,
                telemetry: unofficial_pecron_api_rs::DeviceTelemetry::from_json(packet).unwrap(),
                accumulated_telemetry: None,
                mqtt_sequence: None,
                observed_at: tokio::time::Instant::now(),
                ..Default::default()
            })
            .collect(),
    );
    status
}

fn last_published_state(publisher: &RecordingPublisher, device_key: &str) -> Value {
    let topic = format!("pecron/{device_key}/state");
    let messages = publisher.0.lock().unwrap();
    serde_json::from_str(
        &messages
            .iter()
            .rev()
            .find(|message| message.topic == topic)
            .expect("state publication exists")
            .payload,
    )
    .unwrap()
}

#[tokio::test]
async fn retained_state_seeds_the_first_partial_publish_after_restart() {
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
    bridge.register_device(&target, &[]).unwrap();

    assert_eq!(
        bridge.state_topics(),
        vec![("pecron/DEV1/state".into(), "DEV1".into())]
    );
    assert!(bridge.seed_retained_state(
        "DEV1",
        true,
        br#"{"device_status_hm":"Charging","temperature":32,"voltage":56.7}"#
    ));

    bridge
        .publish_status(
            &target,
            &status(&target, &json!({"battery_percentage":65,"voltage":56.9})),
        )
        .await
        .unwrap();

    let state = bridge.cached_state("DEV1").unwrap();
    assert_eq!(state["device_status_hm"], "Charging");
    assert_eq!(state["temperature"], 32);
    assert_eq!(state["voltage"], 56.9);
    assert_eq!(state["soc_percent"], 65);
    let published = last_published_state(&publisher, "DEV1");
    assert_eq!(published["device_status_hm"], "Charging");
    assert_eq!(published["temperature"], 32);
    assert_eq!(published["voltage"], 56.9);
    assert_eq!(published["soc_percent"], 65);
}

#[tokio::test]
async fn ha_decimal_rounding_filters_rounded_zero_voltage() {
    let target = target_device();
    let publisher = Arc::new(RecordingPublisher::default());
    let mut bridge = HomeAssistantBridge::new(
        publisher.clone(),
        HomeAssistantMqttConfig {
            clear_discovery_on_connect: false,
            ..Default::default()
        },
    )
    .unwrap();
    bridge
        .publish_status(&target, &status(&target, &json!({"voltage":0.04})))
        .await
        .unwrap();
    assert!(
        bridge
            .cached_state(&target.device_key)
            .unwrap()
            .get("voltage")
            .is_none()
    );

    let rounded = json!({
        "host_packet_data_jdb":{"host_packet_voltage":52.25,"host_packet_current":-2.625},
        "total_energy":1.0625,
        "ac_data_output_hm":{"ac_output_hz":52.15,"ac_output_pf":2.675,"ac_output_voltage":119.9},
        "dc_data_input_hm":{"dc5521_input_voltage":0,"dc5521_input_current":2.625,"dc5521_input_power":48.9},
        "charging_pack_data_jdb":[{
            "charging_pack_status":1,"charging_pack_voltage":52.25,"charging_pack_current":2.675,"charging_pack_temp":24.9
        }]
    });
    bridge
        .publish_status(&target, &status(&target, &rounded))
        .await
        .unwrap();
    let state = last_published_state(&publisher, &target.device_key);
    for (field, expected) in [
        ("voltage", json!(52.2)),
        ("current", json!(-2.62)),
        ("total_energy", json!(1.062)),
        ("ac_output_hz", json!(52.1)),
        ("ac_output_pf", json!(2.67)),
        ("ac_output_voltage", json!(119)),
        ("dc5521_input_voltage", json!(0.0)),
        ("dc5521_input_current", json!(2.62)),
        ("dc5521_input_power", json!(48)),
        ("pack_0_voltage", json!(52.2)),
        ("pack_0_current", json!(2.67)),
        ("pack_0_temp", json!(24)),
    ] {
        assert_eq!(state[field], expected, "{field}");
    }

    for invalid in [json!(0.04), json!(-0.1), json!("NaN"), json!("Infinity")] {
        bridge
            .publish_status(
                &target,
                &status(
                    &target,
                    &json!({"voltage":invalid,"total_energy":"Infinity"}),
                ),
            )
            .await
            .unwrap();
        let state = bridge.cached_state(&target.device_key).unwrap();
        assert_eq!(state["voltage"], 52.2);
        assert_eq!(state["total_energy"], 1.062);
    }
    bridge
        .publish_status(
            &target,
            &status(&target, &json!({"voltage":52.25000000000001})),
        )
        .await
        .unwrap();
    assert_eq!(
        bridge.cached_state(&target.device_key).unwrap()["voltage"],
        52.3
    );
}

#[tokio::test]
async fn retained_state_never_overwrites_live_fields_and_ignores_invalid_echoes() {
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
    bridge.register_device(&target, &[]).unwrap();
    bridge
        .publish_status(
            &target,
            &status(&target, &json!({"battery_percentage":70,"voltage":58.0})),
        )
        .await
        .unwrap();

    assert!(!bridge.seed_retained_state(
        "DEV1",
        false,
        br#"{"voltage":1.0,"live_echo_only":"ignored"}"#
    ));
    assert!(!bridge.seed_retained_state("DEV1", true, b"not json"));
    assert!(!bridge.seed_retained_state("DEV1", true, br#"["not","an","object"]"#));
    assert!(!bridge.seed_retained_state("UNKNOWN", true, br#"{"voltage":1.0}"#));
    assert!(bridge.seed_retained_state(
        "DEV1",
        true,
        br#"{"voltage":50.0,"temperature":31,"live_echo_only":"retained"}"#
    ));

    let state = bridge.cached_state("DEV1").unwrap();
    assert_eq!(state["voltage"], 58.0);
    assert_eq!(state["temperature"], 31);
    assert_eq!(state["live_echo_only"], "retained");
}

#[tokio::test]
async fn local_overall_packets_refresh_soc_after_cached_cloud_host_packet() {
    // Upstream `ha_state.py::publish_state` receives one packet shape at a
    // time: a cloud host packet followed by local-TCP overall packets. Rust's
    // coordinator can merge the local overall packet into cached cloud
    // telemetry, leaving the older host shape in the raw map. The selected
    // local source marks the top-level battery reading as the current SOC.
    // This matches upstream issue #104 and
    // `test_overall_packets_update_soc_after_host_packet`.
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
    let cloud_host = unofficial_pecron_api_rs::DeviceTelemetry::from_json(&json!({
        "battery_percentage": 35,
        "host_packet_data_jdb": {
            "host_packet_voltage": 13.1,
            "host_packet_electric_percentage": 35
        }
    }))
    .unwrap();
    bridge
        .publish_status(
            &target,
            &status_with_telemetry(
                &target,
                Some(cloud_host.clone()),
                Some(TransportKind::CloudMqtt),
            ),
        )
        .await
        .unwrap();
    assert_eq!(bridge.cached_state("DEV1").unwrap()["soc_percent"], 35);
    assert_eq!(bridge.cached_state("DEV1").unwrap()["host_percent"], 35);
    assert_eq!(last_published_state(&publisher, "DEV1")["soc_percent"], 35);

    let mut cached = cloud_host;
    for (percent, expected) in [(30, 30), (23, 23)] {
        // The local frame is the upstream overall shape and contains no host
        // packet. Merge it with the older cloud observation exactly as the
        // transport coordinator does, preserving host_percent as cached data.
        let local_overall = unofficial_pecron_api_rs::DeviceTelemetry::from_json(&json!({
            "battery_percentage": percent,
            "total_output_power": 38
        }))
        .unwrap();
        cached = cached.merge_partial(&local_overall);
        bridge
            .publish_status(
                &target,
                &status_with_fresh_packet(
                    &target,
                    Some(cached.clone()),
                    TransportKind::Wifi,
                    &json!({"battery_percentage": percent, "total_output_power": 38}),
                ),
            )
            .await
            .unwrap();

        let state = bridge.cached_state("DEV1").unwrap();
        assert_eq!(state["soc_percent"], expected);
        assert_eq!(state["host_percent"], 35);
        let published = last_published_state(&publisher, "DEV1");
        assert_eq!(published["soc_percent"], expected);
        assert_eq!(published["host_percent"], 35);
    }

    let later_host = unofficial_pecron_api_rs::DeviceTelemetry::from_json(&json!({
        "battery_percentage": 28,
        "host_packet_data_jdb": {
            "host_packet_voltage": 13.1,
            "host_packet_electric_percentage": 28
        }
    }))
    .unwrap();
    cached = cached.merge_partial(&later_host);
    bridge
        .publish_status(
            &target,
            &status_with_fresh_packet(
                &target,
                Some(cached),
                TransportKind::CloudMqtt,
                &json!({
                    "battery_percentage": 28,
                    "host_packet_data_jdb": {
                        "host_packet_voltage": 13.1,
                        "host_packet_electric_percentage": 28
                    }
                }),
            ),
        )
        .await
        .unwrap();
    let state = bridge.cached_state("DEV1").unwrap();
    assert_eq!(state["soc_percent"], 28);
    assert_eq!(state["host_percent"], 28);
    let published = last_published_state(&publisher, "DEV1");
    assert_eq!(published["soc_percent"], 28);
    assert_eq!(published["host_percent"], 28);
}

#[tokio::test]
async fn expansion_pack_soc_stays_independent_from_later_host_packets() {
    // Upstream `test_overall_packets_update_soc_after_host_packet` covers the
    // no-pack E500LFP case; this companion pins the documented pack behavior:
    // an explicit overall SOC remains canonical after host_percent changes.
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
    let host = unofficial_pecron_api_rs::DeviceTelemetry::from_json(&json!({
        "battery_percentage": 35,
        "host_packet_data_jdb": {
            "host_packet_voltage": 13.1,
            "host_packet_electric_percentage": 35
        },
        "charging_pack_data_jdb": [
            {"charging_pack_status": 3, "charging_pack_battery": 80},
            {"charging_pack_status": 4}
        ]
    }))
    .unwrap();
    bridge
        .publish_status(
            &target,
            &status_with_telemetry(&target, Some(host.clone()), Some(TransportKind::CloudMqtt)),
        )
        .await
        .unwrap();

    let local_overall = unofficial_pecron_api_rs::DeviceTelemetry::from_json(&json!({
        "battery_percentage": 30,
        "total_output_power": 38
    }))
    .unwrap();
    let merged = host.merge_partial(&local_overall);
    bridge
        .publish_status(
            &target,
            &status_with_fresh_packet(
                &target,
                Some(merged.clone()),
                TransportKind::Wifi,
                &json!({"battery_percentage": 30, "total_output_power": 38}),
            ),
        )
        .await
        .unwrap();
    assert_eq!(bridge.cached_state("DEV1").unwrap()["soc_percent"], 30);
    assert_eq!(bridge.cached_state("DEV1").unwrap()["host_percent"], 35);
    let published = last_published_state(&publisher, "DEV1");
    assert_eq!(published["soc_percent"], 30);
    assert_eq!(published["host_percent"], 35);

    let later_host = unofficial_pecron_api_rs::DeviceTelemetry::from_json(&json!({
        "battery_percentage": 32,
        "host_packet_data_jdb": {
            "host_packet_voltage": 13.1,
            "host_packet_electric_percentage": 32
        },
        "charging_pack_data_jdb": [
            {"charging_pack_status": 3, "charging_pack_battery": 80},
            {"charging_pack_status": 4}
        ]
    }))
    .unwrap();
    let merged = merged.merge_partial(&later_host);
    bridge
        .publish_status(
            &target,
            &status_with_fresh_packet(
                &target,
                Some(merged),
                TransportKind::CloudMqtt,
                &json!({
                    "battery_percentage": 32,
                    "host_packet_data_jdb": {
                        "host_packet_voltage": 13.1,
                        "host_packet_electric_percentage": 32
                    },
                    "charging_pack_data_jdb": [
                        {"charging_pack_status": 3, "charging_pack_battery": 80},
                        {"charging_pack_status": 4}
                    ]
                }),
            ),
        )
        .await
        .unwrap();
    let state = bridge.cached_state("DEV1").unwrap();
    assert_eq!(state["soc_percent"], 30);
    assert_eq!(state["host_percent"], 32);
    let published = last_published_state(&publisher, "DEV1");
    assert_eq!(published["soc_percent"], 30);
    assert_eq!(published["host_percent"], 32);
}

fn normalized_state(bridge: &HomeAssistantBridge<RecordingPublisher>, device_key: &str) -> Value {
    let mut state = Value::Object(bridge.cached_state(device_key).unwrap().clone());
    let object = state.as_object_mut().unwrap();
    object.remove("quality");
    object.remove("source");
    object.remove("observed_age_seconds");
    state
}

async fn state_after_host_packet(host_packet: Value) -> (Value, Value) {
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

    // The overall packet seeds the cached shutdown state.  The following
    // host-shaped packet deliberately omits device_status_hm, as in
    // pecron-monitor/tests/unit/test_device_status_inference.py.
    bridge
        .publish_status(
            &target,
            &status(
                &target,
                &json!({
                    "device_status_hm": 0,
                    "total_input_power": 0,
                    "total_output_power": 0,
                    "ac_data_output_hm": {"ac_output_power": 0},
                    "dc_data_output_hm": {"dc_output_power": 0}
                }),
            ),
        )
        .await
        .unwrap();
    publisher.0.lock().unwrap().clear();

    bridge
        .publish_status(&target, &status(&target, &host_packet))
        .await
        .unwrap();
    let cached = Value::Object(bridge.cached_state(&target.device_key).unwrap().clone());
    let published = publisher
        .0
        .lock()
        .unwrap()
        .iter()
        .rev()
        .find(|message| message.topic == "pecron/DEV1/state")
        .map(|message| serde_json::from_str(&message.payload).unwrap())
        .expect("host packet publishes a state payload");
    (cached, published)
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
async fn pack_status_never_supplies_battery_in_ha_state() {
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

    let cases = [
        (
            json!({"charging_pack_status": 88, "charging_pack_battery": 0}),
            "88",
            0,
        ),
        (json!({"charging_pack_status": 88}), "88", 0),
        (
            json!({"charging_pack_status": 88, "charging_pack_battery": 87}),
            "88",
            87,
        ),
        (
            json!({"charging_pack_status": 3, "charging_pack_battery": 0}),
            "Balanced Charging",
            0,
        ),
    ];
    for (pack, expected_status, expected_battery) in cases {
        let raw = json!({"charging_pack_data_jdb": [pack]});
        bridge
            .publish_status(&target, &status(&target, &raw))
            .await
            .unwrap();
        let state = bridge.cached_state("DEV1").unwrap();
        assert_eq!(state["pack_0_status"], expected_status);
        assert_eq!(state["pack_0_battery"], expected_battery);
    }

    let disconnected = json!({"charging_pack_data_jdb": [{
        "charging_pack_status": 4,
        "charging_pack_battery": 99
    }]});
    bridge
        .publish_status(&target, &status(&target, &disconnected))
        .await
        .unwrap();
    let state = bridge.cached_state("DEV1").unwrap();
    assert!(state["pack_0_status"].is_null());
    assert!(state["pack_0_battery"].is_null());
}

#[tokio::test]
async fn charging_pack_decimal_strings_match_upstream_in_ha_state() {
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

    // ha_state.py uses int(float(value)) independently for these two fields.
    // Unknown status codes are retained as their code string while battery
    // percentages remain sourced only from charging_pack_battery.
    for (status_value, battery_value, expected_status, expected_battery) in [
        ("5.0", "87.0", "5", 87),
        ("5.9", "87.9", "5", 87),
        (" ５.0 ", "8_7.0", "5", 87),
    ] {
        let raw = json!({
            "charging_pack_data_jdb": [{
                "charging_pack_status": status_value,
                "charging_pack_battery": battery_value
            }]
        });
        bridge
            .publish_status(&target, &status(&target, &raw))
            .await
            .unwrap();
        let state = bridge.cached_state(&target.device_key).unwrap();
        assert_eq!(state["pack_0_status"], expected_status);
        assert_eq!(state["pack_0_battery"], expected_battery);
    }

    // The upstream HA publisher leaves an existing battery value untouched
    // when a present raw value cannot be converted, while a missing field
    // defaults to zero (covered by pack_status_never_supplies_battery...).
    let malformed = json!({
        "charging_pack_data_jdb": [{
            "charging_pack_status": "5.0",
            "charging_pack_battery": "not-a-number"
        }]
    });
    bridge
        .publish_status(&target, &status(&target, &malformed))
        .await
        .unwrap();
    let state = bridge.cached_state(&target.device_key).unwrap();
    assert_eq!(state["pack_0_status"], "5");
    assert_eq!(state["pack_0_battery"], 87);

    // A finite but out-of-range float must be rejected rather than saturating
    // to i64::MAX; invalid present battery data preserves the previous value.
    let out_of_range_battery = json!({
        "charging_pack_data_jdb": [{
            "charging_pack_status": "5.0",
            "charging_pack_battery": "1e100"
        }]
    });
    bridge
        .publish_status(&target, &status(&target, &out_of_range_battery))
        .await
        .unwrap();
    let state = bridge.cached_state(&target.device_key).unwrap();
    assert_eq!(state["pack_0_status"], "5");
    assert_eq!(state["pack_0_battery"], 87);

    // A missing value uses the upstream default of zero, even after a prior
    // positive battery reading in the same pack slot.
    let missing_battery = json!({
        "charging_pack_data_jdb": [{"charging_pack_status": "5.0"}]
    });
    bridge
        .publish_status(&target, &status(&target, &missing_battery))
        .await
        .unwrap();
    let state = bridge.cached_state(&target.device_key).unwrap();
    assert_eq!(state["pack_0_status"], "5");
    assert_eq!(state["pack_0_battery"], 0);

    // An out-of-range status is not accepted as a connected pack.
    let out_of_range_status = json!({
        "charging_pack_data_jdb": [{
            "charging_pack_status": "9223372036854775808.0",
            "charging_pack_battery": "91.0"
        }]
    });
    bridge
        .publish_status(&target, &status(&target, &out_of_range_status))
        .await
        .unwrap();
    let state = bridge.cached_state(&target.device_key).unwrap();
    assert!(state["pack_0_status"].is_null());
    assert!(state["pack_0_battery"].is_null());
}

#[tokio::test]
async fn ha_connected_pack_omitted_measurements_default_to_zero() {
    let target = target_device();
    let publisher = Arc::new(RecordingPublisher::default());
    let mut bridge = HomeAssistantBridge::new(
        publisher.clone(),
        HomeAssistantMqttConfig {
            clear_discovery_on_connect: false,
            ..Default::default()
        },
    )
    .unwrap();
    let slot_zero = json!({"charging_pack_status":1,"charging_pack_battery":85,"charging_pack_voltage":52.3,"charging_pack_current":1.25,"charging_pack_temp":24});
    let slot_one = json!({"charging_pack_status":1,"charging_pack_battery":63,"charging_pack_voltage":51.2,"charging_pack_current":1.5,"charging_pack_temp":23});
    let previous = json!({"charging_pack_data_jdb":[slot_zero.clone(), slot_one]});
    let managed = |delta: Option<Value>| {
        let mut status = status(&target, &previous);
        status.fresh_observations = Some(
            delta
                .into_iter()
                .map(|delta| FreshTelemetryObservation {
                    source: TransportKind::CloudMqtt,
                    telemetry: unofficial_pecron_api_rs::DeviceTelemetry::from_json(&delta)
                        .unwrap(),
                    ..Default::default()
                })
                .collect(),
        );
        status
    };
    bridge
        .publish_status(&target, &managed(Some(previous.clone())))
        .await
        .unwrap();
    let before = last_published_state(&publisher, &target.device_key);

    let omitted =
        json!({"charging_pack_data_jdb":[{"charging_pack_status":1,"charging_pack_battery":85}]});
    bridge
        .publish_status(&target, &managed(Some(omitted)))
        .await
        .unwrap();
    let cleared = last_published_state(&publisher, &target.device_key);
    assert_eq!(cleared["pack_0_voltage"], 0.0);
    assert_eq!(cleared["pack_0_current"], 0.0);
    assert_eq!(cleared["pack_0_temp"], 0);
    for field in [
        "pack_1_status",
        "pack_1_voltage",
        "pack_1_current",
        "pack_1_temp",
    ] {
        assert_eq!(cleared[field], before[field], "{field}");
    }

    bridge
        .publish_status(
            &target,
            &managed(Some(json!({"charging_pack_data_jdb":[slot_zero]}))),
        )
        .await
        .unwrap();
    let invalid = json!({"charging_pack_data_jdb":[{
        "charging_pack_status":1,"charging_pack_battery":85,"charging_pack_voltage":null,"charging_pack_current":"invalid","charging_pack_temp":[]
    }]});
    bridge
        .publish_status(&target, &managed(Some(invalid)))
        .await
        .unwrap();
    let mut cached_only = managed(None);
    cached_only.telemetry = unofficial_pecron_api_rs::DeviceTelemetry::from_json(
        &json!({"charging_pack_data_jdb":[{"charging_pack_status":1}]}),
    );
    bridge.publish_status(&target, &cached_only).await.unwrap();
    let unchanged = last_published_state(&publisher, &target.device_key);
    for field in [
        "pack_0_voltage",
        "pack_0_current",
        "pack_0_temp",
        "pack_1_voltage",
        "pack_1_current",
        "pack_1_temp",
    ] {
        assert_eq!(unchanged[field], before[field], "{field}");
    }

    bridge
        .publish_status(
            &target,
            &managed(Some(
                json!({"charging_pack_data_jdb":[{"charging_pack_status":4}]}),
            )),
        )
        .await
        .unwrap();
    let detached = last_published_state(&publisher, &target.device_key);
    for field in [
        "pack_0_voltage",
        "pack_0_current",
        "pack_0_temp",
        "pack_0_status",
    ] {
        assert!(detached[field].is_null(), "{field}");
    }
    assert_eq!(detached["pack_1_voltage"], before["pack_1_voltage"]);
}

#[tokio::test]
async fn expansion_pack_state_preserves_slots_and_derives_presence_like_upstream() {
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
    bridge.publish_discovery(&target, &[]).await.unwrap();
    assert!(publisher.0.lock().unwrap().iter().all(|message| {
        message.payload.is_empty() || !message.topic.contains("/sensor/pecron_DEV1/pack_")
    }));

    let empty_slots = json!({
        "charging_pack_data_jdb": [
            {"charging_pack_status": 4},
            {"charging_pack_status": 4},
            {"charging_pack_status": 4},
            {"charging_pack_status": 4}
        ]
    });
    bridge
        .publish_status(&target, &status(&target, &empty_slots))
        .await
        .unwrap();
    assert_eq!(
        bridge.cached_state(&target.device_key).unwrap()["add_bat_status_hm"],
        "OFF"
    );
    assert!(publisher.0.lock().unwrap().iter().all(|message| {
        message.payload.is_empty() || !message.topic.contains("/sensor/pecron_DEV1/pack_")
    }));

    // The leading null is physical slot 0, not an item to compact away.
    // Upstream enumerates the source list and skips malformed entries in place.
    let attached = json!({
        "charging_pack_data_jdb": [
            null,
            {"charging_pack_status": 1, "charging_pack_battery": 88}
        ]
    });
    bridge
        .publish_status(
            &target,
            &status_with_fresh_packet(
                &target,
                unofficial_pecron_api_rs::DeviceTelemetry::from_json(&attached),
                TransportKind::Wifi,
                &attached,
            ),
        )
        .await
        .unwrap();
    let state = bridge.cached_state(&target.device_key).unwrap();
    assert!(state["pack_0_status"].is_null());
    assert_eq!(state["pack_1_status"], "Cascade Charging");
    assert_eq!(state["pack_1_battery"], 88);
    assert_eq!(state["add_bat_status_hm"], "ON");

    let pack_configs = || {
        publisher
            .0
            .lock()
            .unwrap()
            .iter()
            .filter(|message| {
                message.topic.ends_with("/config")
                    && message.topic.contains("/sensor/pecron_DEV1/pack_")
                    && !message.payload.is_empty()
            })
            .map(|message| message.topic.clone())
            .collect::<Vec<_>>()
    };
    let first_configs = pack_configs();
    assert_eq!(first_configs.len(), 5);
    assert!(first_configs.iter().all(|topic| topic.contains("/pack_1_")));

    // Repeated attached telemetry is idempotent; a later disconnect clears
    // state but retains the already-registered entity configs.
    bridge
        .publish_status(&target, &status(&target, &attached))
        .await
        .unwrap();
    let disconnected = json!({
        "charging_pack_data_jdb": [
            {"charging_pack_status": 4},
            {"charging_pack_status": 4}
        ]
    });
    bridge
        .publish_status(&target, &status(&target, &disconnected))
        .await
        .unwrap();
    let state = bridge.cached_state(&target.device_key).unwrap();
    assert!(state["pack_1_status"].is_null());
    assert!(state["pack_1_battery"].is_null());
    assert_eq!(state["add_bat_status_hm"], "OFF");
    assert_eq!(pack_configs(), first_configs);

    // Explicit source flag takes precedence over the slot-derived value.
    let explicit_off = json!({
        "add_bat_status_hm": false,
        "charging_pack_data_jdb": [
            {"charging_pack_status": 4},
            {"charging_pack_status": 1, "charging_pack_battery": 90}
        ]
    });
    bridge
        .publish_status(&target, &status(&target, &explicit_off))
        .await
        .unwrap();
    let state = bridge.cached_state(&target.device_key).unwrap();
    assert_eq!(state["add_bat_status_hm"], "OFF");
    assert_eq!(state["pack_1_battery"], 90);
    assert_eq!(pack_configs(), first_configs);
}

#[tokio::test]
async fn expansion_pack_presence_follows_packet_order_and_replays_failed_discovery() {
    let target = target_device();
    let publisher = Arc::new(FailOnceDiscoveryPublisher::new("/pack_", Some(false), true));
    let mut bridge = HomeAssistantBridge::new(
        publisher.clone(),
        HomeAssistantMqttConfig {
            clear_discovery_on_connect: false,
            ..HomeAssistantMqttConfig::default()
        },
    )
    .unwrap();
    bridge.publish_discovery(&target, &[]).await.unwrap();

    // Match upstream's per-packet state updates: a later attached-slot packet
    // without an explicit host flag overrides an earlier explicit OFF.
    let explicit_off = json!({"add_bat_status_hm": false});
    let attached = json!({
        "charging_pack_data_jdb": [
            {"charging_pack_status": 1, "charging_pack_battery": 88},
            {"charging_pack_status": 1, "charging_pack_battery": 87}
        ]
    });
    let attach_batch = [explicit_off, attached.clone()];
    assert!(
        bridge
            .publish_status(
                &target,
                &status_with_fresh_packets(&target, TransportKind::Wifi, &attach_batch),
            )
            .await
            .is_err()
    );
    assert_eq!(
        bridge.cached_state(&target.device_key).unwrap()["add_bat_status_hm"],
        "ON"
    );

    // A later status retries the partial slot set without requiring a broker
    // reconnect or another pack packet.
    let power_only = json!({"total_output_power": 15});
    bridge
        .publish_status(
            &target,
            &status_with_fresh_packet(
                &target,
                unofficial_pecron_api_rs::DeviceTelemetry::from_json(&power_only),
                TransportKind::Wifi,
                &power_only,
            ),
        )
        .await
        .unwrap();

    // The first config publish failed. Every observed slot must already be in
    // the replay registry so reconnect can publish both complete 5-entity
    // sets even though no new pack packet arrives.
    let pack_config_count = || {
        publisher
            .messages
            .lock()
            .unwrap()
            .iter()
            .filter(|message| {
                message.topic.ends_with("/config")
                    && message.topic.contains("/pack_")
                    && !message.payload.is_empty()
            })
            .count()
    };
    assert_eq!(pack_config_count(), 10);
    bridge.on_connected().await.unwrap();
    assert_eq!(pack_config_count(), 20);

    // A newer detach packet without a host flag overrides an earlier ON and
    // does not remove discovery registrations; a second reconnect replays them.
    let explicit_on = json!({"add_bat_status_hm": true});
    let detached = json!({
        "charging_pack_data_jdb": [
            {"charging_pack_status": 4},
            {"charging_pack_status": 4}
        ]
    });
    let detach_batch = [explicit_on, detached];
    bridge
        .publish_status(
            &target,
            &status_with_fresh_packets(&target, TransportKind::Wifi, &detach_batch),
        )
        .await
        .unwrap();
    assert_eq!(
        bridge.cached_state(&target.device_key).unwrap()["add_bat_status_hm"],
        "OFF"
    );
    bridge.on_connected().await.unwrap();
    assert_eq!(pack_config_count(), 30);
}

#[tokio::test]
async fn pack_slots_are_recorded_before_a_deferred_port_publish_can_fail() {
    let target = target_device();
    let publisher = Arc::new(FailOnceDiscoveryPublisher::new(
        "/gx16mf1_input_power",
        Some(false),
        false,
    ));
    let mut bridge = HomeAssistantBridge::new(
        publisher.clone(),
        HomeAssistantMqttConfig {
            clear_discovery_on_connect: false,
            ..HomeAssistantMqttConfig::default()
        },
    )
    .unwrap();
    bridge.publish_discovery(&target, &[]).await.unwrap();

    // This one monitor cycle observes both optional port entities and two
    // attached pack slots. The first deferred port config then fails.
    publisher.arm();
    let packet = json!({
        "dc_data_input_hm": {"gx16mf1_input_power": 41},
        "charging_pack_data_jdb": [
            {"charging_pack_status": 1, "charging_pack_battery": 88},
            {"charging_pack_status": 1, "charging_pack_battery": 87}
        ]
    });
    let result = bridge
        .publish_status(
            &target,
            &status_with_fresh_packet(
                &target,
                unofficial_pecron_api_rs::DeviceTelemetry::from_json(&packet),
                TransportKind::Wifi,
                &packet,
            ),
        )
        .await;
    assert!(
        result.is_err(),
        "published topics: {:?}",
        publisher
            .messages
            .lock()
            .unwrap()
            .iter()
            .map(|message| message.topic.clone())
            .collect::<Vec<_>>()
    );
    assert_eq!(
        bridge.cached_state(&target.device_key).unwrap()["add_bat_status_hm"],
        "ON"
    );
    let pack_configs = publisher
        .messages
        .lock()
        .unwrap()
        .iter()
        .filter(|message| {
            message.topic.ends_with("/config")
                && message.topic.contains("/pack_")
                && !message.payload.is_empty()
        })
        .count();
    assert_eq!(pack_configs, 10);
}

#[tokio::test]
async fn pack_discovery_logs_only_after_first_successful_registration() {
    start_log_capture();
    let attached = json!({
        "charging_pack_data_jdb": [
            {"charging_pack_status": 1, "charging_pack_battery": 88}
        ]
    });

    // Deferred path: a persistent broker failure must not produce a success
    // log; the first later complete publication logs once.
    let target = target_device_with_key("PACK-LOG-DEFERRED");
    let publisher = Arc::new(SwitchablePackPublisher::new());
    let mut bridge = HomeAssistantBridge::new(
        publisher.clone(),
        HomeAssistantMqttConfig {
            clear_discovery_on_connect: false,
            ..HomeAssistantMqttConfig::default()
        },
    )
    .unwrap();
    bridge.publish_discovery(&target, &[]).await.unwrap();
    assert!(
        bridge
            .publish_status(&target, &status(&target, &attached))
            .await
            .is_err()
    );
    let failed_logs = CAPTURED_LOGS
        .lock()
        .unwrap()
        .iter()
        .filter(|message| message.contains(&target.device_key))
        .cloned()
        .collect::<Vec<_>>();
    assert!(
        failed_logs.is_empty(),
        "unexpected logs after failed registration: {failed_logs:?}"
    );

    publisher.allow_pack_configs();
    bridge
        .publish_status(&target, &status(&target, &attached))
        .await
        .unwrap();
    let expected_deferred =
        "Registered HA discovery for expansion pack slot 0 on PACK-LOG-DEFERRED";
    let logs_for = |key: &str| {
        CAPTURED_LOGS
            .lock()
            .unwrap()
            .iter()
            .filter(|message| message.contains(key))
            .cloned()
            .collect::<Vec<_>>()
    };
    assert_eq!(logs_for(&target.device_key), [expected_deferred]);

    bridge
        .publish_status(&target, &status(&target, &attached))
        .await
        .unwrap();
    assert_eq!(logs_for(&target.device_key), [expected_deferred]);

    // Full-discovery retry path: a failed initial registration emits nothing;
    // a later full successful discovery logs once and reconnect replay does
    // not report the already-registered slot again.
    let retry_target = target_device_with_key("PACK-LOG-DISCOVERY");
    let retry_publisher = Arc::new(SwitchablePackPublisher::new());
    let mut retry_bridge = HomeAssistantBridge::new(
        retry_publisher.clone(),
        HomeAssistantMqttConfig {
            clear_discovery_on_connect: false,
            ..HomeAssistantMqttConfig::default()
        },
    )
    .unwrap();
    assert!(
        retry_bridge
            .publish_status(&retry_target, &status(&retry_target, &attached))
            .await
            .is_err()
    );
    assert!(logs_for(&retry_target.device_key).is_empty());

    retry_publisher.allow_pack_configs();
    retry_bridge
        .publish_status(&retry_target, &status(&retry_target, &attached))
        .await
        .unwrap();
    let expected_retry = "Registered HA discovery for expansion pack slot 0 on PACK-LOG-DISCOVERY";
    assert_eq!(logs_for(&retry_target.device_key), [expected_retry]);

    retry_bridge.on_disconnected();
    retry_bridge.on_connected().await.unwrap();
    assert_eq!(logs_for(&retry_target.device_key), [expected_retry]);
}

#[tokio::test]
async fn initial_pack_slots_survive_a_failed_reconnect_cleanup() {
    let target = target_device();
    let publisher = Arc::new(FailOnceDiscoveryPublisher::new("/pack_", Some(true), true));
    let mut bridge = HomeAssistantBridge::new(
        publisher.clone(),
        HomeAssistantMqttConfig {
            clear_discovery_on_connect: true,
            ..HomeAssistantMqttConfig::default()
        },
    )
    .unwrap();
    let attached = json!({
        "charging_pack_data_jdb": [
            {"charging_pack_status": 4},
            {"charging_pack_status": 1, "charging_pack_battery": 88}
        ]
    });

    // The first status auto-registers an unknown device. One cleanup tombstone
    // fails, but the pack slot was saved before cleanup awaited the publisher.
    assert!(
        bridge
            .publish_status(
                &target,
                &status_with_fresh_packet(
                    &target,
                    unofficial_pecron_api_rs::DeviceTelemetry::from_json(&attached),
                    TransportKind::Wifi,
                    &attached,
                ),
            )
            .await
            .is_err()
    );
    assert_eq!(
        bridge.cached_state(&target.device_key).unwrap()["pack_1_battery"],
        88
    );
    assert_eq!(
        publisher
            .messages
            .lock()
            .unwrap()
            .iter()
            .filter(|message| {
                message.topic.ends_with("/config")
                    && message.topic.contains("/pack_1_")
                    && !message.payload.is_empty()
            })
            .count(),
        0,
        "active pack configs must wait until every initial cleanup tombstone succeeds"
    );

    // Ordinary telemetry retries the still-pending initial discovery, even
    // though this packet carries no expansion-pack fields.
    let power_only = json!({"total_output_power": 17});
    bridge
        .publish_status(
            &target,
            &status_with_fresh_packet(
                &target,
                unofficial_pecron_api_rs::DeviceTelemetry::from_json(&power_only),
                TransportKind::Wifi,
                &power_only,
            ),
        )
        .await
        .unwrap();

    bridge.on_connected().await.unwrap();
    let pack_configs = publisher
        .messages
        .lock()
        .unwrap()
        .iter()
        .filter(|message| {
            message.topic.ends_with("/config")
                && message.topic.contains("/pack_1_")
                && !message.payload.is_empty()
        })
        .count();
    // The direct status retry publishes the active discovery once, then the
    // accepted reconnect replays it once more. No configs leak from the
    // earlier failed cleanup attempt.
    assert_eq!(pack_configs, 10);
}

#[tokio::test]
async fn failed_reconnect_discovery_retry_preserves_saved_tsl_controls() {
    let target = target_device();
    let publisher = Arc::new(FailOnceDiscoveryPublisher::new(
        "/switch/pecron_DEV1/ac/config",
        Some(false),
        false,
    ));
    let mut bridge = HomeAssistantBridge::new(
        publisher.clone(),
        HomeAssistantMqttConfig {
            clear_discovery_on_connect: true,
            ..HomeAssistantMqttConfig::default()
        },
    )
    .unwrap();
    let tsl = [unofficial_pecron_api_rs::TslProperty {
        datapoint_id: None,
        code: "ac_switch_hm".into(),
        name: "AC Output".into(),
        data_type: "BOOL".into(),
        sub_type: "RW".into(),
        writable: true,
        specs: None,
        enum_values: Vec::new(),
        int_spec: None,
    }];
    bridge.publish_discovery(&target, &tsl).await.unwrap();

    // A reconnect's active config replay fails after the device was registered
    // with writable control metadata. A later power-only status must retry
    // with that TSL without clearing the active entity first.
    publisher.arm();
    assert!(bridge.on_connected().await.is_err());
    publisher.messages.lock().unwrap().clear();
    let power_only = json!({"total_output_power": 12});
    bridge
        .publish_status(
            &target,
            &status_with_fresh_packet(
                &target,
                unofficial_pecron_api_rs::DeviceTelemetry::from_json(&power_only),
                TransportKind::Wifi,
                &power_only,
            ),
        )
        .await
        .unwrap();

    let messages = publisher.messages.lock().unwrap();
    let control_config = messages
        .iter()
        .find(|message| {
            message.topic == "homeassistant/switch/pecron_DEV1/ac/config"
                && !message.payload.is_empty()
        })
        .expect("the writable TSL-gated control remains discovered after retry");
    let config: Value = serde_json::from_str(&control_config.payload).unwrap();
    assert!(config.get("command_topic").is_some());
}

#[tokio::test]
async fn mqtt_resync_invalidates_soc_and_pack_state_until_new_fields_arrive() {
    use unofficial_pecron_api_rs::transport::selection::MqttStatusResync;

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

    let initial = json!({
        "host_packet_data_jdb": {"host_packet_electric_percentage": 60},
        "charging_pack_data_jdb": [{
            "charging_pack_status": 1,
            "charging_pack_battery": 88
        }],
        "add_bat_status_hm": 1
    });
    bridge
        .publish_status(&target, &status(&target, &initial))
        .await
        .unwrap();
    let previous = bridge.cached_state(&target.device_key).unwrap();
    assert_eq!(previous["soc_percent"], 60);
    assert_eq!(previous["host_percent"], 60);
    assert_eq!(previous["pack_0_status"], "Cascade Charging");
    assert_eq!(previous["pack_0_battery"], 88);

    // The cache has a newer accumulated view, but it cannot prove which
    // host/pack transitions were among the skipped deltas. Keep power
    // telemetry readable while invalidating those stateful fields.
    let resynchronized = json!({
        "host_packet_data_jdb": {"host_packet_electric_percentage": 72},
        "charging_pack_data_jdb": [{"charging_pack_status": 4}],
        "add_bat_status_hm": 0,
        "total_output_power": 200
    });
    let mut resync_status = status_with_telemetry(
        &target,
        Some(unofficial_pecron_api_rs::DeviceTelemetry::from_json(&resynchronized).unwrap()),
        Some(TransportKind::CloudMqtt),
    );
    resync_status.fresh_observations = Some(Vec::new());
    resync_status.mqtt_resync = Some(MqttStatusResync {
        skipped_packets: 2,
        sequence: None,
    });
    let resync_status: DeviceStatus =
        serde_json::from_value(serde_json::to_value(&resync_status).unwrap()).unwrap();
    assert_eq!(resync_status.fresh_observations.as_ref().unwrap().len(), 0);
    assert_eq!(
        resync_status.mqtt_resync,
        Some(MqttStatusResync {
            skipped_packets: 2,
            sequence: None,
        })
    );
    bridge
        .publish_status(&target, &resync_status)
        .await
        .unwrap();
    let state = bridge.cached_state(&target.device_key).unwrap();
    assert_eq!(state["total_output_power"], 200);
    for field in [
        "soc_percent",
        "host_percent",
        "add_bat_status_hm",
        "pack_0_status",
        "pack_0_battery",
        "pack_0_voltage",
    ] {
        assert!(
            state[field].is_null(),
            "{field} must be unknown after resync"
        );
    }

    // A later power-only delta cannot reanimate SOC or the detached pack from
    // stale accumulated fields; a new host/pack delta is needed.
    let power_delta = json!({"total_output_power": 180});
    let mut accumulated_after_power = resynchronized.clone();
    accumulated_after_power["total_output_power"] = json!(180);
    let mut next_status = status_with_telemetry(
        &target,
        Some(
            unofficial_pecron_api_rs::DeviceTelemetry::from_json(&accumulated_after_power).unwrap(),
        ),
        Some(TransportKind::CloudMqtt),
    );
    next_status.fresh_observations = Some(vec![FreshTelemetryObservation {
        source: TransportKind::CloudMqtt,
        telemetry: unofficial_pecron_api_rs::DeviceTelemetry::from_json(&power_delta).unwrap(),
        accumulated_telemetry: Some(
            unofficial_pecron_api_rs::DeviceTelemetry::from_json(&accumulated_after_power).unwrap(),
        ),
        mqtt_sequence: None,
        observed_at: tokio::time::Instant::now(),
        ..Default::default()
    }]);
    let next_status: DeviceStatus =
        serde_json::from_value(serde_json::to_value(&next_status).unwrap()).unwrap();
    assert_eq!(next_status.fresh_observations.as_ref().unwrap().len(), 1);
    bridge.publish_status(&target, &next_status).await.unwrap();
    let state = bridge.cached_state(&target.device_key).unwrap();
    assert_eq!(state["total_output_power"], 180);
    for field in [
        "soc_percent",
        "host_percent",
        "add_bat_status_hm",
        "pack_0_status",
        "pack_0_battery",
    ] {
        assert!(state[field].is_null(), "{field} must remain unknown");
    }

    // A separately fresh local packet in the same cycle is authoritative and
    // may repopulate the fields even while MQTT reports that its own cursor
    // resynchronized.
    let local_packet = json!({
        "host_packet_data_jdb": {"host_packet_electric_percentage": 74},
        "charging_pack_data_jdb": [{
            "charging_pack_status": 1,
            "charging_pack_battery": 90
        }]
    });
    let mut mixed_status = status_with_telemetry(
        &target,
        Some(unofficial_pecron_api_rs::DeviceTelemetry::from_json(&resynchronized).unwrap()),
        Some(TransportKind::Ble),
    );
    mixed_status.mqtt_resync = Some(MqttStatusResync {
        skipped_packets: 1,
        sequence: None,
    });
    mixed_status.fresh_observations = Some(vec![FreshTelemetryObservation {
        source: TransportKind::Ble,
        telemetry: unofficial_pecron_api_rs::DeviceTelemetry::from_json(&local_packet).unwrap(),
        accumulated_telemetry: None,
        mqtt_sequence: None,
        observed_at: tokio::time::Instant::now(),
        ..Default::default()
    }]);
    bridge.publish_status(&target, &mixed_status).await.unwrap();
    let state = bridge.cached_state(&target.device_key).unwrap();
    assert_eq!(state["soc_percent"], 74);
    assert_eq!(state["host_percent"], 74);
    assert_eq!(state["pack_0_status"], "Cascade Charging");
    assert_eq!(state["pack_0_battery"], 90);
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

#[tokio::test]
async fn ha_managed_power_totals_follow_packet_provenance() {
    let target = target_device();
    let mut bridge = HomeAssistantBridge::new(
        Arc::new(RecordingPublisher::default()),
        HomeAssistantMqttConfig {
            clear_discovery_on_connect: false,
            ..Default::default()
        },
    )
    .unwrap();
    let packet = |raw: Value, alert_only| FreshTelemetryObservation {
        source: TransportKind::Wifi,
        telemetry: unofficial_pecron_api_rs::DeviceTelemetry::from_json(&raw).unwrap(),
        alert_only,
        ..Default::default()
    };
    let totals = |bridge: &HomeAssistantBridge<RecordingPublisher>| {
        let state = bridge.cached_state(&target.device_key).unwrap();
        (
            state["total_input_power"].as_i64().unwrap(),
            state["total_output_power"].as_i64().unwrap(),
        )
    };
    let old = json!({
        "total_input_power":160,"total_output_power":220,
        "ac_input_power":120,"dc_input_power":12,"ac_output_power":175,"dc_output_power":15
    });
    let mut initial = status(&target, &old);
    initial.fresh_observations = Some(vec![packet(old.clone(), false)]);
    bridge.publish_status(&target, &initial).await.unwrap();
    assert_eq!(totals(&bridge), (160, 220));

    let zero = json!({
        "host_packet_data_jdb":{"host_packet_voltage":52.0},
        "total_input_power":0,"total_output_power":0,
        "ac_input_power":0,"dc_input_power":0,"ac_output_power":0,"dc_output_power":0
    });
    let mut disconnected_components = status(&target, &old);
    disconnected_components.fresh_observations = Some(vec![packet(zero.clone(), false)]);
    bridge
        .publish_status(&target, &disconnected_components)
        .await
        .unwrap();
    assert_eq!(
        totals(&bridge),
        (0, 0),
        "host zeros aggregate even with retained merged totals"
    );

    let mut fresh_totals = status(&target, &old);
    fresh_totals.fresh_observations = Some(vec![packet(
        json!({
            "total_input_power":72,"total_output_power":83,
            "ac_input_power":30,"dc_input_power":10,"ac_output_power":25,"dc_output_power":5
        }),
        false,
    )]);
    bridge.publish_status(&target, &fresh_totals).await.unwrap();
    assert_eq!(totals(&bridge), (72, 83));

    let mut replay = status(&target, &old);
    replay.fresh_observations = Some(Vec::new());
    bridge.publish_status(&target, &replay).await.unwrap();
    replay.fresh_observations = Some(vec![packet(old.clone(), true)]);
    bridge.publish_status(&target, &replay).await.unwrap();
    replay.quality = MonitorQuality::Stale;
    replay.fresh_observations = Some(vec![packet(old.clone(), false)]);
    bridge.publish_status(&target, &replay).await.unwrap();
    assert_eq!(totals(&bridge), (72, 83));

    let mut attached = status(&target, &old);
    attached.fresh_observations = Some(vec![
        packet(
            json!({
                "charging_pack_data_jdb": [{"charging_pack_status":1}],
                "total_input_power":380,"total_output_power":500
            }),
            false,
        ),
        packet(zero.clone(), false),
    ]);
    bridge.publish_status(&target, &attached).await.unwrap();
    assert_eq!(
        totals(&bridge),
        (380, 500),
        "a pack-equipped station preserves known totals through component updates"
    );

    let mut detached = status(&target, &old);
    detached.fresh_observations = Some(vec![
        packet(
            json!({"charging_pack_data_jdb":[{"charging_pack_status":4}]}),
            false,
        ),
        packet(zero, false),
    ]);
    bridge.publish_status(&target, &detached).await.unwrap();
    assert_eq!(totals(&bridge), (0, 0));

    let mut recovered = target_device();
    recovered.device_key = "RESYNC-POWER".into();
    let mut bootstrap = status(
        &recovered,
        &json!({"ac_input_power":900,"total_output_power":8}),
    );
    bootstrap.fresh_observations = None;
    bridge.publish_status(&recovered, &bootstrap).await.unwrap();
    let mut resync = status(
        &recovered,
        &json!({"ac_input_power":100,"dc_input_power":20,"ac_output_power":80,"dc_output_power":10}),
    );
    resync.fresh_observations = Some(Vec::new());
    resync.mqtt_resync = Some(MqttStatusResync {
        skipped_packets: 2,
        sequence: None,
    });
    bridge.publish_status(&recovered, &resync).await.unwrap();
    let recovered_state = bridge.cached_state(&recovered.device_key).unwrap();
    assert_eq!(
        recovered_state["total_input_power"], 120,
        "unknown total seeds from the matching resync components"
    );
    assert_eq!(
        recovered_state["ac_input_power"], 900,
        "known input component is preserved"
    );
    assert_eq!(
        recovered_state["total_output_power"], 8,
        "known total is preserved"
    );
}

#[tokio::test]
async fn cached_shutdown_status_is_recomputed_on_host_packets() {
    // Mirrors the upstream device-status inference matrix: host packets may
    // omit device_status_hm, so a cached Shut Down label must be revised from
    // the power fields on every packet.  Charging wins passthrough; otherwise
    // the larger AC/DC output selects the discharge label.
    let cases = [
        (
            json!({
                "host_packet_data_jdb": {"host_packet_voltage": 52.0},
                "total_input_power": 89,
                "total_output_power": 233,
                "ac_data_output_hm": {"ac_output_power": 232},
                "dc_data_output_hm": {"dc_output_power": 1}
            }),
            "Charging",
        ),
        (
            json!({
                "host_packet_data_jdb": {"host_packet_voltage": 52.0},
                "total_input_power": 0,
                "total_output_power": 200,
                "ac_data_output_hm": {"ac_output_power": 200},
                "dc_data_output_hm": {"dc_output_power": 0}
            }),
            "AC Discharge",
        ),
        (
            json!({
                "host_packet_data_jdb": {"host_packet_voltage": 52.0},
                "total_input_power": 0,
                "total_output_power": 100,
                "ac_data_output_hm": {"ac_output_power": 30},
                "dc_data_output_hm": {"dc_output_power": 70}
            }),
            "DC Discharge",
        ),
        (
            json!({
                "host_packet_data_jdb": {"host_packet_voltage": 52.0},
                "total_input_power": 0,
                "total_output_power": 0,
                "ac_data_output_hm": {"ac_output_power": 0},
                "dc_data_output_hm": {"dc_output_power": 0}
            }),
            "Shut Down",
        ),
    ];

    for (host_packet, expected) in cases {
        let (cached, published) = state_after_host_packet(host_packet).await;
        assert_eq!(cached["device_status_hm"], expected);
        assert_eq!(published["device_status_hm"], expected);
    }
}

#[tokio::test]
async fn component_only_power_updates_status_on_the_following_packet_like_upstream() {
    // pecron-monitor infers status before its later AC/DC-to-total fallback.
    // The first component-only packet therefore updates total_input_power but
    // still publishes the cached label; the next packet sees that total and
    // publishes Charging. This pins the upstream order rather than Rust's old
    // same-packet aggregate shortcut.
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
        .publish_status(
            &target,
            &status(
                &target,
                &json!({
                    "device_status_hm": 0,
                    "total_input_power": 0,
                    "total_output_power": 0
                }),
            ),
        )
        .await
        .unwrap();

    let component_only_host_packet = json!({
        "host_packet_data_jdb": {"host_packet_voltage": 52.0},
        "ac_data_input_hm": {"ac_input_power": 20},
        "dc_data_input_hm": {"dc_input_power": 0}
    });
    bridge
        .publish_status(&target, &status(&target, &component_only_host_packet))
        .await
        .unwrap();
    let first = bridge.cached_state(&target.device_key).unwrap().clone();
    assert_eq!(first["total_input_power"], 20);
    assert_eq!(first["device_status_hm"], "Shut Down");
    let first_published = publisher
        .0
        .lock()
        .unwrap()
        .iter()
        .rev()
        .find(|message| message.topic == "pecron/DEV1/state")
        .map(|message| serde_json::from_str::<Value>(&message.payload).unwrap())
        .unwrap();
    assert_eq!(first_published["device_status_hm"], "Shut Down");

    bridge
        .publish_status(&target, &status(&target, &component_only_host_packet))
        .await
        .unwrap();
    let second = bridge.cached_state(&target.device_key).unwrap();
    assert_eq!(second["total_input_power"], 20);
    assert_eq!(second["device_status_hm"], "Charging");
    let second_published = publisher
        .0
        .lock()
        .unwrap()
        .iter()
        .rev()
        .find(|message| message.topic == "pecron/DEV1/state")
        .map(|message| serde_json::from_str::<Value>(&message.payload).unwrap())
        .unwrap();
    assert_eq!(second_published["device_status_hm"], "Charging");
}

#[tokio::test]
async fn explicit_status_update_remains_authoritative_after_host_inference() {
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
        .publish_status(
            &target,
            &status(
                &target,
                &json!({
                    "device_status_hm": 0,
                    "total_input_power": 0,
                    "total_output_power": 0
                }),
            ),
        )
        .await
        .unwrap();
    bridge
        .publish_status(
            &target,
            &status(
                &target,
                &json!({
                    "host_packet_data_jdb": {"host_packet_voltage": 52.0},
                    "total_input_power": 100,
                    "total_output_power": 50,
                    "ac_data_output_hm": {"ac_output_power": 50},
                    "dc_data_output_hm": {"dc_output_power": 0}
                }),
            ),
        )
        .await
        .unwrap();
    assert_eq!(
        bridge.cached_state(&target.device_key).unwrap()["device_status_hm"],
        "Charging"
    );

    // A real overall status is applied before inference; the cached power is
    // intentionally still active, but the explicit Standby label wins.
    bridge
        .publish_status(
            &target,
            &status(
                &target,
                &json!({
                    "device_status_hm": 4,
                    "total_input_power": 100,
                    "total_output_power": 50,
                    "ac_data_output_hm": {"ac_output_power": 50},
                    "dc_data_output_hm": {"dc_output_power": 0}
                }),
            ),
        )
        .await
        .unwrap();
    let cached = bridge.cached_state(&target.device_key).unwrap();
    assert_eq!(cached["device_status_hm"], "Standby");
    let published = publisher
        .0
        .lock()
        .unwrap()
        .iter()
        .rev()
        .find(|message| message.topic == "pecron/DEV1/state")
        .map(|message| serde_json::from_str::<Value>(&message.payload).unwrap())
        .expect("explicit status publishes a state payload");
    assert_eq!(published["device_status_hm"], "Standby");
}

#[tokio::test]
async fn settings_labels_decode_raw_enums_and_preserve_select_indices() {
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
    let raw = json!({
        "device_standy_times_as": "4.0",
        "machine_screen_light_as": 4,
        "ac_output_voltage_io": "2.0",
        "ac_output_frequency_io": "1",
        "noastime_io": 2,
        "ac_charging_power_ios": "10",
        "ups_start_charge_value_as": 100
    });
    bridge
        .publish_status(&target, &status(&target, &raw))
        .await
        .unwrap();
    let state = bridge.cached_state(&target.device_key).unwrap();
    assert_eq!(state["device_standy_times_as"], "Always On");
    assert_eq!(state["machine_screen_light_as"], "100%");
    assert_eq!(state["ac_output_voltage_io"], "120V");
    assert_eq!(state["ac_output_frequency_io"], "60Hz");
    assert_eq!(state["noastime_io"], "2 Hours");
    assert_eq!(state["ac_charging_power_ios"], "10");
    assert_eq!(state["ups_start_charge_value_as"], 100);

    let malformed = json!({
        "ac_output_frequency_io": "99",
        "noastime_io": "unknown",
        "device_standy_times_as": "99.0",
        "machine_screen_light_as": [1, "x", "\u{0008}\u{000c}\0"],
        "ac_output_voltage_io": {"raw": "x"}
    });
    bridge
        .publish_status(&target, &status(&target, &malformed))
        .await
        .unwrap();
    let state = bridge.cached_state(&target.device_key).unwrap();
    assert_eq!(state["ac_output_frequency_io"], "99");
    assert_eq!(state["noastime_io"], "unknown");
    assert_eq!(state["device_standy_times_as"], "99.0");
    assert_eq!(
        state["machine_screen_light_as"],
        "[1, 'x', '\\x08\\x0c\\x00']"
    );
    assert_eq!(state["ac_output_voltage_io"], "{'raw': 'x'}");

    bridge
        .publish_status(
            &target,
            &status(&target, &json!({"ac_output_voltage_io": false})),
        )
        .await
        .unwrap();
    assert_eq!(
        bridge.cached_state(&target.device_key).unwrap()["ac_output_voltage_io"],
        "100V"
    );

    bridge
        .publish_status(
            &target,
            &status(&target, &json!({"ac_output_frequency_io": true})),
        )
        .await
        .unwrap();
    assert_eq!(
        bridge.cached_state(&target.device_key).unwrap()["ac_output_frequency_io"],
        "60Hz"
    );
}
