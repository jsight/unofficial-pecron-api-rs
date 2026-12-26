mod support;

use std::{path::Path, time::Duration};

use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};
use unofficial_pecron_api_rs::DeviceTelemetry;
use unofficial_pecron_api_rs::protocol::{
    build_read_request, build_write_bool, build_write_enum, parse_unstuffed_packet,
};

// The registry intentionally contains only sanitized real device captures.
// Synthetic parser fixtures below never count as hardware/model coverage.
const REAL_MQTT_CAPTURE_REGISTRY: &[(&str, &str)] = &[];
const EXPECTED_CAPTURE_MODELS: &[&str] = &["E1500LFP", "E300LFP", "E3800LFP", "WB12200"];
// Exact raw paths from upstream constants.py::SENSOR_FIELDS. Keep this list
// separate from Rust's broader SENSOR_FIELD_MAPPINGS so alias extensions do
// not inflate the upstream real-capture coverage report.
const UPSTREAM_SENSOR_CAPTURE_FIELDS: &[(&str, &[&[&str]])] = &[
    (
        "battery_percent",
        &[
            &["host_packet_data_jdb", "host_packet_electric_percentage"],
            &["battery_percentage"],
        ],
    ),
    (
        "voltage",
        &[&["host_packet_data_jdb", "host_packet_voltage"]],
    ),
    (
        "temperature",
        &[
            &["host_packet_data_jdb", "host_packet_temp"],
            &["battery_temp"],
        ],
    ),
    ("battery_temp", &[&["battery_temp"]]),
    ("charging_plate_temp", &[&["charging_plate_temp"]]),
    ("inverter_temp", &[&["inverter_temp"]]),
    (
        "charge_status",
        &[&["host_packet_data_jdb", "host_packet_status"]],
    ),
    ("ac_charging_power", &[&["ac_charging_power_ios"]]),
    ("total_input_power", &[&["total_input_power"]]),
    ("total_output_power", &[&["total_output_power"]]),
    ("remain_time", &[&["remain_time"]]),
    ("remain_charging_time", &[&["remain_charging_time"]]),
    ("ac_output_voltage_setting", &[&["ac_output_voltage_io"]]),
    ("ac_output_hz_setting", &[&["ac_output_frequency_io"]]),
    (
        "ac_output_power",
        &[&["ac_data_output_hm", "ac_output_power"]],
    ),
    (
        "ac_output_voltage",
        &[&["ac_data_output_hm", "ac_output_voltage"]],
    ),
    (
        "dc_output_power",
        &[&["dc_data_output_hm", "dc_output_power"]],
    ),
    (
        "ac_input_power",
        &[
            &["ac_data_input_hm", "ac_input_power"],
            &["ac_data_input_hm", "ac_power"],
        ],
    ),
    ("dc_input_power", &[&["dc_data_input_hm", "dc_input_power"]]),
    (
        "dc5521_input_voltage",
        &[&["dc_data_input_hm", "dc5521_input_voltage"]],
    ),
    (
        "dc5521_input_current",
        &[&["dc_data_input_hm", "dc5521_input_current"]],
    ),
    (
        "dc5521_input_power",
        &[&["dc_data_input_hm", "dc5521_input_power"]],
    ),
    (
        "gx16mf1_input_voltage",
        &[&["dc_data_input_hm", "gx16mf1_input_voltage"]],
    ),
    (
        "gx16mf1_input_current",
        &[&["dc_data_input_hm", "gx16mf1_input_current"]],
    ),
    (
        "gx16mf1_input_power",
        &[&["dc_data_input_hm", "gx16mf1_input_power"]],
    ),
    (
        "gx16mf2_input_voltage",
        &[&["dc_data_input_hm", "gx16mf2_input_voltage"]],
    ),
    (
        "gx16mf2_input_current",
        &[&["dc_data_input_hm", "gx16mf2_input_current"]],
    ),
    (
        "gx16mf2_input_power",
        &[&["dc_data_input_hm", "gx16mf2_input_power"]],
    ),
    ("ac_output_hz", &[&["ac_data_output_hm", "ac_output_hz"]]),
    ("ac_output_pf", &[&["ac_data_output_hm", "ac_output_pf"]]),
    (
        "ac_switch",
        &[
            &["ac_switch_hm"],
            &["host_packet_data_jdb", "host_packet_ac_switch"],
            &["host_packet_data_jdb", "ac_switch"],
        ],
    ),
    (
        "dc_switch",
        &[
            &["dc_switch_hm"],
            &["host_packet_data_jdb", "host_packet_dc_switch"],
            &["host_packet_data_jdb", "dc_switch"],
        ],
    ),
    (
        "ups_mode",
        &[
            &["ups_status_hm"],
            &["host_packet_data_jdb", "host_packet_ups_status"],
            &["host_packet_data_jdb", "ups_status"],
        ],
    ),
    ("device_status_hm", &[&["device_status_hm"]]),
    ("add_bat_status_hm", &[&["add_bat_status_hm"]]),
    ("battery_heating_mode", &[&["battery_heating_mode"]]),
    ("charging_limit_voltage", &[&["charging_limit_voltage"]]),
    (
        "discharge_limiting_voltage",
        &[&["discharge_limiting_voltage"]],
    ),
    ("charging_current_limit", &[&["charging_current_limit"]]),
    (
        "discharge_limiting_current",
        &[&["discharge_limiting_current"]],
    ),
    (
        "current",
        &[&["host_packet_data_jdb", "host_packet_current"]],
    ),
];

#[tokio::test]
async fn mock_http_server_captures_request_and_returns_scripted_json() {
    let (address, server) = support::mock_http_once(200, r#"{"code":200,"data":[]}"#)
        .await
        .unwrap();
    let response = reqwest::get(format!("http://{address}/probe"))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let request = server.await.unwrap().unwrap();
    assert!(String::from_utf8_lossy(&request).contains("GET /probe HTTP/1.1"));
    let parsed: Value = serde_json::from_str(&response).unwrap();
    assert_eq!(parsed["code"], 200);
}

#[tokio::test]
async fn fake_tcp_peer_transfers_bytes_without_a_device() {
    let (address, server) = support::fake_tcp_peer(b"reply".to_vec()).await.unwrap();
    let mut client = TcpStream::connect(address).await.unwrap();
    client.write_all(b"request").await.unwrap();
    let mut response = Vec::new();
    client.read_to_end(&mut response).await.unwrap();
    assert_eq!(response, b"reply");
    assert_eq!(server.await.unwrap().unwrap(), b"request");
}

#[tokio::test]
async fn ble_mqtt_clock_temp_config_and_fixtures_are_deterministic() {
    let mut ble = support::FakeBleGatt::default();
    ble.enable_indications();
    ble.write(0x0012, &[0xaa, 0xaa]);
    ble.push_indication(&[0xbb]);
    assert!(ble.indication_enabled);
    assert_eq!(ble.writes, vec![(0x0012, vec![0xaa, 0xaa])]);
    assert_eq!(ble.indications, vec![vec![0xbb]]);

    let broker = support::SimulatedMqttBroker::default();
    let mut subscriber = broker.subscribe();
    broker.publish(
        "pecron/device/state",
        br#"{"battery_percentage":88}"#.to_vec(),
    );
    let (topic, payload) = subscriber.recv().await.unwrap();
    assert_eq!(topic, "pecron/device/state");
    assert_eq!(
        serde_json::from_slice::<Value>(&payload).unwrap()["battery_percentage"],
        88
    );

    let clock = support::FakeClock::default();
    clock.advance(Duration::from_secs(5));
    assert_eq!(clock.now(), Duration::from_secs(5));

    let config = support::TempConfigDir::new().unwrap();
    assert!(config.path().is_dir());

    let e300: Value = serde_json::from_slice(
        &support::load_fixture("mqtt_payloads/e300_synthetic.json").unwrap(),
    )
    .unwrap();
    assert_eq!(e300["battery_percentage"], 88);
    let status_frame = support::load_fixture("ttlv_packets/status_request_synthetic.hex").unwrap();
    assert_eq!(
        String::from_utf8(status_frame).unwrap().trim(),
        "aaaa00051200010011"
    );
    let status_frame = hex::decode(
        String::from_utf8(
            support::load_fixture("ttlv_packets/status_request_synthetic.hex").unwrap(),
        )
        .unwrap()
        .trim(),
    )
    .unwrap();
    assert_eq!(status_frame, build_read_request(1).unwrap());
    // This exercises the comparison helper with the synthetic vector only;
    // it does not count as a real-device capture.
    assert_status_request_matches_frame(&status_frame);

    let write_bool = hex::decode(
        String::from_utf8(support::load_fixture("ttlv_packets/write_bool_on.hex").unwrap())
            .unwrap()
            .trim(),
    )
    .unwrap();
    assert_eq!(write_bool, build_write_bool(1, 40, true).unwrap());
    let write_enum = hex::decode(
        String::from_utf8(support::load_fixture("ttlv_packets/write_enum.hex").unwrap())
            .unwrap()
            .trim(),
    )
    .unwrap();
    assert_eq!(write_enum, build_write_enum(1, 45, 3).unwrap());
}

#[test]
fn capture_loader_accepts_raw_and_single_device_wrappers_and_rejects_bad_json() {
    let synthetic = support::load_fixture("mqtt_payloads/e1500_synthetic.json").unwrap();
    let raw = normalize_capture_json(std::str::from_utf8(&synthetic).unwrap()).unwrap();
    let wrapped =
        normalize_capture_json(&json!({"ACD9296AD469": raw.clone()}).to_string()).unwrap();
    assert_eq!(wrapped, raw);
    assert_eq!(
        DeviceTelemetry::from_json(&raw).unwrap().battery_percentage,
        Some(73)
    );
    assert_eq!(normalize_capture_json("{}").unwrap(), json!({}));
    assert!(normalize_capture_json("{not valid json").is_err());
    assert!(normalize_capture_json("[]").unwrap().as_object().is_none());
}

#[test]
fn real_capture_registry_reports_per_sensor_missing_model_coverage() {
    if REAL_MQTT_CAPTURE_REGISTRY.is_empty() {
        println!(
            "SKIP real MQTT capture assertions: no sanitized model captures are registered; synthetic fixtures are not counted as real captures."
        );
        println!("Sensor coverage across expected real-capture models:");
        for (sensor, _) in UPSTREAM_SENSOR_CAPTURE_FIELDS {
            let missing = EXPECTED_CAPTURE_MODELS
                .iter()
                .map(|model| format!("{model}=MISSING_CAPTURE"))
                .collect::<Vec<_>>()
                .join(" ");
            println!("{sensor}: {missing}");
        }
        return;
    }

    let fixture_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("mqtt_payloads");
    let mut registered = std::collections::HashMap::new();
    for (model, filename) in REAL_MQTT_CAPTURE_REGISTRY {
        let contents = std::fs::read_to_string(fixture_root.join(filename)).unwrap();
        let payload = normalize_capture_json(&contents).unwrap();
        let coverage = capture_coverage_row(model, &payload)
            .unwrap_or_else(|error| panic!("{model}: {error}"));
        println!("{coverage}");
        assert!(registered.insert(*model, payload).is_none());
    }
    for model in EXPECTED_CAPTURE_MODELS {
        if !registered.contains_key(*model) {
            let missing = UPSTREAM_SENSOR_CAPTURE_FIELDS
                .iter()
                .map(|(sensor, _)| format!("{sensor}=MISSING_CAPTURE"))
                .collect::<Vec<_>>()
                .join(" ");
            println!("{model}: {missing}");
        }
    }
}

#[test]
fn extra_capture_models_are_validated_and_use_raw_upstream_paths() {
    let payload = json!({
        "battery_percentage": 50,
        "voltage": 49.6,
        "ac_output_power": 42,
        "host_packet_data_jdb": {"host_packet_voltage": 53.2}
    });
    let row = capture_coverage_row("E999EXTRA", &payload).unwrap();
    assert!(row.starts_with("E999EXTRA: "));
    assert!(row.contains("battery_percent=ok"));
    assert!(row.contains("voltage=ok"));
    assert!(row.contains("ac_output_power=--"));

    // Rust accepts the numeric string as raw JSON, but upstream's battery
    // range assertion compares it directly and raises TypeError. Reject it
    // here even though it lies within the numeric range after parsing.
    let malformed = json!({"battery_percentage": "50.5"});
    assert!(capture_coverage_row("E999EXTRA", &malformed).is_err());
}

#[test]
fn capture_contract_enforces_battery_and_optional_sensor_ranges() {
    let at_bounds = DeviceTelemetry::from_json(&json!({
        "battery_percentage": 0,
        "host_packet_data_jdb": {"host_packet_voltage": 5, "host_packet_temp": -20}
    }))
    .unwrap();
    let lower_bounds = json!({
        "battery_percentage": 0,
        "host_packet_data_jdb": {"host_packet_voltage": 5, "host_packet_temp": -20}
    });
    assert_eq!(at_bounds.battery_percentage, Some(0));
    assert_eq!(at_bounds.voltage, Some(5.0));
    assert_eq!(at_bounds.temperature, Some(-20.0));
    assert!(capture_coverage_row("lower bounds", &lower_bounds).is_ok());

    let upper_bounds = json!({
        "battery_percentage": 100,
        "host_packet_data_jdb": {"host_packet_voltage": 80, "host_packet_temp": 80}
    });
    let at_upper_bounds = DeviceTelemetry::from_json(&upper_bounds).unwrap();
    assert_eq!(at_upper_bounds.battery_percentage, Some(100));
    assert_eq!(at_upper_bounds.voltage, Some(80.0));
    assert_eq!(at_upper_bounds.temperature, Some(80.0));
    assert!(capture_coverage_row("upper bounds", &upper_bounds).is_ok());

    for battery in [-1, 101] {
        let payload = json!({"battery_percentage": battery});
        let telemetry = DeviceTelemetry::from_json(&payload).unwrap();
        assert_eq!(telemetry.battery_percentage, Some(battery));
        assert!(capture_validation_error(&payload).is_some());
    }
    for voltage in [0.0, 4.9, 80.1] {
        let payload = json!({
            "battery_percentage": 50,
            "host_packet_data_jdb": {"host_packet_voltage": voltage}
        });
        let telemetry = DeviceTelemetry::from_json(&payload).unwrap();
        if voltage == 0.0 {
            assert_eq!(telemetry.voltage, None);
        }
        assert!(capture_validation_error(&payload).is_some());
    }
    for temperature in [-20.1, 80.1] {
        let payload = json!({
            "battery_percentage": 50,
            "battery_temp": temperature
        });
        let telemetry = DeviceTelemetry::from_json(&payload).unwrap();
        assert!(telemetry.temperature.is_some());
        assert!(capture_validation_error(&payload).is_some());
    }

    // Voltage and temperature are optional in a real capture; battery is not.
    let optional_payload = json!({"battery_percentage": 50});
    let optional_absent = DeviceTelemetry::from_json(&optional_payload).unwrap();
    assert_eq!(optional_absent.voltage, None);
    assert_eq!(optional_absent.temperature, None);
    assert!(capture_coverage_row("optional sensors absent", &optional_payload).is_ok());
    let no_battery_payload = json!({"voltage": 52.0});
    let battery_absent = DeviceTelemetry::from_json(&no_battery_payload).unwrap();
    assert_eq!(battery_absent.battery_percentage, None);
    assert!(capture_validation_error(&no_battery_payload).is_some());
    assert!(capture_validation_error(&json!({})).is_some());
}

#[test]
fn optional_real_status_request_capture_is_visibly_skipped_or_fully_compared() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("ttlv_packets")
        .join("status_request.hex");
    if !path.exists() {
        println!(
            "SKIP real TTLV capture comparison: {}; no captured vector is present, so no capture parity is claimed.",
            path.display()
        );
        return;
    }

    let encoded = std::fs::read_to_string(&path).unwrap();
    let captured = decode_capture_hex(&encoded).unwrap();
    assert_status_request_matches_frame(&captured);
}

#[test]
fn status_request_golden_accepts_upstream_whitespace_and_packet_ids_containing_escape_bytes() {
    let frame = build_read_request(0xaa55).unwrap();
    let encoded = hex::encode(&frame);
    let spaced = encoded
        .as_bytes()
        .chunks(2)
        .map(|pair| std::str::from_utf8(pair).unwrap())
        .collect::<Vec<_>>()
        .join(" ");
    let decoded = decode_capture_hex(&spaced).unwrap();
    assert_eq!(decoded, frame);
    assert_status_request_matches_frame(&decoded);
}

fn assert_status_request_matches_frame(captured: &[u8]) {
    // The upstream golden fixture is an unstuffed application frame. Use the
    // unstuffed parser so valid packet bytes AA 55 are not mistaken for a
    // transport escape sequence.
    let expected = parse_unstuffed_packet(captured).unwrap();
    let generated = build_read_request(expected.packet_id).unwrap();
    let actual = parse_unstuffed_packet(&generated).unwrap();
    assert_eq!(&captured[..2], &[0xaa, 0xaa], "frame magic");
    assert_eq!(actual.packet_id, expected.packet_id, "packet ID");
    assert_eq!(actual.command, expected.command, "command");
    assert_eq!(actual.payload, expected.payload, "complete frame payload");
    assert_eq!(generated, captured, "complete TTLV frame and checksum");
}

fn decode_capture_hex(contents: &str) -> Result<Vec<u8>, hex::FromHexError> {
    let compact = contents
        .chars()
        .filter(|character| !character.is_ascii_whitespace())
        .collect::<String>();
    hex::decode(compact)
}

fn normalize_capture_json(contents: &str) -> Result<Value, serde_json::Error> {
    let data: Value = serde_json::from_str(contents)?;
    let wrapped = data
        .as_object()
        .filter(|object| object.len() == 1)
        .and_then(|object| object.values().next())
        .and_then(Value::as_object);
    if let Some(wrapped) = wrapped {
        return Ok(Value::Object(wrapped.clone()));
    }
    Ok(data)
}

fn capture_validation_error(payload: &Value) -> Option<String> {
    let Some(battery) = raw_sensor_value(payload, "battery_percent") else {
        return Some("required battery percentage is missing".to_owned());
    };
    let Some(battery) = battery.as_f64() else {
        return Some("required battery percentage is not numeric".to_owned());
    };
    if !(0.0..=100.0).contains(&battery) {
        return Some(format!("battery percentage {battery} is outside 0..=100"));
    }
    if let Some(voltage) = raw_sensor_value(payload, "voltage") {
        let Some(voltage) = value_as_f64(voltage) else {
            return Some("voltage is not numeric".to_owned());
        };
        if !(5.0..=80.0).contains(&voltage) {
            return Some("voltage is outside 5..=80 V".to_owned());
        }
    }
    if let Some(temperature) = raw_sensor_value(payload, "temperature") {
        let Some(temperature) = value_as_f64(temperature) else {
            return Some("temperature is not numeric".to_owned());
        };
        if !(-20.0..=80.0).contains(&temperature) {
            return Some("temperature is outside -20..=80 C".to_owned());
        }
    }
    None
}

fn raw_sensor_value<'a>(payload: &'a Value, name: &str) -> Option<&'a Value> {
    let (_, paths) = UPSTREAM_SENSOR_CAPTURE_FIELDS
        .iter()
        .find(|(sensor, _)| *sensor == name)?;
    paths.iter().find_map(|path| {
        path.iter()
            .try_fold(payload, |value, key| value.as_object()?.get(*key))
            .filter(|value| !value.is_null())
    })
}

fn value_as_f64(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_str().and_then(|text| text.trim().parse().ok()))
}

fn capture_coverage_row(model: &str, payload: &Value) -> Result<String, String> {
    if payload.as_object().is_none() {
        return Err("capture root must be a JSON object".to_owned());
    }
    if let Some(error) = capture_validation_error(payload) {
        return Err(error);
    }
    let coverage = UPSTREAM_SENSOR_CAPTURE_FIELDS
        .iter()
        .map(|(sensor, _)| {
            let state = if raw_sensor_value(payload, sensor).is_some() {
                "ok"
            } else {
                "--"
            };
            format!("{sensor}={state}")
        })
        .collect::<Vec<_>>()
        .join(" ");
    Ok(format!("{model}: {coverage}"))
}
