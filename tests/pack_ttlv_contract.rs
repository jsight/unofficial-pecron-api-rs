use serde_json::json;
use unofficial_pecron_api_rs::{DeviceTelemetry, protocol};

#[test]
fn charging_pack_ttlv_status_and_battery_reach_telemetry() {
    // This mirrors pecron-monitor/tests/unit/test_local_protocol.py's nested
    // E1500LFP/E3800LFP pack case: nested ID 2 is status and ID 6 is battery.
    let fields = vec![
        protocol::TtlvField {
            id: 36,
            value: protocol::TtlvValue::Struct { count: 2 },
        },
        protocol::TtlvField {
            id: 1,
            value: protocol::TtlvValue::Struct { count: 3 },
        },
        protocol::TtlvField {
            id: 1,
            value: protocol::TtlvValue::Number(1.0),
        },
        protocol::TtlvField {
            id: 2,
            value: protocol::TtlvValue::Number(3.0),
        },
        protocol::TtlvField {
            id: 6,
            value: protocol::TtlvValue::Number(76.0),
        },
        protocol::TtlvField {
            id: 2,
            value: protocol::TtlvValue::Struct { count: 3 },
        },
        protocol::TtlvField {
            id: 1,
            value: protocol::TtlvValue::Number(2.0),
        },
        protocol::TtlvField {
            id: 2,
            value: protocol::TtlvValue::Number(4.0),
        },
        protocol::TtlvField {
            id: 6,
            value: protocol::TtlvValue::Number(64.0),
        },
    ];

    let mapped = protocol::fields_to_map(&fields, None).expect("valid pack TTLV");
    let telemetry = DeviceTelemetry::from_kv(&mapped);
    let packs = telemetry
        .sensor("charging_packs")
        .and_then(serde_json::Value::as_array)
        .expect("pack telemetry should be exposed as an array");

    assert_eq!(packs[0]["charging_pack_num"], json!(1));
    assert_eq!(packs[0]["charging_pack_status"], json!(3));
    assert_eq!(packs[0]["charging_pack_battery"], json!(76));
    assert_eq!(packs[1]["charging_pack_num"], json!(2));
    assert_eq!(packs[1]["charging_pack_status"], json!(4));
    assert_eq!(packs[1]["charging_pack_battery"], json!(64));
}
