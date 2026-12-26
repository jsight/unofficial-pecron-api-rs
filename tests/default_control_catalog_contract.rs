use serde_json::json;
use unofficial_pecron_api_rs::{TslProperty, controls::tsl_or_default_controls};

#[test]
fn default_control_catalog_fallback() {
    let defaults = tsl_or_default_controls(Vec::new(), None);
    let expected = [
        ("ac_switch_hm", 40, "BOOL"),
        ("dc_switch_hm", 38, "BOOL"),
        ("ups_status_hm", 27, "BOOL"),
        ("auto_light_flag_as", 43, "BOOL"),
        ("machine_screen_light_as", 45, "ENUM"),
        ("eco_quite_mode_as", 44, "BOOL"),
        ("ups_start_charge_value_as", 46, "INT"),
        ("ac_charging_power_ios", 50, "INT"),
        ("device_touch_locking_as", 42, "BOOL"),
        ("device_standy_times_as", 51, "INT"),
        ("battery_heating_mode", 91, "INT"),
        ("charging_limit_voltage", 92, "INT"),
        ("discharge_limiting_voltage", 93, "INT"),
        ("charging_current_limit", 94, "INT"),
        ("discharge_limiting_current", 95, "INT"),
    ];
    assert_eq!(defaults.len(), expected.len());
    for (property, (code, id, data_type)) in defaults.iter().zip(expected) {
        assert_eq!(property.code, code);
        assert_eq!(property.datapoint_id, Some(id));
        assert_eq!(property.data_type, data_type);
        assert!(property.writable);
        assert!(matches!(property.sub_type.as_str(), "RW" | "W"));
    }

    let cached_sparse = vec![
        TslProperty::from_api(&json!({
            "code": "custom_switch",
            "id": 731,
            "name": "Custom switch",
            "dataType": "BOOL",
            "subType": "RW"
        }))
        .unwrap(),
    ];
    assert_eq!(
        tsl_or_default_controls(Vec::new(), Some(cached_sparse.clone())),
        cached_sparse
    );

    let live_sparse = vec![
        TslProperty::from_api(&json!({
            "code": "live_switch",
            "id": 732,
            "name": "Live switch",
            "dataType": "BOOL",
            "subType": "RW"
        }))
        .unwrap(),
    ];
    assert_eq!(
        tsl_or_default_controls(live_sparse.clone(), Some(defaults.clone())),
        live_sparse
    );

    assert!(
        tsl_or_default_controls(Vec::new(), Some(Vec::new())).is_empty(),
        "a nonempty malformed cache that decodes to no rows fails closed"
    );
}
