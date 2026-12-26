use std::time::Duration;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use unofficial_pecron_api_rs::{
    StatusSource, TransportPolicy, WifiTcpStatusSource, battery_capacity_wh,
    high_frequency_reporting_effective,
};

#[test]
fn model_catalog_pins_all_upstream_capacity_rows_and_aliases() {
    // Source of truth: pecron-monitor/constants.py::BATTERY_CAPACITY_WH.
    // The 3072 Wh E3600 value is specifically pinned by upstream
    // test_model_behavior.py::TestE3600Capacity::test_e3600_is_3072.
    let expected = [
        ("E300LFP", 288.0),
        ("E500LFP", 576.0),
        ("E600LFP", 614.0),
        ("F1000LFP", 1004.0),
        ("E1000LFP", 1024.0),
        ("E1500LFP", 1536.0),
        ("E2000LFP", 1920.0),
        ("E2400LFP", 2048.0),
        ("F3000LFP", 3072.0),
        ("E3600", 3072.0),
        ("E3600LFP", 3072.0),
        ("E3800LFP", 3840.0),
        ("F5000LFP", 5120.0),
    ];
    for (model, capacity) in expected {
        assert_eq!(battery_capacity_wh(model), Some(capacity), "{model}");
    }

    for (alias, capacity) in [
        (" e-300 lfp ", 288.0),
        ("e 1500 lfp", 1536.0),
        ("e-3600_lfp", 3072.0),
    ] {
        assert_eq!(battery_capacity_wh(alias), Some(capacity), "{alias}");
    }
    assert_eq!(battery_capacity_wh("E600"), None);
    assert_eq!(battery_capacity_wh("future-model"), None);
}

#[test]
fn model_catalog_pins_high_frequency_noop_models_and_unknown_default() {
    // Source of truth: constants.py::MODEL_BEHAVIOR and the
    // TestModelBehavior cases in tests/unit/test_model_behavior.py.
    for ineffective in ["E3600", "E3600LFP", "E3600 LFP"] {
        assert!(
            !high_frequency_reporting_effective(ineffective),
            "{ineffective} is a no-op model"
        );
    }
    for effective in ["E3800", "E3800LFP", "E1500", "future-model"] {
        assert!(
            high_frequency_reporting_effective(effective),
            "unlisted/effective model {effective}"
        );
    }
}

#[test]
fn model_catalog_pins_all_local_tcp_packet_timeouts_and_read_bounds() {
    // Source of truth: constants.py::LOCAL_READ_TIMEOUT_OVERRIDES and
    // TestLocalReadTimeout in tests/unit/test_model_behavior.py.
    for model in ["E3600", "E3600LFP", "E3800", "E3800LFP"] {
        assert_eq!(
            TransportPolicy::wifi_packet_timeout(model),
            Duration::from_secs(5),
            "{model} override"
        );
    }
    for model in ["E1500", "future-model"] {
        assert_eq!(
            TransportPolicy::wifi_packet_timeout(model),
            Duration::from_secs(3),
            "{model} default"
        );
    }

    // Exercise the adapter construction path used by managed monitoring. The
    // read bound includes the configured per-packet delay and retry window;
    // constructing it does not connect to the local address.
    let auth_key = STANDARD.encode([7_u8; 16]);
    let default_source = WifiTcpStatusSource::for_model("127.0.0.1", &auth_key, "E1500").unwrap();
    let e3800_source = WifiTcpStatusSource::for_model("127.0.0.1", &auth_key, "E3800LFP").unwrap();
    assert_eq!(
        StatusSource::read_timeout(&default_source, Duration::ZERO),
        Duration::from_millis(81_500)
    );
    assert_eq!(
        StatusSource::read_timeout(&e3800_source, Duration::ZERO),
        Duration::from_millis(121_500)
    );
}
