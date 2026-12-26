#![cfg(feature = "cloud-mqtt")]

use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use serde_json::{Value, json};
use unofficial_pecron_api_rs::{
    AppConfig, CloudMqttEvent, Device, DeviceTelemetry, ManagedRuleRuntime, Monitor, MonitorDevice,
    MonitorPolicy, MonitorSnapshot, MqttStatusCache, PecronError, Result, RuleActionExecutor,
    RuleCommandRequest, RuleConfig, RuleDevice, SourceObservation, StatusSource,
    TransportCoordinator, TransportKind, TransportMode, TransportPolicy, TslProperty,
};

const DEVICE_KEY: &str = "RULE-MQTT-GAP";

#[derive(Default)]
struct CapturingExecutor(Mutex<Vec<RuleCommandRequest>>);

#[async_trait]
impl RuleActionExecutor for CapturingExecutor {
    async fn set_control(
        &self,
        _device_key: &str,
        _control: unofficial_pecron_api_rs::ControlAlias,
        _enabled: bool,
    ) -> Result<()> {
        Err(PecronError::InvalidInput(
            "unexpected control action in rule provenance test".into(),
        ))
    }

    async fn run_command(&self, request: RuleCommandRequest) -> Result<()> {
        self.0.lock().unwrap().push(request);
        Ok(())
    }
}

fn telemetry_event(delta: Value, accumulated: Value) -> CloudMqttEvent {
    CloudMqttEvent::Telemetry {
        device_key: DEVICE_KEY.into(),
        delta: delta.as_object().unwrap().clone(),
        accumulated: accumulated.as_object().unwrap().clone(),
    }
}

fn config() -> AppConfig {
    let mut config = AppConfig::default();
    config.rule_state.path = Some(std::env::temp_dir().join(format!(
        "pecron-rule-mqtt-provenance-{}.json",
        std::process::id()
    )));
    config.rules = vec![
        RuleConfig {
            name: "low SOC".into(),
            condition: json!({"battery_below": 30}),
            action: json!({"run_command": ["capture", "soc"]}),
            cooldown_minutes: Some(0),
            ..RuleConfig::default()
        },
        RuleConfig {
            name: "observed power".into(),
            condition: json!({"output_power_above": 0.5}),
            action: json!({"run_command": ["capture", "power"]}),
            cooldown_minutes: Some(0),
            ..RuleConfig::default()
        },
        RuleConfig {
            name: "observed zero power".into(),
            condition: json!({"output_power_below": 0}),
            action: json!({"run_command": ["capture", "zero"]}),
            cooldown_minutes: Some(0),
            ..RuleConfig::default()
        },
    ];
    config
}

fn command_records(executor: &CapturingExecutor, name: &str) -> Vec<Value> {
    executor
        .0
        .lock()
        .unwrap()
        .iter()
        .filter(|request| request.argv.get(1).is_some_and(|arg| arg == name))
        .map(|request| request.context.clone())
        .collect()
}

fn fresh_observation(
    source: TransportKind,
    payload: Value,
) -> unofficial_pecron_api_rs::transport::selection::FreshTelemetryObservation {
    let values = payload.as_object().unwrap().clone();
    let observation = SourceObservation::now(values.clone());
    unofficial_pecron_api_rs::transport::selection::FreshTelemetryObservation {
        source,
        telemetry: DeviceTelemetry::from_kv(&values),
        accumulated_telemetry: None,
        mqtt_field_versions: None,
        mqtt_sequence: None,
        observed_at: observation.observed_at,
        observed_at_unix_nanos: observation.observed_at_unix_nanos,
        local_time: observation.local_time,
        arrival_id: observation.arrival_id,
        alert_only: false,
    }
}

fn fresh_rest_observation(
    properties: &[Value],
) -> unofficial_pecron_api_rs::transport::selection::FreshTelemetryObservation {
    let telemetry = DeviceTelemetry::from_api(properties);
    let observation = SourceObservation::from_telemetry(telemetry.clone());
    unofficial_pecron_api_rs::transport::selection::FreshTelemetryObservation {
        source: TransportKind::CloudRest,
        telemetry,
        accumulated_telemetry: None,
        mqtt_field_versions: None,
        mqtt_sequence: None,
        observed_at: observation.observed_at,
        observed_at_unix_nanos: observation.observed_at_unix_nanos,
        local_time: observation.local_time,
        arrival_id: observation.arrival_id,
        alert_only: false,
    }
}

fn fresh_mqtt_observation(
    delta: Value,
    accumulated: Value,
    sequence: u64,
) -> unofficial_pecron_api_rs::transport::selection::FreshTelemetryObservation {
    let mut observation = fresh_observation(TransportKind::CloudMqtt, delta);
    observation.accumulated_telemetry = Some(DeviceTelemetry::from_json(&accumulated).unwrap());
    observation.mqtt_sequence = Some(sequence);
    observation
}

fn observation_snapshot(
    observations: Vec<unofficial_pecron_api_rs::transport::selection::FreshTelemetryObservation>,
) -> MonitorSnapshot {
    let telemetry = observations
        .last()
        .map(|observation| observation.telemetry.clone());
    MonitorSnapshot {
        collected_at_unix_ms: 1,
        arrival_id_cutoff: None,
        devices: vec![unofficial_pecron_api_rs::DeviceStatus {
            device_key: DEVICE_KEY.into(),
            device_name: "Synthetic cross-source device".into(),
            product_name: "Synthetic Pecron".into(),
            model: "E1500LFP".into(),
            source: observations.last().map(|observation| observation.source),
            cloud_availability: None,
            quality: unofficial_pecron_api_rs::monitor::MonitorQuality::Partial,
            observed_age_seconds: None,
            telemetry,
            mqtt_resync: None,
            mqtt_ingress_resync: None,
            mqtt_gap_generation: None,
            fresh_observations: Some(observations),
            source_outcomes: Vec::new(),
            battery_capacity_wh: None,
            net_battery_power_w: None,
            discharge_time_minutes: None,
            discharge_time_unreliable_from_local: false,
            charge_time_minutes: None,
            estimated_empty_minutes: None,
            estimated_full_minutes: None,
            charging_packs: Vec::new(),
        }],
    }
}

fn cross_source_rule_config() -> AppConfig {
    let mut config = AppConfig::default();
    config.rule_state.path = Some(unique_state_path("cross-source"));
    config.rules = vec![RuleConfig {
        name: "low battery with accumulated load".into(),
        condition: json!({"battery_below": 30, "output_power_above": 50}),
        action: json!({"run_command": ["capture", "combined"]}),
        cooldown_minutes: Some(0),
        ..RuleConfig::default()
    }];
    config
}

fn unique_state_path(label: &str) -> PathBuf {
    static NEXT_PATH: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    std::env::temp_dir().join(format!(
        "pecron-rule-{label}-{}-{}.json",
        std::process::id(),
        NEXT_PATH.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ))
}

#[tokio::test]
async fn managed_rule_voltage_gate_preserves_after_gap_exception() {
    use unofficial_pecron_api_rs::ControlAlias;

    #[derive(Default)]
    struct Recorder(Mutex<Vec<ControlAlias>>);

    #[async_trait]
    impl RuleActionExecutor for Recorder {
        async fn set_control(&self, _: &str, control: ControlAlias, _: bool) -> Result<()> {
            self.0.lock().unwrap().push(control);
            Ok(())
        }
    }

    for source in [
        TransportKind::Wifi,
        TransportKind::Ble,
        TransportKind::CloudRest,
        TransportKind::CloudMqtt,
    ] {
        let executor = Arc::new(Recorder::default());
        let mut config = AppConfig::default();
        let state_path = unique_state_path("host-voltage");
        config.rule_state.path = Some(state_path.clone());
        config.rules = vec![RuleConfig {
            name: "battery and power".into(),
            condition: json!({"battery_below":30,"output_power_above":40}),
            action: json!({"set_ac":true,"set_state":{"mode":"triggered"}}),
            cooldown_minutes: Some(30),
            ..RuleConfig::default()
        }];
        let mut runtime = ManagedRuleRuntime::from_config(
            &config,
            executor.clone(),
            vec![RuleDevice::new(
                DEVICE_KEY,
                [ControlAlias::Ac.code().to_owned()],
            )],
        )
        .unwrap()
        .unwrap();
        let source_observation = |host: Value| {
            if source == TransportKind::CloudRest {
                let mut properties = vec![
                    json!({"resourceCode":"battery_percentage","resourceValce":"25","dataType":"INT"}),
                    json!({"resourceCode":"total_output_power","resourceValce":"42","dataType":"INT"}),
                    json!({"resourceCode":"voltage","resourceValce":"52","dataType":"FLOAT"}),
                ];
                if !host.is_null() {
                    let (value, kind) = if let Some(text) = host.as_str() {
                        (text.to_owned(), "TEXT")
                    } else {
                        (host.to_string(), "STRUCT")
                    };
                    properties.push(json!({"resourceCode":"host_packet_data_jdb","resourceValce":value,"dataType":kind}));
                }
                fresh_rest_observation(&properties)
            } else {
                let mut values =
                    json!({"battery_percentage":25,"total_output_power":42,"voltage":52});
                if !host.is_null() {
                    values["host_packet_data_jdb"] = host;
                }
                fresh_observation(source, values)
            }
        };
        for host in [
            Value::Null,
            json!({"host_packet_voltage":0}),
            json!({"host_packet_voltage":"malformed"}),
            json!("{\"host_packet_voltage\":52}"),
        ] {
            let sample = observation_snapshot(vec![source_observation(host)]);
            assert!(
                runtime
                    .observe_snapshot(&sample, 101.0, "07:01")
                    .await
                    .is_empty(),
                "{source:?}"
            );
            assert!(executor.0.lock().unwrap().is_empty());
            assert!(!state_path.exists());
        }
        if source == TransportKind::CloudMqtt {
            for values in [
                json!({"battery_percentage":80,"host_packet_data_jdb":{"host_packet_voltage":52}}),
                json!({"battery_percentage":25,"host_packet_data_jdb":{"host_packet_voltage":[]}}),
                json!({"total_output_power":42}),
            ] {
                let sample = observation_snapshot(vec![fresh_observation(source, values)]);
                assert!(
                    runtime
                        .observe_snapshot(&sample, 101.0, "07:01")
                        .await
                        .is_empty()
                );
                assert!(executor.0.lock().unwrap().is_empty());
                assert!(!state_path.exists());
            }
        }
        let voltage = if source == TransportKind::Ble {
            "-2.0"
        } else {
            "52.0"
        };
        let sample = observation_snapshot(vec![source_observation(
            json!({"host_packet_voltage":voltage}),
        )]);
        let outcomes = runtime.observe_snapshot(&sample, 102.0, "07:02").await;
        assert_eq!(outcomes[0].actions_completed, ["set_ac", "set_state"]);
        assert_eq!(*executor.0.lock().unwrap(), [ControlAlias::Ac]);
        assert_eq!(
            serde_json::from_slice::<Value>(&std::fs::read(&state_path).unwrap()).unwrap()["states"]
                ["mode"],
            "triggered"
        );
        std::fs::remove_file(state_path).unwrap();
    }

    let executor = Arc::new(CapturingExecutor::default());
    let mut config = config();
    config.rule_state.path = Some(unique_state_path("power-only-gap"));
    config.rules.push(RuleConfig {
        name: "scheduled".into(),
        condition: json!({"schedule":"07:01"}),
        action: json!({"run_command":["capture","schedule"]}),
        ..RuleConfig::default()
    });
    let mut runtime = ManagedRuleRuntime::from_config(
        &config,
        executor.clone(),
        vec![RuleDevice::new(DEVICE_KEY, Vec::<String>::new())],
    )
    .unwrap()
    .unwrap();
    let mut snapshot = observation_snapshot(vec![fresh_mqtt_observation(
        json!({"total_output_power":42,"voltage":52}),
        json!({"battery_percentage":25,"total_output_power":42,"voltage":52}),
        1,
    )]);
    snapshot.devices[0].mqtt_ingress_resync = Some(unofficial_pecron_api_rs::MqttIngressResync {
        generation: 1,
        skipped_events: 1,
    });
    let observation = &mut snapshot.devices[0].fresh_observations.as_mut().unwrap()[0];
    observation.local_time = "07:01".to_owned();
    assert_eq!(
        runtime
            .observe_snapshot(&snapshot, 101.0, "07:01")
            .await
            .len(),
        1
    );
    assert_eq!(
        command_records(&executor, "power")[0]["battery_percent"],
        -1
    );
    assert!(command_records(&executor, "soc").is_empty());
    assert!(command_records(&executor, "schedule").is_empty());

    let recovered_soc = observation_snapshot(vec![fresh_mqtt_observation(
        json!({"battery_percentage":25,"total_output_power":42}),
        json!({"battery_percentage":25,"total_output_power":42}),
        2,
    )]);
    assert!(
        runtime
            .observe_snapshot(&recovered_soc, 102.0, "07:02")
            .await
            .is_empty()
    );
    assert_eq!(command_records(&executor, "power").len(), 1);
}

#[tokio::test]
async fn managed_rules_ignore_alert_only_delayed_mqtt_provenance() {
    let executor = Arc::new(CapturingExecutor::default());
    let mut config = config();
    config.rule_state.path = Some(unique_state_path("alert-only"));
    let state_path = config.rule_state.path.clone().unwrap();
    let mut runtime = ManagedRuleRuntime::from_config(
        &config,
        executor.clone(),
        vec![RuleDevice::new(DEVICE_KEY, std::iter::empty::<String>())],
    )
    .unwrap()
    .unwrap();
    assert!(runtime.initialize(100.0, "07:00").await.is_empty());

    let mut delayed = fresh_mqtt_observation(
        json!({"battery_percentage": 10, "total_output_power": 80}),
        json!({"battery_percentage": 10, "total_output_power": 80}),
        1,
    );
    delayed.alert_only = true;
    let snapshot = observation_snapshot(vec![delayed]);
    assert!(
        runtime
            .observe_snapshot(&snapshot, 101.0, "07:01")
            .await
            .is_empty()
    );
    assert!(executor.0.lock().unwrap().is_empty());
    let _ = std::fs::remove_file(state_path);
}

#[tokio::test]
async fn managed_rules_merge_local_rest_and_ordered_mqtt_deltas_with_tsl_zero_policy() {
    let cache = Arc::new(MqttStatusCache::default());
    let cursor = cache.subscribe_ordered();
    let executor = Arc::new(CapturingExecutor::default());
    let config = cross_source_rule_config();
    let state_path = config.rule_state.path.clone().unwrap();
    let bool_property = TslProperty {
        datapoint_id: None,
        code: "custom_switch".into(),
        name: "Custom switch".into(),
        data_type: "BOOL".into(),
        sub_type: String::new(),
        writable: false,
        specs: None,
        enum_values: Vec::new(),
        int_spec: None,
    };
    let mut runtime = ManagedRuleRuntime::from_config(
        &config,
        executor.clone(),
        vec![RuleDevice::new(DEVICE_KEY, std::iter::empty::<String>())],
    )
    .unwrap()
    .unwrap()
    .with_device_tsl(DEVICE_KEY, vec![bool_property])
    .with_ordered_mqtt_cursor(cursor);
    assert!(runtime.initialize(100.0, "07:00").await.is_empty());

    let local_voltage = fresh_observation(
        TransportKind::Wifi,
        json!({"host_packet_data_jdb": {"host_packet_voltage": 52.2}}),
    );
    let rest_power = fresh_observation(
        TransportKind::CloudRest,
        json!({"battery_percentage": 80, "total_output_power": 60, "custom_switch": 1}),
    );

    // The zero MQTT power is a placeholder and must preserve the earlier REST
    // power, while the TSL-advertised BOOL zero is a meaningful switch update.
    cache
        .record_event(&telemetry_event(
            json!({"total_output_power": 0, "custom_switch": 0}),
            json!({"total_output_power": 0, "custom_switch": 0}),
        ))
        .await;
    cache
        .record_event(&telemetry_event(
            json!({"battery_percentage": 20}),
            json!({"battery_percentage": 20, "total_output_power": 0, "custom_switch": 0}),
        ))
        .await;
    cache
        .record_event(&telemetry_event(
            json!({"total_output_power": 70}),
            json!({"battery_percentage": 20, "total_output_power": 70, "custom_switch": 0}),
        ))
        .await;

    let mut snapshot = observation_snapshot(vec![local_voltage, rest_power]);
    // This scenario explicitly drains the ordered MQTT cursor, so include all
    // three callbacks in the monitor cut. The generic fixture's absent cut
    // intentionally exercises direct snapshot-only evaluation elsewhere.
    snapshot.arrival_id_cutoff = Some(u64::MAX);
    let outcomes = runtime.observe_snapshot(&snapshot, 101.0, "07:01").await;
    assert_eq!(outcomes.len(), 2);
    let combined = command_records(&executor, "combined");
    assert_eq!(combined.len(), 2);
    assert_eq!(combined[0]["battery_percent"], 20);
    assert_eq!(
        combined[0]["data"]["host_packet_data_jdb"]["host_packet_voltage"],
        52.2
    );
    assert_eq!(combined[0]["data"]["total_output_power"], 60);
    assert_eq!(combined[0]["data"]["custom_switch"], 0);
    assert_eq!(combined[1]["data"]["total_output_power"], 70);
    assert_eq!(combined[1]["data"]["custom_switch"], 0);

    // Local/REST rules receive that source's raw packet; only subsequent MQTT
    // rules use the cross-source accumulated view above.
    let raw_rest_executor = Arc::new(CapturingExecutor::default());
    let mut raw_rest_config = AppConfig::default();
    raw_rest_config.rule_state.path = Some(unique_state_path("raw-rest"));
    let raw_rest_state_path = raw_rest_config.rule_state.path.clone().unwrap();
    raw_rest_config.rules = vec![RuleConfig {
        name: "raw REST packet".into(),
        condition: json!({"output_power_above": 50}),
        action: json!({"run_command": ["capture", "raw-rest"]}),
        cooldown_minutes: Some(0),
        ..RuleConfig::default()
    }];
    let mut raw_rest_runtime = ManagedRuleRuntime::from_config(
        &raw_rest_config,
        raw_rest_executor.clone(),
        vec![RuleDevice::new(DEVICE_KEY, std::iter::empty::<String>())],
    )
    .unwrap()
    .unwrap();
    assert!(raw_rest_runtime.initialize(100.0, "07:00").await.is_empty());
    let raw_rest = fresh_observation(
        TransportKind::CloudRest,
        json!({"battery_percentage": 80, "total_output_power": 60, "custom_switch": 1, "host_packet_data_jdb": {"host_packet_voltage": 51.9}}),
    );
    let raw_rest_outcomes = raw_rest_runtime
        .observe_snapshot(&observation_snapshot(vec![raw_rest]), 101.0, "07:01")
        .await;
    assert_eq!(raw_rest_outcomes.len(), 1);
    let source_events = command_records(&raw_rest_executor, "raw-rest");
    assert_eq!(source_events.len(), 1);
    assert_eq!(source_events[0]["battery_percent"], 80);
    assert!(
        source_events[0]["data"]["host_packet_data_jdb"]["host_packet_voltage"] == 51.9,
        "first source event should be the raw REST packet: {source_events:#?}"
    );
    assert_eq!(source_events[0]["data"]["total_output_power"], 60);
    assert_eq!(source_events[0]["data"]["custom_switch"], 1);

    drop(runtime);
    drop(raw_rest_runtime);
    let _ = std::fs::remove_file(state_path);
    let _ = std::fs::remove_file(raw_rest_state_path);
}

#[tokio::test]
async fn managed_rules_do_not_coerce_rest_text_or_untyped_decimal_power() {
    let mut config = AppConfig::default();
    config.rule_state.path = Some(unique_state_path("rest-text-power"));
    let state_path = config.rule_state.path.clone().unwrap();
    config.rules = vec![RuleConfig {
        name: "text is not output power".into(),
        condition: json!({"output_power_above": 50}),
        action: json!({"run_command": ["capture", "text-power"]}),
        cooldown_minutes: Some(0),
        ..RuleConfig::default()
    }];
    let executor = Arc::new(CapturingExecutor::default());
    let mut runtime = ManagedRuleRuntime::from_config(
        &config,
        executor.clone(),
        vec![RuleDevice::new(DEVICE_KEY, std::iter::empty::<String>())],
    )
    .unwrap()
    .unwrap();
    assert!(runtime.initialize(100.0, "07:00").await.is_empty());

    for properties in [
        vec![
            json!({"resourceCode":"total_output_power","resourceValce":"91.5","dataType":"STRING"}),
            json!({"resourceCode":"voltage","resourceValce":"52.3","dataType":"FLOAT"}),
        ],
        vec![
            json!({"resourceCode":"total_output_power","resourceValce":"91.5"}),
            json!({"resourceCode":"voltage","resourceValce":"52.3","dataType":"FLOAT"}),
        ],
        vec![
            json!({"resourceCode":"ac_output_power","resourceValce":"91.5","dataType":"STRING"}),
            json!({"resourceCode":"dc_output_power","resourceValce":"12.4","dataType":"STRING"}),
            json!({"resourceCode":"voltage","resourceValce":"52.3","dataType":"FLOAT"}),
        ],
        vec![
            json!({"resourceCode":"ac_output_power","resourceValce":"91","dataType":"STRING"}),
            json!({"resourceCode":"dc_output_power","resourceValce":"12","dataType":"STRING"}),
            json!({"resourceCode":"voltage","resourceValce":"52.3","dataType":"FLOAT"}),
        ],
        vec![
            json!({"resourceCode":"ac_data_output_hm","resourceValce":"{\"ac_output_power\":91}","dataType":"STRING"}),
            json!({"resourceCode":"dc_data_output_hm","resourceValce":"{\"dc_output_power\":12}","dataType":"STRING"}),
            json!({"resourceCode":"voltage","resourceValce":"52.3","dataType":"FLOAT"}),
        ],
        vec![
            json!({"resourceCode":"ac_data_output_hm","resourceValce":r#""{\"ac_output_power\":91}""#,"dataType":"STRUCT"}),
            json!({"resourceCode":"dc_data_output_hm","resourceValce":r#""{\"dc_output_power\":12}""#,"dataType":"JSON"}),
            json!({"resourceCode":"voltage","resourceValce":"52.3","dataType":"FLOAT"}),
        ],
    ] {
        let rest = fresh_rest_observation(&properties);
        assert_eq!(rest.telemetry.total_output_power, None);
        assert!(
            ["total_output_power", "ac_output_power", "ac_data_output_hm"]
                .iter()
                .any(|code| rest.telemetry.raw.contains_key(*code))
        );
        assert!(
            runtime
                .observe_snapshot(&observation_snapshot(vec![rest]), 101.0, "07:01")
                .await
                .is_empty()
        );
    }
    assert!(command_records(&executor, "text-power").is_empty());

    drop(runtime);
    let _ = std::fs::remove_file(state_path);
}

#[tokio::test]
async fn text_typed_rest_soc_cannot_restore_low_soc_after_mqtt_gap() {
    let mut config = AppConfig::default();
    config.rule_state.path = Some(unique_state_path("rest-text-soc-gap"));
    let state_path = config.rule_state.path.clone().unwrap();
    config.rules = vec![RuleConfig {
        name: "low SOC with load".into(),
        condition: json!({"battery_below": 30, "output_power_above": 10}),
        action: json!({"run_command": ["capture", "text-soc"]}),
        cooldown_minutes: Some(0),
        ..RuleConfig::default()
    }];
    let executor = Arc::new(CapturingExecutor::default());
    let mut runtime = ManagedRuleRuntime::from_config(
        &config,
        executor.clone(),
        vec![RuleDevice::new(DEVICE_KEY, std::iter::empty::<String>())],
    )
    .unwrap()
    .unwrap();
    assert!(runtime.initialize(200.0, "08:00").await.is_empty());

    let initial = observation_snapshot(vec![fresh_mqtt_observation(
        json!({"battery_percentage":80,"total_output_power":0}),
        json!({"battery_percentage":80,"total_output_power":0}),
        1,
    )]);
    assert!(
        runtime
            .observe_snapshot(&initial, 201.0, "08:01")
            .await
            .is_empty()
    );

    let mut gap = observation_snapshot(Vec::new());
    gap.devices[0].mqtt_resync = Some(unofficial_pecron_api_rs::MqttStatusResync {
        skipped_packets: 1,
        sequence: Some(2),
    });
    assert!(
        runtime
            .observe_snapshot(&gap, 202.0, "08:02")
            .await
            .is_empty()
    );

    let text_soc = fresh_rest_observation(&[
        json!({"resourceCode":"battery_percentage","resourceValce":"20.8","dataType":"STRING"}),
        json!({"resourceCode":"voltage","resourceValce":"52.3","dataType":"FLOAT"}),
    ]);
    assert_eq!(text_soc.telemetry.battery_percentage, None);
    assert!(
        runtime
            .observe_snapshot(&observation_snapshot(vec![text_soc]), 203.0, "08:03")
            .await
            .is_empty()
    );

    let untyped_soc = fresh_rest_observation(&[
        json!({"resourceCode":"battery_percentage","resourceValce":"20.8"}),
        json!({"resourceCode":"voltage","resourceValce":"52.3","dataType":"FLOAT"}),
    ]);
    assert_eq!(untyped_soc.telemetry.battery_percentage, None);
    assert!(
        runtime
            .observe_snapshot(&observation_snapshot(vec![untyped_soc]), 203.5, "08:03")
            .await
            .is_empty()
    );

    let string_typed_host = fresh_rest_observation(&[
        json!({"resourceCode":"host_packet_data_jdb","resourceValce":"{\"host_packet_electric_percentage\":20}","dataType":"STRING"}),
        json!({"resourceCode":"voltage","resourceValce":"52.3","dataType":"FLOAT"}),
    ]);
    assert_eq!(string_typed_host.telemetry.battery_percentage, None);
    assert!(
        runtime
            .observe_snapshot(
                &observation_snapshot(vec![string_typed_host]),
                203.75,
                "08:03"
            )
            .await
            .is_empty()
    );

    let double_encoded_host = fresh_rest_observation(&[
        json!({"resourceCode":"host_packet_data_jdb","resourceValce":r#""{\"host_packet_electric_percentage\":20}""#,"dataType":"STRUCT"}),
        json!({"resourceCode":"voltage","resourceValce":"52.3","dataType":"FLOAT"}),
    ]);
    assert_eq!(double_encoded_host.telemetry.battery_percentage, None);
    assert!(
        runtime
            .observe_snapshot(
                &observation_snapshot(vec![double_encoded_host]),
                203.875,
                "08:03"
            )
            .await
            .is_empty()
    );

    let later_power = observation_snapshot(vec![fresh_mqtt_observation(
        json!({"total_output_power":42}),
        json!({"battery_percentage":20,"total_output_power":42}),
        3,
    )]);
    assert!(
        runtime
            .observe_snapshot(&later_power, 204.0, "08:04")
            .await
            .is_empty()
    );
    assert!(command_records(&executor, "text-soc").is_empty());

    drop(runtime);
    let _ = std::fs::remove_file(state_path);
}

#[tokio::test]
async fn managed_rules_keep_post_gap_local_rest_values_ahead_of_stale_mqtt_cache() {
    let mut config = AppConfig::default();
    config.rule_state.path = Some(unique_state_path("post-gap-source-order"));
    let state_path = config.rule_state.path.clone().unwrap();
    config.rules = vec![RuleConfig {
        name: "low battery with current load".into(),
        condition: json!({"battery_below": 30, "output_power_above": 50}),
        action: json!({"run_command": ["capture", "post-gap"]}),
        cooldown_minutes: Some(0),
        ..RuleConfig::default()
    }];
    let executor = Arc::new(CapturingExecutor::default());
    let mut runtime = ManagedRuleRuntime::from_config(
        &config,
        executor.clone(),
        vec![RuleDevice::new(DEVICE_KEY, std::iter::empty::<String>())],
    )
    .unwrap()
    .unwrap();
    assert!(runtime.initialize(100.0, "07:00").await.is_empty());

    let initial = observation_snapshot(vec![fresh_mqtt_observation(
        json!({"battery_percentage": 80, "total_output_power": 100, "host_packet_data_jdb": {"host_packet_voltage": 52.2}}),
        json!({"battery_percentage": 80, "total_output_power": 100, "host_packet_data_jdb": {"host_packet_voltage": 52.2}}),
        1,
    )]);
    assert!(
        runtime
            .observe_snapshot(&initial, 101.0, "07:01")
            .await
            .is_empty()
    );

    let mut gap = observation_snapshot(Vec::new());
    gap.devices[0].mqtt_resync = Some(unofficial_pecron_api_rs::MqttStatusResync {
        skipped_packets: 1,
        sequence: Some(2),
    });
    assert!(
        runtime
            .observe_snapshot(&gap, 102.0, "07:02")
            .await
            .is_empty()
    );

    let local_rest = observation_snapshot(vec![fresh_observation(
        TransportKind::CloudRest,
        json!({"total_output_power": 60}),
    )]);
    assert!(
        runtime
            .observe_snapshot(&local_rest, 103.0, "07:03")
            .await
            .is_empty()
    );

    // The MQTT-only cache still reports 100 W, but the shared upstream-style
    // device map already contains the newer REST value of 60 W.
    let fresh_soc = observation_snapshot(vec![fresh_mqtt_observation(
        json!({"battery_percentage": 20}),
        json!({"battery_percentage": 20, "total_output_power": 100}),
        2,
    )]);
    let outcomes = runtime.observe_snapshot(&fresh_soc, 104.0, "07:04").await;
    assert_eq!(outcomes.len(), 1);
    let records = command_records(&executor, "post-gap");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["battery_percent"], 20);
    assert_eq!(records[0]["data"]["total_output_power"], 60);

    drop(runtime);
    let _ = std::fs::remove_file(state_path);
}

#[tokio::test]
async fn managed_rules_keep_rest_value_ahead_of_changed_cache_after_gap() {
    let mut config = AppConfig::default();
    config.rule_state.path = Some(unique_state_path("pre-gap-rest-order"));
    let state_path = config.rule_state.path.clone().unwrap();
    config.rules = vec![RuleConfig {
        name: "low battery with latest REST power".into(),
        condition: json!({"battery_below": 30, "output_power_above": 50}),
        action: json!({"run_command": ["capture", "pre-gap-rest"]}),
        cooldown_minutes: Some(0),
        ..RuleConfig::default()
    }];
    let executor = Arc::new(CapturingExecutor::default());
    let mut runtime = ManagedRuleRuntime::from_config(
        &config,
        executor.clone(),
        vec![RuleDevice::new(DEVICE_KEY, std::iter::empty::<String>())],
    )
    .unwrap()
    .unwrap();
    assert!(runtime.initialize(100.0, "07:00").await.is_empty());

    let initial = observation_snapshot(vec![fresh_mqtt_observation(
        json!({"battery_percentage": 80, "total_output_power": 100, "host_packet_data_jdb": {"host_packet_voltage": 52.2}}),
        json!({"battery_percentage": 80, "total_output_power": 100, "host_packet_data_jdb": {"host_packet_voltage": 52.2}}),
        1,
    )]);
    assert!(
        runtime
            .observe_snapshot(&initial, 101.0, "07:01")
            .await
            .is_empty()
    );

    let rest = observation_snapshot(vec![fresh_observation(
        TransportKind::CloudRest,
        json!({"total_output_power": 60}),
    )]);
    assert!(
        runtime
            .observe_snapshot(&rest, 102.0, "07:02")
            .await
            .is_empty()
    );

    let mut gap = observation_snapshot(Vec::new());
    gap.devices[0].mqtt_resync = Some(unofficial_pecron_api_rs::MqttStatusResync {
        skipped_packets: 1,
        sequence: Some(2),
    });
    assert!(
        runtime
            .observe_snapshot(&gap, 103.0, "07:03")
            .await
            .is_empty()
    );

    // A callback that changed MQTT power from 100 W to 110 W was dropped
    // before REST reported 60 W. The next retained SOC-only callback exposes
    // 110 W in its accumulator, but upstream's shared map keeps the later REST
    // value because the current callback did not update power.
    let fresh_soc = observation_snapshot(vec![fresh_mqtt_observation(
        json!({"battery_percentage": 20}),
        json!({"battery_percentage": 20, "total_output_power": 110}),
        2,
    )]);
    assert_eq!(
        runtime
            .observe_snapshot(&fresh_soc, 104.0, "07:04")
            .await
            .len(),
        1
    );
    let records = command_records(&executor, "pre-gap-rest");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["data"]["total_output_power"], 60);

    // A later packet that explicitly updates power is ordered after REST and
    // should replace it, even while SOC/pack provenance remains gap-aware.
    let current_power = observation_snapshot(vec![fresh_mqtt_observation(
        json!({"total_output_power": 120}),
        json!({"battery_percentage": 20, "total_output_power": 120}),
        3,
    )]);
    assert_eq!(
        runtime
            .observe_snapshot(&current_power, 105.0, "07:05")
            .await
            .len(),
        1
    );
    let records = command_records(&executor, "pre-gap-rest");
    assert_eq!(records.len(), 2);
    assert_eq!(records[1]["data"]["total_output_power"], 120);

    drop(runtime);
    let _ = std::fs::remove_file(state_path);
}

#[tokio::test]
async fn managed_rules_recover_only_changed_mqtt_fields_after_a_gap() {
    let mut config = AppConfig::default();
    config.rule_state.path = Some(unique_state_path("nested-gap-recovery"));
    let state_path = config.rule_state.path.clone().unwrap();
    config.rules = vec![RuleConfig {
        name: "fresh voltage and output".into(),
        condition: json!({"voltage_above": 53, "output_power_above": 50}),
        action: json!({"run_command": ["capture", "nested-recovery"]}),
        cooldown_minutes: Some(0),
        ..RuleConfig::default()
    }];
    let executor = Arc::new(CapturingExecutor::default());
    let mut runtime = ManagedRuleRuntime::from_config(
        &config,
        executor.clone(),
        vec![RuleDevice::new(DEVICE_KEY, std::iter::empty::<String>())],
    )
    .unwrap()
    .unwrap();
    assert!(runtime.initialize(100.0, "07:00").await.is_empty());

    let old_mqtt = json!({
        "battery_percentage": 80,
        "host_packet_data_jdb": {
            "host_packet_electric_percentage": 80,
            "host_packet_voltage": 52.5
        },
        "total_output_power": 60
    });
    let initial = observation_snapshot(vec![fresh_mqtt_observation(old_mqtt.clone(), old_mqtt, 1)]);
    assert!(
        runtime
            .observe_snapshot(&initial, 101.0, "07:01")
            .await
            .is_empty()
    );

    let mut gap = observation_snapshot(Vec::new());
    gap.devices[0].mqtt_resync = Some(unofficial_pecron_api_rs::MqttStatusResync {
        skipped_packets: 1,
        sequence: Some(2),
    });
    assert!(
        runtime
            .observe_snapshot(&gap, 102.0, "07:02")
            .await
            .is_empty()
    );

    // REST refreshes host SOC but omits voltage. The later cache snapshot
    // changes only the nested voltage; recovery must merge that sibling while
    // retaining the independent REST SOC field.
    let rest_soc = observation_snapshot(vec![fresh_observation(
        TransportKind::CloudRest,
        json!({
            "battery_percentage": 80,
            "host_packet_data_jdb": {"host_packet_electric_percentage": 80},
            "total_output_power": 60
        }),
    )]);
    assert!(
        runtime
            .observe_snapshot(&rest_soc, 103.0, "07:03")
            .await
            .is_empty()
    );

    let recovered = observation_snapshot(vec![fresh_mqtt_observation(
        json!({"total_output_power": 60}),
        json!({
            "battery_percentage": 80,
            "host_packet_data_jdb": {
                "host_packet_electric_percentage": 80,
                "host_packet_voltage": 53.1
            },
            "total_output_power": 60
        }),
        2,
    )]);
    assert_eq!(
        runtime
            .observe_snapshot(&recovered, 104.0, "07:04")
            .await
            .len(),
        1
    );
    let records = command_records(&executor, "nested-recovery");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["voltage"], 53.1);
    assert_eq!(records[0]["data"]["total_output_power"], 60);
    assert_eq!(
        records[0]["data"]["host_packet_data_jdb"]["host_packet_electric_percentage"],
        80
    );

    drop(runtime);
    let _ = std::fs::remove_file(state_path);
}

#[tokio::test]
async fn managed_rules_recover_nonzero_power_over_first_local_zero_placeholder() {
    let mut config = AppConfig::default();
    config.rule_state.path = Some(unique_state_path("first-zero-placeholder"));
    let state_path = config.rule_state.path.clone().unwrap();
    config.rules = vec![RuleConfig {
        name: "low battery with recovered load".into(),
        condition: json!({"battery_below": 30, "output_power_above": 50}),
        action: json!({"run_command": ["capture", "zero-placeholder"]}),
        cooldown_minutes: Some(0),
        ..RuleConfig::default()
    }];
    let executor = Arc::new(CapturingExecutor::default());
    let mut runtime = ManagedRuleRuntime::from_config(
        &config,
        executor.clone(),
        vec![RuleDevice::new(DEVICE_KEY, std::iter::empty::<String>())],
    )
    .unwrap()
    .unwrap();
    assert!(runtime.initialize(100.0, "07:00").await.is_empty());

    let initial = observation_snapshot(vec![fresh_mqtt_observation(
        json!({"battery_percentage": 80, "host_packet_data_jdb": {"host_packet_voltage": 52.2}}),
        json!({"battery_percentage": 80, "host_packet_data_jdb": {"host_packet_voltage": 52.2}}),
        1,
    )]);
    assert!(
        runtime
            .observe_snapshot(&initial, 101.0, "07:01")
            .await
            .is_empty()
    );

    let mut gap = observation_snapshot(Vec::new());
    gap.devices[0].mqtt_resync = Some(unofficial_pecron_api_rs::MqttStatusResync {
        skipped_packets: 1,
        sequence: Some(2),
    });
    assert!(
        runtime
            .observe_snapshot(&gap, 102.0, "07:02")
            .await
            .is_empty()
    );

    let first_local_zero = observation_snapshot(vec![fresh_observation(
        TransportKind::Wifi,
        json!({"total_output_power": 0}),
    )]);
    assert!(
        runtime
            .observe_snapshot(&first_local_zero, 103.0, "07:03")
            .await
            .is_empty()
    );

    let mqtt_soc = observation_snapshot(vec![fresh_mqtt_observation(
        json!({"battery_percentage": 20}),
        json!({"battery_percentage": 20, "total_output_power": 100}),
        2,
    )]);
    assert_eq!(
        runtime
            .observe_snapshot(&mqtt_soc, 104.0, "07:04")
            .await
            .len(),
        1
    );
    let records = command_records(&executor, "zero-placeholder");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["data"]["total_output_power"], 100);

    drop(runtime);
    let _ = std::fs::remove_file(state_path);
}

#[tokio::test]
async fn managed_rules_preserve_empty_object_shape_over_scalar_cache_recovery() {
    let mut config = AppConfig::default();
    config.rule_state.path = Some(unique_state_path("empty-object-shape"));
    let state_path = config.rule_state.path.clone().unwrap();
    config.rules = vec![RuleConfig {
        name: "low battery captures empty object".into(),
        condition: json!({"battery_below": 30}),
        action: json!({"run_command": ["capture", "empty-object"]}),
        cooldown_minutes: Some(0),
        ..RuleConfig::default()
    }];
    let executor = Arc::new(CapturingExecutor::default());
    let mut runtime = ManagedRuleRuntime::from_config(
        &config,
        executor.clone(),
        vec![RuleDevice::new(DEVICE_KEY, std::iter::empty::<String>())],
    )
    .unwrap()
    .unwrap();
    assert!(runtime.initialize(100.0, "07:00").await.is_empty());

    let initial = observation_snapshot(vec![fresh_mqtt_observation(
        json!({"battery_percentage": 80, "custom_shape": "old", "total_output_power": 1, "host_packet_data_jdb": {"host_packet_voltage": 52.2}}),
        json!({"battery_percentage": 80, "custom_shape": "old", "total_output_power": 1, "host_packet_data_jdb": {"host_packet_voltage": 52.2}}),
        1,
    )]);
    assert!(
        runtime
            .observe_snapshot(&initial, 101.0, "07:01")
            .await
            .is_empty()
    );

    let mut gap = observation_snapshot(Vec::new());
    gap.devices[0].mqtt_resync = Some(unofficial_pecron_api_rs::MqttStatusResync {
        skipped_packets: 1,
        sequence: Some(2),
    });
    assert!(
        runtime
            .observe_snapshot(&gap, 102.0, "07:02")
            .await
            .is_empty()
    );

    let empty_shape = observation_snapshot(vec![fresh_observation(
        TransportKind::Wifi,
        json!({"custom_shape": {}}),
    )]);
    assert!(
        runtime
            .observe_snapshot(&empty_shape, 103.0, "07:03")
            .await
            .is_empty()
    );

    let recovered = observation_snapshot(vec![fresh_mqtt_observation(
        json!({"battery_percentage": 20}),
        json!({"battery_percentage": 20, "custom_shape": 2, "total_output_power": 1}),
        2,
    )]);
    assert_eq!(
        runtime
            .observe_snapshot(&recovered, 104.0, "07:04")
            .await
            .len(),
        1
    );
    let records = command_records(&executor, "empty-object");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["data"]["custom_shape"], json!({}));

    drop(runtime);
    let _ = std::fs::remove_file(state_path);
}

#[tokio::test]
async fn managed_rules_preserve_nested_local_field_over_changed_cache_shape() {
    let mut config = AppConfig::default();
    config.rule_state.path = Some(unique_state_path("nested-cache-shape"));
    let state_path = config.rule_state.path.clone().unwrap();
    config.rules = vec![RuleConfig {
        name: "fresh local voltage and MQTT load".into(),
        condition: json!({"voltage_above": 50, "output_power_above": 50}),
        action: json!({"run_command": ["capture", "nested-shape"]}),
        cooldown_minutes: Some(0),
        ..RuleConfig::default()
    }];
    let executor = Arc::new(CapturingExecutor::default());
    let mut runtime = ManagedRuleRuntime::from_config(
        &config,
        executor.clone(),
        vec![RuleDevice::new(DEVICE_KEY, std::iter::empty::<String>())],
    )
    .unwrap()
    .unwrap();
    assert!(runtime.initialize(100.0, "07:00").await.is_empty());

    let initial = observation_snapshot(vec![fresh_mqtt_observation(
        json!({
            "battery_percentage": 80,
            "host_packet_data_jdb": {"host_packet_voltage": 48.0},
            "total_output_power": 60
        }),
        json!({
            "battery_percentage": 80,
            "host_packet_data_jdb": {"host_packet_voltage": 48.0},
            "total_output_power": 60
        }),
        1,
    )]);
    assert!(
        runtime
            .observe_snapshot(&initial, 101.0, "07:01")
            .await
            .is_empty()
    );

    let mut gap = observation_snapshot(Vec::new());
    gap.devices[0].mqtt_resync = Some(unofficial_pecron_api_rs::MqttStatusResync {
        skipped_packets: 1,
        sequence: Some(2),
    });
    assert!(
        runtime
            .observe_snapshot(&gap, 102.0, "07:02")
            .await
            .is_empty()
    );

    let local_voltage = observation_snapshot(vec![fresh_observation(
        TransportKind::Wifi,
        json!({"host_packet_data_jdb": {"host_packet_voltage": 52.3}}),
    )]);
    assert!(
        runtime
            .observe_snapshot(&local_voltage, 103.0, "07:03")
            .await
            .is_empty()
    );

    let recovered = observation_snapshot(vec![fresh_mqtt_observation(
        json!({"battery_percentage": 20}),
        json!({
            "battery_percentage": 20,
            "host_packet_data_jdb": "{\"host_packet_voltage\":49.0}",
            "total_output_power": 60
        }),
        2,
    )]);
    assert_eq!(
        runtime
            .observe_snapshot(&recovered, 104.0, "07:04")
            .await
            .len(),
        1
    );
    let records = command_records(&executor, "nested-shape");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["voltage"], 52.3);
    assert_eq!(
        records[0]["data"]["host_packet_data_jdb"]["host_packet_voltage"],
        52.3
    );

    drop(runtime);
    let _ = std::fs::remove_file(state_path);
}

#[tokio::test]
async fn managed_rules_accept_first_post_gap_zero_soc_without_prior_soc_field() {
    let mut config = AppConfig::default();
    config.rule_state.path = Some(unique_state_path("first-zero-soc"));
    let state_path = config.rule_state.path.clone().unwrap();
    config.rules = vec![RuleConfig {
        name: "first zero SOC is fresh".into(),
        condition: json!({"battery_below": 30}),
        action: json!({"run_command": ["capture", "first-zero"]}),
        cooldown_minutes: Some(0),
        ..RuleConfig::default()
    }];
    let executor = Arc::new(CapturingExecutor::default());
    let mut runtime = ManagedRuleRuntime::from_config(
        &config,
        executor.clone(),
        vec![RuleDevice::new(DEVICE_KEY, std::iter::empty::<String>())],
    )
    .unwrap()
    .unwrap();
    assert!(runtime.initialize(100.0, "07:00").await.is_empty());

    let mut gap = observation_snapshot(Vec::new());
    gap.devices[0].mqtt_resync = Some(unofficial_pecron_api_rs::MqttStatusResync {
        skipped_packets: 1,
        sequence: Some(1),
    });
    assert!(
        runtime
            .observe_snapshot(&gap, 101.0, "07:01")
            .await
            .is_empty()
    );

    let voltage = observation_snapshot(vec![fresh_observation(
        TransportKind::Wifi,
        json!({"host_packet_data_jdb": {"host_packet_voltage": 52.2}}),
    )]);
    assert!(
        runtime
            .observe_snapshot(&voltage, 102.0, "07:02")
            .await
            .is_empty()
    );

    // Upstream stores a newly observed zero when the shared device map had no
    // SOC field; zero is a placeholder only when a prior value exists.
    let first_soc = observation_snapshot(vec![fresh_mqtt_observation(
        json!({"battery_percentage": 0}),
        json!({"battery_percentage": 0}),
        1,
    )]);
    assert_eq!(
        runtime
            .observe_snapshot(&first_soc, 103.0, "07:03")
            .await
            .len(),
        1
    );
    let records = command_records(&executor, "first-zero");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["battery_percent"], 0);

    drop(runtime);
    let _ = std::fs::remove_file(state_path);
}

#[tokio::test]
async fn managed_rules_reject_zero_mqtt_soc_against_newer_cross_source_soc() {
    let mut config = AppConfig::default();
    config.rule_state.path = Some(unique_state_path("cross-source-zero-soc"));
    let state_path = config.rule_state.path.clone().unwrap();
    config.rules = vec![RuleConfig {
        name: "low SOC must not use cache zero".into(),
        condition: json!({"battery_below": 30}),
        action: json!({"run_command": ["capture", "low-soc"]}),
        cooldown_minutes: Some(0),
        ..RuleConfig::default()
    }];
    let executor = Arc::new(CapturingExecutor::default());
    let mut runtime = ManagedRuleRuntime::from_config(
        &config,
        executor.clone(),
        vec![RuleDevice::new(DEVICE_KEY, std::iter::empty::<String>())],
    )
    .unwrap()
    .unwrap();
    assert!(runtime.initialize(100.0, "07:00").await.is_empty());

    let mut gap = observation_snapshot(Vec::new());
    gap.devices[0].mqtt_resync = Some(unofficial_pecron_api_rs::MqttStatusResync {
        skipped_packets: 1,
        sequence: Some(1),
    });
    assert!(
        runtime
            .observe_snapshot(&gap, 101.0, "07:01")
            .await
            .is_empty()
    );

    let fresh_wifi_soc = observation_snapshot(vec![fresh_observation(
        TransportKind::Wifi,
        json!({"battery_percentage": 80, "voltage": 52.3}),
    )]);
    assert!(
        runtime
            .observe_snapshot(&fresh_wifi_soc, 102.0, "07:02")
            .await
            .is_empty()
    );

    // The MQTT cache has just been seeded with zero, but upstream's shared
    // map already has a fresh 80% Wi-Fi reading, so zero remains a placeholder.
    let mqtt_zero = observation_snapshot(vec![fresh_mqtt_observation(
        json!({"battery_percentage": 0}),
        json!({"battery_percentage": 0}),
        1,
    )]);
    assert!(
        runtime
            .observe_snapshot(&mqtt_zero, 103.0, "07:03")
            .await
            .is_empty()
    );
    assert!(command_records(&executor, "low-soc").is_empty());

    drop(runtime);
    let _ = std::fs::remove_file(state_path);
}

#[tokio::test]
async fn managed_rules_preserve_explicit_empty_tsl_bool_over_mqtt_backfill() {
    let mut config = AppConfig::default();
    config.rule_state.path = Some(unique_state_path("empty-tsl-bool"));
    let state_path = config.rule_state.path.clone().unwrap();
    config.rules = vec![RuleConfig {
        name: "low battery captures empty switch".into(),
        condition: json!({"battery_below": 30}),
        action: json!({"run_command": ["capture", "empty-bool"]}),
        cooldown_minutes: Some(0),
        ..RuleConfig::default()
    }];
    let bool_property = TslProperty {
        datapoint_id: None,
        code: "custom_switch".into(),
        name: "Custom switch".into(),
        data_type: "BOOL".into(),
        sub_type: String::new(),
        writable: false,
        specs: None,
        enum_values: Vec::new(),
        int_spec: None,
    };
    let executor = Arc::new(CapturingExecutor::default());
    let mut runtime = ManagedRuleRuntime::from_config(
        &config,
        executor.clone(),
        vec![RuleDevice::new(DEVICE_KEY, std::iter::empty::<String>())],
    )
    .unwrap()
    .unwrap()
    .with_device_tsl(DEVICE_KEY, vec![bool_property]);
    assert!(runtime.initialize(100.0, "07:00").await.is_empty());

    let empty_wifi_switch = observation_snapshot(vec![fresh_observation(
        TransportKind::Wifi,
        json!({"custom_switch": ""}),
    )]);
    assert!(
        runtime
            .observe_snapshot(&empty_wifi_switch, 101.0, "07:01")
            .await
            .is_empty()
    );

    let partial_mqtt = observation_snapshot(vec![fresh_mqtt_observation(
        json!({"battery_percentage": 20}),
        json!({
            "battery_percentage": 20,
            "custom_switch": 1,
            "total_output_power": 1,
            "host_packet_data_jdb": {"host_packet_voltage": 52.2}
        }),
        1,
    )]);
    assert_eq!(
        runtime
            .observe_snapshot(&partial_mqtt, 102.0, "07:02")
            .await
            .len(),
        1
    );
    let records = command_records(&executor, "empty-bool");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["data"]["custom_switch"], "");

    drop(runtime);
    let _ = std::fs::remove_file(state_path);
}

#[tokio::test]
async fn managed_rules_do_not_treat_ignored_empty_rest_bool_as_authoritative() {
    let mut config = AppConfig::default();
    config.rule_state.path = Some(unique_state_path("ignored-empty-rest-bool"));
    let state_path = config.rule_state.path.clone().unwrap();
    config.rules = vec![RuleConfig {
        name: "low battery captures recovered BOOL".into(),
        condition: json!({"battery_below": 30}),
        action: json!({"run_command": ["capture", "rest-empty-bool"]}),
        cooldown_minutes: Some(0),
        ..RuleConfig::default()
    }];
    let bool_property = TslProperty {
        datapoint_id: None,
        code: "custom_switch".into(),
        name: "Custom switch".into(),
        data_type: "BOOL".into(),
        sub_type: String::new(),
        writable: false,
        specs: None,
        enum_values: Vec::new(),
        int_spec: None,
    };
    let executor = Arc::new(CapturingExecutor::default());
    let mut runtime = ManagedRuleRuntime::from_config(
        &config,
        executor.clone(),
        vec![RuleDevice::new(DEVICE_KEY, std::iter::empty::<String>())],
    )
    .unwrap()
    .unwrap()
    .with_device_tsl(DEVICE_KEY, vec![bool_property]);
    assert!(runtime.initialize(100.0, "07:00").await.is_empty());

    let initial = observation_snapshot(vec![fresh_mqtt_observation(
        json!({"battery_percentage": 80, "custom_switch": 1, "total_output_power": 1, "host_packet_data_jdb": {"host_packet_voltage": 52.2}}),
        json!({"battery_percentage": 80, "custom_switch": 1, "total_output_power": 1, "host_packet_data_jdb": {"host_packet_voltage": 52.2}}),
        1,
    )]);
    assert!(
        runtime
            .observe_snapshot(&initial, 101.0, "07:01")
            .await
            .is_empty()
    );

    let mut empty_rest_observation =
        fresh_observation(TransportKind::CloudRest, json!({"custom_switch": ""}));
    empty_rest_observation.telemetry = DeviceTelemetry::from_api(&[json!({
        "resourceCode": "custom_switch",
        "resourceValce": "",
        "dataType": "BOOL"
    })]);
    let empty_rest = observation_snapshot(vec![empty_rest_observation]);
    assert!(
        runtime
            .observe_snapshot(&empty_rest, 102.0, "07:02")
            .await
            .is_empty()
    );

    let mut gap = observation_snapshot(Vec::new());
    gap.devices[0].mqtt_resync = Some(unofficial_pecron_api_rs::MqttStatusResync {
        skipped_packets: 1,
        sequence: Some(2),
    });
    assert!(
        runtime
            .observe_snapshot(&gap, 103.0, "07:03")
            .await
            .is_empty()
    );

    let recovered = observation_snapshot(vec![fresh_mqtt_observation(
        json!({"battery_percentage": 20}),
        json!({"battery_percentage": 20, "custom_switch": 0, "total_output_power": 1}),
        2,
    )]);
    assert_eq!(
        runtime
            .observe_snapshot(&recovered, 104.0, "07:04")
            .await
            .len(),
        1
    );
    let records = command_records(&executor, "rest-empty-bool");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["data"]["custom_switch"], 0);

    drop(runtime);
    let _ = std::fs::remove_file(state_path);
}

#[tokio::test]
async fn managed_rules_drop_first_empty_rest_bool_before_mqtt_backfill() {
    let mut config = AppConfig::default();
    config.rule_state.path = Some(unique_state_path("first-empty-rest-bool"));
    let state_path = config.rule_state.path.clone().unwrap();
    config.rules = vec![RuleConfig {
        name: "low battery captures first MQTT switch".into(),
        condition: json!({"battery_below": 30}),
        action: json!({"run_command": ["capture", "first-rest-empty"]}),
        cooldown_minutes: Some(0),
        ..RuleConfig::default()
    }];
    let bool_property = TslProperty {
        datapoint_id: None,
        code: "custom_switch".into(),
        name: "Custom switch".into(),
        data_type: "BOOL".into(),
        sub_type: String::new(),
        writable: false,
        specs: None,
        enum_values: Vec::new(),
        int_spec: None,
    };
    let executor = Arc::new(CapturingExecutor::default());
    let mut runtime = ManagedRuleRuntime::from_config(
        &config,
        executor.clone(),
        vec![RuleDevice::new(DEVICE_KEY, std::iter::empty::<String>())],
    )
    .unwrap()
    .unwrap()
    .with_device_tsl(DEVICE_KEY, vec![bool_property]);
    assert!(runtime.initialize(100.0, "07:00").await.is_empty());

    let mut first_rest = fresh_observation(TransportKind::CloudRest, json!({"custom_switch": ""}));
    first_rest.telemetry = DeviceTelemetry::from_api(&[json!({
        "resourceCode": "custom_switch",
        "resourceValce": "",
        "dataType": "BOOL"
    })]);
    let first_rest = observation_snapshot(vec![first_rest]);
    assert!(
        runtime
            .observe_snapshot(&first_rest, 101.0, "07:01")
            .await
            .is_empty()
    );

    let first_mqtt = observation_snapshot(vec![fresh_mqtt_observation(
        json!({"battery_percentage": 20}),
        json!({
            "battery_percentage": 20,
            "custom_switch": 1,
            "total_output_power": 1,
            "host_packet_data_jdb": {"host_packet_voltage": 52.2}
        }),
        1,
    )]);
    assert_eq!(
        runtime
            .observe_snapshot(&first_mqtt, 102.0, "07:02")
            .await
            .len(),
        1
    );
    let records = command_records(&executor, "first-rest-empty");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["data"]["custom_switch"], 1);

    drop(runtime);
    let _ = std::fs::remove_file(state_path);
}

#[tokio::test]
async fn managed_rules_keep_pre_gap_cross_source_soc_and_packs_untrusted_until_fresh() {
    let executor = Arc::new(CapturingExecutor::default());
    let mut config = config();
    config.rule_state.path = Some(unique_state_path("cross-source-gap"));
    let state_path = config.rule_state.path.clone().unwrap();
    let mut runtime = ManagedRuleRuntime::from_config(
        &config,
        executor.clone(),
        vec![RuleDevice::new(DEVICE_KEY, std::iter::empty::<String>())],
    )
    .unwrap()
    .unwrap();
    assert!(runtime.initialize(100.0, "07:00").await.is_empty());

    let pre_gap = observation_snapshot(vec![fresh_observation(
        TransportKind::CloudRest,
        json!({
            "battery_percentage": 20,
            "host_packet_data_jdb": {"host_packet_voltage": 52.4},
            "charging_pack_data_jdb": [{"charging_pack_status": 3}]
        }),
    )]);
    assert_eq!(
        runtime
            .observe_snapshot(&pre_gap, 101.0, "07:01")
            .await
            .len(),
        1
    );
    assert_eq!(command_records(&executor, "soc").len(), 1);

    let stale_accumulated = DeviceTelemetry::from_json(&json!({
        "battery_percentage": 20,
        "host_packet_data_jdb": {"host_packet_voltage": 52.4},
        "charging_pack_data_jdb": [{"charging_pack_status": 3}],
        "total_output_power": 42
    }))
    .unwrap();
    let mut after_gap = observation_snapshot(vec![fresh_observation(
        TransportKind::CloudMqtt,
        json!({"total_output_power": 42}),
    )]);
    after_gap.devices[0].mqtt_resync = Some(unofficial_pecron_api_rs::MqttStatusResync {
        skipped_packets: 1,
        sequence: None,
    });
    after_gap.devices[0].fresh_observations.as_mut().unwrap()[0].accumulated_telemetry =
        Some(stale_accumulated.clone());
    assert_eq!(
        runtime
            .observe_snapshot(&after_gap, 102.0, "07:02")
            .await
            .len(),
        1
    );
    assert_eq!(command_records(&executor, "soc").len(), 1);
    let power_after_gap = command_records(&executor, "power");
    assert_eq!(power_after_gap.len(), 1);
    assert_eq!(power_after_gap[0]["battery_percent"], -1);
    assert!(
        power_after_gap[0]["data"]
            .get("charging_pack_data_jdb")
            .is_none()
    );

    let mut recovered = observation_snapshot(vec![fresh_observation(
        TransportKind::CloudMqtt,
        json!({
            "battery_percentage": 20,
            "charging_pack_data_jdb": [{"charging_pack_status": 4}]
        }),
    )]);
    recovered.devices[0].fresh_observations.as_mut().unwrap()[0].accumulated_telemetry = Some(
        DeviceTelemetry::from_json(&json!({
            "battery_percentage": 20,
            "host_packet_data_jdb": {"host_packet_voltage": 52.4},
            "charging_pack_data_jdb": [{"charging_pack_status": 4}],
            "total_output_power": 42
        }))
        .unwrap(),
    );
    assert_eq!(
        runtime
            .observe_snapshot(&recovered, 103.0, "07:03")
            .await
            .len(),
        2
    );
    assert_eq!(command_records(&executor, "soc").len(), 2);
    assert_eq!(command_records(&executor, "power").len(), 2);
    let recovered_power = command_records(&executor, "power").pop().unwrap();
    assert_eq!(recovered_power["battery_percent"], 20);
    assert_eq!(
        recovered_power["data"]["charging_pack_data_jdb"][0]["charging_pack_status"],
        4
    );

    drop(runtime);
    let _ = std::fs::remove_file(state_path);
}

async fn wait_for_power(cache: &MqttStatusCache, expected: i64) {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if cache
                .read_status(DEVICE_KEY)
                .await
                .ok()
                .flatten()
                .and_then(|observation| observation.values.get("total_output_power").cloned())
                == Some(json!(expected))
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("synthetic event consumer should catch up");
}

#[tokio::test]
async fn mqtt_ingress_gap_gates_only_stale_soc_and_pack_rule_inputs_until_each_recovers() {
    let device = Device {
        device_key: DEVICE_KEY.into(),
        product_key: "synthetic-product".into(),
        device_name: "Rule MQTT Gap Test".into(),
        product_name: "E1500LFP".into(),
        ..Device::default()
    };
    let cache = Arc::new(MqttStatusCache::default());
    let mqtt_reader: Arc<dyn unofficial_pecron_api_rs::StatusSource> = Arc::new(cache.subscribe());
    let coordinator = Arc::new(
        TransportCoordinator::new(
            TransportPolicy::new(TransportMode::MqttOnly, Duration::from_secs(70)).unwrap(),
            &device.product_name,
            vec![mqtt_reader],
        )
        .unwrap(),
    );
    let monitor = Monitor::new(
        MonitorPolicy::new(Duration::from_secs(70), TransportMode::MqttOnly).unwrap(),
        vec![MonitorDevice::new(device, coordinator)],
    )
    .unwrap();

    let executor = Arc::new(CapturingExecutor::default());
    let mut runtime = ManagedRuleRuntime::from_config(
        &config(),
        executor.clone(),
        vec![RuleDevice::new(DEVICE_KEY, std::iter::empty::<String>())],
    )
    .unwrap()
    .unwrap();
    assert!(runtime.initialize(100.0, "07:00").await.is_empty());

    let initial = json!({
        "battery_percentage": 80,
        "host_packet_data_jdb": {
            "host_packet_voltage": 52.8,
            "host_packet_electric_percentage": 80
        },
        "add_bat_status_hm": true,
        "charging_pack_data_jdb": [{
            "charging_pack_status": 3,
            "charging_pack_battery": 76
        }],
        "total_output_power": 10
    });
    assert!(
        cache
            .record_event(&telemetry_event(initial.clone(), initial.clone()))
            .await
    );
    let initial_snapshot = monitor.poll_once().await.unwrap();
    assert_eq!(
        runtime
            .observe_snapshot(&initial_snapshot, 101.0, "07:01")
            .await
            .len(),
        1,
        "fresh ordinary power is evaluated before any ingress gap"
    );
    assert!(command_records(&executor, "soc").is_empty());
    let initial_power = command_records(&executor, "power");
    assert_eq!(initial_power.len(), 1);
    assert_eq!(initial_power[0]["battery_percent"], 80);
    assert_eq!(initial_power[0]["data"]["add_bat_status_hm"], true);
    assert_eq!(
        initial_power[0]["data"]["charging_pack_data_jdb"][0]["charging_pack_status"],
        3
    );

    // The upstream listener can drop telemetry while the later retained MQTT
    // power events already carry accumulated state containing that lost SOC
    // threshold crossing and pack detach.
    let (sender, receiver) = tokio::sync::broadcast::channel(128);
    let dropped_transition = json!({
        "battery_percentage": 20,
        "host_packet_data_jdb": json!({
            "host_packet_voltage": 53.1,
            "host_packet_electric_percentage": 20
        }).to_string(),
        "add_bat_status_hm": false,
        "charging_pack_data_jdb": [{"charging_pack_status": 4}],
        "total_output_power": 20
    });
    sender
        .send(CloudMqttEvent::Disconnected {
            reason: "synthetic dropped disconnect".into(),
        })
        .unwrap();
    sender
        .send(telemetry_event(
            dropped_transition.clone(),
            dropped_transition.clone(),
        ))
        .unwrap();
    // Reconnect is retained, but it contains no fresh device fields and must
    // not restore SOC or pack provenance by itself.
    sender.send(CloudMqttEvent::Connected).unwrap();
    let mut accumulated = dropped_transition;
    for power in 1..=127 {
        accumulated["total_output_power"] = json!(power);
        sender
            .send(telemetry_event(
                json!({"total_output_power": power}),
                accumulated.clone(),
            ))
            .unwrap();
    }
    let (guidance_sender, _guidance_receiver) = tokio::sync::mpsc::unbounded_channel();
    let (shutdown_sender, shutdown_receiver) = tokio::sync::watch::channel(false);
    let observer_cache = cache.clone();
    let observer = tokio::spawn(async move {
        observer_cache
            .run_cloud_mqtt_events(receiver, shutdown_receiver, guidance_sender)
            .await;
    });
    wait_for_power(&cache, 127).await;

    let after_gap = monitor.poll_once().await.unwrap();
    let status = &after_gap.devices[0];
    assert_eq!(status.mqtt_ingress_resync.unwrap().generation, 1);
    let first_replayed_delta = &status.fresh_observations.as_ref().unwrap()[0];
    assert_eq!(
        first_replayed_delta
            .accumulated_telemetry
            .as_ref()
            .unwrap()
            .raw["battery_percentage"],
        20,
        "the accumulator has the low-SOC value whose delivery was dropped"
    );
    assert_eq!(
        first_replayed_delta
            .accumulated_telemetry
            .as_ref()
            .unwrap()
            .raw["charging_pack_data_jdb"][0]["charging_pack_status"],
        4,
        "the accumulator has the pack detach whose delivery was dropped"
    );
    assert_eq!(
        first_replayed_delta
            .accumulated_telemetry
            .as_ref()
            .unwrap()
            .raw["add_bat_status_hm"],
        false,
        "the accumulator has the expansion-battery change whose delivery was dropped"
    );
    let gap_outcomes = runtime.observe_snapshot(&after_gap, 102.0, "07:02").await;
    assert_eq!(gap_outcomes.len(), 127, "all fresh power deltas progress");
    assert!(command_records(&executor, "soc").is_empty());
    let after_gap_power = command_records(&executor, "power");
    assert_eq!(after_gap_power.len(), 128);
    for context in &after_gap_power[1..] {
        assert_eq!(context["battery_percent"], -1);
        assert!(context["data"].get("battery_percentage").is_none());
        let host_packet: Value = serde_json::from_str(
            context["data"]["host_packet_data_jdb"]
                .as_str()
                .expect("string-encoded host packet should be preserved"),
        )
        .unwrap();
        assert_eq!(host_packet["host_packet_voltage"], 53.1);
        assert!(host_packet.get("host_packet_electric_percentage").is_none());
        assert!(context["data"].get("charging_pack_data_jdb").is_none());
        assert!(context["data"].get("add_bat_status_hm").is_none());
    }

    // A freshly initialized managed runtime replaying a serialized post-gap
    // snapshot sees the gap generation before its retained power deltas; it
    // must make the same field-specific decision as the long-lived runtime.
    let replay_executor = Arc::new(CapturingExecutor::default());
    let mut replay_runtime = ManagedRuleRuntime::from_config(
        &config(),
        replay_executor.clone(),
        vec![RuleDevice::new(DEVICE_KEY, std::iter::empty::<String>())],
    )
    .unwrap()
    .unwrap();
    assert!(replay_runtime.initialize(102.0, "07:02").await.is_empty());
    let mut serialized_replay: MonitorSnapshot =
        serde_json::from_value(serde_json::to_value(&after_gap).unwrap()).unwrap();
    // A serialized monitor snapshot owns its packet history after round-trip;
    // replay must start from that serialized value rather than the original.
    serialized_replay.collected_at_unix_ms = after_gap.collected_at_unix_ms;
    assert_eq!(
        replay_runtime
            .observe_snapshot(&serialized_replay, 102.0, "07:02")
            .await
            .len(),
        127
    );
    assert!(command_records(&replay_executor, "soc").is_empty());
    assert_eq!(
        command_records(&replay_executor, "power")[0]["battery_percent"],
        -1
    );

    // A rejected local shutdown zero frame must not restore SOC provenance.
    // Replaying the later MQTT accumulator below contains the stale low value
    // but no fresh SOC observation, so the low-SOC rule remains gated.
    let local_executor = Arc::new(CapturingExecutor::default());
    let mut local_runtime = ManagedRuleRuntime::from_config(
        &config(),
        local_executor.clone(),
        vec![RuleDevice::new(DEVICE_KEY, std::iter::empty::<String>())],
    )
    .unwrap()
    .unwrap();
    assert!(local_runtime.initialize(102.0, "07:02").await.is_empty());
    let mut gap_marker = after_gap.clone();
    gap_marker.devices[0].fresh_observations = Some(Vec::new());
    assert!(
        local_runtime
            .observe_snapshot(&gap_marker, 102.0, "07:02")
            .await
            .is_empty()
    );
    let mut local_shutdown = gap_marker.clone();
    local_shutdown.devices[0].mqtt_ingress_resync = None;
    local_shutdown.devices[0].fresh_observations = Some(vec![
        unofficial_pecron_api_rs::transport::selection::FreshTelemetryObservation {
            source: TransportKind::Wifi,
            telemetry: DeviceTelemetry::from_json(&json!({
                "battery_percentage": 0,
                "total_input_power": 0,
                "total_output_power": 0,
                "remain_time": 0
            }))
            .unwrap(),
            accumulated_telemetry: None,
            mqtt_sequence: None,
            observed_at: tokio::time::Instant::now(),
            ..Default::default()
        },
    ]);
    assert!(
        local_runtime
            .observe_snapshot(&local_shutdown, 102.5, "07:02")
            .await
            .is_empty()
    );
    let mut stale_cloud_snapshot = local_shutdown;
    stale_cloud_snapshot.devices[0].fresh_observations = Some(vec![
        unofficial_pecron_api_rs::transport::selection::FreshTelemetryObservation {
            source: TransportKind::CloudMqtt,
            telemetry: DeviceTelemetry::from_json(&json!({"total_output_power": 130})).unwrap(),
            accumulated_telemetry: Some(
                DeviceTelemetry::from_json(&json!({
                    "battery_percentage": 20,
                    "host_packet_data_jdb": json!({
                        "host_packet_voltage": 53.1,
                        "host_packet_electric_percentage": 20
                    }).to_string(),
                    "charging_pack_data_jdb": [{"charging_pack_status": 4}],
                    "total_output_power": 130
                }))
                .unwrap(),
            ),
            mqtt_sequence: None,
            observed_at: tokio::time::Instant::now(),
            ..Default::default()
        },
    ]);
    let local_gap_outcomes = local_runtime
        .observe_snapshot(&stale_cloud_snapshot, 103.0, "07:03")
        .await;
    assert_eq!(local_gap_outcomes.len(), 1);
    assert!(command_records(&local_executor, "soc").is_empty());
    let local_gap_power = command_records(&local_executor, "power");
    assert_eq!(local_gap_power.len(), 1);
    assert_eq!(local_gap_power[0]["battery_percent"], -1);
    assert!(
        local_gap_power[0]["data"]
            .get("battery_percentage")
            .is_none()
    );

    // Empty cache reads and more power-only deltas must not replay stale SOC
    // or pack data. This also pins exact event-driven recovery rather than
    // making recovery depend on an arbitrary number of polls.
    let quiet = monitor.poll_once().await.unwrap();
    assert!(
        quiet.devices[0]
            .fresh_observations
            .as_ref()
            .unwrap()
            .is_empty()
    );
    assert!(
        runtime
            .observe_snapshot(&quiet, 103.0, "07:03")
            .await
            .is_empty()
    );
    let mut last_post_gap_snapshot = None;
    for power in [128, 129] {
        accumulated["total_output_power"] = json!(power);
        let delta = if power == 128 {
            json!({
                "total_output_power": power,
                // Upstream's accumulator ignores these numeric zero
                // placeholders while retaining the prior nonzero SOC.
                "battery_percentage": 0
            })
        } else {
            json!({"total_output_power": power})
        };
        sender
            .send(telemetry_event(delta, accumulated.clone()))
            .unwrap();
        wait_for_power(&cache, power).await;
        let snapshot = monitor.poll_once().await.unwrap();
        last_post_gap_snapshot = Some(snapshot.clone());
        assert_eq!(
            runtime
                .observe_snapshot(&snapshot, 103.0 + (power - 127) as f64, "07:04")
                .await
                .len(),
            1
        );
    }
    assert!(command_records(&executor, "soc").is_empty());
    let power_records = command_records(&executor, "power");
    assert_eq!(power_records.len(), 130);
    for context in &power_records[128..] {
        assert_eq!(context["battery_percent"], -1);
        assert!(context["data"].get("charging_pack_data_jdb").is_none());
    }

    // A later marker-free serialized poll still carries the persistent gap
    // epoch. A newly started runtime must not trust the retained accumulator
    // merely because it did not receive the original one-shot marker.
    let later_snapshot = last_post_gap_snapshot.unwrap();
    assert!(later_snapshot.devices[0].mqtt_ingress_resync.is_none());
    assert_eq!(later_snapshot.devices[0].mqtt_gap_generation, Some(1));
    let replay_executor = Arc::new(CapturingExecutor::default());
    let mut later_replay_runtime = ManagedRuleRuntime::from_config(
        &config(),
        replay_executor.clone(),
        vec![RuleDevice::new(DEVICE_KEY, std::iter::empty::<String>())],
    )
    .unwrap()
    .unwrap();
    assert!(
        later_replay_runtime
            .initialize(104.0, "07:05")
            .await
            .is_empty()
    );
    let serialized_later: MonitorSnapshot =
        serde_json::from_value(serde_json::to_value(&later_snapshot).unwrap()).unwrap();
    assert_eq!(
        later_replay_runtime
            .observe_snapshot(&serialized_later, 104.0, "07:05")
            .await
            .len(),
        1
    );
    assert!(command_records(&replay_executor, "soc").is_empty());
    assert_eq!(
        command_records(&replay_executor, "power")[0]["battery_percent"],
        -1
    );

    // A zero placeholder after nonzero accumulated power must not overwrite
    // that value. The separate below-50W contract below verifies the rule sees
    // the preserved 42 W after ingress recovery.

    // A fresh SOC-only delta re-enables the battery rule and SOC field while
    // leaving the unobserved pack state suppressed.
    let soc_update =
        json!({"battery_percentage": 20, "host_packet_data_jdb": {"host_packet_voltage": 53.1}});
    accumulated["host_packet_data_jdb"] = soc_update["host_packet_data_jdb"].clone();
    accumulated["battery_percentage"] = json!(20);
    accumulated["total_output_power"] = json!(130);
    sender
        .send(telemetry_event(soc_update.clone(), accumulated.clone()))
        .unwrap();
    wait_for_power(&cache, 130).await;
    let soc_snapshot = monitor.poll_once().await.unwrap();
    assert_eq!(
        runtime
            .observe_snapshot(&soc_snapshot, 106.0, "07:06")
            .await
            .len(),
        2,
        "the fresh SOC rule and unrelated power rule both run"
    );
    let low_soc = command_records(&executor, "soc");
    assert_eq!(low_soc.len(), 1);
    assert_eq!(low_soc[0]["battery_percent"], 20);
    let after_soc = command_records(&executor, "power");
    assert_eq!(after_soc.last().unwrap()["data"]["battery_percentage"], 20);
    assert!(
        after_soc.last().unwrap()["data"]
            .get("charging_pack_data_jdb")
            .is_none()
    );

    // The SOC field is now trusted, but a zero-power delta still leaves the
    // accumulated power at 130 W; the pack field remains independently stale.
    accumulated["total_output_power"] = json!(130);
    sender
        .send(telemetry_event(
            json!({"total_output_power": 0}),
            accumulated.clone(),
        ))
        .unwrap();
    wait_for_power(&cache, 130).await;
    let recovered_zero_snapshot = monitor.poll_once().await.unwrap();
    assert_eq!(
        runtime
            .observe_snapshot(&recovered_zero_snapshot, 106.5, "07:06")
            .await
            .len(),
        2
    );
    let zero_records = command_records(&executor, "zero");
    assert!(zero_records.is_empty());
    assert_eq!(command_records(&executor, "soc").len(), 2);
    assert_eq!(command_records(&executor, "soc").len(), 2);

    // Pack detach and attach arrays independently restore pack provenance;
    // subsequent power-only deltas continue using only that latest observed
    // pack array while keeping the fresh SOC.
    let detached = json!([{"charging_pack_status": 4, "charging_pack_battery": 0}]);
    accumulated["charging_pack_data_jdb"] = detached.clone();
    accumulated["total_output_power"] = json!(131);
    sender
        .send(telemetry_event(
            json!({"charging_pack_data_jdb": detached}),
            accumulated.clone(),
        ))
        .unwrap();
    wait_for_power(&cache, 131).await;
    let detach_snapshot = monitor.poll_once().await.unwrap();
    runtime
        .observe_snapshot(&detach_snapshot, 107.0, "07:07")
        .await;
    let detached_context = command_records(&executor, "power").pop().unwrap();
    assert_eq!(detached_context["battery_percent"], 20);
    assert_eq!(
        detached_context["data"]["charging_pack_data_jdb"][0]["charging_pack_status"],
        4
    );

    let attached = json!([{"charging_pack_status": 3, "charging_pack_battery": 65}]);
    accumulated["charging_pack_data_jdb"] = attached.clone();
    accumulated["total_output_power"] = json!(132);
    sender
        .send(telemetry_event(
            json!({"charging_pack_data_jdb": attached}),
            accumulated.clone(),
        ))
        .unwrap();
    wait_for_power(&cache, 132).await;
    let attach_snapshot = monitor.poll_once().await.unwrap();
    runtime
        .observe_snapshot(&attach_snapshot, 108.0, "07:08")
        .await;
    let attached_context = command_records(&executor, "power").pop().unwrap();
    assert_eq!(attached_context["data"]["battery_percentage"], 20);
    assert_eq!(
        attached_context["data"]["charging_pack_data_jdb"][0]["charging_pack_battery"],
        65
    );

    shutdown_sender.send(true).unwrap();
    observer.await.unwrap();
}

#[tokio::test]
async fn mqtt_zero_power_placeholder_after_gap_evaluates_preserved_42w_without_stale_soc_or_pack() {
    let device = Device {
        device_key: DEVICE_KEY.into(),
        product_key: "synthetic-product".into(),
        device_name: "Zero Placeholder Rule Test".into(),
        product_name: "E1500LFP".into(),
        ..Device::default()
    };
    let cache = Arc::new(MqttStatusCache::default());
    let mqtt_reader: Arc<dyn unofficial_pecron_api_rs::StatusSource> = Arc::new(cache.subscribe());
    let coordinator = Arc::new(
        TransportCoordinator::new(
            TransportPolicy::new(TransportMode::MqttOnly, Duration::from_secs(70)).unwrap(),
            &device.product_name,
            vec![mqtt_reader],
        )
        .unwrap(),
    );
    let monitor = Monitor::new(
        MonitorPolicy::new(Duration::from_secs(70), TransportMode::MqttOnly).unwrap(),
        vec![MonitorDevice::new(device, coordinator)],
    )
    .unwrap();

    let mut config = AppConfig::default();
    config.rule_state.path = Some(std::env::temp_dir().join(format!(
        "pecron-rule-zero-placeholder-{}.json",
        std::process::id()
    )));
    config.rules = vec![RuleConfig {
        name: "below 50 W".into(),
        condition: json!({"output_power_below": 50}),
        action: json!({"run_command": ["capture", "low_power"]}),
        cooldown_minutes: Some(0),
        ..RuleConfig::default()
    }];
    let executor = Arc::new(CapturingExecutor::default());
    let mut runtime = ManagedRuleRuntime::from_config(
        &config,
        executor.clone(),
        vec![RuleDevice::new(DEVICE_KEY, std::iter::empty::<String>())],
    )
    .unwrap()
    .unwrap();
    assert!(runtime.initialize(200.0, "08:00").await.is_empty());

    let prior_42w = json!({
        "total_output_power": 42,
        "battery_percentage": 80,
        "host_packet_data_jdb": {"host_packet_voltage": 52.2},
        "charging_pack_data_jdb": [{"charging_pack_status": 3}]
    });
    cache
        .record_event(&telemetry_event(prior_42w.clone(), prior_42w.clone()))
        .await;
    let initial = monitor.poll_once().await.unwrap();
    assert_eq!(
        runtime
            .observe_snapshot(&initial, 201.0, "08:01")
            .await
            .len(),
        1
    );

    // Overflow the cache observer's broadcast queue so the following retained
    // zero placeholder carries accumulated SOC and pack data across a known
    // ingress gap. The 42 W value reflects Pecron's zero-placeholder merge.
    let (events, receiver) = tokio::sync::broadcast::channel(1);
    events
        .send(CloudMqttEvent::Disconnected {
            reason: "synthetic ingress gap".into(),
        })
        .unwrap();
    events
        .send(telemetry_event(
            json!({"battery_percentage": 20}),
            json!({
                "battery_percentage": 20,
                "charging_pack_data_jdb": [{"charging_pack_status": 4}],
                "total_output_power": 42
            }),
        ))
        .unwrap();
    events.send(CloudMqttEvent::Connected).unwrap();
    events
        .send(telemetry_event(
            json!({"total_output_power": 0, "battery_percentage": -1}),
            json!({
                "battery_percentage": -1,
                "charging_pack_data_jdb": [{"charging_pack_status": 4}],
                "total_output_power": 42
            }),
        ))
        .unwrap();
    let (guidance_sender, _guidance_receiver) = tokio::sync::mpsc::unbounded_channel();
    let (shutdown_sender, shutdown_receiver) = tokio::sync::watch::channel(false);
    let observer_cache = cache.clone();
    let observer = tokio::spawn(async move {
        observer_cache
            .run_cloud_mqtt_events(receiver, shutdown_receiver, guidance_sender)
            .await;
    });

    let after_gap = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let snapshot = monitor.poll_once().await.unwrap();
            if snapshot.devices[0].mqtt_ingress_resync.is_some()
                && snapshot.devices[0]
                    .fresh_observations
                    .as_ref()
                    .is_some_and(|observations| !observations.is_empty())
            {
                break snapshot;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("broadcast overflow should create an MQTT ingress marker");
    assert_eq!(
        runtime
            .observe_snapshot(&after_gap, 202.0, "08:02")
            .await
            .len(),
        1
    );
    let records = command_records(&executor, "low_power");
    assert_eq!(records.len(), 2);
    assert_eq!(records[1]["data"]["total_output_power"], 42);
    assert_eq!(records[1]["battery_percent"], -1);
    assert!(records[1]["data"].get("battery_percentage").is_none());
    assert!(records[1]["data"].get("charging_pack_data_jdb").is_none());

    shutdown_sender.send(true).unwrap();
    observer.await.unwrap();
}

#[tokio::test]
async fn mqtt_rule_fields_recover_from_incomplete_packets_and_each_queue_gap() {
    use unofficial_pecron_api_rs::transport::selection::{
        FreshTelemetryObservation, MqttStatusResync,
    };

    let device = Device {
        device_key: DEVICE_KEY.into(),
        product_key: "synthetic-product".into(),
        device_name: "Incomplete Rule Packet Test".into(),
        product_name: "E1500LFP".into(),
        ..Device::default()
    };
    let cache = Arc::new(MqttStatusCache::default());
    let mqtt_reader: Arc<dyn unofficial_pecron_api_rs::StatusSource> = Arc::new(cache.subscribe());
    let coordinator = Arc::new(
        TransportCoordinator::new(
            TransportPolicy::new(TransportMode::MqttOnly, Duration::from_secs(70)).unwrap(),
            &device.product_name,
            vec![mqtt_reader],
        )
        .unwrap(),
    );
    let monitor = Monitor::new(
        MonitorPolicy::new(Duration::from_secs(70), TransportMode::MqttOnly).unwrap(),
        vec![MonitorDevice::new(device, coordinator)],
    )
    .unwrap();
    let mut config = AppConfig::default();
    config.rule_state.path = Some(std::env::temp_dir().join(format!(
        "pecron-rule-incomplete-packet-{}.json",
        std::process::id()
    )));
    config.rules = vec![
        RuleConfig {
            name: "low SOC".into(),
            condition: json!({"battery_below": 30}),
            action: json!({"run_command": ["capture", "soc"]}),
            cooldown_minutes: Some(0),
            ..RuleConfig::default()
        },
        RuleConfig {
            name: "observed power".into(),
            condition: json!({"output_power_above": 0.5}),
            action: json!({"run_command": ["capture", "power"]}),
            cooldown_minutes: Some(0),
            ..RuleConfig::default()
        },
    ];
    let executor = Arc::new(CapturingExecutor::default());
    let mut runtime = ManagedRuleRuntime::from_config(
        &config,
        executor.clone(),
        vec![RuleDevice::new(DEVICE_KEY, std::iter::empty::<String>())],
    )
    .unwrap()
    .unwrap();
    assert!(runtime.initialize(300.0, "09:00").await.is_empty());

    let mut gap = monitor.poll_once().await.unwrap();
    gap.devices[0].mqtt_resync = Some(MqttStatusResync {
        skipped_packets: 1,
        sequence: None,
    });
    gap.devices[0].fresh_observations = Some(Vec::new());
    assert!(
        runtime
            .observe_snapshot(&gap, 301.0, "09:01")
            .await
            .is_empty()
    );

    // This packet has valid field values but no power or voltage, so it cannot
    // drive a rule by itself. It still restores each independently observed
    // field, including explicit false and the JSON-string host packet shape.
    let incomplete = json!({
        "battery_percentage": 20,
        "host_packet_data_jdb": "{\"host_packet_electric_percentage\":20}",
        "charging_pack_data_jdb": [],
        "add_bat_status_hm": false
    });
    let mut recovery = gap.clone();
    recovery.devices[0].mqtt_resync = None;
    recovery.devices[0].fresh_observations = Some(vec![FreshTelemetryObservation {
        source: TransportKind::CloudMqtt,
        telemetry: DeviceTelemetry::from_json(&incomplete).unwrap(),
        accumulated_telemetry: Some(DeviceTelemetry::from_json(&incomplete).unwrap()),
        mqtt_sequence: None,
        observed_at: tokio::time::Instant::now(),
        ..Default::default()
    }]);
    assert!(
        runtime
            .observe_snapshot(&recovery, 302.0, "09:02")
            .await
            .is_empty()
    );
    assert!(command_records(&executor, "soc").is_empty());
    assert!(command_records(&executor, "power").is_empty());

    // The next power packet can evaluate rules using those restored fields.
    // Stale accumulated aliases intentionally disagree with the fresh packet.
    let stale_accumulated = json!({
        "battery_percentage": 90,
        "host_packet_data_jdb": "{\"host_packet_electric_percentage\":90}",
        "charging_pack_data_jdb": [{"charging_pack_status": 4}],
        "add_bat_status_hm": true,
        "total_output_power": 42
    });
    let power_delta = json!({"total_output_power": 42});
    let power_and_voltage =
        json!({"total_output_power": 42, "host_packet_data_jdb": {"host_packet_voltage": 52.2}});
    let mut accumulated_with_voltage = stale_accumulated.clone();
    accumulated_with_voltage["host_packet_data_jdb"] =
        json!({"host_packet_voltage": 52.2,"host_packet_electric_percentage": 90});
    let mut after_recovery = recovery.clone();
    after_recovery.devices[0].fresh_observations = Some(vec![FreshTelemetryObservation {
        source: TransportKind::CloudMqtt,
        telemetry: DeviceTelemetry::from_json(&power_and_voltage).unwrap(),
        accumulated_telemetry: Some(DeviceTelemetry::from_json(&accumulated_with_voltage).unwrap()),
        mqtt_sequence: None,
        observed_at: tokio::time::Instant::now(),
        ..Default::default()
    }]);
    assert_eq!(
        runtime
            .observe_snapshot(&after_recovery, 303.0, "09:03")
            .await
            .len(),
        2,
        "the next useful packet evaluates rules with independently recovered fields"
    );
    let soc = command_records(&executor, "soc").pop().unwrap();
    assert_eq!(soc["battery_percent"], 20);
    let power = command_records(&executor, "power").pop().unwrap();
    assert_eq!(power["battery_percent"], 20);
    assert_eq!(power["data"]["battery_percentage"], 20);
    let host_packet = &power["data"]["host_packet_data_jdb"];
    assert_eq!(host_packet["host_packet_electric_percentage"], 20);
    assert_eq!(power["data"]["charging_pack_data_jdb"], json!([]));
    assert_eq!(power["data"]["add_bat_status_hm"], false);

    // A second read reports another queue loss while the marker remains set
    // from the prior read. It must invalidate the fields observed after the
    // first loss even though no marker-free status separated the two reads.
    let mut second_gap = after_recovery.clone();
    second_gap.devices[0].mqtt_resync = Some(MqttStatusResync {
        skipped_packets: 1,
        sequence: None,
    });
    second_gap.devices[0].fresh_observations = Some(Vec::new());
    assert!(
        runtime
            .observe_snapshot(&second_gap, 304.0, "09:04")
            .await
            .is_empty()
    );

    let mut after_loss = after_recovery;
    after_loss.devices[0].mqtt_resync = None;
    after_loss.devices[0].fresh_observations = Some(vec![FreshTelemetryObservation {
        source: TransportKind::CloudMqtt,
        telemetry: DeviceTelemetry::from_json(&power_delta).unwrap(),
        accumulated_telemetry: Some(DeviceTelemetry::from_json(&stale_accumulated).unwrap()),
        mqtt_sequence: None,
        observed_at: tokio::time::Instant::now(),
        ..Default::default()
    }]);
    assert_eq!(
        runtime
            .observe_snapshot(&after_loss, 305.0, "09:05")
            .await
            .len(),
        1,
        "power remains usable after the second field-specific gap"
    );
    assert_eq!(command_records(&executor, "soc").len(), 1);
    let power = command_records(&executor, "power").pop().unwrap();
    assert_eq!(power["battery_percent"], -1);
    assert!(power["data"].get("battery_percentage").is_none());
    assert!(power["data"].get("charging_pack_data_jdb").is_none());
    assert!(power["data"].get("add_bat_status_hm").is_none());

    // Consecutive resync snapshots can both carry a marker. A separate
    // runtime proves the second one invalidates values restored after the
    // first marker, even though no marker-free read intervened.
    let repeated_executor = Arc::new(CapturingExecutor::default());
    let mut repeated_runtime = ManagedRuleRuntime::from_config(
        &config,
        repeated_executor.clone(),
        vec![RuleDevice::new(DEVICE_KEY, std::iter::empty::<String>())],
    )
    .unwrap()
    .unwrap();
    assert!(repeated_runtime.initialize(400.0, "10:00").await.is_empty());
    let mut repeated_first_gap = gap;
    repeated_first_gap.devices[0].mqtt_resync = Some(MqttStatusResync {
        skipped_packets: 1,
        sequence: None,
    });
    assert!(
        repeated_runtime
            .observe_snapshot(&repeated_first_gap, 401.0, "10:01")
            .await
            .is_empty()
    );
    let mut repeated_recovery = recovery;
    repeated_recovery.devices[0].mqtt_resync = Some(MqttStatusResync {
        skipped_packets: 1,
        sequence: None,
    });
    assert!(
        repeated_runtime
            .observe_snapshot(&repeated_recovery, 402.0, "10:02")
            .await
            .is_empty()
    );
    let mut repeated_second_gap = repeated_recovery.clone();
    repeated_second_gap.devices[0].mqtt_resync = Some(MqttStatusResync {
        skipped_packets: 1,
        sequence: None,
    });
    repeated_second_gap.devices[0].fresh_observations = Some(Vec::new());
    assert!(
        repeated_runtime
            .observe_snapshot(&repeated_second_gap, 403.0, "10:03")
            .await
            .is_empty()
    );
    let mut repeated_after_loss = repeated_recovery;
    repeated_after_loss.devices[0].mqtt_resync = None;
    repeated_after_loss.devices[0].fresh_observations = Some(vec![FreshTelemetryObservation {
        source: TransportKind::CloudMqtt,
        telemetry: DeviceTelemetry::from_json(&power_delta).unwrap(),
        accumulated_telemetry: Some(DeviceTelemetry::from_json(&stale_accumulated).unwrap()),
        mqtt_sequence: None,
        observed_at: tokio::time::Instant::now(),
        ..Default::default()
    }]);
    assert_eq!(
        repeated_runtime
            .observe_snapshot(&repeated_after_loss, 404.0, "10:04")
            .await
            .len(),
        1
    );
    assert!(command_records(&repeated_executor, "soc").is_empty());
    let repeated_power = command_records(&repeated_executor, "power").pop().unwrap();
    assert_eq!(repeated_power["battery_percent"], -1);
    assert!(
        repeated_power["data"]
            .get("charging_pack_data_jdb")
            .is_none()
    );
}
