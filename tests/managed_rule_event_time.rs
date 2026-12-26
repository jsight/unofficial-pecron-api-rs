#![cfg(all(feature = "cli", feature = "cloud-mqtt"))]

use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use serde_json::json;
use unofficial_pecron_api_rs::{
    AppConfig, CloudMqttEvent, DeviceStatus, DeviceTelemetry, ManagedRuleRuntime, MonitorQuality,
    MonitorSnapshot, MqttStatusCache, PecronError, Result, RuleActionExecutor, RuleCommandRequest,
    RuleConfig, RuleDevice, TransportKind,
    transport::selection::{FreshTelemetryObservation, SourceObservation},
};
use uuid::Uuid;

#[derive(Default)]
struct RecordingExecutor {
    commands: Mutex<Vec<RuleCommandRequest>>,
}

#[async_trait]
impl RuleActionExecutor for RecordingExecutor {
    async fn set_control(
        &self,
        _device_key: &str,
        _control: unofficial_pecron_api_rs::ControlAlias,
        _enabled: bool,
    ) -> Result<()> {
        Err(PecronError::InvalidInput(
            "unexpected control action".into(),
        ))
    }

    async fn run_command(&self, request: RuleCommandRequest) -> Result<()> {
        self.commands.lock().unwrap().push(request);
        Ok(())
    }
}

fn state_path() -> PathBuf {
    std::env::temp_dir().join(format!("pecron-managed-event-time-{}.json", Uuid::new_v4()))
}

fn make_runtime(
    rules: Vec<RuleConfig>,
    devices: &[&str],
) -> (ManagedRuleRuntime, Arc<RecordingExecutor>) {
    let executor = Arc::new(RecordingExecutor::default());
    let mut config = AppConfig::default();
    config.rule_state.path = Some(state_path());
    config.rules = rules;
    let rule_devices = devices
        .iter()
        .map(|key| RuleDevice::new(*key, std::iter::empty::<String>()))
        .collect();
    let runtime = ManagedRuleRuntime::from_config(&config, executor.clone(), rule_devices)
        .unwrap()
        .unwrap();
    (runtime, executor)
}

fn fresh(
    source: TransportKind,
    power: i64,
    nanos: u64,
    local_time: &str,
    arrival_id: u64,
) -> FreshTelemetryObservation {
    let telemetry = DeviceTelemetry::from_json(&json!({
        "battery_percentage": 50,
        "host_packet_data_jdb": {"host_packet_voltage": 52.0},
        "total_output_power": power,
    }))
    .unwrap();
    FreshTelemetryObservation {
        source,
        telemetry,
        accumulated_telemetry: None,
        mqtt_field_versions: None,
        mqtt_sequence: None,
        observed_at: tokio::time::Instant::now(),
        observed_at_unix_nanos: nanos,
        local_time: local_time.into(),
        arrival_id,
        alert_only: false,
    }
}

fn fresh_with_allocated_arrival(
    source: TransportKind,
    power: i64,
    nanos: u64,
    local_time: &str,
) -> FreshTelemetryObservation {
    let mut observation = fresh(source, power, nanos, local_time, 0);
    let captured = SourceObservation::from_telemetry(observation.telemetry.clone());
    observation.observed_at = captured.observed_at;
    observation.arrival_id = captured.arrival_id;
    observation
}

fn status(device_key: &str, observations: Option<Vec<FreshTelemetryObservation>>) -> DeviceStatus {
    let telemetry = observations
        .as_ref()
        .and_then(|items| items.last())
        .map(|item| item.telemetry.clone());
    DeviceStatus {
        device_key: device_key.into(),
        device_name: device_key.into(),
        product_name: "synthetic".into(),
        model: "synthetic".into(),
        source: Some(TransportKind::CloudRest),
        cloud_availability: None,
        quality: MonitorQuality::Telemetry,
        observed_age_seconds: Some(0),
        telemetry,
        fresh_observations: observations,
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

fn snapshot(statuses: Vec<DeviceStatus>) -> MonitorSnapshot {
    MonitorSnapshot {
        collected_at_unix_ms: 1,
        arrival_id_cutoff: None,
        devices: statuses,
    }
}

fn command_names(executor: &RecordingExecutor) -> Vec<String> {
    executor
        .commands
        .lock()
        .unwrap()
        .iter()
        .filter_map(|request| request.argv.get(1).cloned())
        .collect()
}

#[tokio::test]
async fn managed_rule_event_time_schedule_and_cooldown_boundaries() {
    let schedule_rule = RuleConfig {
        name: "schedule".into(),
        condition: json!({"schedule": "07:00"}),
        action: json!({"run_command": ["capture", "schedule"]}),
        cooldown_minutes: Some(0),
        ..RuleConfig::default()
    };
    let (mut runtime, executor) = make_runtime(vec![schedule_rule], &["D"]);
    let schedule_snapshot = snapshot(vec![status(
        "D",
        Some(vec![
            fresh(TransportKind::Ble, 10, 6_999_000_000_000, "06:59", 1),
            fresh(TransportKind::Ble, 10, 7_000_000_000_000, "07:00", 2),
            fresh(TransportKind::Ble, 10, 7_059_000_000_000, "07:00", 3),
            fresh(TransportKind::Ble, 10, 7_060_000_000_000, "07:01", 4),
        ]),
    )]);
    runtime
        .observe_snapshot(&schedule_snapshot, 9_999.0, "23:59")
        .await;
    assert_eq!(command_names(&executor), ["schedule", "schedule"]);

    let cooldown_rule = RuleConfig {
        name: "cooldown".into(),
        condition: json!({"output_power_above": 1}),
        action: json!({"run_command": ["capture", "cooldown"]}),
        cooldown_minutes: Some(1),
        ..RuleConfig::default()
    };
    let (mut runtime, executor) = make_runtime(vec![cooldown_rule], &["D"]);
    let base = 1_700_000_000_000_000_000;
    for (offset, local_time) in [
        (0, "00:16"),
        (59_999_999_999, "00:17"),
        (60_000_000_000, "00:17"),
    ] {
        let event = fresh_with_allocated_arrival(TransportKind::Ble, 10, base + offset, local_time);
        runtime
            .observe_snapshot(
                &snapshot(vec![status("D", Some(vec![event]))]),
                9_999.0,
                "23:59",
            )
            .await;
        let expected = if offset == 60_000_000_000 { 2 } else { 1 };
        assert_eq!(command_names(&executor).len(), expected);
    }
    assert_eq!(command_names(&executor), ["cooldown", "cooldown"]);
}

#[tokio::test]
async fn managed_rule_event_time_rejects_cooldown_after_clock_moves_backwards() {
    let rule = RuleConfig {
        name: "clock reversal".into(),
        condition: json!({"output_power_above": 1}),
        action: json!({"run_command": ["capture", "once"]}),
        cooldown_minutes: Some(0),
        ..RuleConfig::default()
    };
    let (mut runtime, executor) = make_runtime(vec![rule], &["D"]);
    let base = 1_700_000_000_000_000_000;
    for timestamp in [base + 2, base + 1] {
        let event = fresh_with_allocated_arrival(TransportKind::Ble, 10, timestamp, "00:00");
        runtime
            .observe_snapshot(
                &snapshot(vec![status("D", Some(vec![event]))]),
                9_999.0,
                "23:59",
            )
            .await;
    }
    assert_eq!(command_names(&executor), ["once"]);
}

#[tokio::test]
async fn managed_rule_event_time_orders_cross_device_state_by_arrival_identity() {
    let rules = vec![
        RuleConfig {
            name: "arm".into(),
            device_key: Some("A".into()),
            condition: json!({"output_power_above": 1}),
            action: json!({"set_state": {"mode": "armed"}}),
            cooldown_minutes: Some(0),
        },
        RuleConfig {
            name: "observe".into(),
            device_key: Some("B".into()),
            condition: json!({"state": {"mode": "armed"}, "output_power_above": 1}),
            action: json!({"run_command": ["capture", "B"]}),
            cooldown_minutes: Some(0),
        },
    ];
    let (mut runtime, executor) = make_runtime(rules.clone(), &["B", "A"]);
    let a_first = fresh_with_allocated_arrival(TransportKind::Ble, 10, 1_000_000_000, "00:00");
    let b_second = fresh_with_allocated_arrival(TransportKind::Ble, 10, 1_000_000_000, "00:00");
    assert!(a_first.arrival_id < b_second.arrival_id);
    let event_snapshot = snapshot(vec![
        status("B", Some(vec![b_second])),
        status("A", Some(vec![a_first])),
    ]);
    runtime
        .observe_snapshot(&event_snapshot, 9_999.0, "23:59")
        .await;
    assert_eq!(command_names(&executor), ["B"]);

    // Reversing callback arrival while keeping equal event times must reverse
    // the state transition outcome, even when configured device order differs.
    let (mut runtime, executor) = make_runtime(rules, &["A", "B"]);
    let b_first = fresh_with_allocated_arrival(TransportKind::Ble, 10, 2_000_000_000, "00:00");
    let a_second = fresh_with_allocated_arrival(TransportKind::Ble, 10, 2_000_000_000, "00:00");
    assert!(b_first.arrival_id < a_second.arrival_id);
    let reversed = snapshot(vec![
        status("A", Some(vec![a_second])),
        status("B", Some(vec![b_first])),
    ]);
    runtime.observe_snapshot(&reversed, 9_999.0, "23:59").await;
    assert!(command_names(&executor).is_empty());
}

#[tokio::test]
async fn managed_rule_event_time_merges_local_and_ordered_mqtt_before_evaluating_state() {
    let cache = MqttStatusCache::default();
    let cursor = cache.subscribe_ordered();
    cache
        .record_event_at(
            &CloudMqttEvent::Telemetry {
                device_key: "B".into(),
                delta: json!({"total_output_power": 10})
                    .as_object()
                    .unwrap()
                    .clone(),
                accumulated: json!({
                    "battery_percentage": 50,
                    "host_packet_data_jdb": {"host_packet_voltage": 52},
                    "total_output_power": 10
                })
                .as_object()
                .unwrap()
                .clone(),
            },
            2_000,
        )
        .await;
    let rules = vec![
        RuleConfig {
            name: "arm local".into(),
            device_key: Some("A".into()),
            condition: json!({"output_power_above": 1}),
            action: json!({"set_state": {"mode": "armed"}}),
            cooldown_minutes: Some(0),
        },
        RuleConfig {
            name: "observe mqtt".into(),
            device_key: Some("B".into()),
            condition: json!({"state": {"mode": "armed"}, "output_power_above": 1}),
            action: json!({"run_command": ["capture", "mqtt"]}),
            cooldown_minutes: Some(0),
        },
    ];
    let (runtime, executor) = make_runtime(rules, &["B", "A"]);
    let mut runtime = runtime.with_ordered_mqtt_cursor(cursor);
    let local = status(
        "A",
        Some(vec![fresh(TransportKind::Ble, 10, 1, "00:00", 1)]),
    );
    // This test explicitly consumes the queued MQTT callback, so provide a
    // snapshot cut that includes it. The generic snapshot helper has no
    // ordered-reader watermark and correctly bypasses the cursor.
    let mut ordered_snapshot = snapshot(vec![status("B", None), local]);
    ordered_snapshot.arrival_id_cutoff = Some(u64::MAX);
    runtime
        .observe_snapshot_with_ordered_mqtt(&ordered_snapshot, 9_999.0, "23:59")
        .await;
    assert_eq!(command_names(&executor), ["mqtt"]);
}

#[tokio::test]
async fn managed_rule_event_time_keeps_post_snapshot_mqtt_queued_until_next_cut() {
    let cache = MqttStatusCache::default();
    let probe = cache.subscribe_ordered();
    let local_arrival =
        fresh_with_allocated_arrival(TransportKind::Ble, 10, 1_000_000_000, "00:00");
    let local_arrival_id = local_arrival.arrival_id;
    let event = CloudMqttEvent::Telemetry {
        device_key: "B".into(),
        delta: json!({"total_output_power": 10})
            .as_object()
            .unwrap()
            .clone(),
        accumulated: json!({
            "battery_percentage": 50,
            "host_packet_data_jdb": {"host_packet_voltage": 52},
            "total_output_power": 10
        })
        .as_object()
        .unwrap()
        .clone(),
    };
    assert!(cache.record_event(&event).await);
    let packet_id = probe.read().await.packets[0].arrival_id;
    assert!(local_arrival_id < packet_id);
    let cursor = cache.subscribe_ordered();
    let rules = vec![
        RuleConfig {
            name: "arm local".into(),
            device_key: Some("A".into()),
            condition: json!({"output_power_above": 1}),
            action: json!({"set_state": {"mode": "armed"}}),
            cooldown_minutes: Some(0),
        },
        RuleConfig {
            name: "observe later MQTT".into(),
            device_key: Some("B".into()),
            condition: json!({"state": {"mode": "armed"}, "output_power_above": 1}),
            action: json!({"run_command": ["capture", "later"]}),
            cooldown_minutes: Some(0),
        },
    ];
    let (runtime, executor) = make_runtime(rules, &["B", "A"]);
    let mut runtime = runtime.with_ordered_mqtt_cursor(cursor);

    // Snapshot N has no local packet and cuts off before the MQTT callback.
    // The callback must stay queued for the next monitor snapshot.
    runtime
        .observe_snapshot_with_ordered_mqtt(
            &MonitorSnapshot {
                collected_at_unix_ms: 1,
                arrival_id_cutoff: Some(local_arrival_id.saturating_sub(1)),
                devices: vec![status("B", None), status("A", None)],
            },
            9_999.0,
            "23:59",
        )
        .await;
    assert!(command_names(&executor).is_empty());

    // Snapshot N+1 contains the local state transition at id-1 and now includes
    // MQTT at id. The shared state action must run in this callback order.
    let local = status("A", Some(vec![local_arrival]));
    runtime
        .observe_snapshot_with_ordered_mqtt(
            &MonitorSnapshot {
                collected_at_unix_ms: 2,
                arrival_id_cutoff: Some(packet_id),
                devices: vec![status("B", None), local],
            },
            9_999.0,
            "23:59",
        )
        .await;
    assert_eq!(command_names(&executor), ["later"]);
}

#[tokio::test]
async fn managed_rule_event_time_orders_gap_between_local_and_mqtt_observations() {
    let cache = MqttStatusCache::default();
    let device_key = "D";
    let local_soc = DeviceTelemetry::from_json(&json!({"battery_percentage": 10})).unwrap();
    let local_arrival_id = SourceObservation::from_telemetry(local_soc.clone()).arrival_id;
    // Existing subscribers observe overflow, while cursors created after it
    // start at retained history and cannot represent an earlier loss.
    let probe = cache.subscribe_ordered();
    let cursor = cache.subscribe_ordered();
    let initial = CloudMqttEvent::Telemetry {
        device_key: device_key.into(),
        delta: json!({"battery_percentage": 10})
            .as_object()
            .unwrap()
            .clone(),
        accumulated:
            json!({"battery_percentage": 10, "host_packet_data_jdb": {"host_packet_voltage": 52}})
                .as_object()
                .unwrap()
                .clone(),
    };
    assert!(cache.record_event(&initial).await);
    for _ in 0..4_096 {
        let event = CloudMqttEvent::Telemetry {
            device_key: device_key.into(),
            delta: json!({"total_output_power": 10})
                .as_object()
                .unwrap()
                .clone(),
            accumulated: json!({
                "battery_percentage": 10,
                "host_packet_data_jdb": {"host_packet_voltage": 52},
                "total_output_power": 10
            })
            .as_object()
            .unwrap()
            .clone(),
        };
        assert!(cache.record_event(&event).await);
    }
    let probe_read = probe.read().await;
    let gap_arrival_id = probe_read.resync_arrival_id.unwrap();
    assert!(probe_read.resync.is_some());

    assert!(local_arrival_id < gap_arrival_id);
    let rules = vec![
        RuleConfig {
            name: "stale SOC must not fire".into(),
            condition: json!({"battery_below": 20, "output_power_above": 1}),
            action: json!({"run_command": ["capture", "unsafe"]}),
            cooldown_minutes: Some(0),
            ..RuleConfig::default()
        },
        RuleConfig {
            name: "fresh power remains usable".into(),
            condition: json!({"output_power_above": 1}),
            action: json!({"run_command": ["capture", "power"]}),
            ..RuleConfig::default()
        },
    ];
    let (runtime, executor) = make_runtime(rules, &[device_key]);
    let mut runtime = runtime.with_ordered_mqtt_cursor(cursor);
    let pre_gap_local = FreshTelemetryObservation {
        source: TransportKind::Ble,
        telemetry: local_soc.clone(),
        accumulated_telemetry: None,
        mqtt_field_versions: None,
        mqtt_sequence: None,
        observed_at: tokio::time::Instant::now(),
        observed_at_unix_nanos: 1_700_000_000_000_000_000,
        local_time: "00:00".into(),
        arrival_id: local_arrival_id,
        alert_only: false,
    };
    runtime
        .observe_snapshot_with_ordered_mqtt(
            &MonitorSnapshot {
                collected_at_unix_ms: 1,
                arrival_id_cutoff: Some(u64::MAX),
                devices: vec![status(device_key, Some(vec![pre_gap_local]))],
            },
            9_999.0,
            "23:59",
        )
        .await;
    let commands = command_names(&executor);
    assert!(!commands.contains(&"unsafe".to_owned()));
    assert!(commands.contains(&"power".to_owned()));
}

#[tokio::test]
async fn managed_rule_event_time_does_not_replay_populated_stale_snapshot() {
    let rule = RuleConfig {
        name: "fresh only".into(),
        condition: json!({"output_power_above": 1}),
        action: json!({"run_command": ["capture", "fresh"]}),
        cooldown_minutes: Some(0),
        ..RuleConfig::default()
    };
    let (mut runtime, executor) = make_runtime(vec![rule], &["D"]);
    let mut stale = status("D", None);
    stale.telemetry = Some(
        DeviceTelemetry::from_json(&json!({
            "battery_percentage": 50,
            "host_packet_data_jdb": {"host_packet_voltage": 52},
            "total_output_power": 10
        }))
        .unwrap(),
    );
    let cached = snapshot(vec![stale]);
    assert!(
        runtime
            .observe_snapshot(&cached, 100.0, "00:01")
            .await
            .is_empty()
    );
    assert!(
        runtime
            .observe_snapshot(&cached, 101.0, "00:02")
            .await
            .is_empty()
    );
    assert!(command_names(&executor).is_empty());
}
