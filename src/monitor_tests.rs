use std::{
    collections::VecDeque,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use serde_json::{Map, json};
use tokio::sync::{Mutex, mpsc, watch};

use super::*;
use crate::transport::selection::{SourceObservation, StatusSource, TransportPolicy};

struct FakeSource {
    kind: TransportKind,
    responses: Mutex<VecDeque<Option<Map<String, Value>>>>,
    reads: AtomicUsize,
    connections: AtomicUsize,
    read_delay: Duration,
}

impl FakeSource {
    fn scripted(kind: TransportKind, responses: impl IntoIterator<Item = Option<Value>>) -> Self {
        Self {
            kind,
            responses: Mutex::new(
                responses
                    .into_iter()
                    .map(|value| value.and_then(|value| value.as_object().cloned()))
                    .collect(),
            ),
            reads: AtomicUsize::new(0),
            connections: AtomicUsize::new(0),
            read_delay: Duration::ZERO,
        }
    }

    fn empty(kind: TransportKind) -> Self {
        Self::scripted(kind, std::iter::empty())
    }

    fn reads(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }

    fn connections(&self) -> usize {
        self.connections.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl StatusSource for FakeSource {
    fn kind(&self) -> TransportKind {
        self.kind
    }

    async fn ensure_connected(&self, _device_key: &str) -> Result<()> {
        self.connections.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn read_status(&self, _device_key: &str) -> Result<Option<SourceObservation>> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        if !self.read_delay.is_zero() {
            tokio::time::sleep(self.read_delay).await;
        }
        let next = self.responses.lock().await.pop_front().flatten();
        Ok(next.map(SourceObservation::now))
    }
}

fn telemetry_payload() -> Value {
    json!({
        "host_packet_data_jdb": {
            "host_packet_electric_percentage": 75,
            "host_packet_voltage": 48.0,
            "host_packet_current": -10.0,
            "host_packet_temp": 22
        },
        "device_status_hm": 3,
        "remain_time": 5,
        "remain_charging_time": 61,
        "ac_data_input_hm": {"ac_input_power": 10},
        "dc_data_input_hm": {"dc_input_power": 20},
        "ac_data_output_hm": {"ac_output_power": 30, "ac_output_voltage": 120},
        "dc_data_output_hm": {"dc_output_power": 40},
        "ac_switch_hm": 1,
        "dc_switch_hm": 0,
        "ups_status_hm": 1,
        "charging_pack_data_jdb": [
            {"charging_pack_status": 1, "charging_pack_battery": 72, "charging_pack_voltage": 51.2},
            {"charging_pack_status": 87, "charging_pack_battery": 0, "charging_pack_voltage": 50.0},
            {"charging_pack_status": 4, "charging_pack_battery": 100, "charging_pack_voltage": 53.0}
        ]
    })
}

fn device(key: &str, product_name: &str) -> Device {
    Device {
        device_key: key.into(),
        product_key: "synthetic-product".into(),
        device_name: key.into(),
        product_name: product_name.into(),
        ..Device::default()
    }
}

fn coordinator(
    model: &str,
    interval: Duration,
    source: Arc<FakeSource>,
) -> Arc<TransportCoordinator> {
    let policy = TransportPolicy::new(TransportMode::LocalOnly, interval).unwrap();
    Arc::new(TransportCoordinator::new(policy, model, vec![source]).unwrap())
}

fn monitor_with_source(
    key: &str,
    model: &str,
    source: Arc<FakeSource>,
    policy: MonitorPolicy,
) -> Monitor {
    let device = device(key, model);
    let coordinator = coordinator(model, policy.poll_interval, source);
    Monitor::new(
        policy,
        vec![MonitorDevice::new(device, coordinator).with_model(model)],
    )
    .unwrap()
}

async fn settle_tasks() {
    for _ in 0..5 {
        tokio::task::yield_now().await;
    }
}

#[test]
fn cloud_poll_interval_floor_applies_but_local_only_can_poll_faster() {
    assert!(MonitorPolicy::new(Duration::from_secs(62), TransportMode::Automatic).is_err());
    assert!(MonitorPolicy::new(Duration::from_secs(1), TransportMode::LocalOnly).is_ok());
    assert!(MonitorPolicy::new(Duration::from_secs(1), TransportMode::MqttOnly).is_ok());
}

#[test]
fn model_capacity_lookup_normalizes_upstream_aliases() {
    assert_eq!(battery_capacity_wh("E-1500 LFP"), Some(1536.0));
    assert_eq!(battery_capacity_wh("e3600"), Some(3072.0));
    assert_eq!(battery_capacity_wh("F5000LFP"), Some(5120.0));
    assert_eq!(battery_capacity_wh("unknown model"), None);
}

#[test]
fn duration_format_matches_upstream_hours_and_days() {
    assert_eq!(format_duration_minutes(125), "2h 5m");
    assert_eq!(format_duration_minutes(61), "1h 1m");
    assert_eq!(format_duration_minutes(2 * 24 * 60 + 81), "2d 1h 21m");
}

#[test]
fn display_quality_maps_partial_stale_offline_source_and_observation_age() {
    let source = Arc::new(FakeSource::empty(TransportKind::Wifi));
    let coordinator = coordinator("E1500LFP", Duration::from_secs(1), source);
    let monitored = MonitorDevice::new(device("QUALITY", "E1500LFP"), coordinator);
    let partial_data = DeviceTelemetry::from_json(&json!({"ac_switch_hm": 1})).unwrap();
    let partial = to_device_status(
        monitored.clone(),
        CoordinatedStatus {
            telemetry: Some(partial_data),
            primary_source: None,
            quality: Some(TelemetryQuality::Partial),
            observed_at: Some(Instant::now() - Duration::from_millis(250)),
            cloud_availability: None,
            outcomes: vec![crate::transport::selection::SourceOutcome {
                source: TransportKind::Wifi,
                attempted: true,
                returned_data: true,
                timed_out: false,
                failed: false,
                attempts: 1,
            }],
        },
    );
    assert_eq!(partial.quality, MonitorQuality::Partial);
    assert_eq!(partial.source, Some(TransportKind::Wifi));
    assert!(partial.observed_age_seconds.is_some());

    let stale = to_device_status(
        monitored.clone(),
        CoordinatedStatus {
            telemetry: Some(DeviceTelemetry::from_json(&telemetry_payload()).unwrap()),
            primary_source: Some(TransportKind::CloudMqtt),
            quality: Some(TelemetryQuality::Stale),
            observed_at: Some(Instant::now() - Duration::from_secs(200)),
            cloud_availability: None,
            outcomes: vec![],
        },
    );
    assert_eq!(stale.quality, MonitorQuality::Stale);
    assert_eq!(stale.source, Some(TransportKind::CloudMqtt));
    assert!(stale.observed_age_seconds.unwrap() >= 200);

    let offline = to_device_status(
        monitored,
        CoordinatedStatus {
            telemetry: None,
            primary_source: None,
            quality: None,
            observed_at: None,
            cloud_availability: None,
            outcomes: vec![],
        },
    );
    assert_eq!(offline.quality, MonitorQuality::Offline);
    let json: Value = serde_json::from_str(&serde_json::to_string(&partial).unwrap()).unwrap();
    assert_eq!(json["quality"], "partial");
    assert_eq!(json["source"], "wifi");
}

#[tokio::test]
async fn cloud_offline_status_preserves_successful_ble_telemetry_and_source() {
    let availability = Arc::new(crate::CloudAvailabilityCache::default());
    availability
        .record_account_status("BLE-OFFLINE", false)
        .await;
    availability
        .record_rest_status("BLE-OFFLINE", Some(false))
        .await;
    let source = Arc::new(FakeSource::scripted(
        TransportKind::Ble,
        [Some(telemetry_payload())],
    ));
    let coordinator = Arc::new(
        TransportCoordinator::new(
            TransportPolicy::new(TransportMode::Automatic, Duration::from_secs(70)).unwrap(),
            "E1500LFP",
            vec![source],
        )
        .unwrap()
        .with_cloud_availability(availability),
    );
    let monitor = Monitor::new(
        MonitorPolicy::new(Duration::from_secs(70), TransportMode::Automatic).unwrap(),
        vec![MonitorDevice::new(
            device("BLE-OFFLINE", "E1500LFP"),
            coordinator,
        )],
    )
    .unwrap();

    let snapshot = monitor.poll_once().await.unwrap();
    let status = &snapshot.devices[0];
    assert_eq!(status.quality, MonitorQuality::Telemetry);
    assert_eq!(status.source, Some(TransportKind::Ble));
    assert_eq!(
        status.cloud_availability.as_ref().unwrap().online,
        Some(false)
    );
    let rendered = snapshot.to_human();
    assert!(rendered.contains("Connection: BLE"));
    assert!(rendered.contains("Cloud:         OFFLINE (local telemetry available)"));
    assert!(!rendered.contains("Connection: UNKNOWN"));
}

#[test]
fn empty_snapshot_has_upstream_offline_message() {
    let snapshot = MonitorSnapshot {
        collected_at_unix_ms: 0,
        devices: vec![],
    };
    assert_eq!(
        snapshot.to_human(),
        "No data received — device may be offline.\n"
    );
}

#[tokio::test]
async fn status_output_covers_power_estimates_capacity_channels_and_packs() {
    let source = Arc::new(FakeSource::scripted(
        TransportKind::Ble,
        [Some(telemetry_payload())],
    ));
    let monitor = monitor_with_source(
        "E1500-SYNTH",
        "E-1500 LFP",
        source,
        MonitorPolicy::new(Duration::from_secs(1), TransportMode::LocalOnly).unwrap(),
    );
    let snapshot = monitor.poll_once().await.unwrap();
    let status = &snapshot.devices[0];
    assert_eq!(status.source, Some(TransportKind::Ble));
    assert_eq!(status.quality, MonitorQuality::Telemetry);
    assert_eq!(status.battery_capacity_wh, Some(1536.0));
    assert_eq!(status.net_battery_power_w, Some(-480.0));
    assert_eq!(
        status.discharge_time_minutes, None,
        "local 5-minute estimate is unreliable above 50% battery"
    );
    assert_eq!(status.charge_time_minutes, Some(61));
    assert_eq!(status.estimated_empty_minutes, Some(144));
    assert_eq!(status.charging_packs.len(), 2);
    assert_eq!(status.charging_packs[1].battery_percentage, Some(87));

    let text = snapshot.to_human();
    for expected in [
        "Connection: BLE",
        "Quality:       TELEMETRY",
        "Status:        AC Discharge (3)",
        "Discharge time:N/A (unreliable from local)",
        "Net Drain:     480.0W",
        "Capacity:      1536Wh",
        "Est. Empty:    2h 24m",
        "AC Output:     30W @ 120V",
        "DC Input:      20W",
        "Pack 0:        72% 51.2V",
        "Pack 1:        87% 50.0V",
    ] {
        assert!(
            text.contains(expected),
            "missing {expected:?} from:\n{text}"
        );
    }
}

#[tokio::test]
async fn json_contains_stable_source_quality_and_normalized_status() {
    let source = Arc::new(FakeSource::scripted(
        TransportKind::Wifi,
        [Some(telemetry_payload())],
    ));
    let monitor = monitor_with_source(
        "WIFI-1",
        "E1500LFP",
        source,
        MonitorPolicy::new(Duration::from_secs(1), TransportMode::LocalOnly).unwrap(),
    );
    let snapshot = monitor.poll_once().await.unwrap();
    let json: Value = serde_json::from_str(&snapshot.to_json().unwrap()).unwrap();
    assert_eq!(json["devices"][0]["source"], "wifi");
    assert_eq!(json["devices"][0]["quality"], "telemetry");
    assert_eq!(json["devices"][0]["battery_capacity_wh"], 1536.0);
    assert_eq!(
        json["devices"][0]["charging_packs"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert!(json["collected_at_unix_ms"].as_u64().is_some());
}

#[tokio::test]
async fn controlled_monitor_stream_pauses_resumes_and_polls_on_request() {
    let source = Arc::new(FakeSource::scripted(
        TransportKind::Wifi,
        [Some(telemetry_payload()), Some(telemetry_payload())],
    ));
    let monitor = monitor_with_source(
        "CONTROLLED",
        "E1500LFP",
        source.clone(),
        MonitorPolicy::new(Duration::from_secs(1), TransportMode::LocalOnly).unwrap(),
    );
    let (shutdown_sender, shutdown_receiver) = watch::channel(false);
    let (snapshot_sender, mut snapshot_receiver) = mpsc::channel(2);
    let (control_sender, control_receiver) = mpsc::channel(4);
    let task = tokio::spawn(async move {
        monitor
            .run_to_channel_controlled(shutdown_receiver, snapshot_sender, Some(control_receiver))
            .await
    });

    tokio::time::timeout(Duration::from_secs(1), snapshot_receiver.recv())
        .await
        .unwrap()
        .unwrap();
    control_sender.send(MonitorControl::Pause).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(source.reads(), 1, "pause stops scheduled monitor cycles");
    assert!(snapshot_receiver.try_recv().is_err());

    control_sender.send(MonitorControl::PollNow).await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), snapshot_receiver.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(source.reads(), 2, "manual poll still works while paused");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(source.reads(), 2, "manual poll does not clear paused state");

    control_sender.send(MonitorControl::Resume).await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), snapshot_receiver.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(source.reads(), 3, "resume schedules an immediate poll");
    shutdown_sender.send(true).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn poll_cycle_covers_multiple_devices_and_preserves_configured_order() {
    let policy = MonitorPolicy::new(Duration::from_secs(1), TransportMode::LocalOnly).unwrap();
    let first_source = Arc::new(FakeSource::scripted(
        TransportKind::Ble,
        [Some(telemetry_payload())],
    ));
    let second_source = Arc::new(FakeSource::scripted(
        TransportKind::Wifi,
        [Some(telemetry_payload())],
    ));
    let first = device("FIRST", "E1500LFP");
    let second = device("SECOND", "E3800LFP");
    let monitor = Monitor::new(
        policy.clone(),
        vec![
            MonitorDevice::new(
                first,
                coordinator("E1500LFP", policy.poll_interval, first_source),
            ),
            MonitorDevice::new(
                second,
                coordinator("E3800LFP", policy.poll_interval, second_source),
            ),
        ],
    )
    .unwrap();
    let snapshot = monitor.poll_once().await.unwrap();
    assert_eq!(
        snapshot
            .devices
            .iter()
            .map(|status| status.device_key.as_str())
            .collect::<Vec<_>>(),
        ["FIRST", "SECOND"]
    );
    assert_eq!(snapshot.devices[1].battery_capacity_wh, Some(3840.0));
}

#[tokio::test(start_paused = true)]
async fn one_shot_stops_retrying_when_telemetry_arrives() {
    let source = Arc::new(FakeSource::scripted(
        TransportKind::Wifi,
        [None, Some(telemetry_payload())],
    ));
    let policy = MonitorPolicy::new(Duration::from_secs(1), TransportMode::LocalOnly)
        .unwrap()
        .with_collection_window(Duration::from_secs(45), Duration::from_secs(10))
        .unwrap();
    let monitor = monitor_with_source("WIFI-RETRY", "E1500LFP", source.clone(), policy);
    let task = tokio::spawn(async move { monitor.status_once().await.unwrap() });
    settle_tasks().await;
    tokio::time::advance(Duration::from_secs(10)).await;
    settle_tasks().await;
    let snapshot = task.await.unwrap();
    assert_eq!(snapshot.devices[0].quality, MonitorQuality::Telemetry);
    assert_eq!(source.reads(), 2);
}

#[tokio::test(start_paused = true)]
async fn one_shot_retries_settings_only_payloads_until_operating_telemetry_arrives() {
    let source = Arc::new(FakeSource::scripted(
        TransportKind::Wifi,
        [Some(json!({"ac_switch_hm": 1})), Some(telemetry_payload())],
    ));
    let policy = MonitorPolicy::new(Duration::from_secs(1), TransportMode::LocalOnly)
        .unwrap()
        .with_collection_window(Duration::from_secs(45), Duration::from_secs(10))
        .unwrap();
    let monitor = monitor_with_source("WIFI-PARTIAL", "E1500LFP", source.clone(), policy);
    let task = tokio::spawn(async move { monitor.status_once().await.unwrap() });
    settle_tasks().await;
    assert_eq!(source.reads(), 1);
    tokio::time::advance(Duration::from_secs(10)).await;
    settle_tasks().await;
    let snapshot = task.await.unwrap();
    assert_eq!(snapshot.devices[0].quality, MonitorQuality::Telemetry);
    assert_eq!(source.reads(), 2);
}

#[tokio::test(start_paused = true)]
async fn one_shot_retry_window_is_bounded_when_all_sources_are_offline() {
    let source = Arc::new(FakeSource::empty(TransportKind::Wifi));
    let policy = MonitorPolicy::new(Duration::from_secs(1), TransportMode::LocalOnly)
        .unwrap()
        .with_collection_window(Duration::from_secs(25), Duration::from_secs(10))
        .unwrap();
    let monitor = monitor_with_source("WIFI-OFFLINE", "E1500LFP", source.clone(), policy);
    let task = tokio::spawn(async move { monitor.status_once().await.unwrap() });
    settle_tasks().await;
    tokio::time::advance(Duration::from_secs(10)).await;
    settle_tasks().await;
    tokio::time::advance(Duration::from_secs(10)).await;
    settle_tasks().await;
    tokio::time::advance(Duration::from_secs(5)).await;
    settle_tasks().await;
    let snapshot = task.await.unwrap();
    assert_eq!(snapshot.devices[0].quality, MonitorQuality::Offline);
    assert_eq!(
        source.reads(),
        3,
        "initial read plus retries at 10s and 20s"
    );
}

#[tokio::test(start_paused = true)]
async fn continuous_run_polls_immediately_and_stops_on_watch_signal() {
    let source = Arc::new(FakeSource::scripted(
        TransportKind::Wifi,
        [Some(telemetry_payload())],
    ));
    let monitor = Arc::new(monitor_with_source(
        "WIFI-RUN",
        "E1500LFP",
        source.clone(),
        MonitorPolicy::new(Duration::from_secs(70), TransportMode::LocalOnly).unwrap(),
    ));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (snapshot_tx, mut snapshot_rx) = tokio::sync::mpsc::unbounded_channel();
    let task = tokio::spawn(async move {
        monitor
            .run(shutdown_rx, move |snapshot| {
                snapshot_tx.send(snapshot).unwrap();
            })
            .await
            .unwrap();
    });
    let snapshot = snapshot_rx.recv().await.unwrap();
    assert_eq!(snapshot.devices[0].quality, MonitorQuality::Telemetry);
    shutdown_tx.send(true).unwrap();
    task.await.unwrap();
    assert_eq!(source.reads(), 1);
}

#[tokio::test(start_paused = true)]
async fn continuous_run_reconnects_per_cycle_and_skips_missed_catchup_polls() {
    let mut delayed = FakeSource::scripted(
        TransportKind::Wifi,
        [Some(telemetry_payload()), Some(telemetry_payload())],
    );
    delayed.read_delay = Duration::from_secs(25);
    let source = Arc::new(delayed);
    let monitor = Arc::new(monitor_with_source(
        "WIFI-SLOW",
        "E1500LFP",
        source.clone(),
        MonitorPolicy::new(Duration::from_secs(10), TransportMode::LocalOnly).unwrap(),
    ));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (snapshot_tx, mut snapshot_rx) = tokio::sync::mpsc::unbounded_channel();
    let task = tokio::spawn(async move {
        monitor
            .run(shutdown_rx, move |snapshot| {
                snapshot_tx.send(snapshot).unwrap();
            })
            .await
            .unwrap();
    });
    settle_tasks().await;
    assert_eq!(source.reads(), 1);
    tokio::time::advance(Duration::from_secs(25)).await;
    settle_tasks().await;
    assert_eq!(
        snapshot_rx.recv().await.unwrap().devices[0].quality,
        MonitorQuality::Telemetry
    );
    assert_eq!(source.connections(), 1);
    assert_eq!(
        source.reads(),
        1,
        "missed cycles are not replayed as a burst"
    );
    tokio::time::advance(Duration::from_secs(10)).await;
    settle_tasks().await;
    assert_eq!(source.reads(), 2);
    tokio::time::advance(Duration::from_secs(25)).await;
    settle_tasks().await;
    assert_eq!(
        snapshot_rx.recv().await.unwrap().devices[0].quality,
        MonitorQuality::Telemetry
    );
    assert_eq!(source.connections(), 2);
    shutdown_tx.send(true).unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn duplicate_device_keys_are_rejected_before_monitoring() {
    let source_a = Arc::new(FakeSource::empty(TransportKind::Wifi));
    let source_b = Arc::new(FakeSource::empty(TransportKind::Ble));
    let policy = MonitorPolicy::new(Duration::from_secs(1), TransportMode::LocalOnly).unwrap();
    let devices = vec![
        MonitorDevice::new(
            device("DUP", "E1500LFP"),
            coordinator("E1500LFP", policy.poll_interval, source_a),
        ),
        MonitorDevice::new(
            device("dup", "E1500LFP"),
            coordinator("E1500LFP", policy.poll_interval, source_b),
        ),
    ];
    assert!(Monitor::new(policy, devices).is_err());
}

#[test]
fn cloud_interval_is_revalidated_when_public_policy_fields_change() {
    let policy = MonitorPolicy {
        poll_interval: Duration::from_secs(crate::MIN_CLOUD_POLL_INTERVAL.as_secs() - 1),
        ..MonitorPolicy::default()
    };
    assert!(Monitor::new(policy, vec![]).is_err());
}
