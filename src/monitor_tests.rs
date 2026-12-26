use std::{
    collections::VecDeque,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use serde_json::{Map, json};
use tokio::sync::{Mutex, mpsc, watch};

use super::*;
use crate::transport::selection::{
    MqttStatusCache, MqttStatusRead, MqttStatusSubscription, SourceObservation, StatusSource,
    TransportPolicy,
};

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

struct CachedMqttSource {
    subscription: MqttStatusSubscription,
    cache: Arc<MqttStatusCache>,
    requests: Arc<AtomicUsize>,
    delayed_reply: Option<(Duration, Map<String, Value>)>,
}

struct DelayedPassiveMqttSource {
    request_pending: AtomicBool,
    requests: AtomicUsize,
    passive_reads: AtomicUsize,
    passive_completed: AtomicUsize,
    terminal_reads: AtomicUsize,
}

impl CachedMqttSource {
    fn new(
        cache: Arc<MqttStatusCache>,
        delayed_reply: Option<(Duration, Map<String, Value>)>,
    ) -> Arc<Self> {
        Arc::new(Self {
            subscription: cache.subscribe(),
            cache,
            requests: Arc::new(AtomicUsize::new(0)),
            delayed_reply,
        })
    }

    fn requests(&self) -> usize {
        self.requests.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl StatusSource for CachedMqttSource {
    fn kind(&self) -> TransportKind {
        TransportKind::CloudMqtt
    }

    async fn request_status(&self, device_key: &str) -> Result<()> {
        if self.requests.fetch_add(1, Ordering::SeqCst) == 0 {
            if let Some((delay, values)) = self.delayed_reply.clone() {
                let cache = self.cache.clone();
                let device_key = device_key.to_owned();
                tokio::spawn(async move {
                    tokio::time::sleep(delay).await;
                    cache.record(device_key, values).await;
                });
            }
        }
        Ok(())
    }

    async fn read_status(&self, device_key: &str) -> Result<Option<SourceObservation>> {
        Ok(self.subscription.read(device_key).await.observation)
    }
}

#[async_trait]
impl StatusSource for DelayedPassiveMqttSource {
    fn kind(&self) -> TransportKind {
        TransportKind::CloudMqtt
    }

    fn read_timeout(&self, _fallback: Duration) -> Duration {
        Duration::from_secs(60)
    }

    async fn request_status(&self, _device_key: &str) -> Result<()> {
        self.requests.fetch_add(1, Ordering::SeqCst);
        self.request_pending.store(true, Ordering::Release);
        Ok(())
    }

    async fn read_status(&self, _device_key: &str) -> Result<Option<SourceObservation>> {
        Ok(None)
    }

    async fn read_status_with_packets(&self, _device_key: &str) -> Result<Option<MqttStatusRead>> {
        if self.passive_reads.fetch_add(1, Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_secs(20)).await;
        }
        self.passive_completed.fetch_add(1, Ordering::SeqCst);
        let observation = SourceObservation::now(
            json!({"battery_percentage": 99})
                .as_object()
                .unwrap()
                .clone(),
        );
        Ok(Some(MqttStatusRead {
            observation: Some(observation),
            packets: Vec::new(),
            accumulated_packets: Vec::new(),
            packet_sequences: Vec::new(),
            resync: Some(crate::transport::selection::MqttStatusResync {
                skipped_packets: 2,
                sequence: Some(3),
            }),
            ingress_resync: None,
            ingress_resync_arrival_id: None,
            ingress_resync_observed_at: None,
            ingress_skipped_events_total: None,
        }))
    }

    async fn read_status_with_packets_at_cutoff(
        &self,
        device_key: &str,
        cutoff: crate::transport::selection::SourceEventCutoff,
    ) -> Result<Option<MqttStatusRead>> {
        if self.request_pending.swap(false, Ordering::AcqRel) {
            return Ok(None);
        }
        if cutoff.arrival_id == u64::MAX {
            return self.read_status_with_packets(device_key).await;
        }
        self.terminal_reads.fetch_add(1, Ordering::SeqCst);
        let mut observation = SourceObservation::now(
            json!({"battery_percentage": 64, "voltage": 52.0})
                .as_object()
                .unwrap()
                .clone(),
        );
        observation.observed_at = cutoff.observed_at - Duration::from_secs(1);
        observation.arrival_id = cutoff.arrival_id;
        Ok(Some(MqttStatusRead {
            observation: Some(observation.clone()),
            packets: vec![observation],
            accumulated_packets: Vec::new(),
            packet_sequences: Vec::new(),
            resync: None,
            ingress_resync: None,
            ingress_resync_arrival_id: None,
            ingress_resync_observed_at: None,
            ingress_skipped_events_total: None,
        }))
    }
}

#[cfg(feature = "cloud-mqtt")]
struct PacketMqttSource {
    subscription: MqttStatusSubscription,
}

#[cfg(feature = "cloud-mqtt")]
type MqttRequestEvent = (String, Map<String, Value>, Map<String, Value>);

#[cfg(feature = "cloud-mqtt")]
struct InjectingMqttSource {
    cache: Arc<MqttStatusCache>,
    subscription: MqttStatusSubscription,
    requests: Arc<AtomicUsize>,
    request_event: Mutex<Option<MqttRequestEvent>>,
}

#[cfg(feature = "cloud-mqtt")]
impl InjectingMqttSource {
    fn new(cache: Arc<MqttStatusCache>, request_event: Option<MqttRequestEvent>) -> Arc<Self> {
        Arc::new(Self {
            subscription: cache.subscribe(),
            cache,
            requests: Arc::new(AtomicUsize::new(0)),
            request_event: Mutex::new(request_event),
        })
    }

    fn request_count(&self) -> usize {
        self.requests.load(Ordering::SeqCst)
    }
}

#[cfg(feature = "cloud-mqtt")]
struct ReplayingMqttSource {
    observation: SourceObservation,
}

#[cfg(feature = "cloud-mqtt")]
#[async_trait]
impl StatusSource for InjectingMqttSource {
    fn kind(&self) -> TransportKind {
        TransportKind::CloudMqtt
    }

    async fn request_status(&self, device_key: &str) -> Result<()> {
        self.requests.fetch_add(1, Ordering::SeqCst);
        let event = self.request_event.lock().await.take();
        if let Some((key, delta, accumulated)) = event {
            debug_assert_eq!(key, device_key);
            self.cache
                .record_event(&crate::cloud::mqtt::CloudMqttEvent::Telemetry {
                    device_key: key,
                    delta,
                    accumulated,
                })
                .await;
        }
        Ok(())
    }

    async fn read_status(&self, device_key: &str) -> Result<Option<SourceObservation>> {
        Ok(self.subscription.read(device_key).await.observation)
    }

    async fn read_status_with_packets(&self, device_key: &str) -> Result<Option<MqttStatusRead>> {
        let read = self.subscription.read(device_key).await;
        Ok(
            (read.observation.is_some() || read.resync.is_some() || read.ingress_resync.is_some())
                .then_some(read),
        )
    }
}

#[cfg(feature = "cloud-mqtt")]
#[async_trait]
impl StatusSource for ReplayingMqttSource {
    fn kind(&self) -> TransportKind {
        TransportKind::CloudMqtt
    }

    async fn read_status(&self, _device_key: &str) -> Result<Option<SourceObservation>> {
        Ok(Some(self.observation.clone()))
    }

    async fn read_status_with_packets(&self, _device_key: &str) -> Result<Option<MqttStatusRead>> {
        Ok(Some(MqttStatusRead {
            observation: Some(self.observation.clone()),
            packets: vec![self.observation.clone()],
            accumulated_packets: Vec::new(),
            packet_sequences: Vec::new(),
            resync: None,
            ingress_resync: None,
            ingress_resync_arrival_id: None,
            ingress_resync_observed_at: None,
            ingress_skipped_events_total: None,
        }))
    }
}

#[cfg(feature = "cloud-mqtt")]
#[async_trait]
impl StatusSource for PacketMqttSource {
    fn kind(&self) -> TransportKind {
        TransportKind::CloudMqtt
    }

    async fn read_status(&self, device_key: &str) -> Result<Option<SourceObservation>> {
        Ok(self.subscription.read(device_key).await.observation)
    }

    async fn read_status_with_packets(&self, device_key: &str) -> Result<Option<MqttStatusRead>> {
        let read = self.subscription.read(device_key).await;
        Ok(
            (read.observation.is_some() || read.resync.is_some() || read.ingress_resync.is_some())
                .then_some(read),
        )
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
            {"charging_pack_status": "5.0", "charging_pack_battery": "87.0", "charging_pack_voltage": 50.0},
            {"charging_pack_status": 4, "charging_pack_battery": 100, "charging_pack_voltage": 53.0}
        ]
    })
}

#[tokio::test]
async fn host_only_status_uses_signed_battery_current_and_preserves_explicit_status() {
    for (current, status_code, expected) in [
        (
            json!("-1.36"),
            None,
            "Discharging (inferred from battery current)",
        ),
        (json!(1.5), None, "Charging (inferred from battery current)"),
        (json!(0), None, "Idle (inferred from battery current)"),
        (Value::Null, None, "Not reported"),
        (json!(-1.36), Some(0), "Shut Down (0)"),
    ] {
        let mut raw = json!({
            "host_packet_data_jdb": {"host_packet_voltage": "52.5", "host_packet_current": current},
            "dc_data_input_hm": {"dc_input_power": 409},
            "ac_data_output_hm": {"ac_output_power": 369},
        });
        if let Some(status) = status_code {
            raw["device_status_hm"] = json!(status);
        }
        let wifi = Arc::new(FakeSource::scripted(TransportKind::Wifi, [Some(raw)]));
        let policy = MonitorPolicy::new(Duration::from_secs(1), TransportMode::WifiOnly).unwrap();
        let snapshot = monitor_with_source("CUSTOM", "F5000LFP", wifi, policy)
            .poll_once()
            .await
            .unwrap();
        assert_eq!(
            snapshot.devices[0].operation_status().as_deref(),
            Some(expected)
        );
        assert!(
            snapshot
                .to_human()
                .contains(&format!("Status:        {expected}"))
        );
    }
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
            fresh_observations: Vec::new(),
            mqtt_resync: None,
            mqtt_ingress_resync: None,
            mqtt_gap_generation: None,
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
            fresh_observations: Vec::new(),
            mqtt_resync: None,
            mqtt_ingress_resync: None,
            mqtt_gap_generation: None,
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
            fresh_observations: Vec::new(),
            mqtt_resync: None,
            mqtt_ingress_resync: None,
            mqtt_gap_generation: None,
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
        arrival_id_cutoff: None,
        devices: vec![],
    };
    assert_eq!(
        snapshot.to_human(),
        "No data received — device may be offline.\n"
    );
}

#[tokio::test]
async fn human_status_power_uses_positive_lone_component() {
    for (payload, display, normalized) in [
        (
            json!({"ac_data_input_hm":{"ac_input_power":30},"dc_data_output_hm":{"dc_output_power":40}}),
            (30, 40),
            (None, None),
        ),
        (
            json!({"total_input_power":0,"dc_data_input_hm":{"dc_input_power":42},"total_output_power":0,"ac_data_output_hm":{"ac_output_power":45}}),
            (42, 45),
            (Some(0), Some(0)),
        ),
        (
            json!({"total_input_power":"50","ac_input_power":80,"total_output_power":-10,"dc_output_power":65}),
            (50, -10),
            (Some(50), Some(-10)),
        ),
        (
            json!({"ac_input_power":-22,"dc_input_power":10,"dc_output_power":-2}),
            (0, 0),
            (Some(-12), None),
        ),
        (
            json!({"total_input_power":{},"ac_input_power":"bad","dc_input_power":42,"total_output_power":""}),
            (42, 0),
            (None, None),
        ),
        (json!({}), (0, 0), (None, None)),
    ] {
        let source = Arc::new(FakeSource::scripted(
            TransportKind::Wifi,
            [Some(payload.clone())],
        ));
        let monitor = monitor_with_source(
            "POWER-SYNTH",
            "E1500LFP",
            source,
            MonitorPolicy::new(Duration::from_secs(1), TransportMode::LocalOnly).unwrap(),
        );
        let snapshot = monitor.poll_once().await.unwrap();
        let telemetry = snapshot.devices[0].telemetry.as_ref().unwrap();
        assert_eq!(
            (telemetry.total_input_power, telemetry.total_output_power),
            normalized,
            "{payload}"
        );
        let text = snapshot.to_human();
        assert!(
            text.contains(&format!("Total Input:   {}W\n", display.0)),
            "{payload}\n{text}"
        );
        assert!(
            text.contains(&format!("Total Output:  {}W\n", display.1)),
            "{payload}\n{text}"
        );
    }

    let typed_rest = DeviceTelemetry::from_api(&[
        json!({"resourceCode":"total_input_power","resourceValce":"99","dataType":"STRING"}),
        json!({"resourceCode":"dc_input_power","resourceValce":"42","dataType":"INT"}),
    ]);
    assert_eq!(typed_rest.total_input_power, None);
    assert_eq!(
        human_status_total_power(
            &typed_rest,
            "total_input_power",
            typed_rest.total_input_power,
            typed_rest.ac_input_power,
            typed_rest.dc_input_power,
        ),
        42,
    );
}

#[tokio::test]
async fn monitor_report_and_text_include_multi_pack_status() {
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
    assert_eq!(status.charging_packs[1].status.as_deref(), Some("5"));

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
async fn charging_pack_numeric_string_coercion_matches_upstream_and_rejects_invalid_values() {
    for (value, expected) in [
        (json!("87.0"), Some(87)),
        (json!(" 87.0 "), Some(87)),
        (json!("8_7.0"), Some(87)),
        (json!(" ５.0 "), Some(5)),
        (json!("١٢.٩"), Some(12)),
        (json!("5.9"), Some(5)),
        (json!("-0.9"), Some(0)),
        (json!(87), Some(87)),
        (json!(87.9), Some(87)),
        (json!(true), Some(1)),
        (json!(false), Some(0)),
        (json!("NaN"), None),
        (json!("inf"), None),
        (json!("1e999"), None),
        (json!("9223372036854775808.0"), None),
        (json!("-9223372036854775809.0"), Some(i64::MIN)),
        (json!(u64::MAX), None),
        (json!(1e300), None),
        (json!("not a number"), None),
    ] {
        assert_eq!(super::value_integer(&value), expected, "input {value}");
    }

    let mut payload = telemetry_payload();
    let packs = payload["charging_pack_data_jdb"].as_array_mut().unwrap();
    packs.extend([
        json!({"charging_pack_status": "NaN", "charging_pack_battery": "87.0"}),
        json!({"charging_pack_status": "malformed", "charging_pack_battery": "87.0"}),
        json!({"charging_pack_status": "5.0", "charging_pack_battery": "inf"}),
    ]);
    let source = Arc::new(FakeSource::scripted(TransportKind::Ble, [Some(payload)]));
    let monitor = monitor_with_source(
        "E1500-SYNTH",
        "E-1500 LFP",
        source,
        MonitorPolicy::new(Duration::from_secs(1), TransportMode::LocalOnly).unwrap(),
    );
    let snapshot = monitor.poll_once().await.unwrap();
    let packs = &snapshot.devices[0].charging_packs;
    assert_eq!(
        packs.len(),
        3,
        "status 4 and malformed statuses are omitted"
    );
    assert_eq!(packs[1].battery_percentage, Some(87));
    assert_eq!(packs[2].status.as_deref(), Some("5"));
    assert_eq!(packs[2].battery_percentage, None);

    let unicode_decimal_payload = json!({
        "charging_pack_data_jdb": [{
            "charging_pack_status": " ５.0 ",
            "charging_pack_battery": "8_7.0"
        }]
    });
    let unicode_source = Arc::new(FakeSource::scripted(
        TransportKind::Ble,
        [Some(unicode_decimal_payload)],
    ));
    let unicode_monitor = monitor_with_source(
        "E1500-UNICODE",
        "E-1500 LFP",
        unicode_source,
        MonitorPolicy::new(Duration::from_secs(1), TransportMode::LocalOnly).unwrap(),
    );
    let unicode_snapshot = unicode_monitor.poll_once().await.unwrap();
    assert_eq!(unicode_snapshot.devices[0].charging_packs.len(), 1);
    assert_eq!(
        unicode_snapshot.devices[0].charging_packs[0].battery_percentage,
        Some(87)
    );
}

#[tokio::test]
async fn pack_status_never_supplies_battery_in_cli_summary() {
    let mut zero_battery = telemetry_payload();
    zero_battery["charging_pack_data_jdb"][1]["charging_pack_status"] = json!("88.0");
    zero_battery["charging_pack_data_jdb"][1]["charging_pack_battery"] = json!(0);

    let mut missing_battery = zero_battery.clone();
    missing_battery["charging_pack_data_jdb"][1]
        .as_object_mut()
        .unwrap()
        .remove("charging_pack_battery");

    let mut positive_battery = zero_battery.clone();
    positive_battery["charging_pack_data_jdb"][1]["charging_pack_battery"] = json!(87);

    let source = Arc::new(FakeSource::scripted(
        TransportKind::Ble,
        [
            Some(zero_battery),
            Some(missing_battery),
            Some(positive_battery),
        ],
    ));
    let monitor = monitor_with_source(
        "E1500-SYNTH",
        "E-1500 LFP",
        source,
        MonitorPolicy::new(Duration::from_secs(1), TransportMode::LocalOnly).unwrap(),
    );

    let zero = monitor.poll_once().await.unwrap();
    assert_eq!(
        zero.devices[0].charging_packs[1].status.as_deref(),
        Some("88")
    );
    assert_eq!(
        zero.devices[0].charging_packs[1].battery_percentage,
        Some(0)
    );
    assert!(zero.to_human().contains("Pack 1:        ?% 50.0V"));

    let missing = monitor.poll_once().await.unwrap();
    assert_eq!(
        missing.devices[0].charging_packs[1].status.as_deref(),
        Some("88")
    );
    assert_eq!(
        missing.devices[0].charging_packs[1].battery_percentage,
        None
    );
    assert!(missing.to_human().contains("Pack 1:        ?% 50.0V"));

    let positive = monitor.poll_once().await.unwrap();
    assert_eq!(
        positive.devices[0].charging_packs[1].status.as_deref(),
        Some("88")
    );
    assert_eq!(
        positive.devices[0].charging_packs[1].battery_percentage,
        Some(87)
    );
    assert!(positive.to_human().contains("Pack 1:        87% 50.0V"));
}

#[test]
fn local_zero_minute_discharge_estimate_is_marked_unreliable() {
    fn status(
        source: TransportKind,
        remain_time: Option<Value>,
        battery_percentage: i64,
    ) -> DeviceStatus {
        let mut payload = telemetry_payload();
        if let Some(remain_time) = remain_time {
            payload["remain_time"] = remain_time;
        } else {
            payload.as_object_mut().unwrap().remove("remain_time");
        }
        payload["host_packet_data_jdb"]["host_packet_electric_percentage"] =
            json!(battery_percentage);
        let source_for_coordinator = Arc::new(FakeSource::empty(source));
        let coordinator = coordinator("E1500LFP", Duration::from_secs(1), source_for_coordinator);
        to_device_status(
            MonitorDevice::new(device("STATUS-BOUNDARY", "E1500LFP"), coordinator),
            CoordinatedStatus {
                telemetry: Some(DeviceTelemetry::from_json(&payload).unwrap()),
                fresh_observations: Vec::new(),
                mqtt_resync: None,
                mqtt_ingress_resync: None,
                mqtt_gap_generation: None,
                primary_source: Some(source),
                quality: Some(TelemetryQuality::Telemetry),
                observed_at: Some(Instant::now()),
                cloud_availability: None,
                outcomes: vec![],
            },
        )
    }

    for source in [TransportKind::Ble, TransportKind::Wifi] {
        for remain_time in [-1, 0, 5] {
            let result = status(source, Some(json!(remain_time)), 75);
            assert!(result.discharge_time_unreliable_from_local);
            assert_eq!(result.discharge_time_minutes, None);
            assert!(
                MonitorSnapshot {
                    collected_at_unix_ms: 0,
                    arrival_id_cutoff: None,
                    devices: vec![result],
                }
                .to_human()
                .contains("N/A (unreliable from local)")
            );
        }

        let result = status(source, Some(json!(6)), 75);
        assert!(!result.discharge_time_unreliable_from_local);
        assert_eq!(result.discharge_time_minutes, Some(6));
        assert!(
            !MonitorSnapshot {
                collected_at_unix_ms: 0,
                arrival_id_cutoff: None,
                devices: vec![result],
            }
            .to_human()
            .contains("N/A (unreliable from local)")
        );
    }

    let low_battery = status(TransportKind::Ble, Some(json!(0)), 50);
    assert!(!low_battery.discharge_time_unreliable_from_local);
    assert_eq!(low_battery.discharge_time_minutes, None);
    assert!(
        !MonitorSnapshot {
            collected_at_unix_ms: 0,
            arrival_id_cutoff: None,
            devices: vec![low_battery],
        }
        .to_human()
        .contains("N/A (unreliable from local)")
    );

    for remain_time in [None, Some(json!(null))] {
        let result = status(TransportKind::Ble, remain_time, 75);
        assert!(result.discharge_time_unreliable_from_local);
        assert_eq!(result.discharge_time_minutes, None);
        assert!(
            MonitorSnapshot {
                collected_at_unix_ms: 0,
                arrival_id_cutoff: None,
                devices: vec![result],
            }
            .to_human()
            .contains("N/A (unreliable from local)")
        );
    }

    for remain_time in [-1, 0, 5, 6] {
        let result = status(TransportKind::CloudMqtt, Some(json!(remain_time)), 75);
        assert!(!result.discharge_time_unreliable_from_local);
        assert_eq!(
            result.discharge_time_minutes,
            (remain_time > 0).then_some(remain_time)
        );
        let rendered = MonitorSnapshot {
            collected_at_unix_ms: 0,
            arrival_id_cutoff: None,
            devices: vec![result],
        }
        .to_human();
        let expected = if remain_time > 0 {
            format!("Discharge time:0h {remain_time}m")
        } else {
            "Discharge time:N/A".to_owned()
        };
        assert!(
            rendered.contains(&expected),
            "missing {expected:?} from:\n{rendered}"
        );
        assert!(!rendered.contains("N/A (unreliable from local)"));
    }
}

#[test]
fn wb12200_remaining_time_sentinels_are_not_reported() {
    fn status(remain_time: i64, remain_charging_time: i64) -> DeviceStatus {
        let mut payload = telemetry_payload();
        payload["remain_time"] = json!(remain_time);
        payload["remain_charging_time"] = json!(remain_charging_time);
        let source = Arc::new(FakeSource::empty(TransportKind::Wifi));
        let coordinator = coordinator("WB12200", Duration::from_secs(1), source);
        to_device_status(
            MonitorDevice::new(device("WB12200-SENTINEL", "WB12200"), coordinator),
            CoordinatedStatus {
                telemetry: Some(DeviceTelemetry::from_json(&payload).unwrap()),
                fresh_observations: Vec::new(),
                mqtt_resync: None,
                mqtt_ingress_resync: None,
                mqtt_gap_generation: None,
                primary_source: Some(TransportKind::CloudMqtt),
                quality: Some(TelemetryQuality::Telemetry),
                observed_at: Some(Instant::now()),
                cloud_availability: None,
                outcomes: vec![],
            },
        )
    }

    fn render(status: DeviceStatus) -> String {
        MonitorSnapshot {
            collected_at_unix_ms: 0,
            arrival_id_cutoff: None,
            devices: vec![status],
        }
        .to_human()
    }

    for sentinel in [-1, 65_535, 65_536] {
        let result = status(sentinel, sentinel);
        assert_eq!(result.discharge_time_minutes, None);
        assert_eq!(result.charge_time_minutes, None);
        let rendered = render(result);
        assert!(rendered.contains("Discharge time:N/A"));
        assert!(rendered.contains("Charge time:   N/A"));
    }

    let boundary = status(65_534, 65_534);
    assert_eq!(boundary.discharge_time_minutes, Some(65_534));
    assert_eq!(boundary.charge_time_minutes, Some(65_534));
    let rendered = render(boundary);
    assert!(rendered.contains("Discharge time:45d 12h 14m"));
    assert!(rendered.contains("Charge time:   45d 12h 14m"));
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
            .run_to_channel_controlled(
                shutdown_receiver,
                snapshot_sender,
                Some(control_receiver),
                false,
            )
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

#[tokio::test(start_paused = true)]
async fn poll_cycle_covers_multiple_devices_and_preserves_configured_order() {
    let policy = MonitorPolicy::new(Duration::from_secs(1), TransportMode::LocalOnly).unwrap();
    let mut slow = FakeSource::scripted(TransportKind::Wifi, [Some(telemetry_payload())]);
    slow.read_delay = Duration::from_secs(5);
    let first_source = Arc::new(slow);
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
                coordinator("E1500LFP", policy.poll_interval, first_source.clone()),
            ),
            MonitorDevice::new(
                second,
                coordinator("E3800LFP", policy.poll_interval, second_source.clone()),
            ),
        ],
    )
    .unwrap();
    let task = tokio::spawn(async move { monitor.poll_once().await.unwrap() });
    settle_tasks().await;
    assert_eq!(first_source.reads(), 1);
    assert_eq!(
        second_source.reads(),
        1,
        "the second TCP read overlaps the first"
    );
    assert!(!task.is_finished());
    tokio::time::advance(Duration::from_secs(5)).await;
    let snapshot = task.await.unwrap();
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
async fn one_shot_cache_checks_keep_settings_only_local_values() {
    let source = Arc::new(FakeSource::scripted(
        TransportKind::Wifi,
        [Some(json!({
            "ac_switch_hm": true,
            "remain_charging_time": 51,
            "charging_pack_data_jdb": [{
                "charging_pack_status": 1,
                "charging_pack_battery": 72,
                "charging_pack_voltage": 51.2
            }]
        }))],
    ));
    let policy = MonitorPolicy::new(Duration::from_secs(1), TransportMode::LocalOnly)
        .unwrap()
        .with_collection_window(Duration::from_secs(6), Duration::from_secs(10))
        .unwrap();
    let monitor = monitor_with_source("WIFI-SETTINGS", "E1500LFP", source, policy);
    let task = tokio::spawn(async move { monitor.status_once().await.unwrap() });
    settle_tasks().await;
    tokio::time::advance(Duration::from_secs(6)).await;
    settle_tasks().await;

    let snapshot = task.await.unwrap();
    let telemetry = snapshot.devices[0].telemetry.as_ref().unwrap();
    assert_eq!(telemetry.raw.get("ac_switch_hm"), Some(&json!(true)));
    assert_eq!(snapshot.devices[0].quality, MonitorQuality::Partial);
    assert_eq!(snapshot.devices[0].charge_time_minutes, Some(51));
    assert_eq!(snapshot.devices[0].charging_packs.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn one_shot_cache_check_merges_new_mqtt_fields_with_local_partial_data() {
    let cache = Arc::new(MqttStatusCache::default());
    let cloud = CachedMqttSource::new(
        cache.clone(),
        Some((
            Duration::from_secs(1),
            Map::from_iter([
                ("battery_percentage".into(), json!(0)),
                ("battery_temp".into(), json!(22)),
            ]),
        )),
    );
    let local = Arc::new(FakeSource::scripted(
        TransportKind::Wifi,
        [Some(json!({"battery_percentage": 90}))],
    ));
    let policy = TransportPolicy::new(TransportMode::Automatic, Duration::from_secs(70)).unwrap();
    let coordinator = Arc::new(
        TransportCoordinator::new(policy, "E1500LFP", vec![local, cloud.clone()]).unwrap(),
    );
    let collection_policy = MonitorPolicy::new(Duration::from_secs(70), TransportMode::Automatic)
        .unwrap()
        .with_collection_window(Duration::from_secs(15), Duration::from_secs(10))
        .unwrap();
    let monitor = Monitor::new(
        collection_policy,
        vec![MonitorDevice::new(
            device("SPLIT-TELEMETRY", "E1500LFP"),
            coordinator,
        )],
    )
    .unwrap();
    let task = tokio::spawn(async move { monitor.status_once().await.unwrap() });
    settle_tasks().await;
    assert_eq!(cloud.requests(), 1);
    tokio::time::advance(Duration::from_secs(5)).await;
    settle_tasks().await;

    let snapshot = task.await.unwrap();
    let telemetry = snapshot.devices[0].telemetry.as_ref().unwrap();
    assert!(telemetry.has_telemetry_fields());
    assert_eq!(telemetry.raw.get("battery_percentage"), Some(&json!(90)));
    assert_eq!(telemetry.raw.get("battery_temp"), Some(&json!(22)));
    assert_eq!(cloud.requests(), 1);
}

#[tokio::test(start_paused = true)]
async fn one_shot_collects_late_mqtt_through_deadline() {
    let cache = Arc::new(MqttStatusCache::default());
    let cloud = CachedMqttSource::new(
        cache,
        Some((
            Duration::from_secs(42),
            Map::from_iter([
                ("battery_percentage".into(), json!(77)),
                ("battery_temp".into(), json!(22)),
            ]),
        )),
    );
    let transport = TransportPolicy::new(TransportMode::MqttOnly, Duration::from_secs(70)).unwrap();
    let coordinator =
        Arc::new(TransportCoordinator::new(transport, "E1000LFP", vec![cloud.clone()]).unwrap());
    let policy = MonitorPolicy::new(Duration::from_secs(70), TransportMode::MqttOnly)
        .unwrap()
        .with_collection_window(Duration::from_secs(45), Duration::from_secs(10))
        .unwrap();
    let monitor = Monitor::new(
        policy,
        vec![MonitorDevice::new(
            device("LATE-MQTT", "E1000LFP"),
            coordinator,
        )],
    )
    .unwrap();

    let task = tokio::spawn(async move { monitor.status_once().await.unwrap() });
    settle_tasks().await;
    // The four active retries occur at 10, 20, 30 and 40 seconds. The
    // delayed callback arrives at 42 seconds during the final no-request
    // interval and must be included by the cutoff sample at 45 seconds.
    for _ in 0..8 {
        tokio::time::advance(Duration::from_secs(5)).await;
        settle_tasks().await;
    }
    assert_eq!(cloud.requests(), 5, "initial request plus four retries");
    tokio::time::advance(Duration::from_secs(2)).await;
    settle_tasks().await;
    tokio::time::advance(Duration::from_secs(3)).await;
    settle_tasks().await;

    let snapshot = task.await.unwrap();
    assert!(
        snapshot.devices[0]
            .telemetry
            .as_ref()
            .is_some_and(DeviceTelemetry::has_telemetry_fields)
    );
    assert_eq!(
        snapshot.devices[0]
            .telemetry
            .as_ref()
            .and_then(|telemetry| telemetry.battery_percentage),
        Some(77)
    );
    assert_eq!(cloud.requests(), 5, "the final sample is cache-only");
}

#[tokio::test(start_paused = true)]
async fn one_shot_deadline_filters_alert_only_events_separately_from_display() {
    let monitor = monitor_with_source(
        "ALERT-ONLY-CUTOFF",
        "E1500LFP",
        Arc::new(FakeSource::empty(TransportKind::Ble)),
        MonitorPolicy::new(Duration::from_secs(1), TransportMode::LocalOnly).unwrap(),
    );
    let mut snapshot = monitor.poll_once().await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let current_display = DeviceTelemetry::from_json(&json!({
        "battery_percentage": 80,
        "host_packet_data_jdb": {"host_packet_voltage": 52.8},
        "battery_temp": 22
    }))
    .unwrap();
    let late_display = DeviceTelemetry::from_json(&json!({
        "battery_percentage": 10,
        "host_packet_data_jdb": {"host_packet_voltage": 40.0},
        "battery_temp": 20
    }))
    .unwrap();
    let alert_sample = DeviceTelemetry::from_json(&json!({
        "battery_percentage": 10,
        "host_packet_data_jdb": {"host_packet_voltage": 52.8},
        "battery_temp": 20
    }))
    .unwrap();

    let status = &mut snapshot.devices[0];
    status.telemetry = Some(current_display.clone());
    status.source = Some(TransportKind::Wifi);
    status.quality = MonitorQuality::Telemetry;
    status.observed_age_seconds = Some(0);
    let late_normal = crate::transport::selection::FreshTelemetryObservation {
        source: TransportKind::Wifi,
        telemetry: late_display,
        observed_at: deadline + Duration::from_secs(1),
        arrival_id: 3,
        ..Default::default()
    };
    let mut in_deadline_alert = crate::transport::selection::FreshTelemetryObservation {
        source: TransportKind::CloudMqtt,
        telemetry: alert_sample.clone(),
        observed_at: deadline - Duration::from_secs(1),
        arrival_id: 2,
        ..Default::default()
    };
    in_deadline_alert.alert_only = true;
    status.fresh_observations = Some(vec![late_normal, in_deadline_alert]);

    monitor.restrict_snapshot_to_event_deadline(&mut snapshot, deadline);
    let status = &snapshot.devices[0];
    assert!(status.telemetry.is_none());
    assert_eq!(status.quality, MonitorQuality::Offline);
    let retained = status.fresh_observations.as_ref().unwrap();
    assert_eq!(retained.len(), 1);
    assert!(retained[0].alert_only);
    assert_eq!(retained[0].source, TransportKind::CloudMqtt);

    let mut cached_snapshot = snapshot.clone();
    let cached_status = &mut cached_snapshot.devices[0];
    cached_status.telemetry = Some(current_display.clone());
    cached_status.source = Some(TransportKind::Wifi);
    cached_status.quality = MonitorQuality::Telemetry;
    cached_status.observed_age_seconds = Some(0);
    let late_alert = crate::transport::selection::FreshTelemetryObservation {
        source: TransportKind::CloudMqtt,
        telemetry: alert_sample,
        observed_at: deadline + Duration::from_secs(1),
        arrival_id: 4,
        alert_only: true,
        ..Default::default()
    };
    cached_status.fresh_observations = Some(vec![late_alert]);

    monitor.restrict_snapshot_to_event_deadline(&mut cached_snapshot, deadline);
    let cached_status = &cached_snapshot.devices[0];
    assert_eq!(
        cached_status.telemetry.as_ref().unwrap().battery_percentage,
        Some(80),
        "a late alert-only event cannot clear or rebuild the valid local display"
    );
    assert_eq!(cached_status.source, Some(TransportKind::Wifi));
    assert_eq!(cached_status.quality, MonitorQuality::Telemetry);
    assert!(
        cached_status
            .fresh_observations
            .as_ref()
            .unwrap()
            .is_empty()
    );
}

#[tokio::test(start_paused = true)]
async fn one_shot_still_runs_terminal_cut_after_a_delayed_passive_sample() {
    let source = Arc::new(DelayedPassiveMqttSource {
        request_pending: AtomicBool::new(false),
        requests: AtomicUsize::new(0),
        passive_reads: AtomicUsize::new(0),
        passive_completed: AtomicUsize::new(0),
        terminal_reads: AtomicUsize::new(0),
    });
    let transport = TransportPolicy::new(TransportMode::MqttOnly, Duration::from_secs(1)).unwrap();
    let coordinator =
        Arc::new(TransportCoordinator::new(transport, "E1000LFP", vec![source.clone()]).unwrap());
    let policy = MonitorPolicy::new(Duration::from_secs(1), TransportMode::MqttOnly)
        .unwrap()
        .with_collection_window(Duration::from_secs(15), Duration::from_secs(10))
        .unwrap();
    let monitor = Monitor::new(
        policy,
        vec![MonitorDevice::new(
            device("DELAYED-PASSIVE", "E1000LFP"),
            coordinator,
        )],
    )
    .unwrap();

    let task = tokio::spawn(async move { monitor.status_once().await.unwrap() });
    settle_tasks().await;
    assert_eq!(source.requests.load(Ordering::SeqCst), 1);
    tokio::time::advance(Duration::from_secs(5)).await;
    settle_tasks().await;
    tokio::time::advance(Duration::from_secs(5)).await;
    settle_tasks().await;
    assert_eq!(
        source.requests.load(Ordering::SeqCst),
        2,
        "a stalled passive sample must not skip the scheduled ten-second retry"
    );
    tokio::time::advance(Duration::from_secs(5)).await;
    settle_tasks().await;
    assert!(
        task.is_finished(),
        "the delayed sample must not extend the cutoff"
    );

    let snapshot = task.await.unwrap();
    assert_eq!(source.requests.load(Ordering::SeqCst), 2);
    assert_eq!(source.passive_reads.load(Ordering::SeqCst), 1);
    assert_eq!(source.passive_completed.load(Ordering::SeqCst), 0);
    assert_eq!(source.terminal_reads.load(Ordering::SeqCst), 1);
    assert_eq!(
        snapshot.devices[0]
            .telemetry
            .as_ref()
            .and_then(|telemetry| telemetry.battery_percentage),
        Some(64),
        "the late terminal read must retain the event that falls within the original cutoff"
    );
}

#[tokio::test(start_paused = true)]
async fn one_shot_passive_cut_records_a_fixed_arrival_watermark() {
    let cache = Arc::new(MqttStatusCache::default());
    let source: Arc<dyn StatusSource> = Arc::new(cache.subscribe());
    let transport = TransportPolicy::new(TransportMode::MqttOnly, Duration::from_secs(1)).unwrap();
    let coordinator =
        Arc::new(TransportCoordinator::new(transport, "E1000LFP", vec![source]).unwrap());
    let policy = MonitorPolicy::new(Duration::from_secs(1), TransportMode::MqttOnly).unwrap();
    let monitor = Monitor::new(
        policy,
        vec![MonitorDevice::new(
            device("FIXED-PASSIVE-CUT", "E1000LFP"),
            coordinator,
        )],
    )
    .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);

    let snapshot = monitor
        .poll_cached_mqtt_through(
            crate::transport::selection::source_event_time_cutoff(deadline),
            deadline,
        )
        .await
        .unwrap();
    assert!(
        snapshot
            .arrival_id_cutoff
            .is_some_and(|cutoff| cutoff < u64::MAX)
    );
}

#[tokio::test(start_paused = true)]
async fn one_shot_deadline_bounds_a_stalled_initial_poll() {
    let source = Arc::new(FakeSource {
        kind: TransportKind::Wifi,
        responses: Mutex::new(VecDeque::new()),
        reads: AtomicUsize::new(0),
        connections: AtomicUsize::new(0),
        read_delay: Duration::from_secs(60),
    });
    let policy = MonitorPolicy::new(Duration::from_secs(1), TransportMode::LocalOnly)
        .unwrap()
        .with_collection_window(Duration::from_secs(6), Duration::from_secs(10))
        .unwrap();
    let monitor = monitor_with_source("SLOW-INITIAL", "E1500LFP", source.clone(), policy);

    let task = tokio::spawn(async move { monitor.status_once().await.unwrap() });
    settle_tasks().await;
    assert_eq!(source.reads(), 1);
    tokio::time::advance(Duration::from_secs(6)).await;
    settle_tasks().await;
    assert!(
        task.is_finished(),
        "the initial poll must stop at the deadline"
    );

    let snapshot = task.await.unwrap();
    assert!(snapshot.devices[0].telemetry.is_none());
    assert_eq!(snapshot.devices[0].quality, MonitorQuality::Offline);
    assert_eq!(
        source.reads(),
        1,
        "the stalled poll is canceled at the deadline"
    );
}

struct RetryStallingSource {
    reads: AtomicUsize,
}

#[async_trait]
impl StatusSource for RetryStallingSource {
    fn kind(&self) -> TransportKind {
        TransportKind::Wifi
    }

    async fn read_status(&self, _device_key: &str) -> Result<Option<SourceObservation>> {
        if self.reads.fetch_add(1, Ordering::SeqCst) == 1 {
            tokio::time::sleep(Duration::from_secs(60)).await;
        }
        Ok(None)
    }
}

#[tokio::test(start_paused = true)]
async fn one_shot_deadline_bounds_a_stalled_retry_poll() {
    let source = Arc::new(RetryStallingSource {
        reads: AtomicUsize::new(0),
    });
    let policy = MonitorPolicy::new(Duration::from_secs(1), TransportMode::LocalOnly)
        .unwrap()
        .with_collection_window(Duration::from_secs(15), Duration::from_secs(10))
        .unwrap();
    let transport = TransportPolicy::new(TransportMode::LocalOnly, Duration::from_secs(1)).unwrap();
    let coordinator =
        Arc::new(TransportCoordinator::new(transport, "E1500LFP", vec![source.clone()]).unwrap());
    let monitor = Monitor::new(
        policy,
        vec![MonitorDevice::new(
            device("SLOW-RETRY", "E1500LFP"),
            coordinator,
        )],
    )
    .unwrap();

    let task = tokio::spawn(async move { monitor.status_once().await.unwrap() });
    settle_tasks().await;
    assert_eq!(source.reads.load(Ordering::SeqCst), 1);
    tokio::time::advance(Duration::from_secs(10)).await;
    settle_tasks().await;
    assert_eq!(source.reads.load(Ordering::SeqCst), 2);
    tokio::time::advance(Duration::from_secs(5)).await;
    settle_tasks().await;
    assert!(
        task.is_finished(),
        "the retry poll must stop at the deadline"
    );

    let snapshot = task.await.unwrap();
    assert!(snapshot.devices[0].telemetry.is_none());
    assert_eq!(snapshot.devices[0].quality, MonitorQuality::Offline);
    assert_eq!(
        source.reads.load(Ordering::SeqCst),
        2,
        "the retry is canceled at the deadline"
    );
}

#[tokio::test(start_paused = true)]
async fn one_shot_deadline_keeps_a_completed_peer_status_when_another_poll_stalls() {
    let completed_source = Arc::new(FakeSource::scripted(
        TransportKind::Wifi,
        [Some(json!({"ac_switch_hm": true}))],
    ));
    let stalled_source = Arc::new(FakeSource {
        kind: TransportKind::Wifi,
        responses: Mutex::new(VecDeque::new()),
        reads: AtomicUsize::new(0),
        connections: AtomicUsize::new(0),
        read_delay: Duration::from_secs(60),
    });
    let policy = MonitorPolicy::new(Duration::from_secs(1), TransportMode::LocalOnly)
        .unwrap()
        .with_collection_window(Duration::from_secs(6), Duration::from_secs(10))
        .unwrap();
    let completed_transport =
        TransportPolicy::new(TransportMode::LocalOnly, Duration::from_secs(1)).unwrap();
    let stalled_transport =
        TransportPolicy::new(TransportMode::LocalOnly, Duration::from_secs(1)).unwrap();
    let completed_coordinator = Arc::new(
        TransportCoordinator::new(
            completed_transport,
            "E1500LFP",
            vec![completed_source.clone()],
        )
        .unwrap(),
    );
    let stalled_coordinator = Arc::new(
        TransportCoordinator::new(stalled_transport, "E1500LFP", vec![stalled_source.clone()])
            .unwrap(),
    );
    let monitor = Monitor::new(
        policy,
        vec![
            MonitorDevice::new(device("COMPLETED-PEER", "E1500LFP"), completed_coordinator),
            MonitorDevice::new(device("STALLED-PEER", "E1500LFP"), stalled_coordinator),
        ],
    )
    .unwrap();

    let task = tokio::spawn(async move { monitor.status_once().await.unwrap() });
    settle_tasks().await;
    assert_eq!(completed_source.reads(), 1);
    assert_eq!(stalled_source.reads(), 1);
    tokio::time::advance(Duration::from_secs(6)).await;
    settle_tasks().await;
    assert!(
        task.is_finished(),
        "the multi-device poll must stop at cutoff"
    );

    let snapshot = task.await.unwrap();
    let completed = snapshot
        .devices
        .iter()
        .find(|status| status.device_key == "COMPLETED-PEER")
        .unwrap();
    assert_eq!(
        completed
            .telemetry
            .as_ref()
            .and_then(|telemetry| telemetry.ac_switch),
        Some(true)
    );
    assert!(
        completed
            .fresh_observations
            .as_ref()
            .is_some_and(|observations| observations.len() == 1)
    );
    let stalled = snapshot
        .devices
        .iter()
        .find(|status| status.device_key == "STALLED-PEER")
        .unwrap();
    assert!(stalled.telemetry.is_none());
}

#[tokio::test(start_paused = true)]
async fn one_shot_discards_mqtt_arrival_after_deadline() {
    let cache = Arc::new(MqttStatusCache::default());
    let cloud = CachedMqttSource::new(
        cache,
        Some((
            Duration::from_secs(47),
            Map::from_iter([
                ("battery_percentage".into(), json!(77)),
                ("battery_temp".into(), json!(22)),
            ]),
        )),
    );
    let transport = TransportPolicy::new(TransportMode::MqttOnly, Duration::from_secs(70)).unwrap();
    let coordinator =
        Arc::new(TransportCoordinator::new(transport, "E1000LFP", vec![cloud.clone()]).unwrap());
    let policy = MonitorPolicy::new(Duration::from_secs(70), TransportMode::MqttOnly)
        .unwrap()
        .with_collection_window(Duration::from_secs(45), Duration::from_secs(10))
        .unwrap();
    let monitor = Monitor::new(
        policy,
        vec![MonitorDevice::new(
            device("LATE-MQTT-AFTER", "E1000LFP"),
            coordinator,
        )],
    )
    .unwrap();

    let task = tokio::spawn(async move { monitor.status_once().await.unwrap() });
    settle_tasks().await;
    for _ in 0..9 {
        tokio::time::advance(Duration::from_secs(5)).await;
        settle_tasks().await;
    }
    assert_eq!(
        cloud.requests(),
        5,
        "the deadline still permits only four retries"
    );
    tokio::time::advance(Duration::from_secs(2)).await;
    settle_tasks().await;
    let snapshot = task.await.unwrap();
    assert!(snapshot.devices[0].telemetry.is_none());
    assert_eq!(snapshot.devices[0].quality, MonitorQuality::Offline);
}

#[tokio::test(start_paused = true)]
async fn one_shot_cache_check_does_not_replace_newer_wifi_with_old_mqtt() {
    let cache = Arc::new(MqttStatusCache::default());
    cache
        .record(
            "NEWER-WIFI",
            Map::from_iter([
                ("battery_percentage".into(), json!(41)),
                ("battery_temp".into(), json!(20)),
            ]),
        )
        .await;
    tokio::time::advance(Duration::from_secs(1)).await;
    let old_cloud = CachedMqttSource::new(cache.clone(), None);
    let waiting_cloud = CachedMqttSource::new(cache, None);
    let local = Arc::new(FakeSource::scripted(
        TransportKind::Wifi,
        [Some(json!({
            "battery_percentage": 91,
            "battery_temp": 21
        }))],
    ));
    let transport_policy =
        TransportPolicy::new(TransportMode::Automatic, Duration::from_secs(70)).unwrap();
    let completed = MonitorDevice::new(
        device("NEWER-WIFI", "E1500LFP"),
        Arc::new(
            TransportCoordinator::new(transport_policy.clone(), "E1500LFP", vec![local, old_cloud])
                .unwrap(),
        ),
    );
    let waiting = MonitorDevice::new(
        device("STILL-WAITING", "E1500LFP"),
        Arc::new(
            TransportCoordinator::new(transport_policy, "E1500LFP", vec![waiting_cloud]).unwrap(),
        ),
    );
    let collection_policy = MonitorPolicy::new(Duration::from_secs(70), TransportMode::Automatic)
        .unwrap()
        .with_collection_window(Duration::from_secs(6), Duration::from_secs(10))
        .unwrap();
    let monitor = Monitor::new(collection_policy, vec![completed, waiting]).unwrap();
    let task = tokio::spawn(async move { monitor.status_once().await.unwrap() });
    settle_tasks().await;
    tokio::time::advance(Duration::from_secs(6)).await;
    settle_tasks().await;

    let snapshot = task.await.unwrap();
    assert_eq!(snapshot.devices[0].source, Some(TransportKind::Wifi));
    assert_eq!(
        snapshot.devices[0]
            .telemetry
            .as_ref()
            .and_then(|telemetry| telemetry.battery_percentage),
        Some(91)
    );
}

#[tokio::test(start_paused = true)]
async fn one_shot_active_retry_does_not_reapply_unchanged_mqtt_after_newer_wifi() {
    let completed_key = "ACTIVE-STALE-MQTT";
    let cache = Arc::new(MqttStatusCache::default());
    cache
        .record(
            completed_key,
            Map::from_iter([
                ("battery_percentage".into(), json!(41)),
                ("battery_temp".into(), json!(20)),
            ]),
        )
        .await;
    tokio::time::advance(Duration::from_secs(1)).await;

    let local = Arc::new(FakeSource::scripted(
        TransportKind::Wifi,
        [
            Some(json!({"battery_percentage": 91, "battery_temp": 21})),
            None,
        ],
    ));
    let cloud = CachedMqttSource::new(cache, None);
    let policy = TransportPolicy::new(TransportMode::Automatic, Duration::from_secs(70)).unwrap();
    let completed = MonitorDevice::new(
        device(completed_key, "E1500LFP"),
        Arc::new(
            TransportCoordinator::new(policy.clone(), "E1500LFP", vec![local.clone(), cloud])
                .unwrap(),
        ),
    );
    let waiting_cache = Arc::new(MqttStatusCache::default());
    let waiting = MonitorDevice::new(
        device("ACTIVE-RETRY-WAITER", "E1500LFP"),
        Arc::new(
            TransportCoordinator::new(
                policy,
                "E1500LFP",
                vec![CachedMqttSource::new(waiting_cache, None)],
            )
            .unwrap(),
        ),
    );
    let collection_policy = MonitorPolicy::new(Duration::from_secs(70), TransportMode::Automatic)
        .unwrap()
        .with_collection_window(Duration::from_secs(11), Duration::from_secs(10))
        .unwrap();
    let monitor = Monitor::new(collection_policy, vec![completed, waiting]).unwrap();
    let task = tokio::spawn(async move { monitor.status_once().await.unwrap() });
    settle_tasks().await;
    tokio::time::advance(Duration::from_secs(5)).await;
    settle_tasks().await;
    tokio::time::advance(Duration::from_secs(5)).await;
    settle_tasks().await;
    tokio::time::advance(Duration::from_secs(1)).await;
    settle_tasks().await;

    let snapshot = task.await.unwrap();
    assert_eq!(
        local.reads(),
        2,
        "the completed peer was included in the full retry pass"
    );
    assert_eq!(snapshot.devices[0].source, Some(TransportKind::Wifi));
    assert_eq!(
        snapshot.devices[0]
            .telemetry
            .as_ref()
            .and_then(|telemetry| telemetry.battery_percentage),
        Some(91),
        "an unchanged older MQTT cache entry cannot replace the peer's Wi-Fi SOC during an active retry"
    );
}

#[tokio::test(start_paused = true)]
async fn one_shot_settings_only_wifi_backfills_missing_fresh_mqtt_fields() {
    let device_key = "SETTINGS-MQTT-BACKFILL";
    let cache = Arc::new(MqttStatusCache::default());
    cache
        .record(
            device_key,
            Map::from_iter([("total_output_power".into(), json!(40))]),
        )
        .await;
    let local = Arc::new(FakeSource::scripted(
        TransportKind::Wifi,
        [Some(json!({"ac_switch_hm": true}))],
    ));
    let cloud = CachedMqttSource::new(cache, None);
    let policy = TransportPolicy::new(TransportMode::Automatic, Duration::from_secs(70)).unwrap();
    let coordinator =
        Arc::new(TransportCoordinator::new(policy, "E1500LFP", vec![local, cloud]).unwrap());
    let collection_policy = MonitorPolicy::new(Duration::from_secs(70), TransportMode::Automatic)
        .unwrap()
        .with_collection_window(Duration::from_secs(6), Duration::from_secs(10))
        .unwrap();
    let monitor = Monitor::new(
        collection_policy,
        vec![MonitorDevice::new(
            device(device_key, "E1500LFP"),
            coordinator,
        )],
    )
    .unwrap();

    let snapshot = monitor.status_once().await.unwrap();
    let status = &snapshot.devices[0];
    let telemetry = status.telemetry.as_ref().unwrap();
    assert_eq!(telemetry.total_output_power, Some(40));
    assert_eq!(telemetry.ac_switch, Some(true));
    assert_eq!(status.quality, MonitorQuality::Telemetry);
    let sources = status
        .fresh_observations
        .as_ref()
        .unwrap()
        .iter()
        .map(|observation| observation.source)
        .collect::<Vec<_>>();
    assert_eq!(sources, [TransportKind::Wifi]);
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn one_shot_wifi_settings_and_new_mqtt_delta_keep_older_accumulated_cloud_fields() {
    let device_key = "WIFI-SETTINGS-MQTT-DELTA-BACKFILL";
    let cache = Arc::new(MqttStatusCache::default());
    cache
        .record(
            device_key,
            Map::from_iter([("total_output_power".into(), json!(40))]),
        )
        .await;
    let local = Arc::new(FakeSource::scripted(
        TransportKind::Wifi,
        [Some(json!({"ac_switch_hm": true}))],
    ));
    let rest = Arc::new(FakeSource::scripted(
        TransportKind::CloudRest,
        [Some(telemetry_payload())],
    ));
    let mqtt = InjectingMqttSource::new(
        cache,
        Some((
            device_key.to_owned(),
            Map::from_iter([("battery_temp".into(), json!(24))]),
            Map::from_iter([
                ("total_output_power".into(), json!(40)),
                ("battery_temp".into(), json!(24)),
            ]),
        )),
    );
    let policy = TransportPolicy::new(TransportMode::Automatic, Duration::from_secs(70)).unwrap();
    let coordinator = Arc::new(
        TransportCoordinator::new(policy, "E1500LFP", vec![local, mqtt.clone(), rest.clone()])
            .unwrap(),
    );
    let monitor = Monitor::new(
        MonitorPolicy::new(Duration::from_secs(70), TransportMode::Automatic).unwrap(),
        vec![MonitorDevice::new(
            device(device_key, "E1500LFP"),
            coordinator,
        )],
    )
    .unwrap();

    let snapshot = monitor.poll_once().await.unwrap();
    let status = &snapshot.devices[0];
    let telemetry = status.telemetry.as_ref().unwrap();
    assert_eq!(telemetry.total_output_power, Some(40));
    assert_eq!(telemetry.temperature, Some(24.0));
    assert_eq!(telemetry.ac_switch, Some(true));
    assert_eq!(status.source, Some(TransportKind::CloudMqtt));
    let observations = status.fresh_observations.as_ref().unwrap();
    assert_eq!(
        observations
            .iter()
            .filter(|observation| observation.source == TransportKind::CloudMqtt)
            .count(),
        1,
        "the old 40W cache value is backfill, not replayed fresh packet provenance"
    );
    assert_eq!(mqtt.request_count(), 1);
    assert_eq!(
        rest.reads(),
        0,
        "the accumulated MQTT view already provides fresh telemetry, so REST is not needed"
    );
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn one_shot_complementary_wifi_and_mqtt_fields_skip_rest_fallback() {
    let device_key = "WIFI-MQTT-COMPLEMENTARY-TELEMETRY";
    let cache = Arc::new(MqttStatusCache::default());
    let local = Arc::new(FakeSource::scripted(
        TransportKind::Wifi,
        [Some(json!({"battery_percentage": 90}))],
    ));
    let mqtt = InjectingMqttSource::new(
        cache,
        Some((
            device_key.to_owned(),
            Map::from_iter([
                ("battery_percentage".into(), json!(0)),
                ("battery_temp".into(), json!(24)),
            ]),
            Map::from_iter([
                ("battery_percentage".into(), json!(0)),
                ("battery_temp".into(), json!(24)),
            ]),
        )),
    );
    let rest = Arc::new(FakeSource::scripted(
        TransportKind::CloudRest,
        [Some(telemetry_payload())],
    ));
    let policy = TransportPolicy::new(TransportMode::Automatic, Duration::from_secs(70)).unwrap();
    let coordinator =
        TransportCoordinator::new(policy, "E1500LFP", vec![local, mqtt, rest.clone()]).unwrap();

    let status = coordinator.poll(device_key).await;
    let telemetry = status.telemetry.as_ref().unwrap();
    assert_eq!(telemetry.battery_percentage, Some(90));
    assert_eq!(telemetry.temperature, Some(24.0));
    assert!(telemetry.has_telemetry_fields());
    assert_eq!(
        rest.reads(),
        0,
        "complementary fresh local and MQTT fields form usable telemetry before REST fallback"
    );
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn one_shot_settings_only_ble_backfills_cached_mqtt_without_publishing_a_read() {
    let device_key = "BLE-SETTINGS-MQTT-BACKFILL";
    let cache = Arc::new(MqttStatusCache::default());
    cache
        .record(
            device_key,
            Map::from_iter([("total_output_power".into(), json!(40))]),
        )
        .await;
    let ble = Arc::new(FakeSource::scripted(
        TransportKind::Ble,
        [Some(json!({"ac_switch_hm": true}))],
    ));
    let rest = Arc::new(FakeSource::scripted(
        TransportKind::CloudRest,
        [Some(telemetry_payload())],
    ));
    let mqtt = InjectingMqttSource::new(cache, None);
    let policy = TransportPolicy::new(TransportMode::Automatic, Duration::from_secs(70)).unwrap();
    let coordinator =
        TransportCoordinator::new(policy, "E1500LFP", vec![ble, mqtt.clone(), rest.clone()])
            .unwrap();

    let status = coordinator.poll(device_key).await;
    let telemetry = status.telemetry.as_ref().unwrap();
    assert_eq!(telemetry.total_output_power, Some(40));
    assert_eq!(telemetry.ac_switch, Some(true));
    assert_eq!(
        mqtt.request_count(),
        0,
        "BLE success must not publish an MQTT read"
    );
    assert_eq!(
        status
            .fresh_observations
            .iter()
            .map(|observation| observation.source)
            .collect::<Vec<_>>(),
        [TransportKind::Ble],
        "the pre-existing MQTT snapshot is merged as cache state, not fresh provenance"
    );

    let later = coordinator.poll(device_key).await;
    assert_eq!(later.primary_source, Some(TransportKind::CloudMqtt));
    assert_eq!(
        later.quality,
        Some(crate::transport::selection::TelemetryQuality::Telemetry)
    );
    assert_eq!(later.telemetry.unwrap().total_output_power, Some(40));
    assert_eq!(
        mqtt.request_count(),
        1,
        "the second BLE poll was empty, so MQTT resumes its active read path"
    );
    assert_eq!(
        rest.reads(),
        0,
        "fresh retained telemetry prevents redundant REST calls after the next empty poll"
    );
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn one_shot_later_settings_only_wifi_does_not_reapply_cached_mqtt_over_last_good_local_state()
{
    let device_key = "WIFI-LAST-GOOD-MQTT-BACKFILL";
    let old_mqtt = SourceObservation::now(Map::from_iter([
        ("battery_percentage".into(), json!(41)),
        ("battery_temp".into(), json!(20)),
    ]));
    let local = Arc::new(FakeSource::scripted(
        TransportKind::Wifi,
        [
            Some(json!({"battery_percentage": 91, "battery_temp": 21})),
            Some(json!({"ac_switch_hm": true})),
        ],
    ));
    let mqtt: Arc<dyn StatusSource> = Arc::new(ReplayingMqttSource {
        observation: old_mqtt,
    });
    let policy = TransportPolicy::new(TransportMode::Automatic, Duration::from_secs(70)).unwrap();
    let coordinator = TransportCoordinator::new(policy, "E1500LFP", vec![local, mqtt]).unwrap();

    let first = coordinator.poll(device_key).await;
    assert_eq!(
        first.telemetry.unwrap().battery_percentage,
        Some(91),
        "a prior MQTT snapshot cannot override the first newer Wi-Fi reading"
    );
    let second = coordinator.poll(device_key).await;
    let telemetry = second.telemetry.as_ref().unwrap();
    assert_eq!(second.primary_source, Some(TransportKind::Wifi));
    assert_eq!(telemetry.battery_percentage, Some(91));
    assert_eq!(telemetry.temperature, Some(21.0));
    assert_eq!(telemetry.ac_switch, Some(true));
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test(start_paused = true)]
async fn one_shot_passive_mqtt_delta_drops_older_packet_before_merging_newer_temperature() {
    let device_key = "BLE-THEN-MQTT-DELTA";
    let cache = Arc::new(MqttStatusCache::default());
    cache
        .record(
            device_key,
            Map::from_iter([
                ("battery_percentage".into(), json!(41)),
                ("battery_temp".into(), json!(20)),
            ]),
        )
        .await;

    let ble = Arc::new(FakeSource::scripted(
        TransportKind::Ble,
        [
            Some(json!({"battery_percentage": 91, "battery_temp": 21})),
            Some(json!({"battery_percentage": 91, "battery_temp": 21})),
        ],
    ));
    let mqtt: Arc<dyn StatusSource> = Arc::new(PacketMqttSource {
        subscription: cache.subscribe(),
    });
    let policy = TransportPolicy::new(TransportMode::Automatic, Duration::from_secs(70)).unwrap();
    let ble_device = MonitorDevice::new(
        device(device_key, "E1500LFP"),
        Arc::new(TransportCoordinator::new(policy.clone(), "E1500LFP", vec![ble, mqtt]).unwrap()),
    );
    let waiting_device = MonitorDevice::new(
        device("BLE-MQTT-RETRY-WAITER", "E1500LFP"),
        Arc::new(
            TransportCoordinator::new(
                policy,
                "E1500LFP",
                vec![Arc::new(FakeSource::empty(TransportKind::CloudMqtt))],
            )
            .unwrap(),
        ),
    );
    let collection_policy = MonitorPolicy::new(Duration::from_secs(70), TransportMode::Automatic)
        .unwrap()
        .with_collection_window(Duration::from_secs(6), Duration::from_secs(10))
        .unwrap();
    let monitor = Monitor::new(collection_policy, vec![ble_device, waiting_device]).unwrap();

    let cached_mqtt = cache.read_status(device_key).await.unwrap().unwrap();
    let initial = monitor.poll_once().await.unwrap();
    assert_eq!(initial.devices[0].source, Some(TransportKind::Ble));
    let initial_ble = initial.devices[0]
        .fresh_observations
        .as_ref()
        .unwrap()
        .iter()
        .find(|observation| observation.source == TransportKind::Ble)
        .unwrap();
    assert_eq!(cached_mqtt.observed_at, initial_ble.observed_at);
    assert!(cached_mqtt.arrival_id < initial_ble.arrival_id);
    let task = tokio::spawn(async move { monitor.status_once().await.unwrap() });
    settle_tasks().await;
    // Advance to a known point after status_once's second BLE sample, then
    // publish a new temperature delta before its first passive cache check.
    tokio::time::advance(Duration::from_secs(2)).await;
    settle_tasks().await;
    assert!(
        cache
            .record_event(&crate::cloud::mqtt::CloudMqttEvent::Telemetry {
                device_key: device_key.to_owned(),
                delta: Map::from_iter([("battery_temp".into(), json!(24))]),
                accumulated: Map::from_iter([
                    ("battery_percentage".into(), json!(41)),
                    ("battery_temp".into(), json!(24)),
                ]),
            })
            .await
    );
    tokio::time::advance(Duration::from_secs(3)).await;
    settle_tasks().await;
    tokio::time::advance(Duration::from_secs(1)).await;
    settle_tasks().await;

    let snapshot = task.await.unwrap();
    let telemetry = snapshot.devices[0].telemetry.as_ref().unwrap();
    assert_eq!(snapshot.devices[0].source, Some(TransportKind::Ble));
    assert_eq!(telemetry.battery_percentage, Some(91));
    assert_eq!(telemetry.temperature, Some(24.0));
}

#[tokio::test(start_paused = true)]
async fn one_shot_cache_check_does_not_promote_stale_telemetry() {
    let complete = Arc::new(FakeSource::scripted(
        TransportKind::Wifi,
        [Some(telemetry_payload())],
    ));
    let waiting = Arc::new(FakeSource::empty(TransportKind::Wifi));
    let policy = MonitorPolicy::new(Duration::from_secs(1), TransportMode::LocalOnly)
        .unwrap()
        .with_collection_window(Duration::from_secs(187), Duration::from_secs(200))
        .unwrap();
    let monitor = Monitor::new(
        policy,
        vec![
            MonitorDevice::new(
                device("STALE-AT-RETURN", "E1500LFP"),
                coordinator("E1500LFP", Duration::from_secs(1), complete),
            ),
            MonitorDevice::new(
                device("INCOMPLETE-AT-RETURN", "E1500LFP"),
                coordinator("E1500LFP", Duration::from_secs(1), waiting),
            ),
        ],
    )
    .unwrap();
    let task = tokio::spawn(async move { monitor.status_once().await.unwrap() });
    settle_tasks().await;
    tokio::time::advance(Duration::from_secs(187)).await;
    settle_tasks().await;

    let snapshot = task.await.unwrap();
    assert_eq!(snapshot.devices[0].quality, MonitorQuality::Stale);
    assert!(snapshot.devices[0].observed_age_seconds.unwrap() >= 180);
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
async fn continuous_wifi_keepalive_is_strictly_below_twenty_five_seconds() {
    struct LifecycleSource {
        scheduled: Mutex<Vec<bool>>,
        closes: AtomicUsize,
    }

    #[async_trait]
    impl StatusSource for LifecycleSource {
        fn kind(&self) -> TransportKind {
            TransportKind::Wifi
        }

        async fn read_status(&self, _device_key: &str) -> Result<Option<SourceObservation>> {
            Ok(None)
        }

        async fn read_scheduled_status(
            &self,
            _device_key: &str,
            _connect_timeout: Duration,
            _read_timeout: Duration,
            keep_session: bool,
        ) -> std::result::Result<Option<MqttStatusRead>, crate::transport::selection::StatusReadError>
        {
            self.scheduled.lock().await.push(keep_session);
            Ok(None)
        }

        async fn close_scheduled_status(&self) {
            self.closes.fetch_add(1, Ordering::SeqCst);
        }
    }

    for (seconds, expected) in [(24, true), (25, false)] {
        let interval = Duration::from_secs(seconds);
        let source = Arc::new(LifecycleSource {
            scheduled: Mutex::new(Vec::new()),
            closes: AtomicUsize::new(0),
        });
        let monitor = Monitor::new(
            MonitorPolicy::new(interval, TransportMode::WifiOnly).unwrap(),
            vec![MonitorDevice::new(
                device("DEVICE", "E1500LFP"),
                Arc::new(
                    TransportCoordinator::new(
                        TransportPolicy::new(TransportMode::WifiOnly, interval).unwrap(),
                        "E1500LFP",
                        vec![source.clone()],
                    )
                    .unwrap(),
                ),
            )],
        )
        .unwrap();
        monitor.poll_once().await.unwrap();
        let (shutdown, receiver) = watch::channel(false);
        monitor
            .run(receiver, |_| {
                shutdown.send_replace(true);
            })
            .await
            .unwrap();
        assert_eq!(*source.scheduled.lock().await, [false, expected]);
        assert_eq!(source.closes.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn aborting_a_monitor_waits_to_clean_up_a_busy_wifi_source() {
    struct BusyWifi {
        lock: Mutex<()>,
        closed: mpsc::UnboundedSender<()>,
    }
    #[async_trait]
    impl StatusSource for BusyWifi {
        fn kind(&self) -> TransportKind {
            TransportKind::Wifi
        }
        async fn read_status(&self, _key: &str) -> Result<Option<SourceObservation>> {
            Ok(None)
        }
        fn close_idle_scheduled_status(&self) -> bool {
            self.lock.try_lock().is_ok()
        }
        async fn close_scheduled_status(&self) {
            let _held = self.lock.lock().await;
            self.closed.send(()).unwrap();
        }
    }
    let (closed, mut cleaned_up) = mpsc::unbounded_channel();
    let source = Arc::new(BusyWifi {
        lock: Mutex::new(()),
        closed,
    });
    let interval = Duration::from_secs(24);
    let monitor = Monitor::new(
        MonitorPolicy::new(interval, TransportMode::WifiOnly).unwrap(),
        vec![MonitorDevice::new(
            device("DEVICE", "E1500LFP"),
            Arc::new(
                TransportCoordinator::new(
                    TransportPolicy::new(TransportMode::WifiOnly, interval).unwrap(),
                    "E1500LFP",
                    vec![source.clone()],
                )
                .unwrap(),
            ),
        )],
    )
    .unwrap();
    let (_shutdown, receiver) = watch::channel(false);
    let (send, mut snapshots) = mpsc::channel(1);
    let task = tokio::spawn(async move { monitor.run_to_channel(receiver, send).await });
    snapshots.recv().await.unwrap();
    let held = source.lock.lock().await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(cleaned_up.try_recv().is_err());
    drop(held);
    assert_eq!(cleaned_up.recv().await, Some(()));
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
async fn local_poll_cadence_overrun_starts_one_new_cycle_without_catchup_burst() {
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
    assert_eq!(source.connections(), 2);
    assert_eq!(
        source.reads(),
        2,
        "one new cycle starts immediately after an overrun"
    );
    tokio::time::advance(Duration::from_secs(10)).await;
    settle_tasks().await;
    assert_eq!(source.reads(), 2);
    shutdown_tx.send(true).unwrap();
    task.await.unwrap();
    assert_eq!(source.reads(), 2, "shutdown prevents a third cycle");
}

#[tokio::test(start_paused = true)]
async fn dropping_shutdown_at_the_end_of_an_overdue_local_cycle_prevents_another_read() {
    let mut delayed = FakeSource::scripted(TransportKind::Wifi, [Some(telemetry_payload())]);
    delayed.read_delay = Duration::from_secs(2);
    let source = Arc::new(delayed);
    let monitor = monitor_with_source(
        "WIFI-STOP",
        "E1500LFP",
        source.clone(),
        MonitorPolicy::new(Duration::from_secs(1), TransportMode::WifiOnly).unwrap(),
    );
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut sender = Some(shutdown_tx);
    monitor
        .run(shutdown_rx, |_| drop(sender.take()))
        .await
        .unwrap();
    assert_eq!(source.reads(), 1);
}

#[tokio::test(start_paused = true)]
async fn poll_schedule_subtracts_elapsed_time_and_preserves_cloud_overrun_backoff() {
    let start = Instant::now();
    let local = MonitorPolicy::new(Duration::from_secs(10), TransportMode::WifiOnly).unwrap();
    let cloud =
        MonitorPolicy::new(crate::MIN_CLOUD_POLL_INTERVAL, TransportMode::Automatic).unwrap();
    let partial = start + Duration::from_secs(2);
    assert_eq!(
        next_cycle_after(start, partial, &local) - partial,
        Duration::from_secs(8),
    );
    let overdue = start + cloud.poll_interval + Duration::from_secs(1);
    assert_eq!(next_cycle_after(start, overdue, &local), overdue);
    assert_eq!(
        next_cycle_after(start, overdue, &cloud) - overdue,
        cloud.poll_interval,
    );
}

#[tokio::test]
async fn local_poll_warnings_identify_devices_and_sanitize_display_labels() {
    let empty = Arc::new(FakeSource::scripted(
        TransportKind::Wifi,
        [Some(telemetry_payload()), None],
    ));
    let policy = MonitorPolicy::new(Duration::from_secs(1), TransportMode::LocalOnly).unwrap();
    let monitor = monitor_with_source("EMPTY", "E1500LFP", empty, policy);
    monitor.poll_once().await.unwrap();
    let mut snapshot = monitor.poll_once().await.unwrap();
    snapshot.devices[0].device_name = "Garage\nstation\x1b".to_owned();
    let mut failed = snapshot.devices[0].clone();
    failed.device_key = "FAILED".to_owned();
    failed.device_name = "Truck".to_owned();
    failed.source_outcomes[0].failed = true;
    snapshot.devices.push(failed);
    assert_eq!(
        monitor.local_poll_warnings(&snapshot).await,
        [
            "Local TCP read returned no data for EMPTY (Garagestation)",
            "Local TCP connection or read failed for FAILED (Truck)",
        ],
    );
    let human = snapshot.to_human();
    assert!(human.contains("Device: EMPTY (Garagestation)"));
    assert!(human.contains("Device: FAILED (Truck)"));
    assert!(!human.contains('\x1b'));

    let interval = crate::MIN_CLOUD_POLL_INTERVAL;
    let automatic = MonitorPolicy::new(interval, TransportMode::Automatic).unwrap();
    let wifi = Arc::new(FakeSource::empty(TransportKind::Wifi));
    let rest = Arc::new(FakeSource::empty(TransportKind::CloudRest));
    let online_coordinator = TransportCoordinator::new(
        TransportPolicy::new(TransportMode::Automatic, interval).unwrap(),
        "E1500LFP",
        vec![wifi.clone(), rest],
    )
    .unwrap();
    let automatic = Monitor::new(
        automatic,
        vec![
            MonitorDevice::new(
                device("EMPTY", "E1500LFP"),
                coordinator("E1500LFP", interval, wifi),
            ),
            MonitorDevice::new(device("FAILED", "E1500LFP"), Arc::new(online_coordinator)),
        ],
    )
    .unwrap();
    assert_eq!(
        automatic.local_poll_warnings(&snapshot).await,
        ["Local TCP read returned no data for EMPTY (Garagestation)"],
    );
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
