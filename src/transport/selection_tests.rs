use std::{collections::VecDeque, sync::Arc, time::Duration};

use async_trait::async_trait;
use serde_json::{Map, json};
use tokio::{
    sync::Mutex,
    time::{Instant, sleep},
};

use super::*;

#[derive(Clone)]
struct Step {
    delay: Duration,
    observation: Option<SourceObservation>,
}

struct FakeSource {
    kind: TransportKind,
    steps: Mutex<VecDeque<Step>>,
    calls: Arc<Mutex<Vec<(TransportKind, Instant)>>>,
}

struct FailedConnectionSource;

#[async_trait]
impl StatusSource for FailedConnectionSource {
    fn kind(&self) -> TransportKind {
        TransportKind::Ble
    }

    async fn ensure_connected(&self, _device_key: &str) -> Result<()> {
        Err(crate::PecronError::Transport(
            "synthetic reconnect failure".into(),
        ))
    }

    async fn read_status(&self, _device_key: &str) -> Result<Option<SourceObservation>> {
        panic!("a failed connection must not be followed by a read")
    }
}

impl FakeSource {
    fn new(
        kind: TransportKind,
        observations: impl IntoIterator<Item = Option<Map<String, serde_json::Value>>>,
        calls: Arc<Mutex<Vec<(TransportKind, Instant)>>>,
    ) -> Self {
        Self {
            kind,
            steps: Mutex::new(
                observations
                    .into_iter()
                    .map(|values| Step {
                        delay: Duration::ZERO,
                        observation: values.map(SourceObservation::now),
                    })
                    .collect(),
            ),
            calls,
        }
    }

    fn with_steps(
        kind: TransportKind,
        steps: impl IntoIterator<Item = Step>,
        calls: Arc<Mutex<Vec<(TransportKind, Instant)>>>,
    ) -> Self {
        Self {
            kind,
            steps: Mutex::new(steps.into_iter().collect()),
            calls,
        }
    }
}

#[async_trait]
impl StatusSource for FakeSource {
    fn kind(&self) -> TransportKind {
        self.kind
    }

    async fn read_status(&self, _device_key: &str) -> Result<Option<SourceObservation>> {
        self.calls.lock().await.push((self.kind, Instant::now()));
        let step = self.steps.lock().await.pop_front();
        if let Some(step) = step {
            if !step.delay.is_zero() {
                sleep(step.delay).await;
            }
            Ok(step.observation)
        } else {
            Ok(None)
        }
    }
}

fn data(values: serde_json::Value) -> Map<String, serde_json::Value> {
    values.as_object().unwrap().clone()
}

fn telemetry(voltage: f64, percent: i64) -> Map<String, serde_json::Value> {
    data(json!({
        "host_packet_data_jdb": {
            "host_packet_voltage": voltage,
            "host_packet_electric_percentage": percent
        }
    }))
}

fn source(
    kind: TransportKind,
    values: impl IntoIterator<Item = Option<Map<String, serde_json::Value>>>,
    calls: &Arc<Mutex<Vec<(TransportKind, Instant)>>>,
) -> Arc<dyn StatusSource> {
    Arc::new(FakeSource::new(kind, values, calls.clone()))
}

fn policy(mode: TransportMode, interval: Duration) -> TransportPolicy {
    TransportPolicy::new(mode, interval).unwrap()
}

#[tokio::test]
async fn source_priority_and_modes_are_explicit() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let wifi = source(TransportKind::Wifi, [Some(telemetry(50.0, 80))], &calls);
    let ble = source(TransportKind::Ble, [Some(telemetry(52.0, 75))], &calls);
    let rest = source(
        TransportKind::CloudRest,
        [Some(telemetry(48.0, 90))],
        &calls,
    );
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::WifiOnly, Duration::from_secs(15)),
        "E1500",
        vec![wifi, ble, rest],
    )
    .unwrap();

    let status = coordinator.poll("device-1").await;
    let calls = calls.lock().await;
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, TransportKind::Wifi);
    assert_eq!(status.primary_source, Some(TransportKind::Wifi));
    assert_eq!(status.telemetry.unwrap().voltage, Some(50.0));
}

#[tokio::test]
async fn automatic_falls_back_ble_wifi_mqtt_then_rest_when_missing() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let sources = vec![
        source(
            TransportKind::CloudRest,
            [Some(telemetry(50.0, 60))],
            &calls,
        ),
        source(TransportKind::CloudMqtt, [None], &calls),
        source(TransportKind::Wifi, [None], &calls),
        source(TransportKind::Ble, [None], &calls),
    ];
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::Automatic, Duration::from_secs(70)),
        "E1500",
        sources,
    )
    .unwrap();

    let status = coordinator.poll("device-1").await;
    let kinds: Vec<_> = calls.lock().await.iter().map(|call| call.0).collect();
    assert_eq!(
        kinds,
        [
            TransportKind::Ble,
            TransportKind::Wifi,
            TransportKind::CloudMqtt,
            TransportKind::CloudRest
        ]
    );
    assert_eq!(status.primary_source, Some(TransportKind::CloudRest));
    assert_eq!(status.quality, Some(TelemetryQuality::Telemetry));
}

#[tokio::test]
async fn failed_local_reconnect_falls_through_to_the_next_source() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::Automatic, Duration::from_secs(70)),
        "E1500",
        vec![
            Arc::new(FailedConnectionSource),
            source(TransportKind::Wifi, [Some(telemetry(51.9, 74))], &calls),
        ],
    )
    .unwrap();

    let status = coordinator.poll("device-1").await;
    assert_eq!(status.primary_source, Some(TransportKind::Wifi));
    assert!(status.outcomes[0].failed);
    assert!(!status.outcomes[1].failed);
    assert_eq!(calls.lock().await.len(), 1);
}

#[tokio::test]
async fn fresh_mqtt_suppresses_rest_and_local_values_win_conflicts() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::Automatic, Duration::from_secs(70)),
        "E1500",
        vec![
            source(
                TransportKind::CloudRest,
                [Some(telemetry(48.0, 90))],
                &calls,
            ),
            source(
                TransportKind::CloudMqtt,
                [Some(data(json!({
                    "host_packet_data_jdb": {"host_packet_voltage": 48.5},
                    "device_status_hm": 1
                })))],
                &calls,
            ),
            source(TransportKind::Ble, [Some(telemetry(52.1, 76))], &calls),
            source(TransportKind::Wifi, [Some(telemetry(49.9, 70))], &calls),
        ],
    )
    .unwrap();

    let status = coordinator.poll("device-1").await;
    let kinds: Vec<_> = calls.lock().await.iter().map(|call| call.0).collect();
    assert_eq!(kinds, [TransportKind::Ble, TransportKind::CloudMqtt]);
    assert_eq!(status.primary_source, Some(TransportKind::Ble));
    let telemetry = status.telemetry.unwrap();
    assert_eq!(telemetry.voltage, Some(52.1));
    assert_eq!(telemetry.device_status.as_deref(), Some("Charging"));
}

#[tokio::test]
async fn stale_mqtt_data_triggers_rest_fallback() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let stale = SourceObservation {
        values: telemetry(49.0, 50),
        observed_at: Instant::now() - Duration::from_secs(121),
    };
    let mqtt = Arc::new(FakeSource::with_steps(
        TransportKind::CloudMqtt,
        [Step {
            delay: Duration::ZERO,
            observation: Some(stale),
        }],
        calls.clone(),
    ));
    let rest = source(
        TransportKind::CloudRest,
        [Some(telemetry(51.0, 55))],
        &calls,
    );
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::CloudOnly, Duration::from_secs(70)),
        "E1500",
        vec![mqtt, rest],
    )
    .unwrap();

    let status = coordinator.poll("device-1").await;
    let kinds: Vec<_> = calls.lock().await.iter().map(|call| call.0).collect();
    assert_eq!(kinds, [TransportKind::CloudMqtt, TransportKind::CloudRest]);
    assert_eq!(status.primary_source, Some(TransportKind::CloudRest));
    assert_eq!(status.telemetry.unwrap().voltage, Some(51.0));
}

#[tokio::test]
async fn fresh_settings_only_mqtt_does_not_suppress_rest() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mqtt = source(
        TransportKind::CloudMqtt,
        [Some(data(json!({"ac_switch_hm": 1, "setting": 2})))],
        &calls,
    );
    let rest = source(
        TransportKind::CloudRest,
        [Some(telemetry(50.5, 61))],
        &calls,
    );
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::CloudOnly, Duration::from_secs(70)),
        "E1500",
        vec![mqtt, rest],
    )
    .unwrap();

    let status = coordinator.poll("device-1").await;
    let kinds: Vec<_> = calls.lock().await.iter().map(|call| call.0).collect();
    assert_eq!(kinds, [TransportKind::CloudMqtt, TransportKind::CloudRest]);
    assert_eq!(status.primary_source, Some(TransportKind::CloudRest));
}

#[tokio::test(start_paused = true)]
async fn rest_only_obeys_poll_floor_and_local_modes_allow_short_intervals() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let rest = source(
        TransportKind::CloudRest,
        [Some(telemetry(52.0, 70)), Some(telemetry(53.0, 71))],
        &calls,
    );
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::RestOnly, Duration::from_secs(63)),
        "E1500",
        vec![rest],
    )
    .unwrap();
    coordinator.poll("device-1").await;
    coordinator.poll("device-1").await;
    assert_eq!(calls.lock().await.len(), 1);
    tokio::time::advance(Duration::from_secs(63)).await;
    coordinator.poll("device-1").await;
    assert_eq!(calls.lock().await.len(), 2);
    assert!(TransportPolicy::new(TransportMode::LocalOnly, Duration::from_secs(2)).is_ok());
    assert!(TransportPolicy::new(TransportMode::CloudOnly, Duration::from_secs(2)).is_err());
}

#[tokio::test(start_paused = true)]
async fn multi_packet_wifi_retries_within_window_and_non_multi_models_do_not() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let wifi = source(TransportKind::Wifi, [None, None, None, None], &calls);
    let mut fast_policy = policy(TransportMode::WifiOnly, Duration::from_secs(25));
    fast_policy.local_retry_window = Duration::from_secs(25);
    let coordinator = TransportCoordinator::new(fast_policy, "E3600", vec![wifi]).unwrap();
    let status = coordinator.poll("device-1").await;
    assert_eq!(status.outcomes[0].attempts, 4);
    let times = calls
        .lock()
        .await
        .iter()
        .map(|call| call.1)
        .collect::<Vec<_>>();
    assert_eq!(times.len(), 4);
    assert_eq!(times[1].duration_since(times[0]), Duration::from_secs(10));
    assert_eq!(times[2].duration_since(times[1]), Duration::from_secs(10));
    assert_eq!(times[3].duration_since(times[2]), Duration::from_secs(5));

    let calls = Arc::new(Mutex::new(Vec::new()));
    let wifi = source(TransportKind::Wifi, [None], &calls);
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::WifiOnly, Duration::from_secs(25)),
        "E1500",
        vec![wifi],
    )
    .unwrap();
    coordinator.poll("device-2").await;
    assert_eq!(calls.lock().await.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn wifi_retry_stops_as_soon_as_telemetry_arrives() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let wifi = source(
        TransportKind::Wifi,
        [None, Some(telemetry(50.0, 62)), None],
        &calls,
    );
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::WifiOnly, Duration::from_secs(25)),
        "E3600LFP",
        vec![wifi],
    )
    .unwrap();
    let status = coordinator.poll("device-1").await;
    assert_eq!(status.outcomes[0].attempts, 2);
    assert_eq!(status.telemetry.unwrap().battery_percentage, Some(62));
}

#[tokio::test]
async fn configured_mqtt_skips_multi_packet_wifi_retry_window() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::Automatic, Duration::from_secs(70)),
        "E3800LFP",
        vec![
            source(TransportKind::Wifi, [None, None], &calls),
            source(TransportKind::CloudMqtt, [None], &calls),
            source(
                TransportKind::CloudRest,
                [Some(telemetry(52.0, 72))],
                &calls,
            ),
        ],
    )
    .unwrap();

    let status = coordinator.poll("device-1").await;
    assert_eq!(status.primary_source, Some(TransportKind::CloudRest));
    assert_eq!(
        status
            .outcomes
            .iter()
            .find(|outcome| outcome.source == TransportKind::Wifi)
            .unwrap()
            .attempts,
        1
    );
}

#[test]
fn per_model_timeout_uses_upstream_overrides() {
    let policy = policy(TransportMode::WifiOnly, Duration::from_secs(70));
    assert_eq!(
        TransportPolicy::wifi_packet_timeout("e3600lfp"),
        Duration::from_secs(5)
    );
    assert_eq!(
        TransportPolicy::wifi_packet_timeout("E1500"),
        Duration::from_secs(3)
    );
    assert_eq!(
        policy.timeout_for(TransportKind::Ble),
        Duration::from_secs(16)
    );

    use base64::Engine as _;
    let auth_key = base64::engine::general_purpose::STANDARD.encode([7_u8; 16]);
    let default_model = WifiTcpStatusSource::for_model("127.0.0.1", &auth_key, "E1500").unwrap();
    let multi_packet_model =
        WifiTcpStatusSource::for_model("127.0.0.1", &auth_key, "E3600LFP").unwrap();
    assert_eq!(
        default_model.read_timeout(Duration::ZERO),
        Duration::from_millis(61_500)
    );
    assert_eq!(
        multi_packet_model.read_timeout(Duration::ZERO),
        Duration::from_millis(101_500)
    );
}

#[tokio::test(start_paused = true)]
async fn source_read_is_bounded_by_configured_timeout() {
    for expected in [3_u64, 5_u64] {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let wifi = Arc::new(FakeSource::with_steps(
            TransportKind::Wifi,
            [Step {
                delay: Duration::from_secs(8),
                observation: None,
            }],
            calls.clone(),
        ));
        let mut policy = policy(TransportMode::WifiOnly, Duration::from_secs(25));
        policy.local_retry_window = Duration::ZERO;
        policy.wifi_timeout = Duration::from_secs(expected);
        let coordinator = TransportCoordinator::new(policy, "E1500", vec![wifi]).unwrap();
        let started = Instant::now();
        let status = coordinator.poll("device-1").await;
        assert_eq!(
            Instant::now().duration_since(started),
            Duration::from_secs(expected)
        );
        assert_eq!(status.outcomes[0].attempts, 1);
        assert!(status.outcomes[0].timed_out);
    }
}

#[tokio::test]
async fn settings_only_and_partial_data_do_not_replace_cached_telemetry() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let wifi = source(
        TransportKind::Wifi,
        [
            Some(telemetry(52.4, 77)),
            Some(data(json!({"ac_switch_hm": 0, "some_setting": 4}))),
            None,
        ],
        &calls,
    );
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::WifiOnly, Duration::from_secs(20)),
        "E1500",
        vec![wifi],
    )
    .unwrap();
    let good = coordinator.poll("device-1").await;
    assert_eq!(good.quality, Some(TelemetryQuality::Telemetry));
    let partial = coordinator.poll("device-1").await;
    assert_eq!(partial.quality, Some(TelemetryQuality::Partial));
    let telemetry = partial.telemetry.unwrap();
    assert_eq!(telemetry.voltage, Some(52.4));
    assert_eq!(telemetry.raw.get("ac_switch_hm"), Some(&json!(0)));
    assert_eq!(telemetry.ac_switch, Some(false));
    let stale = coordinator.poll("device-1").await;
    assert_eq!(stale.quality, Some(TelemetryQuality::Telemetry));
    assert_eq!(stale.telemetry.unwrap().battery_percentage, Some(77));
}

#[tokio::test]
async fn skipped_rest_reads_do_not_consume_the_next_fallback_window() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let ble = source(
        TransportKind::Ble,
        [Some(telemetry(52.0, 70)), None],
        &calls,
    );
    let mqtt = source(TransportKind::CloudMqtt, [None, None], &calls);
    let rest = source(
        TransportKind::CloudRest,
        [Some(telemetry(51.0, 68))],
        &calls,
    );
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::Automatic, Duration::from_secs(70)),
        "E1500",
        vec![ble, mqtt, rest],
    )
    .unwrap();

    let first = coordinator.poll("device-1").await;
    assert_eq!(first.primary_source, Some(TransportKind::Ble));
    let second = coordinator.poll("device-1").await;
    assert_eq!(second.primary_source, Some(TransportKind::CloudRest));
    assert_eq!(
        calls
            .lock()
            .await
            .iter()
            .filter(|call| call.0 == TransportKind::CloudRest)
            .count(),
        1
    );
}

#[tokio::test(start_paused = true)]
async fn expired_last_good_data_is_returned_as_stale() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let wifi = source(
        TransportKind::Wifi,
        [Some(telemetry(53.0, 80)), None],
        &calls,
    );
    let mut policy = policy(TransportMode::WifiOnly, Duration::from_secs(20));
    policy.stale_after = Duration::from_secs(30);
    let coordinator = TransportCoordinator::new(policy, "E1500", vec![wifi]).unwrap();
    coordinator.poll("device-1").await;
    tokio::time::advance(Duration::from_secs(31)).await;
    let stale = coordinator.poll("device-1").await;
    assert_eq!(stale.quality, Some(TelemetryQuality::Stale));
    assert_eq!(stale.telemetry.unwrap().voltage, Some(53.0));
}

#[tokio::test]
async fn duplicate_sources_are_rejected() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let sources = vec![
        source(TransportKind::Ble, [None], &calls),
        source(TransportKind::Ble, [None], &calls),
    ];
    assert!(
        TransportCoordinator::new(
            policy(TransportMode::BleOnly, Duration::from_secs(5)),
            "E1500",
            sources
        )
        .is_err()
    );
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn mqtt_status_cache_ingests_accumulated_event_state() {
    let cache = MqttStatusCache::default();
    let event = crate::cloud::mqtt::CloudMqttEvent::Telemetry {
        device_key: "device-1".into(),
        delta: data(json!({"host_packet_data_jdb":{"host_packet_voltage":52.1}})),
        accumulated: telemetry(52.1, 75),
    };
    assert!(cache.record_event(&event).await);
    let observed = cache.read_status("device-1").await.unwrap().unwrap();
    assert_eq!(
        DeviceTelemetry::from_kv(&observed.values).battery_percentage,
        Some(75)
    );
    assert!(
        !cache
            .record_event(&crate::cloud::mqtt::CloudMqttEvent::Online {
                device_key: "device-1".into(),
                online: true,
            })
            .await
    );
}
