use std::{
    collections::VecDeque,
    net::{IpAddr, Ipv4Addr},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use serde_json::{Map, json};
use tokio::{
    sync::Mutex,
    time::{Instant, sleep, timeout},
};

use super::*;

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn cloud_token_renewal_rebinds_corrected_product_drops_old_cache_history() {
    let cache = Arc::new(MqttStatusCache::default());
    let first = cache.subscribe();
    let ordered = cache.subscribe_ordered();
    let policy = TransportPolicy::new(TransportMode::MqttOnly, Duration::from_secs(70)).unwrap();
    let coordinator = TransportCoordinator::new(policy, "E300LFP", vec![cache.clone()]).unwrap();
    let observation = |key: &str, values: serde_json::Value| {
        let values = values.as_object().unwrap().clone();
        crate::CloudMqttEvent::Telemetry {
            device_key: key.into(),
            delta: values.clone(),
            accumulated: values,
        }
    };
    let old = observation("changed", json!({"battery_percentage":80}));
    assert!(cache.record_event(&old).await);
    cache
        .record_event(&observation("peer", json!({"battery_percentage":12})))
        .await;
    let stale_stamp = capture_ingress_stamp();
    assert_eq!(first.read("changed").await.packet_sequences, [1]);
    assert_eq!(
        coordinator
            .poll("changed")
            .await
            .telemetry
            .unwrap()
            .battery_percentage,
        Some(80)
    );

    cache.invalidate_device_route("changed").await;
    coordinator
        .replace_cloud_sources("changed", Vec::new(), vec![cache.clone()])
        .await
        .unwrap();
    assert!(!cache.record_event_with_stamp(&old, stale_stamp).await);
    assert!(coordinator.poll("changed").await.telemetry.is_none());
    assert_eq!(
        first.read("peer").await.observation.unwrap().values["battery_percentage"],
        12
    );
    assert!(
        cache
            .record_event(&observation("changed", json!({"total_output_power":23})))
            .await
    );
    let corrected = coordinator.poll("changed").await.telemetry.unwrap();
    assert_eq!(corrected.total_output_power, Some(23));
    assert_eq!(corrected.battery_percentage, None);
    assert_eq!(first.read("changed").await.packet_sequences, [2]);
    let packets = ordered.read().await.packets;
    assert_eq!(packets.len(), 2);
    assert_eq!(packets[0].device_key, "peer");
    assert_eq!(packets[1].device_key, "changed");
    assert_eq!(packets[1].sequence, 2);
}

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

struct RequestTrackingMqttSource {
    observation: Option<SourceObservation>,
    calls: Arc<Mutex<Vec<(TransportKind, Instant)>>>,
    requests: Arc<AtomicU64>,
}

struct ReadErrorSource {
    kind: TransportKind,
    calls: Arc<Mutex<Vec<(TransportKind, Instant)>>>,
}

#[cfg(feature = "cloud-mqtt")]
struct CurrentTimeLocalSource {
    observations: Mutex<VecDeque<Map<String, serde_json::Value>>>,
}

#[cfg(feature = "cloud-mqtt")]
struct DelayedMqttSubscriptionSource {
    subscription: MqttStatusSubscription,
    reads_before_release: AtomicU64,
    reads: AtomicU64,
}

struct FailedConnectionSource;

struct RuntimeWifiSource {
    address: IpAddr,
    fail_connect: bool,
    connect_delay: Duration,
    fail_read: bool,
    session: Option<WifiSessionCoordinator>,
}

struct RuntimeWifiFactory {
    failing_address: IpAddr,
    created: Arc<std::sync::Mutex<Vec<IpAddr>>>,
    connect_delay: Duration,
    delay_all_addresses: bool,
    fail_read: bool,
    session: Option<WifiSessionCoordinator>,
}

struct QueuedDiscovery {
    addresses: Mutex<VecDeque<Option<IpAddr>>>,
    calls: Arc<std::sync::Mutex<usize>>,
}

struct SlowDiscovery {
    dropped: Arc<AtomicBool>,
}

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

#[async_trait]
impl StatusSource for RuntimeWifiSource {
    fn kind(&self) -> TransportKind {
        TransportKind::Wifi
    }

    async fn ensure_connected(&self, _device_key: &str) -> Result<()> {
        sleep(self.connect_delay).await;
        if self.fail_connect {
            Err(crate::PecronError::Transport(
                "synthetic Wi-Fi failure".into(),
            ))
        } else {
            Ok(())
        }
    }

    async fn read_status(&self, _device_key: &str) -> Result<Option<SourceObservation>> {
        if self.fail_read {
            return Err(crate::PecronError::Transport(
                "synthetic Wi-Fi status read failure".into(),
            ));
        }
        let voltage = match self.address {
            IpAddr::V4(address) => f64::from(address.octets()[3]),
            IpAddr::V6(_) => 0.0,
        };
        Ok(Some(SourceObservation::now(telemetry(voltage, 75))))
    }

    async fn read_status_with_connection(
        &self,
        device_key: &str,
        connect_timeout: Duration,
        read_timeout: Duration,
    ) -> std::result::Result<Option<MqttStatusRead>, StatusReadError> {
        let connect_timeout = connect_timeout.max(Duration::from_millis(1));
        let connect_started = Instant::now();
        let _session = match &self.session {
            Some(session) => Some(
                timeout(connect_timeout, session.lock())
                    .await
                    .map_err(|_| StatusReadError::CoordinationTimeout)?,
            ),
            None => None,
        };
        let remaining = connect_timeout.saturating_sub(connect_started.elapsed());
        if remaining.is_zero() {
            return Err(StatusReadError::ConnectionTimeout);
        }
        timeout(remaining, self.ensure_connected(device_key))
            .await
            .map_err(|_| StatusReadError::ConnectionTimeout)?
            .map_err(StatusReadError::Connection)?;
        timeout(
            read_timeout.max(Duration::from_millis(1)),
            self.read_status(device_key),
        )
        .await
        .map_err(|_| StatusReadError::ReadTimeout)?
        .map_err(StatusReadError::Read)
        .map(|observation| {
            observation.map(|observation| MqttStatusRead {
                observation: Some(observation.clone()),
                packets: vec![observation],
                accumulated_packets: Vec::new(),
                packet_sequences: Vec::new(),
                resync: None,
                ingress_resync: None,
                ingress_resync_arrival_id: None,
                ingress_resync_observed_at: None,
                ingress_skipped_events_total: None,
            })
        })
    }
}

impl WifiStatusSourceFactory for RuntimeWifiFactory {
    fn create(&self, address: IpAddr) -> Result<Arc<dyn StatusSource>> {
        self.created.lock().unwrap().push(address);
        Ok(Arc::new(RuntimeWifiSource {
            address,
            fail_connect: address == self.failing_address,
            connect_delay: if self.delay_all_addresses || address == self.failing_address {
                self.connect_delay
            } else {
                Duration::ZERO
            },
            fail_read: self.fail_read,
            session: self.session.clone(),
        }))
    }

    fn read_timeout(&self, fallback: Duration) -> Duration {
        fallback
    }

    fn session_coordinator(&self) -> Option<WifiSessionCoordinator> {
        self.session.clone()
    }
}

#[async_trait]
impl WifiAddressDiscovery for QueuedDiscovery {
    async fn discover_address(&self, _device_key: &str) -> Result<Option<IpAddr>> {
        *self.calls.lock().unwrap() += 1;
        Ok(self.addresses.lock().await.pop_front().flatten())
    }
}

#[async_trait]
impl WifiAddressDiscovery for SlowDiscovery {
    async fn discover_address(&self, _device_key: &str) -> Result<Option<IpAddr>> {
        struct MarkDropped(Arc<AtomicBool>);
        impl Drop for MarkDropped {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let _drop_flag = MarkDropped(self.dropped.clone());
        sleep(Duration::from_secs(1)).await;
        Ok(None)
    }
}

#[derive(Default)]
struct AddressCapture(std::sync::Mutex<Vec<(String, IpAddr)>>);

impl LanAddressPersister for AddressCapture {
    fn persist_verified_address(&self, device_key: &str, address: IpAddr) -> Result<()> {
        self.0
            .lock()
            .unwrap()
            .push((device_key.to_owned(), address));
        Ok(())
    }
}

fn address(last_octet: u8) -> IpAddr {
    IpAddr::V4(Ipv4Addr::new(192, 168, 1, last_octet))
}

fn runtime_wifi_factory(
    failing_address: IpAddr,
) -> (Arc<RuntimeWifiFactory>, Arc<std::sync::Mutex<Vec<IpAddr>>>) {
    let created = Arc::new(std::sync::Mutex::new(Vec::new()));
    (
        Arc::new(RuntimeWifiFactory {
            failing_address,
            created: created.clone(),
            connect_delay: Duration::ZERO,
            delay_all_addresses: false,
            fail_read: false,
            session: None,
        }),
        created,
    )
}

fn queued_discovery(
    addresses: impl IntoIterator<Item = Option<IpAddr>>,
) -> (Arc<QueuedDiscovery>, Arc<std::sync::Mutex<usize>>) {
    let calls = Arc::new(std::sync::Mutex::new(0));
    (
        Arc::new(QueuedDiscovery {
            addresses: Mutex::new(addresses.into_iter().collect()),
            calls: calls.clone(),
        }),
        calls,
    )
}

#[test]
fn source_observation_retains_rest_normalization_metadata() {
    let telemetry = DeviceTelemetry::from_api(&[
        json!({
            "resourceCode": "ac_switch_hm",
            "resourceValce": "0.9",
            "dataType": "BOOL"
        }),
        json!({
            "resourceCode": "eco_quite_mode_as",
            "resourceValce": "",
            "dataType": "BOOL"
        }),
    ]);
    let observation = SourceObservation::from_telemetry(telemetry);
    let normalized = observation.telemetry();
    assert_eq!(normalized.rest_bool_value("ac_switch_hm"), Some(false));
    assert!(normalized.rest_value_is_empty("eco_quite_mode_as"));
    assert_eq!(normalized.raw["ac_switch_hm"], "0.9");
}

#[tokio::test]
async fn runtime_local_discovery_finds_missing_address_and_persists_verified_match() {
    let discovered_address = address(42);
    let (discovery, calls) = queued_discovery([Some(discovered_address)]);
    let (factory, created) = runtime_wifi_factory(address(0));
    let persister = Arc::new(AddressCapture::default());
    let source = RecoveringWifiStatusSource::new(
        "device-1",
        None,
        false,
        Some(discovery),
        factory,
        Some(persister.clone()),
    )
    .unwrap();

    source.ensure_connected("device-1").await.unwrap();
    let observation = source.read_status("device-1").await.unwrap().unwrap();
    assert_eq!(
        DeviceTelemetry::from_kv(&observation.values).voltage,
        Some(42.0)
    );
    assert_eq!(*calls.lock().unwrap(), 1);
    assert_eq!(*created.lock().unwrap(), [discovered_address]);
    assert_eq!(
        *persister.0.lock().unwrap(),
        [("device-1".to_owned(), discovered_address)]
    );
}

#[tokio::test]
async fn runtime_local_discovery_waits_for_shared_wifi_session_gate() {
    let discovered = address(42);
    let (discovery, calls) = queued_discovery([Some(discovered)]);
    let created = Arc::new(std::sync::Mutex::new(Vec::new()));
    let session = WifiSessionCoordinator::default();
    let factory = Arc::new(RuntimeWifiFactory {
        failing_address: address(0),
        created,
        connect_delay: Duration::ZERO,
        delay_all_addresses: false,
        fail_read: false,
        session: Some(session.clone()),
    });
    let source = Arc::new(
        RecoveringWifiStatusSource::new("device-1", None, false, Some(discovery), factory, None)
            .unwrap(),
    );

    let held = session.lock().await;
    let probe = tokio::spawn(async move { source.ensure_connected("device-1").await });
    sleep(Duration::from_millis(10)).await;
    assert_eq!(
        *calls.lock().unwrap(),
        0,
        "discovery must wait for controls"
    );
    drop(held);
    probe.await.unwrap().unwrap();
    assert_eq!(*calls.lock().unwrap(), 1);
}

#[tokio::test]
async fn wifi_status_read_failure_does_not_count_as_connection_failure_or_rediscover() {
    let initial = address(41);
    let (discovery, calls) = queued_discovery([Some(initial), Some(address(42))]);
    let created = Arc::new(std::sync::Mutex::new(Vec::new()));
    let factory = Arc::new(RuntimeWifiFactory {
        failing_address: address(0),
        created,
        connect_delay: Duration::ZERO,
        delay_all_addresses: false,
        fail_read: true,
        session: None,
    });
    let source = RecoveringWifiStatusSource::with_policy(
        "device-1",
        Some(initial),
        true,
        Some(discovery),
        factory,
        None,
        WifiRecoveryPolicy {
            failure_threshold: 1,
            scan_cooldown: Duration::ZERO,
        },
    )
    .unwrap();
    source.ensure_connected("device-1").await.unwrap();
    let error = source
        .read_status_with_connection("device-1", Duration::from_secs(1), Duration::from_secs(1))
        .await
        .unwrap_err();
    assert!(matches!(error, StatusReadError::Read(_)));
    assert_eq!(*calls.lock().unwrap(), 1, "a read error must not rescan");
    let state = source.state.lock().await;
    assert_eq!(state.consecutive_connect_failures, 0);
    assert!(state.last_failed_connect_started.is_none());
}

#[tokio::test(start_paused = true)]
async fn wifi_connect_failure_cooldown_respects_exact_boundary() {
    #[derive(Default)]
    struct ScriptedWifi(AtomicU64);

    #[async_trait]
    impl StatusSource for ScriptedWifi {
        fn kind(&self) -> TransportKind {
            TransportKind::Wifi
        }

        async fn ensure_connected(&self, device_key: &str) -> Result<()> {
            if device_key == "peer" || self.0.fetch_add(1, Ordering::SeqCst) == 1 {
                return Ok(());
            }
            Err(PecronError::Transport("synthetic Wi-Fi refusal".into()))
        }

        async fn read_status(&self, _device_key: &str) -> Result<Option<SourceObservation>> {
            Ok(Some(SourceObservation::now(telemetry(42.0, 75))))
        }
    }

    struct SameSourceFactory(Arc<ScriptedWifi>);

    impl WifiStatusSourceFactory for SameSourceFactory {
        fn create(&self, _address: IpAddr) -> Result<Arc<dyn StatusSource>> {
            Ok(self.0.clone())
        }

        fn read_timeout(&self, fallback: Duration) -> Duration {
            fallback
        }
    }

    let client = Arc::new(ScriptedWifi::default());
    let factory = Arc::new(SameSourceFactory(client.clone()));
    let wifi = Arc::new(
        RecoveringWifiStatusSource::new(
            "device-1",
            Some(address(41)),
            false,
            None,
            factory.clone(),
            None,
        )
        .unwrap(),
    );
    let peer =
        RecoveringWifiStatusSource::new("peer", Some(address(42)), false, None, factory, None)
            .unwrap();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::Automatic, Duration::from_secs(70)),
        "E1500",
        vec![
            wifi.clone(),
            source(
                TransportKind::CloudMqtt,
                vec![Some(telemetry(51.0, 75)); 3],
                &calls,
            ),
        ],
    )
    .unwrap();

    let started = Instant::now();
    assert!(wifi.ensure_connected("device-1").await.is_err());
    assert!(peer.read_status("peer").await.unwrap().is_some());
    tokio::time::advance(Duration::from_millis(999)).await;
    assert!(wifi.ensure_connected("device-1").await.is_err());
    let fallback = coordinator.poll("device-1").await;
    assert_eq!(fallback.primary_source, Some(TransportKind::CloudMqtt));
    assert_eq!(client.0.load(Ordering::SeqCst), 1);
    assert_eq!(wifi.state.lock().await.consecutive_connect_failures, 1);
    assert_eq!(
        Instant::now().duration_since(started),
        Duration::from_millis(999)
    );

    tokio::time::advance(Duration::from_millis(1)).await;
    let recovered = coordinator.poll("device-1").await;
    assert_eq!(recovered.primary_source, Some(TransportKind::Wifi));
    assert_eq!(wifi.state.lock().await.consecutive_connect_failures, 0);
    let mqtt_reads = calls.lock().await.len();
    coordinator.poll("device-1").await;
    assert_eq!(calls.lock().await.len(), mqtt_reads + 1);
    assert_eq!(client.0.load(Ordering::SeqCst), 3);
    assert!(wifi.ensure_connected("device-1").await.is_err());
    assert_eq!(client.0.load(Ordering::SeqCst), 3);
    assert_eq!(wifi.state.lock().await.consecutive_connect_failures, 1);
}

#[tokio::test(start_paused = true)]
async fn wifi_rediscovery_runs_before_retry_after_connect_budget_was_exhausted() {
    let old_address = address(41);
    let new_address = address(42);
    let (discovery, calls) = queued_discovery([Some(old_address), Some(new_address)]);
    let created = Arc::new(std::sync::Mutex::new(Vec::new()));
    let factory = Arc::new(RuntimeWifiFactory {
        failing_address: old_address,
        created: created.clone(),
        connect_delay: Duration::from_secs(1),
        delay_all_addresses: false,
        fail_read: false,
        session: None,
    });
    let source = RecoveringWifiStatusSource::with_policy(
        "device-1",
        Some(old_address),
        true,
        Some(discovery),
        factory,
        None,
        WifiRecoveryPolicy {
            failure_threshold: 2,
            scan_cooldown: Duration::ZERO,
        },
    )
    .unwrap();

    for expected_failures in [1, 2] {
        let error = source
            .read_status_with_connection(
                "device-1",
                Duration::from_millis(10),
                Duration::from_secs(1),
            )
            .await
            .unwrap_err();
        assert!(matches!(error, StatusReadError::ConnectionTimeout));
        assert_eq!(
            source.state.lock().await.consecutive_connect_failures,
            expected_failures
        );
        if expected_failures == 1 {
            tokio::time::advance(WIFI_CONNECT_COOLDOWN).await;
        }
    }
    assert_eq!(*calls.lock().unwrap(), 1, "the expired poll cannot scan");

    let recovered = source
        .read_status_with_connection(
            "device-1",
            Duration::from_millis(10),
            Duration::from_secs(1),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        DeviceTelemetry::from_kv(&recovered.observation.unwrap().values).voltage,
        Some(42.0)
    );
    assert_eq!(*calls.lock().unwrap(), 2);
    assert_eq!(
        *created.lock().unwrap(),
        [old_address, new_address],
        "the next poll scans before dialing the stale address again"
    );
}

#[tokio::test(start_paused = true)]
async fn wifi_session_gate_timeout_preserves_connection_failure_streak() {
    let old_address = address(41);
    let (discovery, calls) = queued_discovery([Some(old_address), Some(address(42))]);
    let session = WifiSessionCoordinator::default();
    let created = Arc::new(std::sync::Mutex::new(Vec::new()));
    let factory = Arc::new(RuntimeWifiFactory {
        failing_address: old_address,
        created,
        connect_delay: Duration::ZERO,
        delay_all_addresses: false,
        fail_read: false,
        session: Some(session.clone()),
    });
    let source = RecoveringWifiStatusSource::with_policy(
        "device-1",
        Some(old_address),
        true,
        Some(discovery),
        factory,
        None,
        WifiRecoveryPolicy {
            failure_threshold: 2,
            scan_cooldown: Duration::ZERO,
        },
    )
    .unwrap();

    let first_error = source
        .read_status_with_connection("device-1", Duration::from_secs(1), Duration::from_secs(1))
        .await
        .unwrap_err();
    assert!(matches!(first_error, StatusReadError::Connection(_)));
    assert_eq!(*calls.lock().unwrap(), 1);
    assert_eq!(source.state.lock().await.consecutive_connect_failures, 1);

    tokio::time::advance(WIFI_CONNECT_COOLDOWN).await;
    let held = session.lock().await;
    let error = source
        .read_status_with_connection(
            "device-1",
            Duration::from_millis(10),
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();
    drop(held);
    assert!(matches!(error, StatusReadError::CoordinationTimeout));
    assert_eq!(source.state.lock().await.consecutive_connect_failures, 1);

    let recovered = source
        .read_status_with_connection("device-1", Duration::from_secs(1), Duration::from_secs(1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        DeviceTelemetry::from_kv(&recovered.observation.unwrap().values).voltage,
        Some(42.0)
    );
    assert_eq!(
        *calls.lock().unwrap(),
        2,
        "the earlier failure remains counted"
    );
}

#[tokio::test]
async fn timed_out_recovery_scan_uses_cooldown_before_retrying_stale_address() {
    let old_address = address(41);
    let dropped = Arc::new(AtomicBool::new(false));
    let (factory, _) = runtime_wifi_factory(old_address);
    let source = RecoveringWifiStatusSource::with_policy(
        "device-1",
        Some(old_address),
        true,
        Some(Arc::new(SlowDiscovery {
            dropped: dropped.clone(),
        })),
        factory,
        None,
        WifiRecoveryPolicy {
            failure_threshold: 1,
            scan_cooldown: Duration::from_secs(60),
        },
    )
    .unwrap();
    {
        let mut state = source.state.lock().await;
        state.consecutive_connect_failures = 1;
    }

    let error = source
        .read_status_with_connection(
            "device-1",
            Duration::from_millis(10),
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, StatusReadError::CoordinationTimeout));
    assert!(
        dropped.load(Ordering::SeqCst),
        "the scan started then timed out"
    );
    assert!(source.state.lock().await.last_discovery.is_some());

    dropped.store(false, Ordering::SeqCst);
    let error = source
        .read_status_with_connection(
            "device-1",
            Duration::from_millis(10),
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, StatusReadError::Connection(_)));
    assert!(
        !dropped.load(Ordering::SeqCst),
        "cooldown lets the current address receive a connection attempt"
    );
    assert_eq!(source.state.lock().await.consecutive_connect_failures, 2);
}

#[tokio::test(start_paused = true)]
async fn wifi_connect_and_read_keep_separate_timeout_budgets() {
    let created = Arc::new(std::sync::Mutex::new(Vec::new()));
    let factory = Arc::new(RuntimeWifiFactory {
        failing_address: address(0),
        created,
        connect_delay: Duration::from_secs(8),
        delay_all_addresses: true,
        fail_read: false,
        session: None,
    });
    let source = factory.create(address(41)).unwrap();
    let mut policy = policy(TransportMode::WifiOnly, Duration::from_secs(25));
    policy.local_retry_window = Duration::ZERO;
    policy.wifi_connect_timeout = Duration::from_secs(3);
    policy.wifi_timeout = Duration::from_secs(20);
    let coordinator = TransportCoordinator::new(policy, "E1500", vec![source]).unwrap();
    let started = Instant::now();
    let status = coordinator.poll("device-1").await;
    assert_eq!(
        Instant::now().duration_since(started),
        Duration::from_secs(3)
    );
    assert!(status.outcomes[0].timed_out);
    assert_eq!(status.outcomes[0].attempts, 1);
}

#[tokio::test(start_paused = true)]
async fn runtime_local_discovery_replaces_auto_discovered_address_after_threshold() {
    let old_address = address(41);
    let new_address = address(42);
    let (discovery, calls) = queued_discovery([Some(old_address), Some(new_address)]);
    let (factory, created) = runtime_wifi_factory(old_address);
    let source = RecoveringWifiStatusSource::with_policy(
        "device-1",
        Some(old_address),
        true,
        Some(discovery),
        factory,
        None,
        WifiRecoveryPolicy {
            scan_cooldown: Duration::ZERO,
            ..WifiRecoveryPolicy::default()
        },
    )
    .unwrap();

    for expected_failures in 1..WIFI_REDISCOVERY_FAILURE_THRESHOLD {
        assert!(source.ensure_connected("device-1").await.is_err());
        assert!(source.ensure_connected("device-1").await.is_err());
        assert_eq!(
            source.state.lock().await.consecutive_connect_failures,
            expected_failures
        );
        assert_eq!(*calls.lock().unwrap(), 1);
        tokio::time::advance(WIFI_CONNECT_COOLDOWN).await;
    }
    source.ensure_connected("device-1").await.unwrap();
    let observation = source.read_status("device-1").await.unwrap().unwrap();
    assert_eq!(
        DeviceTelemetry::from_kv(&observation.values).voltage,
        Some(42.0)
    );
    assert_eq!(*calls.lock().unwrap(), 2);
    assert_eq!(*created.lock().unwrap(), [old_address, new_address]);
}

#[tokio::test]
async fn runtime_local_discovery_never_replaces_pinned_address() {
    let pinned_address = address(41);
    let (discovery, calls) = queued_discovery([Some(address(42))]);
    let (factory, created) = runtime_wifi_factory(pinned_address);
    let source = RecoveringWifiStatusSource::with_policy(
        "device-1",
        Some(pinned_address),
        false,
        Some(discovery),
        factory,
        None,
        WifiRecoveryPolicy {
            failure_threshold: 1,
            scan_cooldown: Duration::ZERO,
        },
    )
    .unwrap();

    for _ in 0..6 {
        assert!(source.ensure_connected("device-1").await.is_err());
    }
    assert_eq!(*calls.lock().unwrap(), 0);
    assert_eq!(*created.lock().unwrap(), [pinned_address]);
}

#[tokio::test]
async fn runtime_local_discovery_respects_scan_cooldown() {
    let old_address = address(41);
    let (discovery, calls) = queued_discovery([Some(old_address), Some(address(42))]);
    let (factory, _) = runtime_wifi_factory(old_address);
    let source = RecoveringWifiStatusSource::with_policy(
        "device-1",
        Some(old_address),
        true,
        Some(discovery),
        factory,
        None,
        WifiRecoveryPolicy {
            failure_threshold: 1,
            scan_cooldown: Duration::from_secs(60),
        },
    )
    .unwrap();

    assert!(source.ensure_connected("device-1").await.is_err());
    assert!(source.ensure_connected("device-1").await.is_err());
    assert_eq!(*calls.lock().unwrap(), 1);
}

#[tokio::test(start_paused = true)]
async fn wifi_rediscovery_missing_or_same_address_respects_bounds_for_missing_address() {
    let new_address = address(42);
    let (discovery, scans) = queued_discovery([None, Some(new_address)]);
    let (factory, created) = runtime_wifi_factory(address(0));
    let persisted = Arc::new(AddressCapture::default());
    let source = RecoveringWifiStatusSource::new(
        "device-1",
        None,
        false,
        Some(discovery),
        factory,
        Some(persisted.clone()),
    )
    .unwrap();
    assert!(source.ensure_connected("device-1").await.is_err());
    assert!(source.read_status("device-1").await.is_err());
    tokio::time::advance(Duration::from_millis(59_999)).await;
    assert!(source.ensure_connected("device-1").await.is_err());
    assert_eq!(*scans.lock().unwrap(), 1);
    assert!(created.lock().unwrap().is_empty());
    assert!(persisted.0.lock().unwrap().is_empty());
    tokio::time::advance(Duration::from_millis(1)).await;
    assert!(source.read_status("device-1").await.unwrap().is_some());
    assert_eq!(*scans.lock().unwrap(), 2);
    assert_eq!(*created.lock().unwrap(), [new_address]);
    assert_eq!(
        *persisted.0.lock().unwrap(),
        [("device-1".into(), new_address)]
    );
}

#[tokio::test(start_paused = true)]
async fn wifi_rediscovery_missing_or_same_address_respects_bounds_for_unchanged_address() {
    let initial = address(41);
    let new_address = address(42);
    let (discovery, scans) = queued_discovery([Some(initial), Some(initial), Some(new_address)]);
    let (factory, created) = runtime_wifi_factory(initial);
    let persisted = Arc::new(AddressCapture::default());
    let source = RecoveringWifiStatusSource::with_policy(
        "device-1",
        Some(initial),
        true,
        Some(discovery),
        factory,
        Some(persisted.clone()),
        WifiRecoveryPolicy {
            failure_threshold: 1,
            ..WifiRecoveryPolicy::default()
        },
    )
    .unwrap();
    assert!(source.ensure_connected("device-1").await.is_err());
    tokio::time::advance(WIFI_REDISCOVERY_COOLDOWN).await;
    assert!(source.read_status("device-1").await.is_err());
    assert_eq!(*scans.lock().unwrap(), 2);
    assert_eq!(*created.lock().unwrap(), [initial]);
    assert!(persisted.0.lock().unwrap().is_empty());
    tokio::time::advance(WIFI_REDISCOVERY_COOLDOWN).await;
    assert!(source.read_status("device-1").await.unwrap().is_some());
    assert_eq!(*scans.lock().unwrap(), 3);
    assert_eq!(*created.lock().unwrap(), [initial, new_address]);
    assert_eq!(
        *persisted.0.lock().unwrap(),
        [("device-1".into(), new_address)]
    );
}

#[tokio::test(start_paused = true)]
async fn wifi_rediscovery_missing_or_same_address_respects_bounds_after_timeout() {
    let cancelled = Arc::new(AtomicBool::new(false));
    let (factory, created) = runtime_wifi_factory(address(0));
    let source = RecoveringWifiStatusSource::new(
        "device-1",
        None,
        false,
        Some(Arc::new(SlowDiscovery {
            dropped: cancelled.clone(),
        })),
        factory,
        None,
    )
    .unwrap();
    assert!(matches!(
        source
            .read_status_with_connection(
                "device-1",
                Duration::from_millis(10),
                Duration::from_secs(1)
            )
            .await,
        Err(StatusReadError::CoordinationTimeout)
    ));
    assert!(cancelled.swap(false, Ordering::SeqCst));
    assert!(source.ensure_connected("device-1").await.is_err());
    assert!(!cancelled.load(Ordering::SeqCst));
    tokio::time::advance(WIFI_REDISCOVERY_COOLDOWN).await;
    assert!(source.ensure_connected("device-1").await.is_err());
    assert!(cancelled.load(Ordering::SeqCst));
    assert!(created.lock().unwrap().is_empty());
}

#[tokio::test]
async fn runtime_local_discovery_failure_falls_through_to_mqtt() {
    let (discovery, _) = queued_discovery([None]);
    let (factory, _) = runtime_wifi_factory(address(41));
    let wifi = Arc::new(
        RecoveringWifiStatusSource::new("device-1", None, false, Some(discovery), factory, None)
            .unwrap(),
    );
    let calls = Arc::new(Mutex::new(Vec::new()));
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::Automatic, Duration::from_secs(70)),
        "E1500",
        vec![
            wifi,
            source(
                TransportKind::CloudMqtt,
                [Some(telemetry(51.0, 75))],
                &calls,
            ),
        ],
    )
    .unwrap();

    let status = coordinator.poll("device-1").await;
    assert_eq!(status.primary_source, Some(TransportKind::CloudMqtt));
    assert!(status.outcomes[0].failed);
    assert!(!status.outcomes[1].failed);
}

#[tokio::test]
async fn runtime_local_discovery_is_cancelled_with_the_poll() {
    let dropped = Arc::new(AtomicBool::new(false));
    let (factory, _) = runtime_wifi_factory(address(0));
    let source = RecoveringWifiStatusSource::new(
        "device-1",
        None,
        false,
        Some(Arc::new(SlowDiscovery {
            dropped: dropped.clone(),
        })),
        factory,
        None,
    )
    .unwrap();

    let result = tokio::time::timeout(
        Duration::from_millis(10),
        source.ensure_connected("device-1"),
    )
    .await;
    assert!(result.is_err());
    assert!(dropped.load(Ordering::SeqCst));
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

#[async_trait]
impl StatusSource for RequestTrackingMqttSource {
    fn kind(&self) -> TransportKind {
        TransportKind::CloudMqtt
    }

    async fn request_status(&self, _device_key: &str) -> Result<()> {
        self.requests.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn read_status(&self, _device_key: &str) -> Result<Option<SourceObservation>> {
        self.calls
            .lock()
            .await
            .push((TransportKind::CloudMqtt, Instant::now()));
        Ok(self.observation.clone())
    }
}

#[async_trait]
impl StatusSource for ReadErrorSource {
    fn kind(&self) -> TransportKind {
        self.kind
    }

    async fn read_status(&self, _device_key: &str) -> Result<Option<SourceObservation>> {
        self.calls.lock().await.push((self.kind, Instant::now()));
        Err(crate::PecronError::Transport(
            "synthetic status read failure".into(),
        ))
    }
}

#[cfg(feature = "cloud-mqtt")]
#[async_trait]
impl StatusSource for CurrentTimeLocalSource {
    fn kind(&self) -> TransportKind {
        TransportKind::Wifi
    }

    async fn read_status(&self, _device_key: &str) -> Result<Option<SourceObservation>> {
        Ok(self
            .observations
            .lock()
            .await
            .pop_front()
            .map(SourceObservation::now))
    }
}

#[cfg(feature = "cloud-mqtt")]
#[async_trait]
impl StatusSource for DelayedMqttSubscriptionSource {
    fn kind(&self) -> TransportKind {
        TransportKind::CloudMqtt
    }

    async fn read_status(&self, device_key: &str) -> Result<Option<SourceObservation>> {
        Ok(self
            .read_status_with_packets(device_key)
            .await?
            .and_then(|read| read.observation))
    }

    async fn read_status_with_packets(&self, device_key: &str) -> Result<Option<MqttStatusRead>> {
        let read = self.reads.fetch_add(1, Ordering::SeqCst);
        if read < self.reads_before_release.load(Ordering::SeqCst) {
            return Ok(None);
        }
        self.subscription.read_status_with_packets(device_key).await
    }
}

fn data(values: serde_json::Value) -> Map<String, serde_json::Value> {
    values.as_object().unwrap().clone()
}

fn ingress_stamp_for(arrival_id: u64) -> IngressStamp {
    IngressStamp {
        observed_at: Instant::now(),
        unix_nanos: 0,
        local_time: "00:00".into(),
        arrival_id,
    }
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
async fn recovered_cloud_hydrates_missing_readonly_local_routes_without_replacing_adapters() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let existing = source(
        TransportKind::Wifi,
        [Some(telemetry(50.0, 80)), Some(telemetry(50.0, 81))],
        &calls,
    );
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::Automatic, Duration::from_secs(70)),
        "E300LFP",
        vec![existing],
    )
    .unwrap();
    assert!(!coordinator.local_multi_packet.load(Ordering::Relaxed));
    coordinator.update_local_model("E3800LFP");
    assert!(coordinator.local_multi_packet.load(Ordering::Relaxed));
    coordinator.update_local_model("E300LFP");
    assert_eq!(
        coordinator.poll("station").await.primary_source,
        Some(TransportKind::Wifi)
    );
    let recovered = source(
        TransportKind::Ble,
        [Some(telemetry(52.0, 82)), None],
        &calls,
    );
    assert!(
        coordinator
            .attach_missing_local_source(recovered)
            .await
            .unwrap()
    );
    let duplicate = source(TransportKind::Ble, [Some(telemetry(54.0, 99))], &calls);
    assert!(
        !coordinator
            .attach_missing_local_source(duplicate)
            .await
            .unwrap()
    );
    let cloud = source(TransportKind::CloudRest, [], &calls);
    assert!(
        coordinator
            .attach_missing_local_source(cloud)
            .await
            .is_err()
    );
    assert!(coordinator.has_status_source(TransportKind::Wifi).await);
    assert!(coordinator.has_status_source(TransportKind::Ble).await);
    let status = coordinator.poll("station").await;
    assert_eq!(status.primary_source, Some(TransportKind::Ble));
    assert_eq!(status.telemetry.unwrap().battery_percentage, Some(82));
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

#[tokio::test(start_paused = true)]
async fn mqtt_only_reads_cache_without_rest_or_rest_poll_floor() {
    async fn make_coordinator(
        cache: Arc<MqttStatusCache>,
        calls: &Arc<Mutex<Vec<(TransportKind, Instant)>>>,
    ) -> TransportCoordinator {
        let mut policy = policy(TransportMode::MqttOnly, Duration::from_secs(5));
        policy.stale_after = Duration::from_secs(10);
        policy.mqtt_freshness = Duration::from_secs(10);
        TransportCoordinator::new(
            policy,
            "E1500",
            vec![
                source(TransportKind::Ble, [Some(telemetry(47.0, 60))], calls),
                source(TransportKind::Wifi, [Some(telemetry(48.0, 61))], calls),
                cache,
                source(TransportKind::CloudRest, [Some(telemetry(49.0, 62))], calls),
            ],
        )
        .unwrap()
    }

    let calls = Arc::new(Mutex::new(Vec::new()));
    let cache = Arc::new(MqttStatusCache::default());
    cache
        .record(
            "device-1",
            data(json!({
                "battery_percentage": 75,
                "battery_temp": 23,
                "voltage": 52.0
            })),
        )
        .await;
    let coordinator = make_coordinator(cache, &calls).await;

    let fresh = coordinator.poll("device-1").await;
    assert_eq!(fresh.primary_source, Some(TransportKind::CloudMqtt));
    assert_eq!(fresh.quality, Some(TelemetryQuality::Telemetry));
    assert_eq!(fresh.telemetry.as_ref().unwrap().voltage, Some(52.0));
    assert_eq!(fresh.outcomes.len(), 1);
    assert_eq!(fresh.outcomes[0].source, TransportKind::CloudMqtt);
    assert!(fresh.outcomes[0].attempted);
    assert!(fresh.outcomes[0].returned_data);
    assert!(!fresh.outcomes[0].timed_out);
    assert!(!fresh.outcomes[0].failed);
    assert_eq!(fresh.outcomes[0].attempts, 1);
    assert!(
        calls.lock().await.is_empty(),
        "local and REST sources stay unread"
    );

    tokio::time::advance(Duration::from_secs(11)).await;
    let stale = coordinator.poll("device-1").await;
    assert_eq!(stale.primary_source, Some(TransportKind::CloudMqtt));
    assert_eq!(stale.quality, Some(TelemetryQuality::Stale));
    assert_eq!(stale.outcomes.len(), 1);
    assert_eq!(stale.outcomes[0].source, TransportKind::CloudMqtt);
    assert!(stale.outcomes[0].attempted);
    assert!(stale.outcomes[0].returned_data);
    assert!(!stale.outcomes[0].timed_out);
    assert!(!stale.outcomes[0].failed);
    assert_eq!(stale.outcomes[0].attempts, 1);
    assert!(calls.lock().await.is_empty());

    let settings_cache = Arc::new(MqttStatusCache::default());
    settings_cache
        .record("device-2", data(json!({"ac_switch_hm": 1})))
        .await;
    let settings = make_coordinator(settings_cache, &calls)
        .await
        .poll("device-2")
        .await;
    assert_eq!(settings.primary_source, None);
    assert_eq!(settings.quality, Some(TelemetryQuality::Partial));
    assert_eq!(settings.outcomes.len(), 1);
    assert_eq!(settings.outcomes[0].source, TransportKind::CloudMqtt);
    assert!(settings.outcomes[0].attempted);
    assert!(settings.outcomes[0].returned_data);
    assert!(!settings.outcomes[0].timed_out);
    assert!(!settings.outcomes[0].failed);
    assert_eq!(settings.outcomes[0].attempts, 1);
    assert!(calls.lock().await.is_empty());

    let empty_cache = Arc::new(MqttStatusCache::default());
    let absent = make_coordinator(empty_cache, &calls)
        .await
        .poll("device-3")
        .await;
    assert_eq!(absent.telemetry, None);
    assert_eq!(absent.primary_source, None);
    assert_eq!(absent.quality, None);
    assert_eq!(absent.outcomes.len(), 1);
    assert_eq!(absent.outcomes[0].source, TransportKind::CloudMqtt);
    assert!(absent.outcomes[0].attempted);
    assert!(!absent.outcomes[0].returned_data);
    assert!(!absent.outcomes[0].timed_out);
    assert!(!absent.outcomes[0].failed);
    assert_eq!(absent.outcomes[0].attempts, 1);
    assert!(calls.lock().await.is_empty());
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
async fn nonempty_ble_short_circuits_mqtt_and_rest_fallback() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let requests = Arc::new(AtomicU64::new(0));
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::Automatic, Duration::from_secs(70)),
        "E1500",
        vec![
            source(
                TransportKind::CloudRest,
                [Some(telemetry(48.0, 90))],
                &calls,
            ),
            Arc::new(RequestTrackingMqttSource {
                observation: Some(SourceObservation::now(data(json!({
                    "host_packet_data_jdb": {"host_packet_voltage": 48.5},
                    "device_status_hm": 1
                })))),
                calls: calls.clone(),
                requests: requests.clone(),
            }),
            source(TransportKind::Ble, [Some(telemetry(52.1, 76))], &calls),
            source(TransportKind::Wifi, [Some(telemetry(49.9, 70))], &calls),
        ],
    )
    .unwrap();

    let status = coordinator.poll("device-1").await;
    let kinds: Vec<_> = calls.lock().await.iter().map(|call| call.0).collect();
    assert_eq!(kinds, [TransportKind::Ble]);
    assert_eq!(status.primary_source, Some(TransportKind::Ble));
    assert_eq!(status.outcomes.len(), 1);
    assert_eq!(status.outcomes[0].source, TransportKind::Ble);
    assert!(status.outcomes[0].attempted);
    assert_eq!(status.outcomes[0].attempts, 1);
    let telemetry = status.telemetry.unwrap();
    assert_eq!(telemetry.voltage, Some(52.1));
    assert_eq!(telemetry.device_status, None);
    assert_eq!(requests.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn settings_only_ble_short_circuits_wifi_mqtt_request_and_rest() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let requests = Arc::new(AtomicU64::new(0));
    let settings = SourceObservation::now(data(json!({
        "ac_output_voltage_io": 120,
        "ac_switch_hm": 1
    })));
    let mqtt = Arc::new(RequestTrackingMqttSource {
        observation: Some(SourceObservation::now(telemetry(48.5, 73))),
        calls: calls.clone(),
        requests: requests.clone(),
    });
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::Automatic, Duration::from_secs(70)),
        "E3800",
        vec![
            source(
                TransportKind::CloudRest,
                [Some(telemetry(49.0, 80))],
                &calls,
            ),
            mqtt,
            Arc::new(FakeSource::with_steps(
                TransportKind::Ble,
                [Step {
                    delay: Duration::ZERO,
                    observation: Some(settings),
                }],
                calls.clone(),
            )),
            source(TransportKind::Wifi, [Some(telemetry(50.0, 81))], &calls),
        ],
    )
    .unwrap();

    let status = coordinator.poll("device-1").await;
    let kinds: Vec<_> = calls.lock().await.iter().map(|call| call.0).collect();
    assert_eq!(kinds, [TransportKind::Ble, TransportKind::CloudMqtt]);
    assert_eq!(
        status
            .outcomes
            .iter()
            .map(|outcome| outcome.source)
            .collect::<Vec<_>>(),
        [TransportKind::Ble, TransportKind::CloudMqtt]
    );
    assert!(status.outcomes.iter().all(|outcome| outcome.attempted));
    assert!(status.outcomes.iter().all(|outcome| outcome.attempts == 1));
    assert_eq!(requests.load(Ordering::SeqCst), 0);
    let telemetry = status.telemetry.unwrap();
    assert_eq!(telemetry.voltage, Some(48.5));
    assert_eq!(telemetry.raw.get("ac_output_voltage_io"), Some(&json!(120)));
}

#[tokio::test(start_paused = true)]
async fn continuous_local_multipacket_collection_targets_only_incomplete_devices() {
    let settings = || Some(data(json!({"ac_switch_hm": true})));
    let calls = Arc::new(Mutex::new(Vec::new()));
    let peer_calls = Arc::new(Mutex::new(Vec::new()));
    let other_calls = Arc::new(Mutex::new(Vec::new()));
    let ble_only_calls = Arc::new(Mutex::new(Vec::new()));
    let policy = policy(TransportMode::LocalOnly, Duration::from_secs(25));
    let incomplete = TransportCoordinator::new(
        policy.clone(),
        "E3800",
        vec![
            source(
                TransportKind::Ble,
                [settings(), Some(Map::new()), settings(), None],
                &calls,
            ),
            source(
                TransportKind::Wifi,
                [None, Some(telemetry(52.8, 75))],
                &calls,
            ),
        ],
    )
    .unwrap();
    let complete = TransportCoordinator::new(
        policy.clone(),
        "E3800",
        vec![
            source(TransportKind::Ble, [Some(telemetry(53.0, 75))], &peer_calls),
            source(TransportKind::Wifi, [None], &peer_calls),
        ],
    )
    .unwrap();
    let other_model = TransportCoordinator::new(
        policy.clone(),
        "E1500LFP",
        vec![
            source(TransportKind::Ble, [settings()], &other_calls),
            source(TransportKind::Wifi, [None], &other_calls),
        ],
    )
    .unwrap();
    let ble_only = TransportCoordinator::new(
        policy,
        "E3800",
        vec![source(TransportKind::Ble, [settings()], &ble_only_calls)],
    )
    .unwrap();

    let started = Instant::now();
    let (retried, peer, other, ble_only) = tokio::join!(
        incomplete.poll("incomplete"),
        complete.poll("peer"),
        other_model.poll("other-model"),
        ble_only.poll("ble-only"),
    );
    let attempts = calls
        .lock()
        .await
        .iter()
        .map(|(kind, time)| (*kind, time.duration_since(started).as_secs()))
        .collect::<Vec<_>>();
    assert_eq!(
        attempts,
        [
            (TransportKind::Ble, 0),
            (TransportKind::Ble, 10),
            (TransportKind::Wifi, 10),
            (TransportKind::Ble, 20),
            (TransportKind::Ble, 25),
            (TransportKind::Wifi, 25)
        ]
    );
    assert_eq!(retried.primary_source, Some(TransportKind::Wifi));
    assert_eq!(retried.outcomes.len(), 2);
    assert_eq!(retried.outcomes[0].attempts, 4);
    assert_eq!(retried.outcomes[1].attempts, 2);
    let telemetry = retried.telemetry.unwrap();
    assert_eq!(telemetry.voltage, Some(52.8));
    assert_eq!(telemetry.raw.get("ac_switch_hm"), Some(&json!(true)));
    assert_eq!(peer.primary_source, Some(TransportKind::Ble));
    assert_eq!(other.quality, Some(TelemetryQuality::Partial));
    assert_eq!(ble_only.quality, Some(TelemetryQuality::Partial));
    for calls in [&peer_calls, &other_calls, &ble_only_calls] {
        assert_eq!(*calls.lock().await, [(TransportKind::Ble, started)]);
    }
}

#[tokio::test(start_paused = true)]
async fn stale_but_nonempty_ble_still_short_circuits_active_fallbacks() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let requests = Arc::new(AtomicU64::new(0));
    let stale_ble = SourceObservation {
        values: data(json!({"ac_output_voltage_io": 120})),
        observed_at: Instant::now() - Duration::from_secs(2),
        observed_at_unix_nanos: 0,
        local_time: "00:00".into(),
        arrival_id: 0,
        normalized_telemetry: None,
        mqtt_field_versions: HashMap::new(),
    };
    let coordinator = TransportCoordinator::new(
        {
            let mut policy = policy(TransportMode::Automatic, Duration::from_secs(70));
            policy.stale_after = Duration::from_secs(1);
            policy
        },
        "E1500",
        vec![
            source(
                TransportKind::CloudRest,
                [Some(telemetry(49.0, 80))],
                &calls,
            ),
            Arc::new(RequestTrackingMqttSource {
                observation: None,
                calls: calls.clone(),
                requests: requests.clone(),
            }),
            Arc::new(FakeSource::with_steps(
                TransportKind::Ble,
                [Step {
                    delay: Duration::ZERO,
                    observation: Some(stale_ble),
                }],
                calls.clone(),
            )),
            source(TransportKind::Wifi, [Some(telemetry(50.0, 81))], &calls),
        ],
    )
    .unwrap();

    let status = coordinator.poll("device-1").await;
    let kinds: Vec<_> = calls.lock().await.iter().map(|call| call.0).collect();
    assert_eq!(kinds, [TransportKind::Ble, TransportKind::CloudMqtt]);
    assert_eq!(requests.load(Ordering::SeqCst), 0);
    assert!(
        status
            .outcomes
            .iter()
            .all(|outcome| outcome.attempted && outcome.attempts == 1)
    );
}

#[tokio::test]
async fn empty_or_failed_ble_read_falls_through_to_wifi() {
    for read_fails in [false, true] {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let requests = Arc::new(AtomicU64::new(0));
        let ble: Arc<dyn StatusSource> = if read_fails {
            Arc::new(ReadErrorSource {
                kind: TransportKind::Ble,
                calls: calls.clone(),
            })
        } else {
            Arc::new(FakeSource::with_steps(
                TransportKind::Ble,
                [Step {
                    delay: Duration::ZERO,
                    observation: Some(SourceObservation::now(Map::new())),
                }],
                calls.clone(),
            ))
        };
        let coordinator = TransportCoordinator::new(
            policy(TransportMode::Automatic, Duration::from_secs(70)),
            "E1500",
            vec![
                source(TransportKind::CloudRest, [None], &calls),
                Arc::new(RequestTrackingMqttSource {
                    observation: None,
                    calls: calls.clone(),
                    requests: requests.clone(),
                }),
                ble,
                source(TransportKind::Wifi, [Some(telemetry(50.0, 81))], &calls),
            ],
        )
        .unwrap();

        let status = coordinator.poll("device-1").await;
        let kinds: Vec<_> = calls.lock().await.iter().map(|call| call.0).collect();
        assert_eq!(
            kinds,
            [
                TransportKind::Ble,
                TransportKind::Wifi,
                TransportKind::CloudMqtt
            ]
        );
        assert_eq!(status.primary_source, Some(TransportKind::Wifi));
        assert_eq!(
            status
                .outcomes
                .iter()
                .map(|outcome| outcome.source)
                .collect::<Vec<_>>(),
            [
                TransportKind::Ble,
                TransportKind::Wifi,
                TransportKind::CloudMqtt
            ]
        );
        assert!(status.outcomes.iter().all(|outcome| outcome.attempted));
        assert!(status.outcomes.iter().all(|outcome| outcome.attempts == 1));
        assert_eq!(requests.load(Ordering::SeqCst), 1);
        assert_eq!(status.outcomes[0].failed, read_fails);
        assert!(!status.outcomes[0].returned_data);
    }
}

#[tokio::test]
async fn stale_mqtt_data_triggers_rest_fallback() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let stale = SourceObservation {
        values: telemetry(49.0, 50),
        observed_at: Instant::now() - Duration::from_secs(121),
        observed_at_unix_nanos: 0,
        local_time: "00:00".into(),
        arrival_id: 0,
        normalized_telemetry: None,
        mqtt_field_versions: HashMap::new(),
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

#[tokio::test(start_paused = true)]
async fn one_shot_rest_fallback_uses_fresh_last_good_without_mqtt_backfill() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let wifi = source(
        TransportKind::Wifi,
        [Some(telemetry(52.0, 90)), None],
        &calls,
    );
    let rest = source(
        TransportKind::CloudRest,
        [Some(telemetry(51.0, 89))],
        &calls,
    );
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::Automatic, Duration::from_secs(70)),
        "E1500",
        vec![wifi, rest],
    )
    .unwrap();

    let initial = coordinator.poll("device-1").await;
    assert_eq!(initial.primary_source, Some(TransportKind::Wifi));
    let retry = coordinator.poll("device-1").await;
    assert_eq!(retry.primary_source, Some(TransportKind::Wifi));
    assert_eq!(retry.quality, Some(TelemetryQuality::Telemetry));
    assert_eq!(retry.telemetry.unwrap().voltage, Some(52.0));
    assert_eq!(
        calls
            .lock()
            .await
            .iter()
            .map(|call| call.0)
            .collect::<Vec<_>>(),
        [TransportKind::Wifi, TransportKind::Wifi],
        "a fresh complete retained Wi-Fi result makes REST unnecessary"
    );
}

#[tokio::test(start_paused = true)]
async fn one_shot_rest_fallback_does_not_treat_mqtt_cache_beyond_freshness_as_current() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mqtt = source(
        TransportKind::CloudMqtt,
        [Some(telemetry(52.0, 90)), None],
        &calls,
    );
    let rest = source(
        TransportKind::CloudRest,
        [Some(telemetry(51.0, 89))],
        &calls,
    );
    let mut transport_policy = policy(TransportMode::Automatic, Duration::from_secs(70));
    transport_policy.stale_after = Duration::from_secs(30);
    transport_policy.mqtt_freshness = Duration::from_secs(5);
    let coordinator =
        TransportCoordinator::new(transport_policy, "E1500", vec![mqtt, rest]).unwrap();

    let initial = coordinator.poll("device-1").await;
    assert_eq!(initial.primary_source, Some(TransportKind::CloudMqtt));
    tokio::time::advance(Duration::from_secs(6)).await;
    let refreshed = coordinator.poll("device-1").await;
    assert_eq!(refreshed.primary_source, Some(TransportKind::CloudRest));
    assert_eq!(refreshed.telemetry.unwrap().voltage, Some(51.0));
    assert_eq!(
        calls
            .lock()
            .await
            .iter()
            .map(|call| call.0)
            .collect::<Vec<_>>(),
        [
            TransportKind::CloudMqtt,
            TransportKind::CloudMqtt,
            TransportKind::CloudRest
        ]
    );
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

#[tokio::test]
async fn telemetry_quality_uses_flat_soc_temperature_corroboration_before_rest_fallback() {
    for (wifi, expect_cloud) in [
        (
            json!({"host_packet_data_jdb":{"host_packet_electric_percentage":60},"battery_temp":22}),
            true,
        ),
        (
            json!({"battery_percentage":"60.5","battery_temp":22}),
            false,
        ),
        (
            json!({"battery_percentage":"invalid","battery_temp":22}),
            true,
        ),
        (json!({"battery_percentage":60,"ac_switch_hm":true}), true),
        (json!({"battery_percentage":60,"battery_temp":22}), false),
        (
            json!({"host_packet_data_jdb":{"host_packet_voltage":52.8,"host_packet_electric_percentage":60}}),
            false,
        ),
    ] {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let coordinator = TransportCoordinator::new(
            policy(TransportMode::Automatic, Duration::from_secs(70)),
            "E1500",
            vec![
                source(TransportKind::Wifi, [Some(data(wifi.clone()))], &calls),
                source(
                    TransportKind::CloudRest,
                    [Some(telemetry(51.1, 75))],
                    &calls,
                ),
            ],
        )
        .unwrap();
        let status = coordinator.poll("device-1").await;
        let expected = if expect_cloud {
            TransportKind::CloudRest
        } else {
            TransportKind::Wifi
        };
        assert_eq!(status.primary_source, Some(expected), "{wifi}");
        assert_eq!(
            calls.lock().await.len(),
            if expect_cloud { 2 } else { 1 },
            "{wifi}"
        );
        assert_eq!(status.quality, Some(TelemetryQuality::Telemetry), "{wifi}");
    }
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
async fn rest_only_managed_cycle_does_not_skip_on_schedule_skew() {
    struct RestSource(Mutex<Vec<Instant>>);

    #[async_trait]
    impl StatusSource for RestSource {
        fn kind(&self) -> TransportKind {
            TransportKind::CloudRest
        }

        async fn read_status(&self, _key: &str) -> Result<Option<SourceObservation>> {
            let mut attempts = self.0.lock().await;
            attempts.push(Instant::now());
            if attempts.len() == 2 {
                return Err(PecronError::Transport(
                    "synthetic failed REST request".into(),
                ));
            }
            Ok(Some(SourceObservation::now(telemetry(52.0, 75))))
        }
    }

    for (channel, seconds) in [(false, 70), (true, 63)] {
        let interval = Duration::from_secs(seconds);
        let skew = Duration::from_millis(100);
        let mode = TransportMode::RestOnly;
        let rest = Arc::new(RestSource(Mutex::new(Vec::new())));
        let coordinator = Arc::new(
            TransportCoordinator::new(policy(mode, interval), "E1500", vec![rest.clone()]).unwrap(),
        );
        let device = crate::Device {
            product_key: "pk".into(),
            device_key: "device-1".into(),
            ..Default::default()
        };
        let monitor = crate::Monitor::new(
            crate::MonitorPolicy::new(interval, mode).unwrap(),
            vec![crate::MonitorDevice::new(device, coordinator.clone())],
        )
        .unwrap();
        let held = coordinator.poll_lock.lock().await;
        let (shutdown, receiver) = tokio::sync::watch::channel(false);
        let (tx, mut snapshots) = tokio::sync::mpsc::channel(4);
        let polling_monitor = monitor.clone();
        let started = Instant::now();
        let runner = tokio::spawn(async move {
            if channel {
                polling_monitor.run_to_channel(receiver, tx).await
            } else {
                polling_monitor
                    .run(receiver, move |snapshot| tx.try_send(snapshot).unwrap())
                    .await
            }
        });
        tokio::task::yield_now().await;
        tokio::time::advance(skew).await;
        drop(held);
        let first = snapshots.recv().await.unwrap();
        assert_eq!(first.devices[0].source, Some(TransportKind::CloudRest));
        assert_eq!(*rest.0.lock().await, [started + skew]);

        let manual = monitor.poll_once().await.unwrap();
        assert_eq!(manual.devices[0].source, Some(TransportKind::CloudRest));
        assert_eq!(rest.0.lock().await.len(), 1);
        tokio::time::advance(interval - skew).await;
        assert!(
            snapshots.try_recv().is_err(),
            "scheduled cycle must wait for its REST budget"
        );
        tokio::time::advance(skew - Duration::from_millis(1)).await;
        assert_eq!(rest.0.lock().await.len(), 1);
        tokio::time::advance(Duration::from_millis(1)).await;
        let second = snapshots.recv().await.unwrap();
        assert!(second.devices[0].source_outcomes[0].failed);
        assert_eq!(
            *rest.0.lock().await,
            [started + skew, started + skew + interval]
        );
        monitor.poll_once().await.unwrap();
        assert_eq!(
            rest.0.lock().await.len(),
            2,
            "failed requests still use the quota"
        );

        tokio::time::advance(interval).await;
        let third = snapshots.recv().await.unwrap();
        assert_eq!(third.devices[0].source, Some(TransportKind::CloudRest));
        assert_eq!(rest.0.lock().await[2], started + skew + interval * 2);
        shutdown.send(true).unwrap();
        runner.await.unwrap().unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn rest_only_managed_cycle_does_not_skip_on_schedule_skew_keeps_automatic_throttling() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let rest = Arc::new(ReadErrorSource {
        kind: TransportKind::CloudRest,
        calls: calls.clone(),
    });
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::Automatic, Duration::from_secs(70)),
        "E1500",
        vec![rest],
    )
    .unwrap();
    let started = Instant::now();
    let (_keep_running, shutdown) = tokio::sync::watch::channel(false);
    coordinator
        .poll_for_monitor("device-1", None, Some((shutdown.clone(), false)))
        .await;
    coordinator
        .poll_for_monitor("device-1", None, Some((shutdown, false)))
        .await;
    assert_eq!(*calls.lock().await, [(TransportKind::CloudRest, started)]);
    assert_eq!(Instant::now(), started);
}

#[tokio::test(start_paused = true)]
async fn rest_only_managed_cycle_does_not_skip_on_schedule_skew_allows_manual_poll_and_shutdown() {
    for channel in [false, true] {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let mode = TransportMode::RestOnly;
        let coordinator = Arc::new(
            TransportCoordinator::new(
                policy(mode, Duration::from_secs(63)),
                "E1500",
                vec![source(
                    TransportKind::CloudRest,
                    [Some(telemetry(52.0, 75)), Some(telemetry(51.0, 74))],
                    &calls,
                )],
            )
            .unwrap(),
        );
        let device = crate::Device {
            product_key: "pk".into(),
            device_key: "device-1".into(),
            ..Default::default()
        };
        let monitor = crate::Monitor::new(
            crate::MonitorPolicy::new(Duration::from_secs(70), mode).unwrap(),
            vec![crate::MonitorDevice::new(device, coordinator)],
        )
        .unwrap();
        let (shutdown, receiver) = tokio::sync::watch::channel(false);
        let (tx, mut snapshots) = tokio::sync::mpsc::channel(4);
        let polling_monitor = monitor.clone();
        let runner = tokio::spawn(async move {
            if channel {
                polling_monitor.run_to_channel(receiver, tx).await
            } else {
                polling_monitor
                    .run(receiver, move |snapshot| tx.try_send(snapshot).unwrap())
                    .await
            }
        });
        snapshots.recv().await.unwrap();
        tokio::time::advance(Duration::from_secs(69)).await;
        let (left, right) = tokio::join!(monitor.poll_once(), monitor.poll_once());
        assert_eq!(
            left.unwrap().devices[0].source,
            Some(TransportKind::CloudRest)
        );
        assert_eq!(
            right.unwrap().devices[0].source,
            Some(TransportKind::CloudRest)
        );
        assert_eq!(
            calls.lock().await.len(),
            2,
            "only one manual poll can reserve a slot"
        );
        tokio::time::advance(Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        assert!(
            snapshots.try_recv().is_err(),
            "scheduled cycle is waiting for the budget"
        );
        let now = Instant::now();
        tokio::time::timeout(Duration::from_millis(1), monitor.poll_once())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            Instant::now(),
            now,
            "the scheduled wait cannot hold the manual poll lock"
        );
        shutdown.send(true).unwrap();
        tokio::time::timeout(Duration::from_millis(1), runner)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(
            calls.lock().await.len(),
            2,
            "shutdown must cancel before a third REST request starts"
        );
    }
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

#[tokio::test(start_paused = true)]
async fn multi_packet_wifi_keeps_prior_numeric_readings_when_later_packet_uses_zero_placeholder() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let wifi = source(
        TransportKind::Wifi,
        [
            Some(data(json!({
                "battery_percentage": 80,
                "model_marker": "first",
                "custom_switch": 1
            }))),
            Some(data(json!({
                "battery_percentage": 0,
                "host_packet_data_jdb": {"host_packet_voltage": 53.2},
                "custom_switch": 0
            }))),
        ],
        &calls,
    );
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::WifiOnly, Duration::from_secs(25)),
        "E3800LFP",
        vec![wifi],
    )
    .unwrap()
    .with_tsl(&[TslProperty {
        datapoint_id: None,
        code: "custom_switch".into(),
        name: "Custom switch".into(),
        data_type: "BOOL".into(),
        sub_type: "RW".into(),
        writable: true,
        specs: None,
        enum_values: Vec::new(),
        int_spec: None,
    }]);

    let status = coordinator.poll("device-1").await;
    let telemetry = status
        .telemetry
        .expect("later voltage makes the packet useful");
    assert_eq!(status.outcomes[0].attempts, 2);
    assert_eq!(telemetry.battery_percentage, Some(80));
    assert_eq!(telemetry.voltage, Some(53.2));
    assert_eq!(telemetry.raw["model_marker"], "first");
    assert_eq!(telemetry.raw["custom_switch"], 0);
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
        Duration::from_millis(81_500)
    );
    assert_eq!(
        multi_packet_model.read_timeout(Duration::ZERO),
        Duration::from_millis(121_500)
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
async fn fresh_mqtt_packets_merge_last_good_local_state_using_upstream_placeholder_rules() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let ble = source(
        TransportKind::Ble,
        [
            Some(data(json!({
                "battery_percentage": 80,
                "output_power": 100,
                "ac_switch_hm": 1,
                "host_packet_data_jdb": {"host_packet_voltage": 52.8}
            }))),
            None,
            None,
        ],
        &calls,
    );
    let mqtt = source(
        TransportKind::CloudMqtt,
        [
            Some(data(json!({"ac_switch_hm": 0}))),
            Some(data(json!({
                "battery_percentage": 79,
                "battery_temp": 21,
                "output_power": 0
            }))),
        ],
        &calls,
    );
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::Automatic, Duration::from_secs(70)),
        "E1500LFP",
        vec![ble, mqtt],
    )
    .unwrap();

    let local = coordinator.poll("device-1").await;
    assert_eq!(local.primary_source, Some(TransportKind::Ble));
    let cloud = coordinator.poll("device-1").await;
    assert_eq!(cloud.quality, Some(TelemetryQuality::Partial));
    let telemetry = cloud.telemetry.unwrap();
    assert_eq!(telemetry.raw["ac_switch_hm"], 0);
    assert_eq!(telemetry.raw["output_power"], 100);

    let cloud = coordinator.poll("device-1").await;
    assert_eq!(cloud.primary_source, Some(TransportKind::CloudMqtt));
    let telemetry = cloud.telemetry.unwrap();
    assert_eq!(telemetry.battery_percentage, Some(79));
    assert_eq!(telemetry.voltage, Some(52.8));
    assert_eq!(telemetry.raw["battery_temp"], 21);
    assert_eq!(telemetry.raw["output_power"], 100);
}

#[tokio::test(start_paused = true)]
async fn fresh_mqtt_does_not_reanimate_expired_local_cache_fields() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let ble = source(
        TransportKind::Ble,
        [
            Some(data(json!({
                "battery_percentage": 80,
                "battery_temp": 23,
                "output_power": 100,
                "host_packet_data_jdb": {"host_packet_voltage": 52.8}
            }))),
            None,
        ],
        &calls,
    );
    let mqtt = Arc::new(FakeSource::with_steps(
        TransportKind::CloudMqtt,
        [Step {
            delay: Duration::ZERO,
            observation: Some(SourceObservation {
                values: data(json!({"battery_percentage": 79, "battery_temp": 21})),
                observed_at: Instant::now() + Duration::from_secs(31),
                observed_at_unix_nanos: 0,
                local_time: "00:00".into(),
                arrival_id: 0,
                normalized_telemetry: None,
                mqtt_field_versions: HashMap::new(),
            }),
        }],
        calls.clone(),
    ));
    let mut policy = policy(TransportMode::Automatic, Duration::from_secs(70));
    policy.stale_after = Duration::from_secs(30);
    let coordinator = TransportCoordinator::new(policy, "E1500LFP", vec![ble, mqtt]).unwrap();

    coordinator.poll("device-1").await;
    tokio::time::advance(Duration::from_secs(31)).await;
    let status = coordinator.poll("device-1").await;
    assert_eq!(status.primary_source, Some(TransportKind::CloudMqtt));
    let telemetry = status.telemetry.unwrap();
    assert_eq!(telemetry.battery_percentage, Some(79));
    assert_eq!(telemetry.raw.get("battery_temp"), Some(&json!(21)));
    assert_eq!(telemetry.voltage, None);
    assert_eq!(telemetry.raw.get("output_power"), None);
}

#[tokio::test(start_paused = true)]
async fn complete_wifi_and_rest_zero_power_readings_replace_last_good_values() {
    for (kind, mode) in [
        (TransportKind::Wifi, TransportMode::WifiOnly),
        (TransportKind::CloudRest, TransportMode::RestOnly),
    ] {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let source = source(
            kind,
            [
                Some(data(json!({
                    "battery_percentage": 75,
                    "battery_temp": 23,
                    "ac_data_output_hm": {"ac_output_power": 100},
                    "dc_data_output_hm": {"dc_output_power": 0}
                }))),
                Some(data(json!({
                    "battery_percentage": 75,
                    "battery_temp": 23,
                    "ac_data_output_hm": {"ac_output_power": 0},
                    "dc_data_output_hm": {"dc_output_power": 0}
                }))),
            ],
            &calls,
        );
        let coordinator = TransportCoordinator::new(
            policy(mode, Duration::from_secs(70)),
            "E1500LFP",
            vec![source],
        )
        .unwrap();

        assert_eq!(
            coordinator
                .poll("device-1")
                .await
                .telemetry
                .unwrap()
                .total_output_power,
            Some(100)
        );
        if kind == TransportKind::CloudRest {
            tokio::time::advance(Duration::from_secs(70)).await;
        }
        assert_eq!(
            coordinator
                .poll("device-1")
                .await
                .telemetry
                .unwrap()
                .total_output_power,
            Some(0),
            "complete {kind:?} readings must retain real zero power"
        );
    }
}

#[tokio::test]
async fn one_shot_rest_fallback_uses_fresh_ble_last_good_without_rest_read() {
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
    assert_eq!(second.primary_source, Some(TransportKind::Ble));
    assert_eq!(second.quality, Some(TelemetryQuality::Telemetry));
    assert_eq!(second.telemetry.unwrap().voltage, Some(52.0));
    assert_eq!(
        calls
            .lock()
            .await
            .iter()
            .filter(|call| call.0 == TransportKind::CloudRest)
            .count(),
        0,
        "fresh retained BLE telemetry already satisfies the status request"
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
    assert_eq!(
        cache
            .cloud_availability()
            .snapshot("DEVICE-1")
            .await
            .unwrap()
            .online,
        Some(true)
    );
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn mqtt_cache_multi_consumer_subscriptions_keep_independent_cursors_for_split_deltas() {
    let cache = MqttStatusCache::default();
    let early_reader = cache.subscribe();
    let late_reader = cache.subscribe();
    let host_delta = data(json!({
        "host_packet_data_jdb": {"host_packet_voltage": 52.4}
    }));
    let first_accumulated = data(json!({
        "host_packet_data_jdb": {"host_packet_voltage": 52.4}
    }));
    cache
        .record_event(&crate::cloud::mqtt::CloudMqttEvent::Telemetry {
            device_key: "device-1".into(),
            delta: host_delta.clone(),
            accumulated: first_accumulated.clone(),
        })
        .await;

    let early_first = early_reader.read("device-1").await;
    assert_eq!(early_first.packets.len(), 1);
    assert_eq!(early_first.packets[0].values, host_delta);
    assert_eq!(early_first.resync, None);

    let power_delta = data(json!({"output_power": 185}));
    let accumulated = data(json!({
        "host_packet_data_jdb": {"host_packet_voltage": 52.4},
        "output_power": 185
    }));
    cache
        .record_event(&crate::cloud::mqtt::CloudMqttEvent::Telemetry {
            device_key: "device-1".into(),
            delta: power_delta.clone(),
            accumulated: accumulated.clone(),
        })
        .await;

    let early_second = early_reader.read("device-1").await;
    assert_eq!(early_second.packets.len(), 1);
    assert_eq!(early_second.packets[0].values, power_delta);
    assert_eq!(early_second.resync, None);

    let late_read = late_reader.read("device-1").await;
    assert_eq!(late_read.packets.len(), 2);
    assert_eq!(late_read.packets[0].values, host_delta);
    assert_eq!(
        late_read.packets[1].values,
        data(json!({"output_power": 185}))
    );
    assert_eq!(late_read.observation.unwrap().values, accumulated);
    assert_eq!(late_read.resync, None);

    assert!(early_reader.read("device-1").await.packets.is_empty());
    // Reading deltas through subscriptions does not consume latest state.
    let status = cache.read_status("device-1").await.unwrap().unwrap();
    assert_eq!(status.values["output_power"], 185);
    assert_eq!(
        status.values["host_packet_data_jdb"]["host_packet_voltage"],
        52.4
    );
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn mqtt_cache_multi_consumer_subscription_reports_lag_then_resumes_with_new_deltas() {
    let cache = MqttStatusCache::default();
    let reader = cache.subscribe();
    for packet in 0..(MAX_PENDING_MQTT_PACKETS_PER_DEVICE + 10) {
        let accumulated = data(json!({"packet_number": packet}));
        cache
            .record_event(&crate::cloud::mqtt::CloudMqttEvent::Telemetry {
                device_key: "device-1".into(),
                delta: accumulated.clone(),
                accumulated,
            })
            .await;
    }

    let lagged = reader.read("device-1").await;
    assert_eq!(
        lagged.resync,
        Some(MqttStatusResync {
            skipped_packets: 10,
            sequence: Some((MAX_PENDING_MQTT_PACKETS_PER_DEVICE + 10) as u64),
        })
    );
    assert_eq!(lagged.packets.len(), 1);
    assert_eq!(lagged.packets[0].values["packet_number"], 265);
    assert_eq!(lagged.observation.unwrap().values["packet_number"], 265);

    let new_delta = data(json!({"packet_number": 266}));
    cache
        .record_event(&crate::cloud::mqtt::CloudMqttEvent::Telemetry {
            device_key: "device-1".into(),
            delta: new_delta.clone(),
            accumulated: new_delta.clone(),
        })
        .await;
    let recovered = reader.read("device-1").await;
    assert_eq!(recovered.resync, None);
    assert_eq!(recovered.packets.len(), 1);
    assert_eq!(recovered.packets[0].values, new_delta);

    // Legacy StatusSource readers are also non-consuming: each can inspect the
    // retained history, and a truncated history yields a safe full snapshot.
    let first = cache
        .read_status_with_packets("device-1")
        .await
        .unwrap()
        .unwrap();
    let second = cache
        .read_status_with_packets("device-1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.packets.len(), 1);
    assert_eq!(first.packets[0].values, second.packets[0].values);
    assert_eq!(first.packets[0].values["packet_number"], 266);
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn mqtt_cache_multi_consumer_raw_source_does_not_replay_latest_packet_as_fresh() {
    let cache = Arc::new(MqttStatusCache::default());
    let first_delta = data(json!({"output_power": 140}));
    cache
        .record_event(&crate::cloud::mqtt::CloudMqttEvent::Telemetry {
            device_key: "device-1".into(),
            delta: first_delta,
            accumulated: data(json!({"output_power": 140, "battery_percentage": 71})),
        })
        .await;
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::MqttOnly, Duration::from_secs(70)),
        "E1500LFP",
        vec![cache],
    )
    .unwrap();

    let first = coordinator.poll("device-1").await;
    assert_eq!(first.telemetry.unwrap().battery_percentage, Some(71));
    assert_eq!(first.fresh_observations.len(), 1);
    assert_eq!(
        first.fresh_observations[0]
            .accumulated_telemetry
            .as_ref()
            .unwrap()
            .battery_percentage,
        Some(71)
    );

    let repeated = coordinator.poll("device-1").await;
    assert_eq!(repeated.telemetry.unwrap().battery_percentage, Some(71));
    assert!(
        repeated.fresh_observations.is_empty(),
        "the non-consuming cache may expose its latest packet, but must not label it fresh twice"
    );
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn mqtt_session_cache_ingress_lag_raw_coordinator_accumulates_multiple_gaps() {
    let cache = Arc::new(MqttStatusCache::default());
    cache
        .record_event(&crate::cloud::mqtt::CloudMqttEvent::Telemetry {
            device_key: "device-raw-multi-gap".into(),
            delta: data(json!({"output_power": 140})),
            accumulated: data(json!({"output_power": 140, "battery_percentage": 71})),
        })
        .await;

    let subscription = cache.subscribe();
    let baseline_arrival_id = source_arrival_watermark();
    cache
        .mark_ingress_lag(3, ingress_stamp_for(baseline_arrival_id))
        .await;
    cache
        .mark_ingress_lag(5, ingress_stamp_for(baseline_arrival_id))
        .await;

    let subscription_read = subscription.read("device-raw-multi-gap").await;
    assert_eq!(
        subscription_read.ingress_resync,
        Some(MqttIngressResync {
            generation: 2,
            skipped_events: 8,
        }),
        "subscription cursor reports the same gap count from its own baseline"
    );

    let raw_read = cache
        .read_status_with_packets("device-raw-multi-gap")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        raw_read.ingress_resync,
        Some(MqttIngressResync {
            generation: 2,
            skipped_events: 8,
        }),
        "the stateless raw marker reports the cumulative count"
    );
    assert_eq!(raw_read.ingress_skipped_events_total, Some(8));
    assert!(raw_read.packets.is_empty());
    let repeated_raw_read = cache
        .read_status_with_packets("device-raw-multi-gap")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(repeated_raw_read.ingress_resync, raw_read.ingress_resync);
    assert_eq!(repeated_raw_read.ingress_skipped_events_total, Some(8));

    let source: Arc<dyn StatusSource> = cache.clone();
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::MqttOnly, Duration::from_secs(70)),
        "E1500LFP",
        vec![source],
    )
    .unwrap();
    let first = coordinator.poll("device-raw-multi-gap").await;
    assert_eq!(
        first.mqtt_ingress_resync,
        Some(MqttIngressResync {
            generation: 2,
            skipped_events: 8,
        }),
        "the coordinator reports both gaps since its last observation"
    );
    assert!(first.fresh_observations.is_empty());

    let repeated = coordinator.poll("device-raw-multi-gap").await;
    assert!(
        repeated.mqtt_ingress_resync.is_none(),
        "repeated stateless reads do not duplicate an already observed generation"
    );

    cache
        .mark_ingress_lag(2, ingress_stamp_for(source_arrival_watermark()))
        .await;
    let subsequent = coordinator.poll("device-raw-multi-gap").await;
    assert_eq!(
        subsequent.mqtt_ingress_resync,
        Some(MqttIngressResync {
            generation: 3,
            skipped_events: 2,
        }),
        "the next generation reports only its count beyond the prior cumulative total"
    );
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test(start_paused = true)]
async fn delayed_post_ingress_gap_mqtt_event_is_alert_only_behind_local_baseline() {
    let device_key = "device-delayed-post-ingress-gap";
    let cache = Arc::new(MqttStatusCache::default());
    let mqtt_source = Arc::new(DelayedMqttSubscriptionSource {
        subscription: cache.subscribe(),
        reads_before_release: AtomicU64::new(2),
        reads: AtomicU64::new(0),
    });
    let local_source = Arc::new(CurrentTimeLocalSource {
        observations: Mutex::new(VecDeque::from([
            telemetry(52.8, 80),
            telemetry(52.8, 80),
            data(json!({"ac_switch_hm": 0})),
        ])),
    });
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::Automatic, Duration::from_secs(70)),
        "E1500LFP",
        vec![local_source, mqtt_source],
    )
    .unwrap();

    let initial = coordinator.poll(device_key).await;
    assert_eq!(initial.telemetry.unwrap().battery_percentage, Some(80));

    // The event pump records the ingress gap and first recovered MQTT packet,
    // but the cache consumer does not release that read until after a newer
    // Wi-Fi poll has established the display baseline.
    cache
        .mark_ingress_lag(1, ingress_stamp_for(source_arrival_watermark()))
        .await;
    tokio::time::advance(Duration::from_millis(500)).await;
    let delta = data(json!({"battery_percentage": 10}));
    assert!(
        cache
            .record_event(&crate::cloud::mqtt::CloudMqttEvent::Telemetry {
                device_key: device_key.into(),
                delta: delta.clone(),
                accumulated: delta,
            })
            .await
    );
    tokio::time::advance(Duration::from_millis(500)).await;

    let newer_local = coordinator.poll(device_key).await;
    assert_eq!(newer_local.telemetry.unwrap().battery_percentage, Some(80));
    tokio::time::advance(Duration::from_millis(500)).await;

    let released = coordinator.poll(device_key).await;
    assert_eq!(
        released.telemetry.as_ref().unwrap().battery_percentage,
        Some(80),
        "a pre-baseline recovered MQTT packet must not replace newer local display state"
    );
    assert_eq!(
        released.mqtt_ingress_resync,
        Some(MqttIngressResync {
            generation: 1,
            skipped_events: 1,
        }),
        "the ingress-gap marker remains visible with the delayed packet"
    );
    let recovered_event = released
        .fresh_observations
        .iter()
        .find(|observation| observation.source == TransportKind::CloudMqtt)
        .expect("the first valid post-gap packet remains available as an event");
    assert_eq!(recovered_event.telemetry.battery_percentage, Some(10));
    assert!(
        recovered_event.alert_only,
        "the delayed post-gap event must not enter HA or managed rule freshness"
    );

    // The baseline filter must still admit a genuinely newer recovery packet
    // after the local sample. The prior gap cannot permanently quarantine MQTT.
    tokio::time::advance(Duration::from_millis(500)).await;
    let recovered = data(json!({"total_output_power": 65}));
    assert!(
        cache
            .record_event(&crate::cloud::mqtt::CloudMqttEvent::Telemetry {
                device_key: device_key.into(),
                delta: recovered.clone(),
                accumulated: recovered,
            })
            .await
    );
    let after_recovery = coordinator.poll(device_key).await;
    assert_eq!(
        after_recovery
            .telemetry
            .as_ref()
            .unwrap()
            .total_output_power,
        Some(65),
        "a packet newer than the local baseline can add display telemetry after a gap"
    );
    assert_eq!(
        after_recovery
            .telemetry
            .as_ref()
            .unwrap()
            .battery_percentage,
        Some(80),
        "local SOC retains its configured display precedence"
    );
    let recovered_event = after_recovery
        .fresh_observations
        .iter()
        .find(|observation| observation.source == TransportKind::CloudMqtt)
        .expect("new post-gap MQTT packet should remain fresh");
    assert!(!recovered_event.alert_only);
    assert_eq!(recovered_event.telemetry.total_output_power, Some(65));
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test(start_paused = true)]
async fn delayed_prestart_mqtt_cache_packet_is_not_replayed_after_local_baseline() {
    let device_key = "device-delayed-prestart-cache";
    let cache = Arc::new(MqttStatusCache::default());
    let low = data(json!({
        "battery_percentage": 10,
        "host_packet_data_jdb": {"host_packet_voltage": 48.2}
    }));
    cache.record(device_key, low).await;
    let mqtt_source = Arc::new(DelayedMqttSubscriptionSource {
        subscription: cache.subscribe(),
        reads_before_release: AtomicU64::new(2),
        reads: AtomicU64::new(0),
    });
    let calls = Arc::new(Mutex::new(Vec::new()));
    let local_source = source(
        TransportKind::Wifi,
        [Some(telemetry(52.8, 80)), None, None],
        &calls,
    );
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::Automatic, Duration::from_secs(70)),
        "E1500LFP",
        vec![local_source, mqtt_source],
    )
    .unwrap();

    let first = coordinator.poll(device_key).await;
    assert_eq!(
        first.telemetry.as_ref().unwrap().battery_percentage,
        Some(80)
    );
    assert_eq!(first.fresh_observations.len(), 1);
    assert_eq!(first.fresh_observations[0].source, TransportKind::Wifi);

    let second = coordinator.poll(device_key).await;
    assert_eq!(
        second.telemetry.as_ref().unwrap().battery_percentage,
        Some(80)
    );
    assert!(second.fresh_observations.is_empty());

    // The pre-start packet is first exposed after the healthy local sample,
    // then the local source is empty. It must not become a delayed alert-only
    // callback merely because the initial MQTT read was withheld.
    let released = coordinator.poll(device_key).await;
    assert_eq!(
        released.telemetry.as_ref().unwrap().battery_percentage,
        Some(80)
    );
    assert!(released.fresh_observations.is_empty());
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn mqtt_cache_multi_consumer_coordinator_keeps_resync_snapshot_readable_without_fresh_provenance()
 {
    let cache = Arc::new(MqttStatusCache::default());
    for packet in 0..(MAX_PENDING_MQTT_PACKETS_PER_DEVICE + 1) {
        let delta = data(json!({"output_power": packet}));
        let mut accumulated = delta.clone();
        accumulated.insert("battery_percentage".into(), json!(77));
        cache
            .record_event(&crate::cloud::mqtt::CloudMqttEvent::Telemetry {
                device_key: "device-1".into(),
                delta,
                accumulated,
            })
            .await;
    }
    let subscription = Arc::new(cache.subscribe());
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::MqttOnly, Duration::from_secs(70)),
        "E1500LFP",
        vec![subscription],
    )
    .unwrap();

    let resync = coordinator.poll("device-1").await;
    let telemetry = resync
        .telemetry
        .expect("resync retains latest accumulated state");
    assert_eq!(
        telemetry.raw["output_power"],
        MAX_PENDING_MQTT_PACKETS_PER_DEVICE
    );
    assert_eq!(telemetry.battery_percentage, Some(77));
    assert_eq!(
        resync.mqtt_resync,
        Some(MqttStatusResync {
            skipped_packets: 1,
            sequence: Some((MAX_PENDING_MQTT_PACKETS_PER_DEVICE + 1) as u64),
        })
    );
    assert!(resync.fresh_observations.is_empty());

    cache
        .record_event(&crate::cloud::mqtt::CloudMqttEvent::Telemetry {
            device_key: "device-1".into(),
            delta: data(json!({"output_power": 999})),
            accumulated: data(json!({"output_power": 999, "battery_percentage": 77})),
        })
        .await;
    let recovered = coordinator.poll("device-1").await;
    assert_eq!(recovered.fresh_observations.len(), 1);
    assert_eq!(
        recovered.fresh_observations[0].telemetry.raw["output_power"],
        999
    );
    assert_eq!(
        recovered.fresh_observations[0]
            .accumulated_telemetry
            .as_ref()
            .unwrap()
            .battery_percentage,
        Some(77)
    );
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test(start_paused = true)]
async fn one_shot_cutoff_drops_late_mqtt_resync_snapshot_before_coordinator_merge() {
    let cache = Arc::new(MqttStatusCache::default());
    let subscription = Arc::new(cache.subscribe());
    let cutoff_at = Instant::now();
    let cutoff_arrival_id = source_arrival_watermark();
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::MqttOnly, Duration::from_secs(70)),
        "E1500LFP",
        vec![subscription],
    )
    .unwrap();

    tokio::time::advance(Duration::from_secs(1)).await;
    for packet in 0..=(MAX_PENDING_MQTT_PACKETS_PER_DEVICE as i64) {
        let delta = data(json!({"output_power": packet, "battery_percentage": 77}));
        cache
            .record_event(&crate::cloud::mqtt::CloudMqttEvent::Telemetry {
                device_key: "LATE-RESYNC".into(),
                delta: delta.clone(),
                accumulated: delta,
            })
            .await;
    }

    let after_cutoff = coordinator
        .poll_through(
            "LATE-RESYNC",
            SourceEventCutoff {
                observed_at: cutoff_at,
                arrival_id: cutoff_arrival_id,
                wait_for_ingress: false,
            },
        )
        .await;
    assert!(
        after_cutoff.telemetry.is_none(),
        "a resync's accumulated snapshot must not bypass the event-time cutoff"
    );
    assert!(after_cutoff.fresh_observations.is_empty());
    assert!(after_cutoff.mqtt_resync.is_none());
    assert!(after_cutoff.mqtt_ingress_resync.is_none());
    assert!(after_cutoff.mqtt_gap_generation.is_none());
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test(start_paused = true)]
async fn one_shot_subscription_cutoff_keeps_eligible_packet_before_late_ingress_gap() {
    let cache = Arc::new(MqttStatusCache::default());
    let subscription = Arc::new(cache.subscribe());
    let source: Arc<dyn StatusSource> = subscription;
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::MqttOnly, Duration::from_secs(70)),
        "E1500LFP",
        vec![source],
    )
    .unwrap();
    cache
        .record_event(&crate::cloud::mqtt::CloudMqttEvent::Telemetry {
            device_key: "PRE-CUTOFF-THEN-GAP".into(),
            delta: data(json!({"battery_percentage": 20, "output_power": 10})),
            accumulated: data(json!({"battery_percentage": 20, "output_power": 10})),
        })
        .await;
    let cutoff = SourceEventCutoff {
        observed_at: Instant::now(),
        arrival_id: source_arrival_watermark(),
        wait_for_ingress: false,
    };
    tokio::time::advance(Duration::from_secs(1)).await;
    let mut late_gap = ingress_stamp_for(cutoff.arrival_id.saturating_add(1));
    late_gap.observed_at = cutoff.observed_at + Duration::from_secs(1);
    cache.mark_ingress_lag(4, late_gap).await;

    let accepted = coordinator
        .poll_through("PRE-CUTOFF-THEN-GAP", cutoff)
        .await;
    assert_eq!(
        accepted
            .telemetry
            .as_ref()
            .and_then(|telemetry| telemetry.battery_percentage),
        Some(20),
        "a post-cutoff gap must not move the per-device cursor past an eligible packet"
    );
    assert_eq!(accepted.fresh_observations.len(), 1);
    assert!(accepted.mqtt_ingress_resync.is_none());

    let later = coordinator.poll("PRE-CUTOFF-THEN-GAP").await;
    assert_eq!(
        later.mqtt_ingress_resync,
        Some(MqttIngressResync {
            generation: 1,
            skipped_events: 4,
        }),
        "the cutoff read leaves the later gap available to the next ordinary read"
    );
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test(start_paused = true)]
async fn one_shot_subscription_cutoff_advances_gap_baseline_without_replaying_pre_gap_packets() {
    let cache = Arc::new(MqttStatusCache::default());
    let subscription = Arc::new(cache.subscribe());
    let source: Arc<dyn StatusSource> = subscription;
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::MqttOnly, Duration::from_secs(70)),
        "E1500LFP",
        vec![source],
    )
    .unwrap();
    for output_power in [1, 2] {
        let delta = data(json!({"battery_percentage": 20, "output_power": output_power}));
        cache
            .record_event(&crate::cloud::mqtt::CloudMqttEvent::Telemetry {
                device_key: "GAP-CURSOR-CUTOFF".into(),
                delta: delta.clone(),
                accumulated: delta,
            })
            .await;
    }

    let cutoff = Instant::now() + Duration::from_secs(2);
    let mut gap_stamp = capture_ingress_stamp();
    gap_stamp.observed_at = Instant::now() + Duration::from_secs(1);
    let cutoff_arrival_id = gap_stamp.arrival_id;
    cache.mark_ingress_lag(1, gap_stamp).await;

    let mut late_stamp = capture_ingress_stamp();
    late_stamp.observed_at = Instant::now() + Duration::from_secs(3);
    let late_delta = data(json!({"battery_percentage": 20, "output_power": 3}));
    cache
        .record_event_with_guidance_stamp(
            &crate::cloud::mqtt::CloudMqttEvent::Telemetry {
                device_key: "GAP-CURSOR-CUTOFF".into(),
                delta: late_delta.clone(),
                accumulated: late_delta,
            },
            late_stamp,
        )
        .await;

    let cut = coordinator
        .poll_through(
            "GAP-CURSOR-CUTOFF",
            SourceEventCutoff {
                observed_at: cutoff,
                arrival_id: cutoff_arrival_id,
                wait_for_ingress: false,
            },
        )
        .await;
    assert!(cut.telemetry.is_none());
    assert!(cut.fresh_observations.is_empty());
    assert_eq!(cut.mqtt_ingress_resync.unwrap().skipped_events, 1);

    let later = coordinator.poll("GAP-CURSOR-CUTOFF").await;
    assert!(later.mqtt_ingress_resync.is_none());
    assert_eq!(
        later.fresh_observations.len(),
        1,
        "the late post-gap packet remains available without replaying sequences 1 and 2"
    );
    assert_eq!(
        later.fresh_observations[0]
            .telemetry
            .raw
            .get("output_power"),
        Some(&json!(3))
    );
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test(start_paused = true)]
async fn mqtt_cache_multi_consumer_distinct_identical_events_keep_sequence_identity() {
    let cache = Arc::new(MqttStatusCache::default());
    let delta = data(json!({"output_power": 140}));
    let accumulated = data(json!({"output_power": 140, "battery_percentage": 71}));
    for _ in 0..2 {
        cache
            .record_event(&crate::cloud::mqtt::CloudMqttEvent::Telemetry {
                device_key: "device-1".into(),
                delta: delta.clone(),
                accumulated: accumulated.clone(),
            })
            .await;
    }
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::MqttOnly, Duration::from_secs(70)),
        "E1500LFP",
        vec![Arc::new(cache.subscribe())],
    )
    .unwrap();
    let result = coordinator.poll("device-1").await;
    assert_eq!(result.fresh_observations.len(), 2);
    assert_eq!(
        result.fresh_observations[0].observed_at, result.fresh_observations[1].observed_at,
        "the events intentionally share a timestamp; cache sequence is the identity"
    );
    assert!(result.fresh_observations.iter().all(|observation| {
        observation.telemetry.raw["output_power"] == 140
            && observation
                .accumulated_telemetry
                .as_ref()
                .is_some_and(|state| state.battery_percentage == Some(71))
    }));
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn preexisting_raw_cache_packet_is_consumed_when_local_state_wins() {
    let device_key = "device-preexisting-raw-cache";
    let cache = Arc::new(MqttStatusCache::default());
    cache
        .record(
            device_key,
            data(json!({
                "battery_percentage": 10,
                "host_packet_data_jdb": {"host_packet_voltage": 48.2}
            })),
        )
        .await;
    let calls = Arc::new(Mutex::new(Vec::new()));
    let local = source(
        TransportKind::Wifi,
        [Some(telemetry(52.8, 80)), None],
        &calls,
    );
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::Automatic, Duration::from_secs(70)),
        "E1500LFP",
        vec![local, cache],
    )
    .unwrap();

    let first = coordinator.poll(device_key).await;
    assert_eq!(
        first.telemetry.as_ref().unwrap().battery_percentage,
        Some(80)
    );
    assert_eq!(
        first
            .fresh_observations
            .iter()
            .map(|observation| observation.source)
            .collect::<Vec<_>>(),
        [TransportKind::Wifi],
        "pre-coordinator MQTT state is retained for display but is not a fresh alert event"
    );

    // The raw cache is intentionally non-consuming and repeats its latest
    // packet. The coordinator must advance the skipped packet identity so an
    // empty later local poll cannot relabel it as a delayed alert-only event.
    let second = coordinator.poll(device_key).await;
    assert_eq!(
        second.telemetry.as_ref().unwrap().battery_percentage,
        Some(80)
    );
    assert!(
        second.fresh_observations.is_empty(),
        "unchanged preexisting MQTT cache state cannot become an event on the next poll"
    );
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn mqtt_cache_multi_consumer_staggered_coordinators_receive_independent_deltas() {
    let cache = Arc::new(MqttStatusCache::default());
    let host = data(json!({
        "host_packet_data_jdb": {"host_packet_electric_percentage": 60}
    }));
    cache
        .record_event(&crate::cloud::mqtt::CloudMqttEvent::Telemetry {
            device_key: "device-1".into(),
            delta: host.clone(),
            accumulated: host.clone(),
        })
        .await;
    let policy = policy(TransportMode::MqttOnly, Duration::from_secs(70));
    let first_coordinator = TransportCoordinator::new(
        policy.clone(),
        "E1500LFP",
        vec![Arc::new(cache.subscribe())],
    )
    .unwrap();
    let second_coordinator =
        TransportCoordinator::new(policy, "E1500LFP", vec![Arc::new(cache.subscribe())]).unwrap();
    let first_initial = first_coordinator.poll("device-1").await;
    assert_eq!(first_initial.fresh_observations.len(), 1);

    let power = data(json!({"output_power": 185}));
    let mut accumulated = host.clone();
    accumulated.insert("output_power".into(), json!(185));
    cache
        .record_event(&crate::cloud::mqtt::CloudMqttEvent::Telemetry {
            device_key: "device-1".into(),
            delta: power,
            accumulated,
        })
        .await;

    let first_later = first_coordinator.poll("device-1").await;
    assert_eq!(first_later.fresh_observations.len(), 1);
    let second_later = second_coordinator.poll("device-1").await;
    assert_eq!(second_later.fresh_observations.len(), 2);
    assert_eq!(
        second_later.fresh_observations[1]
            .accumulated_telemetry
            .as_ref()
            .unwrap()
            .raw["output_power"],
        185
    );
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn mqtt_cache_multi_consumer_overlapping_reads_advance_one_shared_cursor_in_order() {
    let cache = MqttStatusCache::default();
    cache
        .record_event(&crate::cloud::mqtt::CloudMqttEvent::Telemetry {
            device_key: "device-1".into(),
            delta: data(json!({"output_power": 140})),
            accumulated: data(json!({"output_power": 140})),
        })
        .await;
    let reader = Arc::new(cache.subscribe());
    let first = {
        let reader = reader.clone();
        tokio::spawn(async move { reader.read("device-1").await })
    };
    let second = {
        let reader = reader.clone();
        tokio::spawn(async move { reader.read("device-1").await })
    };
    let (first, second) = tokio::join!(first, second);
    let first = first.unwrap();
    let second = second.unwrap();
    assert_eq!(first.packets.len() + second.packets.len(), 1);
    assert!(first.resync.is_none() && second.resync.is_none());
    assert!(first.observation.is_some() && second.observation.is_some());
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn mqtt_status_cache_tracks_offline_system_errors_without_raw_messages() {
    let cache = MqttStatusCache::default();
    cache
        .record_event(&crate::cloud::mqtt::CloudMqttEvent::Disconnected {
            reason: "synthetic disconnected reason containing secret".into(),
        })
        .await;
    cache
        .record_event(&crate::cloud::mqtt::CloudMqttEvent::System {
            device_key: "device-1".into(),
            code: Some(4021),
            message: Some("device offline".into()),
            message_type: Some("BUSI-ERROR".into()),
        })
        .await;
    let snapshot = cache
        .cloud_availability()
        .snapshot("device-1")
        .await
        .unwrap();
    assert_eq!(snapshot.online, Some(false));
    assert_eq!(snapshot.mqtt_connected, Some(false));
    assert_eq!(snapshot.system_error_code, Some(4021));
    let serialized = serde_json::to_string(&snapshot).unwrap();
    assert!(!serialized.contains("device offline"));
    assert!(!serialized.contains("synthetic disconnected reason"));
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn mqtt_session_cache_ingress_lag_linearizes_subscription_and_availability() {
    let cache = Arc::new(MqttStatusCache::default());
    let device_key = "device-gap-interleaving";
    let before = json!({
        "host_packet_data_jdb": {"host_packet_electric_percentage": 60},
        "charging_pack_data_jdb": [{
            "charging_pack_status": 1,
            "charging_pack_battery": 88
        }]
    });
    cache
        .record_event(&crate::cloud::mqtt::CloudMqttEvent::Connected)
        .await;
    cache
        .record_event(&crate::cloud::mqtt::CloudMqttEvent::Online {
            device_key: device_key.into(),
            online: true,
        })
        .await;
    cache
        .record_event(&crate::cloud::mqtt::CloudMqttEvent::Telemetry {
            device_key: device_key.into(),
            delta: before.as_object().unwrap().clone(),
            accumulated: before.as_object().unwrap().clone(),
        })
        .await;

    let subscription = Arc::new(cache.subscribe());
    let mut shared = cache.state.write().await;
    let (read_started, read_started_rx) = tokio::sync::oneshot::channel();
    let reader_subscription = subscription.clone();
    let reader = tokio::spawn(async move {
        read_started.send(()).unwrap();
        reader_subscription.read(device_key).await
    });
    read_started_rx.await.unwrap();

    let availability = cache.cloud_availability();
    let (snapshot_started, snapshot_started_rx) = tokio::sync::oneshot::channel();
    let snapshot_reader = tokio::spawn(async move {
        snapshot_started.send(()).unwrap();
        availability.snapshot(device_key).await
    });
    snapshot_started_rx.await.unwrap();

    // Hold the state write guard while the subscription and availability
    // readers wait. The ingress marker/baseline, invalidated availability,
    // and first retained post-gap packet become visible together.
    let baseline_arrival_id = source_arrival_watermark();
    mark_ingress_lag_in_state(&mut shared, 3, baseline_arrival_id, Instant::now());
    let after = json!({
        "host_packet_data_jdb": {"host_packet_electric_percentage": 72},
        "charging_pack_data_jdb": [{"charging_pack_status": 4}],
        "total_output_power": 125
    });
    record_telemetry_event_in_state(
        &mut shared,
        device_key,
        json!({"total_output_power": 125})
            .as_object()
            .unwrap()
            .clone(),
        after.as_object().unwrap().clone(),
        capture_ingress_stamp(),
        None,
        &cache.ordered_shared,
    );
    assert!(!reader.is_finished());
    assert!(!snapshot_reader.is_finished());
    drop(shared);

    let read = reader.await.unwrap();
    assert_eq!(
        read.ingress_resync,
        Some(MqttIngressResync {
            generation: 1,
            skipped_events: 3,
        })
    );
    assert!(read.resync.is_none());
    assert_eq!(read.packets.len(), 1);
    assert_eq!(
        read.packets[0].values,
        json!({"total_output_power": 125})
            .as_object()
            .unwrap()
            .clone()
    );
    assert_eq!(read.packet_sequences, vec![2]);
    let accumulated = read.observation.unwrap();
    assert_eq!(
        accumulated.values["host_packet_data_jdb"]["host_packet_electric_percentage"],
        72
    );
    assert_eq!(
        accumulated.values["charging_pack_data_jdb"][0]["charging_pack_status"],
        4
    );

    let availability = snapshot_reader.await.unwrap().unwrap();
    assert_eq!(availability.online, None);
    assert_eq!(availability.mqtt_connected, None);
    assert_eq!(
        availability.mqtt_ingress_resync,
        Some(MqttIngressResync {
            generation: 1,
            skipped_events: 3,
        })
    );
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn mqtt_system_code_guidance_matches_upstream_frequency_and_redaction() {
    let cache = MqttStatusCache::default();
    let cloud = cache.cloud_availability();
    cloud.set_poll_interval(85).await;
    cloud
        .set_poll_interval_guidance_target(crate::PollIntervalGuidanceTarget::ConfigFile)
        .await;
    let code_4007 = crate::cloud::mqtt::CloudMqttEvent::System {
        device_key: "device-1".into(),
        code: Some(4007),
        message: Some("secret vendor text".into()),
        message_type: Some("BUSI-ERROR".into()),
    };
    let (_, first_4007) = cache.record_event_with_guidance(&code_4007).await;
    let (_, second_4007) = cache.record_event_with_guidance(&code_4007).await;
    assert_eq!(first_4007.len(), 1);
    assert!(second_4007.is_empty());
    assert!(first_4007[0].contains("product key"));
    assert!(first_4007[0].contains("telemetry"));
    assert!(!first_4007[0].contains("secret vendor text"));

    let code_4026 = crate::cloud::mqtt::CloudMqttEvent::System {
        device_key: "device-1".into(),
        code: Some(4026),
        message: Some("account quota exhausted; secret".into()),
        message_type: Some("BUSI-ERROR".into()),
    };
    let (_, first_4026) = cache.record_event_with_guidance(&code_4026).await;
    let (_, second_4026) = cache.record_event_with_guidance(&code_4026).await;
    assert_eq!(first_4026.len(), 2);
    assert_eq!(second_4026.len(), 1);
    assert!(first_4026[0].contains("4026"));
    assert!(first_4026[1].contains("Current poll interval=85s"));
    assert!(first_4026[1].contains("at least 70s"));
    assert!(first_4026[1].contains("CLI `poll_interval` in config.yaml"));
    assert!(first_4026[1].contains("00:00 UTC"));
    assert!(second_4026[0].contains("rate limit"));
    assert!(!first_4026.iter().any(|line| line.contains("secret")));
    assert!(!second_4026.iter().any(|line| line.contains("secret")));
    assert_eq!(
        cache
            .cloud_availability()
            .snapshot("device-1")
            .await
            .unwrap()
            .system_error_code,
        Some(4026)
    );
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn mqtt_quota_guidance_uses_supervisor_setting_without_inventing_poll_context() {
    let cache = MqttStatusCache::default();
    let availability = cache.cloud_availability();
    availability
        .set_poll_interval_guidance_target(
            crate::PollIntervalGuidanceTarget::HomeAssistantSupervisor,
        )
        .await;
    let event = crate::cloud::mqtt::CloudMqttEvent::System {
        device_key: "device-1".into(),
        code: Some(4026),
        message: Some("sensitive vendor message".into()),
        message_type: Some("BUSI-ERROR".into()),
    };
    let (_, guidance) = cache.record_event_with_guidance(&event).await;
    assert_eq!(guidance.len(), 2);
    assert!(guidance[1].contains("Current poll interval is not available"));
    assert!(guidance[1].contains("Home Assistant app's `Poll interval` option in Supervisor"));
    assert!(!guidance[1].contains("70s;"));
    assert!(
        !guidance
            .iter()
            .any(|line| line.contains("sensitive vendor message"))
    );
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn mqtt_guidance_names_the_effective_cli_override_and_addon_device_options() {
    let event = crate::cloud::mqtt::CloudMqttEvent::System {
        device_key: "device-1".into(),
        code: Some(4007),
        message: Some("private vendor message".into()),
        message_type: Some("BUSI-ERROR".into()),
    };

    let cli_cache = MqttStatusCache::default();
    let cli_availability = cli_cache.cloud_availability();
    cli_availability.set_poll_interval(35).await;
    cli_availability
        .set_poll_interval_guidance_target(crate::PollIntervalGuidanceTarget::TuiRefreshOverride)
        .await;
    let (_, cli_4007) = cli_cache.record_event_with_guidance(&event).await;
    assert!(cli_4007[0].contains("pecron diagnose --verbose"));
    assert!(!cli_4007[0].contains("private vendor message"));
    let quota = crate::cloud::mqtt::CloudMqttEvent::System {
        device_key: "device-1".into(),
        code: Some(4026),
        message: Some("private vendor message".into()),
        message_type: Some("BUSI-ERROR".into()),
    };
    let (_, cli_4026) = cli_cache.record_event_with_guidance(&quota).await;
    assert!(cli_4026[1].contains("Current poll interval=35s"));
    assert!(cli_4026[1].contains("increase or remove the active `--refresh-seconds` override"));

    let addon_cache = MqttStatusCache::default();
    addon_cache
        .cloud_availability()
        .set_poll_interval_guidance_target(
            crate::PollIntervalGuidanceTarget::HomeAssistantSupervisor,
        )
        .await;
    let (_, addon_4007) = addon_cache.record_event_with_guidance(&event).await;
    assert!(addon_4007[0].contains("Pecron stations options in Home Assistant Supervisor"));
    assert!(addon_4007[0].contains("standalone CLI is installed"));
    assert!(!addon_4007[0].contains("private vendor message"));
}

#[tokio::test]
async fn offline_cloud_state_does_not_override_local_source_or_quality() {
    let cache = Arc::new(CloudAvailabilityCache::default());
    cache.record_account_status("device-1", false).await;
    cache.record_rest_status("device-1", Some(false)).await;
    let calls = Arc::new(Mutex::new(Vec::new()));
    let coordinator = TransportCoordinator::new(
        policy(TransportMode::Automatic, Duration::from_secs(70)),
        "E1500",
        vec![source(
            TransportKind::Wifi,
            [Some(telemetry(52.0, 75))],
            &calls,
        )],
    )
    .unwrap()
    .with_cloud_availability(cache);

    let result = coordinator.poll("device-1").await;
    assert_eq!(result.primary_source, Some(TransportKind::Wifi));
    assert_eq!(result.quality, Some(TelemetryQuality::Telemetry));
    assert_eq!(result.cloud_availability.unwrap().online, Some(false));
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn managed_mqtt_cursor_orders_equal_timestamp_events_by_callback_arrival() {
    let cache = MqttStatusCache::default();
    let cursor = cache.subscribe_ordered();
    let event = |device_key: &str, power: i64| {
        let delta = serde_json::json!({"total_output_power": power})
            .as_object()
            .cloned()
            .unwrap();
        crate::cloud::mqtt::CloudMqttEvent::Telemetry {
            device_key: device_key.into(),
            delta: delta.clone(),
            accumulated: delta,
        }
    };

    // The configured device order is intentionally B then A, but callback
    // arrival is A then B and both events share the same wall-clock time.
    cache
        .record_event_at(&event("A", 101), 1_700_000_000_000)
        .await;
    cache
        .record_event_at(&event("B", 202), 1_700_000_000_000)
        .await;
    let read = cursor.read().await;
    assert_eq!(
        read.packets
            .iter()
            .map(|packet| packet.device_key.as_str())
            .collect::<Vec<_>>(),
        vec!["A", "B"]
    );
    assert_eq!(
        read.packets
            .iter()
            .map(|packet| packet.observed_at_unix_ms)
            .collect::<Vec<_>>(),
        vec![1_700_000_000_000, 1_700_000_000_000]
    );
    assert!(cursor.read().await.packets.is_empty());

    // The monitor's per-device cursors remain independent and still see both
    // packets after managed rules consume their ordered copy.
    let monitor_a = cache.subscribe();
    let monitor_b = cache.subscribe();
    assert_eq!(monitor_a.read("A").await.packets.len(), 1);
    assert_eq!(monitor_b.read("B").await.packets.len(), 1);
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn managed_mqtt_cursor_keeps_pre_cut_packets_before_a_later_ingress_gap() {
    let cache = MqttStatusCache::default();
    let cursor = cache.subscribe_ordered();
    let delta = data(json!({"total_output_power": 101}));
    cache
        .record_event(&crate::cloud::mqtt::CloudMqttEvent::Telemetry {
            device_key: "A".into(),
            delta: delta.clone(),
            accumulated: delta,
        })
        .await;
    let packet_cutoff = cache
        .state
        .read()
        .await
        .ordered
        .back()
        .unwrap()
        .global_arrival_id;
    let later_gap_boundary = packet_cutoff.saturating_add(3);
    cache
        .mark_ingress_lag(2, ingress_stamp_for(later_gap_boundary))
        .await;

    // A gap whose first-retained boundary is after this monitor snapshot must
    // not filter an accepted packet already present in the snapshot's cut.
    let before_gap = cursor.read_through(packet_cutoff).await;
    assert_eq!(before_gap.packets.len(), 1);
    assert_eq!(before_gap.packets[0].device_key, "A");
    assert!(before_gap.ingress_resync.is_none());

    let at_gap = cursor.read_through(later_gap_boundary).await;
    assert!(at_gap.packets.is_empty());
    assert_eq!(at_gap.ingress_resync.unwrap().skipped_events, 2);
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn managed_mqtt_cursor_counts_only_evicted_packets_in_the_snapshot_cut() {
    let cache = MqttStatusCache::default();
    let cursor = cache.subscribe_ordered();
    let event = |power: i64| {
        let delta = serde_json::json!({"total_output_power": power})
            .as_object()
            .cloned()
            .unwrap();
        crate::cloud::mqtt::CloudMqttEvent::Telemetry {
            device_key: "A".into(),
            delta: delta.clone(),
            accumulated: delta,
        }
    };

    cache.record_event(&event(1)).await;
    assert_eq!(cursor.read().await.packets.len(), 1);
    let earlier_local_cut = crate::transport::selection::capture_ingress_stamp().arrival_id;

    // This is the only unread packet that will be evicted. Intervening local
    // arrivals make global-ID subtraction an invalid MQTT packet count.
    cache.record_event(&event(2)).await;
    for power in 3..=4_098 {
        cache.record_event(&event(power)).await;
    }

    let earlier_cut = cursor.read_through(earlier_local_cut).await;
    assert!(earlier_cut.packets.is_empty());
    assert!(earlier_cut.resync.is_none());

    let current_cut = cursor.read().await;
    assert_eq!(current_cut.resync.unwrap().skipped_packets, 1);
    assert_eq!(current_cut.packets.len(), 4_096);
    assert_eq!(current_cut.packets.first().unwrap().sequence, 3);
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn managed_mqtt_cursor_preserves_multiple_gap_markers_and_packets_across_cuts() {
    let cache = MqttStatusCache::default();
    let first_cursor = cache.subscribe_ordered();
    let second_cursor = cache.subscribe_ordered();
    let event = |power: i64| {
        let delta = json!({"total_output_power": power})
            .as_object()
            .unwrap()
            .clone();
        let accumulated = json!({
            "battery_percentage": 10,
            "total_output_power": power
        })
        .as_object()
        .unwrap()
        .clone();
        crate::cloud::mqtt::CloudMqttEvent::Telemetry {
            device_key: "D".into(),
            delta,
            accumulated,
        }
    };

    cache.record_event(&event(10)).await;
    let first_gap_id = capture_ingress_stamp().arrival_id;
    cache
        .mark_ingress_lag(1, ingress_stamp_for(first_gap_id))
        .await;
    cache.record_event(&event(12)).await;
    let second_packet_cutoff = cache
        .state
        .read()
        .await
        .ordered
        .back()
        .unwrap()
        .global_arrival_id;
    let second_gap_id = capture_ingress_stamp().arrival_id;
    cache
        .mark_ingress_lag(2, ingress_stamp_for(second_gap_id))
        .await;
    cache.record_event(&event(14)).await;
    let final_cutoff = cache
        .state
        .read()
        .await
        .ordered
        .back()
        .unwrap()
        .global_arrival_id;

    let first_read = first_cursor.read_through(second_packet_cutoff).await;
    assert_eq!(
        first_read
            .packets
            .iter()
            .map(|packet| packet.observation.values["total_output_power"].clone())
            .collect::<Vec<_>>(),
        vec![json!(10), json!(12)]
    );
    assert_eq!(first_read.ingress_gaps.len(), 1);
    assert_eq!(first_read.ingress_gaps[0].arrival_id, first_gap_id);
    assert_eq!(first_read.ingress_gaps[0].resync.generation, 1);
    assert_eq!(
        first_read.latest_by_device["D"].values["total_output_power"],
        json!(12)
    );

    // A second independent cursor gets the same accepted callbacks and gap;
    // one subscriber cannot prune another subscriber's marker.
    let second_read = second_cursor.read_through(second_packet_cutoff).await;
    assert_eq!(second_read.packets.len(), 2);
    assert_eq!(second_read.ingress_gaps.len(), 1);
    assert_eq!(second_read.ingress_gaps[0].arrival_id, first_gap_id);

    let later = first_cursor.read_through(final_cutoff).await;
    assert_eq!(later.packets.len(), 1);
    assert_eq!(
        later.packets[0].observation.values["total_output_power"],
        json!(14)
    );
    assert_eq!(later.ingress_gaps.len(), 1);
    assert_eq!(later.ingress_gaps[0].arrival_id, second_gap_id);
    assert_eq!(later.ingress_gaps[0].resync.generation, 2);
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn managed_mqtt_late_cursor_gets_bootstrap_gap_before_retained_delta() {
    let cache = MqttStatusCache::default();
    for power in 1..=4_097 {
        let delta = json!({"total_output_power": power})
            .as_object()
            .unwrap()
            .clone();
        let accumulated = json!({
            "battery_percentage": 10,
            "total_output_power": power
        })
        .as_object()
        .unwrap()
        .clone();
        cache
            .record_event(&crate::cloud::mqtt::CloudMqttEvent::Telemetry {
                device_key: "D".into(),
                delta,
                accumulated,
            })
            .await;
    }

    let cursor = cache.subscribe_ordered();
    let read = cursor.read().await;
    assert_eq!(read.resync.unwrap().skipped_packets, 1);
    assert_eq!(read.history_gaps.len(), 1);
    assert_eq!(read.history_gaps[0].arrival_id, read.packets[0].arrival_id);
    assert_eq!(read.packets.len(), 4_096);
    assert_eq!(
        read.packets[0].accumulated.values["battery_percentage"],
        json!(10)
    );
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn managed_mqtt_cursor_latest_snapshot_respects_arrival_cutoff() {
    let cache = MqttStatusCache::default();
    let cursor = cache.subscribe_ordered();
    let event = |power: i64| {
        let delta = json!({"total_output_power": power})
            .as_object()
            .unwrap()
            .clone();
        crate::cloud::mqtt::CloudMqttEvent::Telemetry {
            device_key: "D".into(),
            delta: delta.clone(),
            accumulated: delta,
        }
    };
    cache.record_event(&event(1)).await;
    let cutoff = cache
        .state
        .read()
        .await
        .ordered
        .back()
        .unwrap()
        .global_arrival_id;
    cache.record_event(&event(2)).await;

    let read = cursor.read_through(cutoff).await;
    assert_eq!(read.packets.len(), 1);
    assert_eq!(
        read.latest_by_device["D"].values["total_output_power"],
        json!(1)
    );
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn managed_mqtt_latest_snapshot_keeps_quiet_device_outside_retained_global_history() {
    let cache = MqttStatusCache::default();
    let cursor = cache.subscribe_ordered();
    let record = |device_key: &str, power: i64| {
        let delta = json!({"total_output_power": power})
            .as_object()
            .unwrap()
            .clone();
        let accumulated = delta.clone();
        crate::cloud::mqtt::CloudMqttEvent::Telemetry {
            device_key: device_key.into(),
            delta,
            accumulated,
        }
    };

    cache.record_event(&record("B", 777)).await;
    for power in 0..4_096 {
        cache.record_event(&record("A", power)).await;
    }

    let read = cursor.read().await;
    assert!(read.resync.is_some());
    assert_eq!(
        read.latest_by_device["B"].values["total_output_power"],
        json!(777)
    );
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn managed_mqtt_eviction_metadata_is_bounded_for_a_stalled_cursor() {
    let cache = MqttStatusCache::default();
    let slow = cache.subscribe_ordered();
    let fast = cache.subscribe_ordered();
    let record = |power: i64| {
        let values = json!({"total_output_power": power})
            .as_object()
            .unwrap()
            .clone();
        crate::cloud::mqtt::CloudMqttEvent::Telemetry {
            device_key: "D".into(),
            delta: values.clone(),
            accumulated: values,
        }
    };

    for power in 0..(MAX_ORDERED_MQTT_PACKETS as i64 * 2) {
        cache.record_event(&record(power)).await;
    }
    let fast_catchup = fast.read().await;
    assert_eq!(fast_catchup.packets.len(), MAX_ORDERED_MQTT_PACKETS);
    assert_eq!(fast_catchup.history_gaps.len(), MAX_ORDERED_MQTT_PACKETS);

    cache
        .record_event(&record((MAX_ORDERED_MQTT_PACKETS * 2) as i64))
        .await;
    {
        let state = cache.state.read().await;
        assert_eq!(
            state.ordered_evicted.len(),
            MAX_ORDERED_EVICTION_METADATA,
            "precise eviction history must remain capped"
        );
    }
    let compacted = slow
        .published_cursor
        .compacted_history_gap
        .lock()
        .unwrap()
        .expect("stalled cursor receives a compacted gap marker");
    assert_eq!(compacted.gap.resync.skipped_packets, 1);

    let fast_next = fast.read().await;
    assert!(fast_next.history_gaps.is_empty());
    assert_eq!(fast_next.packets.len(), 1);

    let slow_catchup = slow.read().await;
    assert_eq!(
        slow_catchup.history_gaps.len(),
        MAX_ORDERED_EVICTION_METADATA + 1
    );
    assert_eq!(
        slow_catchup.resync.unwrap().skipped_packets,
        (MAX_ORDERED_EVICTION_METADATA + 1) as u64
    );
    assert!(
        slow_catchup.history_gaps[0].arrival_id < slow_catchup.packets[0].arrival_id,
        "the compacted loss marker must precede retained deltas"
    );

    drop(slow);
    drop(fast);
    cache
        .record_event(&record((MAX_ORDERED_MQTT_PACKETS * 2 + 1) as i64))
        .await;
    assert!(cache.state.read().await.ordered_evicted.is_empty());
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn managed_mqtt_ordered_history_metadata_sparse_cut_counts_only_real_evictions() {
    let cache = MqttStatusCache::default();
    let cursor = cache.subscribe_ordered();
    let record = |power: i64| {
        let values = json!({"total_output_power": power})
            .as_object()
            .unwrap()
            .clone();
        crate::cloud::mqtt::CloudMqttEvent::Telemetry {
            device_key: "D".into(),
            delta: values.clone(),
            accumulated: values,
        }
    };

    // Make the two earliest MQTT callbacks sparse in the process-wide arrival
    // sequence. IDs 2..12 stand for local/REST events that are not in the MQTT
    // ordered cache. The compacted prefix retains only its first/end IDs and
    // aggregate count, so intermediate snapshot cuts must not invent losses.
    for index in 0..(MAX_ORDERED_MQTT_PACKETS * 2 + 2) {
        let arrival_id = match index {
            0 => 1,
            1 => 13,
            _ => index as u64 + 12,
        };
        cache
            .record_event_with_stamp(
                &record(index as i64),
                IngressStamp {
                    observed_at: Instant::now(),
                    unix_nanos: index as u64,
                    local_time: "00:00".into(),
                    arrival_id,
                },
            )
            .await;
    }

    let first = cursor.read_through(1).await;
    assert_eq!(first.history_gaps.len(), 1);
    assert_eq!(first.history_gaps[0].arrival_id, 1);
    assert_eq!(first.resync.unwrap().skipped_packets, 1);

    for cutoff in 2..=12 {
        let intermediate = cursor.read_through(cutoff).await;
        assert!(
            intermediate.history_gaps.is_empty(),
            "non-MQTT arrival IDs must not add skipped MQTT packets at cut {cutoff}"
        );
        assert!(intermediate.resync.is_none());
    }

    let final_compacted_arrival = 13;
    let before_final = cursor.read_through(final_compacted_arrival - 1).await;
    assert!(before_final.history_gaps.is_empty());
    let final_gap = cursor.read_through(final_compacted_arrival).await;
    assert_eq!(final_gap.history_gaps.len(), 1);
    assert_eq!(
        final_gap.history_gaps[0].arrival_id,
        final_compacted_arrival
    );
    assert_eq!(final_gap.resync.unwrap().skipped_packets, 1);
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn managed_mqtt_dropped_unread_cursor_releases_eviction_metadata() {
    let cache = MqttStatusCache::default();
    let stalled = cache.subscribe_ordered();
    let record = |power: i64| {
        let values = json!({"total_output_power": power})
            .as_object()
            .unwrap()
            .clone();
        crate::cloud::mqtt::CloudMqttEvent::Telemetry {
            device_key: "D".into(),
            delta: values.clone(),
            accumulated: values,
        }
    };

    for power in 0..(MAX_ORDERED_MQTT_PACKETS * 2 + 2) {
        cache.record_event(&record(power as i64)).await;
    }
    assert_eq!(
        cache.state.read().await.ordered_evicted.len(),
        MAX_ORDERED_EVICTION_METADATA
    );
    assert!(
        stalled
            .published_cursor
            .compacted_history_gap
            .lock()
            .unwrap()
            .is_some()
    );

    drop(stalled);
    cache
        .record_event(&record((MAX_ORDERED_MQTT_PACKETS * 2) as i64))
        .await;
    assert!(
        cache.state.read().await.ordered_evicted.is_empty(),
        "trimming after the final cursor drops must reclaim precise eviction records"
    );
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test(start_paused = true)]
async fn managed_mqtt_cursor_bounds_wait_for_an_unprocessed_snapshot_cut() {
    let cache = MqttStatusCache::default();
    cache.attach_published_arrival(
        Arc::new(AtomicU64::new(10)),
        Arc::new(std::sync::Mutex::new(VecDeque::from([5]))),
        Arc::new(AtomicU64::new(0)),
    );
    let cursor = cache.subscribe_ordered();

    let read = cursor.read_through(5).await;
    assert_eq!(read.processing_gap, Some(5));
    assert!(read.packets.is_empty());
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn managed_mqtt_cursor_does_not_wait_for_a_published_callback_after_cutoff() {
    let cache = MqttStatusCache::default();
    cache.processed_arrival.send_replace(1);
    cache.attach_published_arrival(
        Arc::new(AtomicU64::new(3)),
        Arc::new(std::sync::Mutex::new(VecDeque::from([3]))),
        Arc::new(AtomicU64::new(0)),
    );
    let cursor = cache.subscribe_ordered();

    let read = cursor.read_through(2).await;
    assert_eq!(read.processing_gap, None);
    assert!(read.packets.is_empty());
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn managed_mqtt_cursor_does_not_wait_for_pruned_future_publications() {
    let cache = MqttStatusCache::default();
    cache.processed_arrival.send_replace(1);
    cache.attach_published_arrival(
        Arc::new(AtomicU64::new(300)),
        Arc::new(std::sync::Mutex::new(VecDeque::from([258, 259, 300]))),
        Arc::new(AtomicU64::new(257)),
    );
    let cursor = cache.subscribe_ordered();

    let read = cursor.read_through(5).await;
    assert_eq!(read.processing_gap, Some(5));
    assert!(read.packets.is_empty());
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test(start_paused = true)]
async fn managed_mqtt_cursor_suppresses_a_callback_that_arrives_after_timeout() {
    let cache = MqttStatusCache::default();
    cache.attach_published_arrival(
        Arc::new(AtomicU64::new(5)),
        Arc::new(std::sync::Mutex::new(VecDeque::from([5]))),
        Arc::new(AtomicU64::new(0)),
    );
    let cursor = cache.subscribe_ordered();
    let timed_out = cursor.read_through(5).await;
    assert_eq!(timed_out.processing_gap, Some(5));
    let following_local_cut = cursor.read_through(6).await;
    assert_eq!(following_local_cut.processing_gap, None);

    let event = crate::cloud::mqtt::CloudMqttEvent::Telemetry {
        device_key: "D".into(),
        delta: json!({"total_output_power": 1})
            .as_object()
            .unwrap()
            .clone(),
        accumulated: json!({"total_output_power": 1})
            .as_object()
            .unwrap()
            .clone(),
    };
    cache
        .record_event_with_stamp(
            &event,
            IngressStamp {
                observed_at: Instant::now(),
                unix_nanos: 1,
                local_time: "00:00".into(),
                arrival_id: 5,
            },
        )
        .await;
    let abandoned = cursor.read_through(5).await;
    assert!(abandoned.packets.is_empty());
    assert!(abandoned.latest_by_device.is_empty());

    let next_event = crate::cloud::mqtt::CloudMqttEvent::Telemetry {
        device_key: "D".into(),
        delta: json!({"total_output_power": 2})
            .as_object()
            .unwrap()
            .clone(),
        accumulated: json!({"total_output_power": 2})
            .as_object()
            .unwrap()
            .clone(),
    };
    cache
        .record_event_with_stamp(
            &next_event,
            IngressStamp {
                observed_at: Instant::now(),
                unix_nanos: 2,
                local_time: "00:00".into(),
                arrival_id: 6,
            },
        )
        .await;
    let next = cursor.read_through(6).await;
    assert_eq!(next.packets.len(), 1);
    assert_eq!(next.packets[0].arrival_id, 6);
    assert_eq!(
        next.latest_by_device["D"].values["total_output_power"],
        json!(2)
    );
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test(start_paused = true)]
async fn managed_mqtt_startup_timeout_does_not_abandon_later_callbacks() {
    let cache = MqttStatusCache::default();
    let pending = capture_ingress_stamp();
    cache.attach_published_arrival(
        Arc::new(AtomicU64::new(pending.arrival_id)),
        Arc::new(std::sync::Mutex::new(VecDeque::from([pending.arrival_id]))),
        Arc::new(AtomicU64::new(0)),
    );
    let cursor = cache.subscribe_ordered();
    let startup = cursor.read().await;
    let startup_gap = startup
        .processing_gap
        .expect("an unresolved startup callback should leave a provenance gap");
    assert!(startup_gap >= pending.arrival_id);

    let later = capture_ingress_stamp();
    let later_arrival_id = later.arrival_id;
    assert!(later_arrival_id > startup_gap);
    let later_arrival_id = later.arrival_id;
    let event = crate::cloud::mqtt::CloudMqttEvent::Telemetry {
        device_key: "D".into(),
        delta: json!({"total_output_power": 9})
            .as_object()
            .unwrap()
            .clone(),
        accumulated: json!({"total_output_power": 9})
            .as_object()
            .unwrap()
            .clone(),
    };
    cache.record_event_with_stamp(&event, later).await;

    let recovered = cursor.read().await;
    assert_eq!(recovered.packets.len(), 1);
    assert_eq!(recovered.packets[0].arrival_id, later_arrival_id);
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn cloud_mqtt_cache_pump_keeps_ingesting_when_guidance_receiver_is_closed() {
    let cache = Arc::new(MqttStatusCache::default());
    cache
        .cloud_availability()
        .set_poll_interval_guidance_target(crate::PollIntervalGuidanceTarget::ConfigFile)
        .await;
    let (events, receiver) = tokio::sync::broadcast::channel(8);
    let (shutdown, shutdown_receiver) = tokio::sync::watch::channel(false);
    let (guidance, guidance_receiver) = tokio::sync::mpsc::unbounded_channel();
    drop(guidance_receiver);
    let pump = tokio::spawn(Arc::clone(&cache).run_cloud_mqtt_arrivals(
        receiver,
        shutdown_receiver,
        guidance,
    ));

    let system_stamp = capture_ingress_stamp();
    events
        .send(crate::cloud::mqtt::CloudMqttIngressEvent {
            event: crate::cloud::mqtt::CloudMqttEvent::System {
                device_key: "D".into(),
                code: Some(4007),
                message: Some("guidance channel regression".into()),
                message_type: Some("BUSI-ERROR".into()),
            },
            observed_at: system_stamp.observed_at,
            observed_at_unix_nanos: system_stamp.unix_nanos,
            observed_at_unix_ms: system_stamp.unix_nanos / 1_000_000,
            local_time: system_stamp.local_time,
            arrival_id: system_stamp.arrival_id,
            mqtt_field_versions: std::collections::HashMap::new(),
        })
        .unwrap();
    let telemetry_stamp = capture_ingress_stamp();
    events
        .send(crate::cloud::mqtt::CloudMqttIngressEvent {
            event: crate::cloud::mqtt::CloudMqttEvent::Telemetry {
                device_key: "D".into(),
                delta: json!({"total_output_power": 7})
                    .as_object()
                    .unwrap()
                    .clone(),
                accumulated: json!({"total_output_power": 7})
                    .as_object()
                    .unwrap()
                    .clone(),
            },
            observed_at: telemetry_stamp.observed_at,
            observed_at_unix_nanos: telemetry_stamp.unix_nanos,
            observed_at_unix_ms: telemetry_stamp.unix_nanos / 1_000_000,
            local_time: telemetry_stamp.local_time,
            arrival_id: telemetry_stamp.arrival_id,
            mqtt_field_versions: std::collections::HashMap::new(),
        })
        .unwrap();

    let status = tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if let Some(status) = cache.read_status("D").await.unwrap() {
                break status;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("closed guidance channel must not stop MQTT ingestion");
    assert_eq!(status.values["total_output_power"], json!(7));

    shutdown.send(true).unwrap();
    pump.await.unwrap();
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn cloud_mqtt_broadcast_lag_preserves_session_field_source_stamps() {
    use serde_json::Value;

    fn ingress(
        stamp: IngressStamp,
        delta: Value,
        accumulated: Value,
        mqtt_field_versions: HashMap<String, MqttFieldVersion>,
    ) -> crate::cloud::mqtt::CloudMqttIngressEvent {
        crate::cloud::mqtt::CloudMqttIngressEvent {
            event: crate::cloud::mqtt::CloudMqttEvent::Telemetry {
                device_key: "D".into(),
                delta: delta.as_object().unwrap().clone(),
                accumulated: accumulated.as_object().unwrap().clone(),
            },
            observed_at: stamp.observed_at,
            observed_at_unix_nanos: stamp.unix_nanos,
            observed_at_unix_ms: stamp.unix_nanos / 1_000_000,
            local_time: stamp.local_time,
            arrival_id: stamp.arrival_id,
            mqtt_field_versions,
        }
    }

    async fn wait_for_arrival(cache: &MqttStatusCache, arrival_id: u64) -> SourceObservation {
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if let Some(observation) = cache.read_status("D").await.unwrap() {
                    if observation.arrival_id == arrival_id {
                        return observation;
                    }
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the MQTT event pump should process the retained callback")
    }

    let cache = Arc::new(MqttStatusCache::default());
    let (events, receiver) = tokio::sync::broadcast::channel(1);
    let (shutdown, shutdown_receiver) = tokio::sync::watch::channel(false);
    let (guidance, _guidance_receiver) = tokio::sync::mpsc::unbounded_channel();
    let pump = tokio::spawn(Arc::clone(&cache).run_cloud_mqtt_arrivals(
        receiver,
        shutdown_receiver,
        guidance,
    ));

    let first_stamp = capture_ingress_stamp();
    let first = ingress(
        first_stamp.clone(),
        json!({
            "battery_percentage": 10,
            "host_packet_data_jdb": {"host_packet_voltage": 48.2}
        }),
        json!({
            "battery_percentage": 10,
            "host_packet_data_jdb": {"host_packet_voltage": 48.2}
        }),
        HashMap::from([
            (
                "/battery_percentage".into(),
                MqttFieldVersion {
                    observed_at_unix_nanos: first_stamp.unix_nanos,
                    arrival_id: first_stamp.arrival_id,
                },
            ),
            (
                "/host_packet_data_jdb/host_packet_voltage".into(),
                MqttFieldVersion {
                    observed_at_unix_nanos: first_stamp.unix_nanos,
                    arrival_id: first_stamp.arrival_id,
                },
            ),
        ]),
    );
    events.send(first).unwrap();
    wait_for_arrival(&cache, first_stamp.arrival_id).await;

    // The SOC update is decoded and stamped by the session but lost by this
    // bounded receiver. The later power callback carries the accumulated SOC
    // together with its original callback stamp.
    let missed_soc_stamp = capture_ingress_stamp();
    let power_stamp = capture_ingress_stamp();
    events
        .send(ingress(
            missed_soc_stamp.clone(),
            json!({"battery_percentage": 80}),
            json!({
                "battery_percentage": 80,
                "host_packet_data_jdb": {"host_packet_voltage": 48.2}
            }),
            HashMap::from([
                (
                    "/battery_percentage".into(),
                    MqttFieldVersion {
                        observed_at_unix_nanos: missed_soc_stamp.unix_nanos,
                        arrival_id: missed_soc_stamp.arrival_id,
                    },
                ),
                (
                    "/host_packet_data_jdb/host_packet_voltage".into(),
                    MqttFieldVersion {
                        observed_at_unix_nanos: first_stamp.unix_nanos,
                        arrival_id: first_stamp.arrival_id,
                    },
                ),
            ]),
        ))
        .unwrap();
    events
        .send(ingress(
            power_stamp.clone(),
            json!({"total_output_power": 9}),
            json!({
                "battery_percentage": 80,
                "host_packet_data_jdb": {"host_packet_voltage": 48.2},
                "total_output_power": 9
            }),
            HashMap::from([
                (
                    "/battery_percentage".into(),
                    MqttFieldVersion {
                        observed_at_unix_nanos: missed_soc_stamp.unix_nanos,
                        arrival_id: missed_soc_stamp.arrival_id,
                    },
                ),
                (
                    "/host_packet_data_jdb/host_packet_voltage".into(),
                    MqttFieldVersion {
                        observed_at_unix_nanos: first_stamp.unix_nanos,
                        arrival_id: first_stamp.arrival_id,
                    },
                ),
                (
                    "/total_output_power".into(),
                    MqttFieldVersion {
                        observed_at_unix_nanos: power_stamp.unix_nanos,
                        arrival_id: power_stamp.arrival_id,
                    },
                ),
            ]),
        ))
        .unwrap();

    let recovered = wait_for_arrival(&cache, power_stamp.arrival_id).await;
    assert_eq!(recovered.values["battery_percentage"], json!(80));
    assert_eq!(
        recovered.mqtt_field_versions["/battery_percentage"].arrival_id,
        missed_soc_stamp.arrival_id
    );
    assert_eq!(
        recovered.mqtt_field_versions["/total_output_power"].arrival_id,
        power_stamp.arrival_id
    );
    assert_eq!(
        cache
            .cloud_availability()
            .mqtt_ingress_resync()
            .await
            .expect("lagged callbacks should leave a resync marker")
            .skipped_events,
        1
    );

    shutdown.send(true).unwrap();
    pump.await.unwrap();
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn mqtt_cache_current_ingress_preserves_local_event_order() {
    let cache = MqttStatusCache::default();
    let event = |device_key: &str| {
        let values = json!({"battery_percentage": 10})
            .as_object()
            .unwrap()
            .clone();
        crate::CloudMqttEvent::Telemetry {
            device_key: device_key.to_owned(),
            delta: values.clone(),
            accumulated: values,
        }
    };
    let status = cache.subscribe();
    let prior = SourceObservation::now(Map::new());
    assert!(cache.record_event(&event("current")).await);
    assert!(cache.record_event_with_guidance(&event("guidance")).await.0);
    for key in ["current", "guidance"] {
        let mqtt = status.read(key).await.observation.unwrap();
        assert!(
            (mqtt.observed_at_unix_nanos, mqtt.arrival_id)
                > (prior.observed_at_unix_nanos, prior.arrival_id),
            "an MQTT event recorded after a local reading must have a later ingress order"
        );
    }
    assert!(
        cache
            .record_event_at(&event("historical"), 1_700_000_000_123)
            .await
    );
    let provided = status.read("historical").await.observation.unwrap();
    assert_eq!(provided.observed_at_unix_nanos, 1_700_000_000_123_000_000);
}
