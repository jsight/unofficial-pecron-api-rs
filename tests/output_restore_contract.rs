use std::{
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::sync::watch;
use unofficial_pecron_api_rs::{
    ControlAlias, OutputSnapshot, OutputStateStore, PecronError, RestoreActionExecutor,
    RestoreManager, RestoreOutcome, RestoreOutputsConfig, Result,
};

static NEXT_PATH: AtomicU64 = AtomicU64::new(0);

#[cfg(feature = "cloud-mqtt")]
mod managed_runtime {
    use super::*;
    use tokio::{sync::mpsc, time::timeout};
    use unofficial_pecron_api_rs::{
        BackendWrite, CloudMqttConfig, CloudMqttSession, ControlBackend, ControlRouter,
        ControlVerification, Device, Monitor, MonitorDevice, MonitorPolicy, MqttConnection,
        MqttConnectionEvent, MqttConnector, MqttDevice, MqttStatusCache, PropertyValue, Region,
        RoutedRuleExecutor, SourceObservation, StatusSource, TransportCoordinator, TransportKind,
        TransportMode, TransportPolicy, TslProperty, default_control_tsl,
        restore::ManagedOutputRestore,
    };

    struct LocalHealthy(Mutex<Option<tokio::sync::oneshot::Sender<()>>>);

    #[async_trait]
    impl StatusSource for LocalHealthy {
        fn kind(&self) -> TransportKind {
            TransportKind::Wifi
        }

        async fn read_status(&self, _: &str) -> Result<Option<SourceObservation>> {
            let values =
                json!({"battery_percentage": 80, "ac_switch_hm": true, "dc_switch_hm": false});
            let observation = SourceObservation::now(values.as_object().unwrap().clone());
            if let Some(ready) = self.0.lock().unwrap().take() {
                let _ = ready.send(());
            }
            Ok(Some(observation))
        }
    }

    struct StalledPeer(Arc<tokio::sync::Notify>);

    #[async_trait]
    impl StatusSource for StalledPeer {
        fn kind(&self) -> TransportKind {
            TransportKind::Wifi
        }
        async fn read_status(&self, _: &str) -> Result<Option<SourceObservation>> {
            self.0.notified().await;
            Ok(None)
        }
    }

    struct Switches {
        changed: mpsc::UnboundedSender<(String, PropertyValue)>,
        ac: std::sync::atomic::AtomicBool,
        observation_only: bool,
    }

    #[async_trait]
    impl ControlBackend for Switches {
        fn kind(&self) -> TransportKind {
            if self.observation_only {
                TransportKind::CloudMqtt
            } else {
                TransportKind::Wifi
            }
        }

        fn supports(&self, _: &Device, _: &TslProperty, _: &PropertyValue) -> bool {
            true
        }

        async fn write(
            &self,
            _: &Device,
            property: &TslProperty,
            value: &PropertyValue,
            _: bool,
        ) -> Result<BackendWrite> {
            if property.code == ControlAlias::Ac.code() {
                self.ac
                    .store(*value == PropertyValue::Bool(true), Ordering::Relaxed);
            }
            self.changed
                .send((property.code.clone(), value.clone()))
                .unwrap();
            Ok(BackendWrite::Applied {
                verification: ControlVerification::Verified,
                ticket: None,
            })
        }

        async fn read_value(&self, _: &Device, property: &TslProperty) -> Result<Option<Value>> {
            if self.observation_only {
                return Ok(None);
            }
            Ok(Some(json!(
                property.code == ControlAlias::Ac.code() && self.ac.load(Ordering::Relaxed)
            )))
        }
    }

    struct Broker(Mutex<Option<mpsc::UnboundedReceiver<MqttConnectionEvent>>>);

    #[async_trait]
    impl MqttConnector for Broker {
        async fn connect(&self, _: &CloudMqttConfig) -> Result<Box<dyn MqttConnection>> {
            let events = self.0.lock().unwrap().take();
            match events {
                Some(events) => Ok(Box::new(Connection(events))),
                None => std::future::pending().await,
            }
        }
    }

    struct Connection(mpsc::UnboundedReceiver<MqttConnectionEvent>);

    #[async_trait]
    impl MqttConnection for Connection {
        async fn next_event(&mut self) -> Result<MqttConnectionEvent> {
            Ok(self.0.recv().await.unwrap())
        }

        async fn subscribe(&mut self, _: &str, _: u8) -> Result<()> {
            Ok(())
        }
        async fn publish(&mut self, _: &str, _: Vec<u8>, _: u8) -> Result<()> {
            Ok(())
        }
        async fn disconnect(&mut self) -> Result<()> {
            Ok(())
        }
    }

    async fn wait_for_snapshot_state(store: &OutputStateStore, present: bool) {
        timeout(Duration::from_secs(4), async {
            loop {
                if store.get("DK1").is_some() == present {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("managed restore snapshot state changed");
    }

    #[tokio::test(start_paused = true)]
    async fn managed_runtime_restores_outputs_after_device_recovery() {
        check_managed_restore(false, false).await;
    }

    #[tokio::test(start_paused = true)]
    async fn managed_runtime_restores_outputs_after_device_recovery_with_mqtt_readback() {
        check_managed_restore(true, false).await;
    }

    #[tokio::test(start_paused = true)]
    async fn managed_runtime_restores_outputs_after_device_recovery_until_mqtt_disconnect() {
        check_managed_restore(true, true).await;
    }

    async fn check_managed_restore(observation_only: bool, disconnect_before_readback: bool) {
        let path = state_path();
        let options = restore_config(
            path.clone(),
            RestoreOutputsConfig {
                minimum_offline_seconds: Some(1),
                retry_interval_seconds: Some(1),
                retry_timeout_seconds: Some(10),
                ..RestoreOutputsConfig::default()
            },
        );
        let store = OutputStateStore::at_path(path.clone()).unwrap();
        let device = Device {
            device_key: "DK1".into(),
            product_key: "PK1".into(),
            product_name: "E300LFP".into(),
            ..Device::default()
        };
        let pending = ManagedOutputRestore::configured(&options, [device.device_key.clone()])
            .unwrap()
            .unwrap();
        let cache = Arc::new(MqttStatusCache::default().with_output_restore(pending.events()));
        let (ready, healthy_local) = tokio::sync::oneshot::channel();
        let policy =
            TransportPolicy::new(TransportMode::WifiOnly, Duration::from_secs(60)).unwrap();
        let coordinator = TransportCoordinator::new(
            policy.clone(),
            "E300LFP",
            vec![Arc::new(LocalHealthy(Mutex::new(Some(ready))))],
        )
        .unwrap();
        let release_peer = Arc::new(tokio::sync::Notify::new());
        let peer = TransportCoordinator::new(
            policy,
            "E300LFP",
            vec![Arc::new(StalledPeer(release_peer.clone()))],
        )
        .unwrap();
        let monitor = Monitor::new(
            MonitorPolicy::new(Duration::from_secs(60), TransportMode::WifiOnly).unwrap(),
            vec![
                MonitorDevice::new(device.clone(), Arc::new(coordinator)),
                MonitorDevice::new(
                    Device {
                        device_key: "PEER".into(),
                        product_key: "PEER-PK".into(),
                        ..Device::default()
                    },
                    Arc::new(peer),
                ),
            ],
        )
        .unwrap()
        .with_output_restore(pending.events());
        let (changed, mut writes) = mpsc::unbounded_channel();
        let mut executor = RoutedRuleExecutor::new_for_devices();
        executor.register_device_with_router(
            device,
            default_control_tsl(),
            Arc::new(ControlRouter::new(vec![Arc::new(Switches {
                changed,
                ac: false.into(),
                observation_only,
            })])),
        );
        let restore = pending.start(Arc::new(executor));

        let (shutdown, off) = watch::channel(false);
        let (snapshots, mut observed) = mpsc::channel(1);
        let monitor_shutdown = off.clone();
        let monitor_task =
            tokio::spawn(async move { monitor.run_to_channel(monitor_shutdown, snapshots).await });
        healthy_local.await.unwrap();

        let (incoming, events) = mpsc::unbounded_channel();
        let config = CloudMqttConfig::new(
            Region::US,
            "USER",
            "TOKEN",
            vec![MqttDevice::new("PK1", "DK1").unwrap()],
        )
        .unwrap();
        let (session, handle) =
            CloudMqttSession::with_connector(config, Arc::new(Broker(Mutex::new(Some(events)))));
        cache.bind_cloud_mqtt_session(&handle);
        let cloud_availability = cache.cloud_availability();
        let events = handle.subscribe_with_arrival();
        let (guidance, _messages) = mpsc::unbounded_channel();
        let cache_task = tokio::spawn(cache.run_cloud_mqtt_arrivals(events, off.clone(), guidance));
        let mqtt_task = tokio::spawn(session.run(off));
        incoming.send(MqttConnectionEvent::Connected).unwrap();
        let send = |suffix, body: Value| {
            incoming
                .send(MqttConnectionEvent::Message {
                    topic: format!("q/2/d/qdPK1DK1/{suffix}"),
                    payload: serde_json::to_vec(&body).unwrap(),
                })
                .unwrap();
        };

        send(
            "bus_",
            json!({"data":{"kv":{"battery_percentage":4,"ac_switch_hm":false,"dc_switch_hm":false}}}),
        );
        send("onl_", json!({"data":{"value":0}}));
        wait_for_snapshot_state(&store, true).await;
        let saved = store.get("DK1").unwrap();
        assert_eq!(
            (saved.ac_on, saved.dc_on, saved.soc_at_offline),
            (true, false, Some(4))
        );
        assert!(
            observed.try_recv().is_err(),
            "restore sees the healthy local observation while a peer still blocks cycle assembly"
        );
        release_peer.notify_waiters();
        assert_eq!(
            observed.recv().await.unwrap().devices[0]
                .telemetry
                .as_ref()
                .unwrap()
                .battery_percentage,
            Some(80)
        );

        send("onl_", json!({"data":{"value":1}}));
        assert!(
            timeout(Duration::from_millis(100), writes.recv())
                .await
                .is_err()
        );
        tokio::time::advance(Duration::from_secs(2)).await;
        send("onl_", json!({"data":{"value":1}}));
        assert!(
            timeout(Duration::from_millis(100), writes.recv())
                .await
                .is_err(),
            "a duplicate online cannot lengthen the original outage"
        );

        send(
            "bus_",
            json!({"data":{"kv":{"battery_percentage":80,"ac_switch_hm":true,"dc_switch_hm":false}}}),
        );
        send("onl_", json!({"data":{"value":1}}));
        send(
            "bus_",
            json!({"data":{"kv":{"battery_percentage":3,"ac_switch_hm":false,"dc_switch_hm":false}}}),
        );
        send("onl_", json!({"data":{"value":0}}));
        timeout(Duration::from_secs(1), async {
            while store.get("DK1").unwrap().soc_at_offline != Some(3) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("second offline event was processed");
        assert!(
            store.get("DK1").unwrap().ac_on,
            "duplicate online preserves the healthy output observation"
        );
        tokio::time::advance(Duration::from_secs(2)).await;
        send("onl_", json!({"data":{"value":1}}));
        send("onl_", json!({"data":{"value":1}}));
        if observation_only {
            send(
                "bus_",
                json!({"data":{"kv":{"ac_switch_hm":null,"dc_switch_hm":"not-a-switch"}}}),
            );
            assert!(
                timeout(Duration::from_millis(100), writes.recv())
                    .await
                    .is_err()
            );
            send(
                "bus_",
                json!({"data":{"kv":{"battery_percentage":50,"ac_switch_hm":false,"dc_switch_hm":false}}}),
            );
        }
        assert_eq!(
            timeout(Duration::from_secs(2), writes.recv())
                .await
                .unwrap(),
            Some((ControlAlias::Ac.code().into(), PropertyValue::Bool(true)))
        );
        if disconnect_before_readback {
            incoming
                .send(MqttConnectionEvent::Disconnected {
                    reason: "synthetic disconnect".into(),
                })
                .unwrap();
            timeout(Duration::from_secs(2), async {
                while cloud_availability.mqtt_connected().await != Some(false) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            assert!(
                timeout(Duration::from_secs(3), writes.recv())
                    .await
                    .is_err(),
                "a disconnected MQTT stream cannot use stale observed switches for another write"
            );
            assert!(
                store.get("DK1").is_some(),
                "connection loss should preserve the restore snapshot"
            );
        } else {
            if observation_only {
                send("bus_", json!({"data":{"kv":{"ac_switch_hm":true}}}));
            }
            wait_for_snapshot_state(&store, false).await;
        }
        assert!(
            writes.try_recv().is_err(),
            "matching DC and duplicate events must not write"
        );

        restore.stop().await;
        shutdown.send(true).unwrap();
        monitor_task.await.unwrap().unwrap();
        cache_task.await.unwrap();
        mqtt_task.await.unwrap().unwrap();
        let _ = std::fs::remove_file(path);
    }
}

fn state_path() -> PathBuf {
    std::env::temp_dir().join(format!(
        "gur-pecron-restore-{}-{}.json",
        std::process::id(),
        NEXT_PATH.fetch_add(1, Ordering::Relaxed)
    ))
}

fn restore_config(path: PathBuf, mut config: RestoreOutputsConfig) -> RestoreOutputsConfig {
    config.enabled = true;
    config.state_path = Some(path);
    config
}

#[test]
fn output_state_corruption_distinguishes_missing_and_read_error() {
    thread_local! {
        static WARNINGS: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
    }

    struct SnapshotLogger;
    impl log::Log for SnapshotLogger {
        fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
            metadata.target().ends_with("::output_state")
        }

        fn log(&self, record: &log::Record<'_>) {
            if self.enabled(record.metadata()) {
                WARNINGS.with_borrow_mut(|messages| messages.push(record.args().to_string()));
            }
        }

        fn flush(&self) {}
    }
    log::set_logger(&SnapshotLogger).unwrap();
    log::set_max_level(log::LevelFilter::Warn);

    let path = state_path();
    let store = OutputStateStore::at_path(path.clone()).unwrap();
    let snapshot = OutputSnapshot::at(true, false, Some(4), None, 1_780_000_000);
    assert!(store.load_all().is_empty());
    assert!(!store.clear("missing").unwrap());
    assert!(WARNINGS.with_borrow(Vec::is_empty));
    store.save("healthy", snapshot.clone()).unwrap();
    assert_eq!(store.get("healthy"), Some(snapshot.clone()));

    for damaged in ["{invalid JSON: SECRET", r#"{"snapshots":["SECRET"]}"#] {
        std::fs::write(&path, damaged).unwrap();
        assert!(store.load_all().is_empty());
        let save_error = store.save("new", snapshot.clone()).unwrap_err().to_string();
        assert!(!save_error.contains("SECRET"));
        assert!(store.clear("healthy").is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), damaged);
    }

    let mixed = json!({"snapshots": {"healthy": snapshot, "bad-device": {"ac_on": "SECRET"}}});
    std::fs::write(&path, serde_json::to_vec(&mixed).unwrap()).unwrap();
    assert_eq!(store.load_all().len(), 1);
    assert!(store.get("bad-device").is_none());
    store.save("new", snapshot.clone()).unwrap();
    assert_eq!(store.get("healthy"), Some(snapshot.clone()));

    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir(&path).unwrap();
    assert!(store.load_all().is_empty());
    assert!(
        store
            .save("new", snapshot.clone())
            .unwrap_err()
            .to_string()
            .contains("could not be read")
    );
    assert!(store.clear("healthy").is_err());
    assert!(path.is_dir());
    std::fs::remove_dir(&path).unwrap();

    #[cfg(unix)]
    {
        let missing = path.with_extension("missing");
        std::os::unix::fs::symlink(&missing, &path).unwrap();
        assert!(store.load_all().is_empty());
        assert!(store.save("new", snapshot).is_err());
        assert!(store.clear("healthy").is_err());
        assert_eq!(std::fs::read_link(&path).unwrap(), missing);
        std::fs::remove_file(&path).unwrap();
    }

    WARNINGS.with_borrow(|warnings| {
        assert!(
            warnings
                .iter()
                .any(|warning| warning.contains("invalid JSON"))
        );
        assert!(
            warnings
                .iter()
                .any(|warning| warning.contains("no valid snapshots object"))
        );
        assert!(
            warnings
                .iter()
                .any(|warning| warning.contains("could not be read"))
        );
        assert!(
            warnings
                .iter()
                .any(|warning| warning.contains("Skipped 1 malformed output snapshot"))
        );
        assert!(
            warnings
                .iter()
                .all(|warning| !warning.contains("SECRET") && !warning.contains("bad-device"))
        );
    });
}

#[test]
fn snapshot_roundtrip_overwrite_clear_corrupt_malformed_and_atomic_temp_cleanup() {
    let path = state_path();
    let state = OutputStateStore::at_path(path.clone()).unwrap();
    let first = OutputSnapshot::at(true, false, Some(3), Some(47.8), 1_780_000_000);
    state.save("DK1", first.clone()).unwrap();
    assert_eq!(state.get("DK1"), Some(first));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    state
        .save(
            "DK1",
            OutputSnapshot::at(false, true, None, None, 1_780_000_010),
        )
        .unwrap();
    assert!(!state.get("DK1").unwrap().ac_on);
    assert!(
        std::fs::read_dir(std::env::temp_dir())
            .unwrap()
            .filter_map(std::result::Result::ok)
            .all(
                |entry| !entry.file_name().to_string_lossy().starts_with(&format!(
                    ".{}.{}",
                    path.file_name().unwrap().to_string_lossy(),
                    std::process::id()
                ))
            )
    );
    assert!(state.clear("DK1").unwrap());
    assert!(!state.clear("missing").unwrap());
    std::fs::write(&path, b"broken json").unwrap();
    assert!(state.load_all().is_empty());
    std::fs::write(&path, br#"{"snapshots":{"BAD":{"ac_on":true},"GOOD":{"ac_on":true,"dc_on":false,"soc_at_offline":5,"snapshotted_at":"2026-05-03T00:00:00+00:00"}}}"#).unwrap();
    assert!(state.get("BAD").is_none());
    assert!(state.get("GOOD").is_some());
    let _ = std::fs::remove_file(path);
}

#[test]
fn output_state_required_nullable_soc_does_not_admit_missing_field() {
    let path = state_path();
    let store = OutputStateStore::at_path(path.clone()).unwrap();
    let now = 1_780_000_000;
    let with_voltage = OutputSnapshot::at(true, false, Some(7), Some(43.5), now);
    let mut without_voltage =
        serde_json::to_value(OutputSnapshot::at(false, true, None, None, now)).unwrap();
    without_voltage
        .as_object_mut()
        .unwrap()
        .remove("voltage_at_offline");
    let mut without_soc = without_voltage.clone();
    without_soc
        .as_object_mut()
        .unwrap()
        .remove("soc_at_offline");
    let mut mistyped_soc = without_voltage.clone();
    mistyped_soc["soc_at_offline"] = json!("7");
    let mut mistyped_switch = without_voltage.clone();
    mistyped_switch["ac_on"] = json!(1);
    let mixed = json!({"snapshots": {
        "numeric": with_voltage, "nullable": without_voltage, "missing": without_soc,
        "string": mistyped_soc, "switch": mistyped_switch
    }});
    std::fs::write(&path, serde_json::to_vec(&mixed).unwrap()).unwrap();

    let rows = store.load_all();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows["numeric"], with_voltage);
    assert_eq!(
        rows["nullable"],
        OutputSnapshot::at(false, true, None, None, now)
    );
    let mut restore = RestoreManager::with_store(
        restore_config(path.clone(), RestoreOutputsConfig::default()),
        store,
    );
    for (key, expected) in [
        ("numeric", Some((true, false))),
        ("nullable", Some((false, true))),
        ("missing", None),
        ("string", None),
        ("switch", None),
    ] {
        let plan = restore.device_online(key, now + 10).unwrap();
        assert_eq!(
            plan.map(|plan| (plan.target_ac, plan.target_dc)),
            expected,
            "{key}"
        );
    }
    std::fs::remove_file(path).unwrap();
}

#[test]
fn output_state_atomic_save_cleans_only_owned_temporary_file() {
    const CHILD: &str = "PECRON_OUTPUT_STATE_COLLISION_CHILD";
    if std::env::var_os(CHILD).is_none() {
        // A fresh process gives this regression a deterministic temporary ID
        // even when the surrounding persistence contracts execute in parallel.
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "output_state_atomic_save_cleans_only_owned_temporary_file",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(
            child.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&child.stdout),
            String::from_utf8_lossy(&child.stderr)
        );
        return;
    }

    let root =
        std::env::temp_dir().join(format!("pecron-output-collision-{}", uuid::Uuid::new_v4()));
    let path = root.join("snapshots.json");
    let store = OutputStateStore::at_path(path.clone()).unwrap();
    let original = OutputSnapshot::at(false, true, Some(3), None, 1_780_000_000);
    let changed = OutputSnapshot::at(true, false, Some(2), None, 1_780_000_010);
    store.save("device", original.clone()).unwrap();
    let file = path.file_name().unwrap().to_str().unwrap();
    let pid = std::process::id();
    let collision = path.with_file_name(format!(".{file}.{pid}.1.tmp"));
    std::fs::write(&collision, b"other writer").unwrap();
    assert!(store.save("device", changed.clone()).is_err());
    assert_eq!(store.get("device"), Some(original));
    assert_eq!(std::fs::read(&collision).unwrap(), b"other writer");

    store.save("device", changed.clone()).unwrap();
    assert_eq!(store.get("device"), Some(changed));
    assert!(!path.with_file_name(format!(".{file}.{pid}.2.tmp")).exists());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o077,
            0
        );
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn output_state_concurrent_transactions_preserve_all_devices() {
    let root =
        std::env::temp_dir().join(format!("pecron-output-concurrent-{}", uuid::Uuid::new_v4()));
    let nested = root.join("nested");
    std::fs::create_dir_all(&nested).unwrap();
    let path = root.join("snapshots.json");
    let first = OutputStateStore::at_path(&path).unwrap();
    let second = OutputStateStore::at_path(nested.join("..").join("snapshots.json")).unwrap();
    let snapshot = OutputSnapshot::at(true, false, Some(7), None, 1_780_000_000);
    let ready = std::sync::Barrier::new(2);

    std::thread::scope(|threads| {
        threads.spawn(|| {
            ready.wait();
            for index in 0..12 {
                first.save(&format!("A{index}"), snapshot.clone()).unwrap();
            }
        });
        threads.spawn(|| {
            ready.wait();
            for index in 0..12 {
                second.save(&format!("B{index}"), snapshot.clone()).unwrap();
            }
        });
    });
    assert_eq!(first.load_all().len(), 24);

    std::thread::scope(|threads| {
        threads.spawn(|| {
            ready.wait();
            for index in 0..12 {
                assert!(first.clear(&format!("A{index}")).unwrap());
            }
        });
        threads.spawn(|| {
            ready.wait();
            for index in 0..12 {
                second.save(&format!("C{index}"), snapshot.clone()).unwrap();
            }
        });
    });
    let loaded = OutputStateStore::at_path(path).unwrap().load_all();
    assert_eq!(loaded.len(), 24);
    for index in 0..12 {
        assert!(!loaded.contains_key(&format!("A{index}")));
        assert_eq!(loaded[&format!("B{index}")], snapshot);
        assert_eq!(loaded[&format!("C{index}")], snapshot);
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[test]
fn output_state_home_uses_os_fallback_without_env() {
    const CHILD: &str = "PECRON_OUTPUT_STATE_HOME_CHILD";
    if std::env::var_os(CHILD).is_some() {
        assert!(std::env::var_os("HOME").is_none());
        let os_home = std::env::home_dir().expect("the test account has an OS home directory");
        let store = OutputStateStore::new(None).unwrap();
        assert_eq!(store.path(), os_home.join(".pecron-monitor-state.json"));
        let configured =
            OutputStateStore::new(Some(std::path::Path::new("~/restore.json"))).unwrap();
        assert_eq!(configured.path(), os_home.join("restore.json"));
        return;
    }

    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "output_state_home_uses_os_fallback_without_env",
            "--nocapture",
        ])
        .env(CHILD, "1")
        .env_remove("HOME")
        .env_remove("USERPROFILE")
        .env_remove("PECRON_STATE_PATH")
        .output()
        .unwrap();
    assert!(
        child.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&child.stdout),
        String::from_utf8_lossy(&child.stderr)
    );
}

#[test]
fn snapshot_preserves_subsecond_expiry_boundary() {
    use std::time::UNIX_EPOCH;

    let path = state_path();
    let store = OutputStateStore::at_path(path.clone()).unwrap();
    let mut manager = RestoreManager::with_store(
        RestoreOutputsConfig {
            enabled: true,
            minimum_offline_seconds: Some(0),
            snapshot_max_age_seconds: Some(1),
            ..RestoreOutputsConfig::default()
        },
        store.clone(),
    );
    let taken = UNIX_EPOCH + Duration::from_millis(10_900);
    let snapshot = OutputSnapshot::at_time(true, false, Some(2), None, taken);
    assert_eq!(snapshot.snapshotted_at, "1970-01-01T00:00:10.900000+00:00");
    assert_eq!(
        snapshot.age_seconds_at(taken - Duration::from_micros(1)),
        -0.000001
    );
    store.save("future", snapshot.clone()).unwrap();
    let future = manager
        .device_online_at_time("future", taken - Duration::from_micros(1))
        .unwrap()
        .unwrap();
    assert_eq!(future.snapshot_age_seconds, -0.000001);
    for (key, delta, expected_age) in [
        ("below", Duration::from_micros(999_999), Some(0.999999)),
        ("equal", Duration::from_secs(1), Some(1.0)),
        ("above", Duration::from_micros(1_000_001), None),
        ("reported", Duration::from_millis(1_050), None),
    ] {
        assert!(
            manager
                .device_offline_at_time(
                    key,
                    &json!({
                        "battery_percentage": 2, "ac_switch_hm": true, "dc_switch_hm": false
                    }),
                    taken
                )
                .unwrap()
        );
        assert_eq!(store.get(key), Some(snapshot.clone()));
        let plan = manager.device_online_at_time(key, taken + delta).unwrap();
        assert_eq!(plan.map(|plan| plan.snapshot_age_seconds), expected_age);
        assert_eq!(store.get(key).is_some(), expected_age.is_some());
    }
    let malformed = OutputSnapshot {
        snapshotted_at: "not-a-date".into(),
        ..snapshot
    };
    assert!(malformed.age_seconds_at(taken).is_infinite());
    store.save("malformed", malformed).unwrap();
    assert!(
        manager
            .device_online_at_time("malformed", taken)
            .unwrap()
            .is_none()
    );
    assert!(store.get("malformed").is_none());
    std::fs::remove_file(path).unwrap();
}

#[test]
fn snapshot_age_matches_python_naive_and_fractional_iso_times() {
    let epoch = OutputSnapshot::at(true, false, Some(1), None, 0);
    assert_eq!(epoch.snapshotted_at, "1970-01-01T00:00:00+00:00");
    assert_eq!(epoch.age_seconds(10), 10.0);
    let offset = OutputSnapshot {
        snapshotted_at: "1970-01-01T01:00:00+01:00".into(),
        ..epoch.clone()
    };
    assert_eq!(offset.age_seconds(10), 10.0);
    for offset_timestamp in [
        "1970-01-01T00:00:00+00",
        "1970-01-01T00:00:00+0000",
        "1970-01-01T00:30:15+00:30:15",
    ] {
        let offset = OutputSnapshot {
            snapshotted_at: offset_timestamp.into(),
            ..epoch.clone()
        };
        assert_eq!(offset.age_seconds(10), 10.0, "{offset_timestamp}");
    }
    let naive = OutputSnapshot {
        snapshotted_at: "1970-01-01T00:00:00".into(),
        ..epoch.clone()
    };
    assert_eq!(naive.age_seconds(10), 10.0);
    let date_only = OutputSnapshot {
        snapshotted_at: "1970-01-01".into(),
        ..epoch.clone()
    };
    assert_eq!(date_only.age_seconds(10), 10.0);
    let basic_date = OutputSnapshot {
        snapshotted_at: "19700101".into(),
        ..epoch.clone()
    };
    assert_eq!(basic_date.age_seconds(10), 10.0);
    let fractional = OutputSnapshot {
        snapshotted_at: "1970-01-01T00:00:00.500+00:00".into(),
        ..epoch.clone()
    };
    assert_eq!(fractional.age_seconds(10), 9.5);
    assert_eq!(fractional.age_seconds(3_600), 3_599.5);
    assert_eq!(fractional.age_seconds(3_601), 3_600.5);
    let offset_fractional = OutputSnapshot {
        snapshotted_at: "1970-01-01T01:00:00.250+01:00".into(),
        ..epoch.clone()
    };
    assert_eq!(offset_fractional.age_seconds(10), 9.75);
    let long_fraction = OutputSnapshot {
        snapshotted_at: "1970-01-01T00:00:00.123456789".into(),
        ..epoch.clone()
    };
    assert_eq!(long_fraction.age_seconds(10), 9.876544);
    let comma_fraction = OutputSnapshot {
        snapshotted_at: "1970-01-01T00:00:00,123456".into(),
        ..epoch.clone()
    };
    assert_eq!(comma_fraction.age_seconds(10), 9.876544);
    let fractional_offset = OutputSnapshot {
        snapshotted_at: "1970-01-01T00:00:00+00:00:00.5".into(),
        ..epoch.clone()
    };
    let equivalent_fractional_offset = OutputSnapshot {
        snapshotted_at: "1969-12-31T23:59:59.500000Z".into(),
        ..epoch.clone()
    };
    assert_eq!(
        fractional_offset.age_seconds(10),
        equivalent_fractional_offset.age_seconds(10)
    );
    for (alternate, equivalent) in [
        ("20231114T211320", "2023-11-14T21:13:20"),
        ("2023-11-14T21", "2023-11-14T21:00:00"),
        ("2023-11-14T2113", "2023-11-14T21:13:00"),
        ("2023-W46-2T21:13:20", "2023-11-14T21:13:20"),
        ("2023W462T211320", "2023-11-14T21:13:20"),
        ("2023-W46T21:13:20", "2023-11-13T21:13:20"),
        ("2023-W46-21:13:20", "2023-11-13T21:13:20"),
        ("2023W46221:13:20", "2023-11-13T21:13:20"),
        ("2023-11-14X21:13:20", "2023-11-14T21:13:20"),
    ] {
        let alternate = OutputSnapshot {
            snapshotted_at: alternate.into(),
            ..epoch.clone()
        };
        let equivalent = OutputSnapshot {
            snapshotted_at: equivalent.into(),
            ..epoch.clone()
        };
        assert_eq!(
            alternate.age_seconds(0),
            equivalent.age_seconds(0),
            "{alternate:?}"
        );
    }
    for invalid in [
        "1970-01-01T00:00:00junkZ",
        "1970-01-01T00:00:00+00:00junk",
        "1970-01-01T00:00:00z",
        "1970-01-01T1é1",
        "1970-01-01T21:13:20+0é0",
        "1970-01-01T21:13:20-0é0",
        "1970-02-30T00:00:00",
        "1970-01-01T00:00:60",
    ] {
        let malformed = OutputSnapshot {
            snapshotted_at: invalid.into(),
            ..epoch.clone()
        };
        assert!(
            malformed.age_seconds(10).is_infinite(),
            "accepted {invalid}"
        );
    }
    let malformed = OutputSnapshot {
        snapshotted_at: "not a date".into(),
        ..epoch
    };
    assert!(malformed.age_seconds(10).is_infinite());
}

#[test]
fn low_soc_or_low_voltage_captures_outputs_and_unknown_switches_default_off() {
    let path = state_path();
    let state = OutputStateStore::at_path(path.clone()).unwrap();
    let mut manager = RestoreManager::with_store(
        restore_config(path.clone(), RestoreOutputsConfig::default()),
        state.clone(),
    );
    assert!(
        manager
            .device_offline(
                "DK",
                &json!({"battery_percentage":3,"ac_switch_hm":"ON","dc_switch_hm":"OFF"}),
                1_780_000_000
            )
            .unwrap()
    );
    let snapshot = state.get("DK").unwrap();
    assert!(snapshot.ac_on);
    assert!(!snapshot.dc_on);
    assert_eq!(snapshot.soc_at_offline, Some(3));

    let voltage_path = state_path();
    let voltage_store = OutputStateStore::at_path(voltage_path.clone()).unwrap();
    let config = RestoreOutputsConfig {
        enabled: true,
        shutdown_threshold_voltage: Some(48.0),
        state_path: Some(voltage_path.clone()),
        ..RestoreOutputsConfig::default()
    };
    let mut voltage_manager = RestoreManager::with_store(config, voltage_store.clone());
    assert!(
        voltage_manager
            .device_offline("DK2", &json!({"voltage":47.8}), 1_780_000_000)
            .unwrap()
    );
    let voltage_snap = voltage_store.get("DK2").unwrap();
    assert_eq!(voltage_snap.soc_at_offline, None);
    assert_eq!(voltage_snap.voltage_at_offline, Some(47.8));
    assert!(!voltage_snap.ac_on && !voltage_snap.dc_on);
    let host_path = state_path();
    let host_store = OutputStateStore::at_path(host_path.clone()).unwrap();
    let mut host_manager = RestoreManager::with_store(
        restore_config(host_path.clone(), RestoreOutputsConfig::default()),
        host_store.clone(),
    );
    assert!(host_manager
        .device_offline(
            "host",
            &json!({"host_packet_data_jdb":{"host_packet_electric_percentage":3},"ac_switch_hm":true,"dc_switch_hm":true}),
            1_780_000_000,
        )
        .unwrap());
    assert_eq!(host_store.get("host").unwrap().soc_at_offline, Some(3));
    let _ = std::fs::remove_file(path);
    let _ = std::fs::remove_file(voltage_path);
    let _ = std::fs::remove_file(host_path);
}

#[test]
fn snapshot_prefers_last_healthy_output_state_over_shutdown_packet() {
    let path = state_path();
    let store = OutputStateStore::at_path(path.clone()).unwrap();
    let mut manager = RestoreManager::with_store(
        restore_config(path.clone(), RestoreOutputsConfig::default()),
        store.clone(),
    );

    assert!(manager.observe_outputs_while_healthy(
        "DK",
        &json!({"battery_percentage":40,"ac_switch_hm":true,"dc_switch_hm":true})
    ));
    assert!(
        manager
            .device_offline(
                "DK",
                &json!({"battery_percentage":3,"ac_switch_hm":false,"dc_switch_hm":false}),
                1_780_000_000,
            )
            .unwrap()
    );
    let snapshot = store.get("DK").unwrap();
    assert_eq!((snapshot.ac_on, snapshot.dc_on), (true, true));

    // Duplicate offline notifications in one shutdown keep the original
    // healthy outputs, matching upstream's unconsumed observation record.
    manager
        .device_offline(
            "DK",
            &json!({"battery_percentage":2,"ac_switch_hm":false,"dc_switch_hm":false}),
            1_780_000_010,
        )
        .unwrap();
    let snapshot = store.get("DK").unwrap();
    assert_eq!((snapshot.ac_on, snapshot.dc_on), (true, true));
    assert!(manager.clear_observed_outputs("DK"));
    assert!(!manager.clear_observed_outputs("DK"));
    let _ = std::fs::remove_file(path);
}

#[test]
fn restore_snapshot_matches_upstream_decimal_soc_and_present_switch_coercion() {
    let path = state_path();
    let store = OutputStateStore::at_path(path.clone()).unwrap();
    let mut manager = RestoreManager::with_store(
        restore_config(path.clone(), RestoreOutputsConfig::default()),
        store.clone(),
    );

    // Upstream extract_soc prefers the host packet and applies int(float()),
    // while coerce_switch treats present null/unrecognized strings as false.
    assert!(manager.observe_outputs_while_healthy(
        "DK",
        &json!({
            "battery_percentage": 8,
            "host_packet_data_jdb": {"host_packet_electric_percentage": "40.5"},
            "ac_switch_hm": null,
            "dc_switch_hm": "unrecognized"
        })
    ));
    assert!(
        manager
            .device_offline(
                "DK",
                &json!({
                    "battery_percentage": 90,
                    "host_packet_data_jdb": {"host_packet_electric_percentage": "3.5"},
                    "ac_switch_hm": true,
                    "dc_switch_hm": true
                }),
                1_780_000_000,
            )
            .unwrap()
    );

    let snapshot = store.get("DK").unwrap();
    assert_eq!(snapshot.soc_at_offline, Some(3));
    assert_eq!((snapshot.ac_on, snapshot.dc_on), (false, false));

    assert!(
        manager
            .device_offline(
                "NESTED",
                &json!({
                    "battery_percentage": 3,
                    "host_packet_data_jdb": {
                        "host_packet_ac_switch": true,
                        "host_packet_dc_switch": true
                    }
                }),
                1_780_000_001,
            )
            .unwrap()
    );
    let nested = store.get("NESTED").unwrap();
    assert_eq!((nested.ac_on, nested.dc_on), (true, true));

    assert!(
        manager
            .device_offline(
                "EMPTY",
                &json!({"battery_percentage": 3, "ac_switch_hm": [], "dc_switch_hm": {}}),
                1_780_000_002,
            )
            .unwrap()
    );
    let empty = store.get("EMPTY").unwrap();
    assert_eq!((empty.ac_on, empty.dc_on), (false, false));

    assert!(manager
        .device_offline(
            "NONEMPTY",
            &json!({"battery_percentage": 3, "ac_switch_hm": [1], "dc_switch_hm": {"on": true}}),
            1_780_000_003,
        )
        .unwrap());
    let nonempty = store.get("NONEMPTY").unwrap();
    assert_eq!((nonempty.ac_on, nonempty.dc_on), (true, true));
    let _ = std::fs::remove_file(path);
}

#[test]
fn snapshot_preserves_intentional_healthy_output_off_transition() {
    let path = state_path();
    let store = OutputStateStore::at_path(path.clone()).unwrap();
    let mut manager = RestoreManager::with_store(
        restore_config(path.clone(), RestoreOutputsConfig::default()),
        store.clone(),
    );

    assert!(manager.observe_outputs_while_healthy(
        "DK",
        &json!({"battery_percentage":60,"ac_switch_hm":true,"dc_switch_hm":true})
    ));
    assert!(manager.observe_outputs_while_healthy(
        "DK",
        &json!({"battery_percentage":50,"ac_switch_hm":false})
    ));
    assert!(!manager.observe_outputs_while_healthy(
        "DK",
        &json!({"battery_percentage":4,"ac_switch_hm":true,"dc_switch_hm":false})
    ));
    manager
        .device_offline(
            "DK",
            &json!({"battery_percentage":4,"ac_switch_hm":false,"dc_switch_hm":false}),
            1_780_000_000,
        )
        .unwrap();

    let snapshot = store.get("DK").unwrap();
    assert_eq!((snapshot.ac_on, snapshot.dc_on), (false, true));
    let _ = std::fs::remove_file(path);
}

#[test]
fn remembered_off_wins_and_unobserved_output_uses_final_shutdown_sample() {
    let path = state_path();
    let store = OutputStateStore::at_path(path.clone()).unwrap();
    let mut manager = RestoreManager::with_store(
        restore_config(path.clone(), RestoreOutputsConfig::default()),
        store.clone(),
    );

    assert!(manager.observe_outputs_while_healthy(
        "DK",
        &json!({"battery_percentage":50,"ac_switch_hm":false})
    ));
    assert!(
        manager
            .device_offline(
                "DK",
                &json!({"battery_percentage":3,"ac_switch_hm":true,"dc_switch_hm":true}),
                1_780_000_000,
            )
            .unwrap()
    );

    let snapshot = store.get("DK").unwrap();
    assert_eq!((snapshot.ac_on, snapshot.dc_on), (false, true));
    let _ = std::fs::remove_file(path);
}

#[test]
fn failed_snapshot_write_keeps_healthy_outputs_for_retry() {
    let path = state_path();
    std::fs::create_dir(&path).unwrap();
    let store = OutputStateStore::at_path(path.clone()).unwrap();
    let mut manager = RestoreManager::with_store(
        restore_config(path.clone(), RestoreOutputsConfig::default()),
        store.clone(),
    );
    assert!(manager.observe_outputs_while_healthy(
        "DK",
        &json!({"battery_percentage":40,"ac_switch_hm":true,"dc_switch_hm":true})
    ));

    assert!(
        manager
            .device_offline(
                "DK",
                &json!({"battery_percentage":3,"ac_switch_hm":false,"dc_switch_hm":false}),
                1_780_000_000,
            )
            .is_err()
    );

    std::fs::remove_dir(&path).unwrap();
    assert!(
        manager
            .device_offline(
                "DK",
                &json!({"battery_percentage":2,"ac_switch_hm":false,"dc_switch_hm":false}),
                1_780_000_010,
            )
            .unwrap()
    );
    let snapshot = store.get("DK").unwrap();
    assert_eq!((snapshot.ac_on, snapshot.dc_on), (true, true));
    let _ = std::fs::remove_file(path);
}

#[test]
fn healthy_output_observation_requires_strict_soc_and_voltage_headroom_and_clears_on_online() {
    let path = state_path();
    let store = OutputStateStore::at_path(path.clone()).unwrap();
    let config = RestoreOutputsConfig {
        enabled: true,
        shutdown_threshold_pct: Some(10),
        shutdown_threshold_voltage: Some(48.0),
        state_path: Some(path.clone()),
        ..RestoreOutputsConfig::default()
    };
    let mut manager = RestoreManager::with_store(config, store.clone());

    assert!(!manager.observe_outputs_while_healthy(
        "DK",
        &json!({"battery_percentage":10,"voltage":50.0,"ac_switch_hm":true,"dc_switch_hm":true})
    ));
    assert!(!manager.observe_outputs_while_healthy(
        "DK",
        &json!({"battery_percentage":50,"voltage":48.0,"ac_switch_hm":true,"dc_switch_hm":true})
    ));
    assert!(!manager.observe_outputs_while_healthy(
        "DK",
        &json!({"battery_percentage":50,"ac_switch_hm":true,"dc_switch_hm":true})
    ));
    assert!(manager.observe_outputs_while_healthy(
        "DK",
        &json!({"battery_percentage":11,"voltage":48.01,"ac_switch_hm":true,"dc_switch_hm":true})
    ));

    assert!(
        manager
            .device_online("DK", 1_780_000_001)
            .unwrap()
            .is_none()
    );
    manager
        .device_offline(
            "DK",
            &json!({"battery_percentage":10,"voltage":48.0,"ac_switch_hm":false,"dc_switch_hm":false}),
            1_780_000_002,
        )
        .unwrap();
    let snapshot = store.get("DK").unwrap();
    assert_eq!((snapshot.ac_on, snapshot.dc_on), (false, false));
    let _ = std::fs::remove_file(path);
}

#[test]
fn normal_shutdown_missing_telemetry_disabled_restore_and_high_voltage_do_not_capture() {
    let path = state_path();
    let state = OutputStateStore::at_path(path.clone()).unwrap();
    let config = RestoreOutputsConfig {
        enabled: true,
        shutdown_threshold_pct: Some(10),
        shutdown_threshold_voltage: Some(48.0),
        state_path: Some(path.clone()),
        ..RestoreOutputsConfig::default()
    };
    let mut manager = RestoreManager::with_store(config, state.clone());
    assert!(
        !manager
            .device_offline("empty", &Value::Null, 1_780_000_000)
            .unwrap()
    );
    assert!(
        !manager
            .device_offline(
                "high",
                &json!({"battery_percentage":50,"voltage":48.2,"ac_switch_hm":true}),
                1_780_000_000
            )
            .unwrap()
    );
    assert!(state.load_all().is_empty());

    let disabled_path = state_path();
    let disabled_state = OutputStateStore::at_path(disabled_path.clone()).unwrap();
    let mut disabled = RestoreManager::with_store(
        RestoreOutputsConfig {
            enabled: false,
            state_path: Some(disabled_path.clone()),
            ..RestoreOutputsConfig::default()
        },
        disabled_state.clone(),
    );
    assert!(
        !disabled
            .device_offline("DK", &json!({"battery_percentage":1}), 1_780_000_000)
            .unwrap()
    );
    assert!(
        !disabled
            .device_online("DK", 1_780_000_200)
            .unwrap()
            .is_some()
    );
    assert!(disabled_state.load_all().is_empty());
    let _ = std::fs::remove_file(path);
    let _ = std::fs::remove_file(disabled_path);
}

#[test]
fn restore_requires_a_real_offline_gap_discards_stale_snapshots_and_supports_restart() {
    let path = state_path();
    let state = OutputStateStore::at_path(path.clone()).unwrap();
    let config = RestoreOutputsConfig {
        enabled: true,
        minimum_offline_seconds: Some(120),
        snapshot_max_age_seconds: Some(3600),
        state_path: Some(path.clone()),
        ..RestoreOutputsConfig::default()
    };
    state
        .save(
            "brief",
            OutputSnapshot::at(true, false, Some(2), None, 1_000),
        )
        .unwrap();
    let mut manager = RestoreManager::with_store(config.clone(), state.clone());
    manager.device_offline("brief", &json!({}), 1_100).unwrap();
    assert!(manager.device_online("brief", 1_101).unwrap().is_none());

    state
        .save(
            "stale",
            OutputSnapshot::at(true, false, Some(2), None, 1_000),
        )
        .unwrap();
    assert!(manager.device_online("stale", 5_000).unwrap().is_none());
    assert!(state.get("stale").is_none());

    state
        .save(
            "persisted",
            OutputSnapshot::at(true, false, Some(2), None, 4_900),
        )
        .unwrap();
    let mut restarted = RestoreManager::with_store(config, state.clone());
    let plan = restarted
        .device_online("persisted", 5_000)
        .unwrap()
        .unwrap();
    assert!(plan.target_ac);
    assert!(!plan.target_dc);
    assert!(
        restarted
            .device_online("persisted", 5_001)
            .unwrap()
            .is_none(),
        "duplicate online event is suppressed while claimed"
    );
    restarted.release_plan(&plan);
    state
        .save(
            "exact-age",
            OutputSnapshot {
                snapshotted_at: "1970-01-01T00:00:00".into(),
                ..OutputSnapshot::at(true, false, Some(2), None, 0)
            },
        )
        .unwrap();
    assert!(
        restarted
            .device_online("exact-age", 3_600)
            .unwrap()
            .is_some()
    );
    state
        .save(
            "fractional-stale",
            OutputSnapshot {
                snapshotted_at: "1970-01-01T00:00:00.999999".into(),
                ..OutputSnapshot::at(true, false, Some(2), None, 0)
            },
        )
        .unwrap();
    assert!(
        restarted
            .device_online("fractional-stale", 3_601)
            .unwrap()
            .is_none()
    );
    assert!(state.get("fractional-stale").is_none());
    assert!(
        restarted
            .device_online("persisted", 5_002)
            .unwrap()
            .is_some()
    );
    let _ = std::fs::remove_file(path);
}

#[cfg(unix)]
#[tokio::test(start_paused = true)]
async fn restore_clear_failure_releases_claim_for_later_online() {
    use std::{fs, os::unix::fs::PermissionsExt};

    // A privileged process can bypass the directory permissions used to
    // inject an atomic-write failure while retaining the readable snapshot.
    if unsafe { libc::geteuid() } == 0 {
        return;
    }
    for restored_on_first_run in [true, false] {
        let directory = state_path();
        fs::create_dir(&directory).unwrap();
        let path = directory.join("state.json");
        let state = OutputStateStore::at_path(path.clone()).unwrap();
        let snapshot = OutputSnapshot::at(true, false, Some(2), None, 1_000);
        state.save("station", snapshot.clone()).unwrap();
        let config = restore_config(
            path,
            RestoreOutputsConfig {
                retry_interval_seconds: Some(1),
                retry_timeout_seconds: Some(2),
                ..RestoreOutputsConfig::default()
            },
        );
        let mut manager = RestoreManager::with_store(config, state.clone());
        let plan = manager.device_online("station", 1_100).unwrap().unwrap();
        assert!(manager.device_online("station", 1_101).unwrap().is_none());
        let first = FakeRestoreExecutor {
            state: Mutex::new((Some(restored_on_first_run), Some(false))),
            ..Default::default()
        };
        let (_stop, mut cancellation) = watch::channel(false);
        fs::set_permissions(&directory, fs::Permissions::from_mode(0o500)).unwrap();
        let result = manager.run_restore(&plan, &first, &mut cancellation).await;
        fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).unwrap();
        assert!(result.is_err(), "the cleanup failure must be reported");
        assert_eq!(
            state.get("station"),
            Some(snapshot),
            "failed cleanup keeps the snapshot"
        );
        let retry = manager
            .device_online("station", 1_200)
            .unwrap()
            .expect("previous worker released its claim");
        assert!(manager.device_online("station", 1_201).unwrap().is_none());
        let recovered = FakeRestoreExecutor {
            state: Mutex::new((Some(true), Some(false))),
            ..Default::default()
        };
        let report = manager
            .run_restore(&retry, &recovered, &mut cancellation)
            .await
            .unwrap();
        assert_eq!(report.outcome, RestoreOutcome::Restored);
        assert!(state.get("station").is_none());
        fs::remove_dir_all(directory).unwrap();
    }
}

#[derive(Default)]
struct FakeRestoreExecutor {
    state: Mutex<(Option<bool>, Option<bool>)>,
    writes: Mutex<Vec<(ControlAlias, bool)>>,
    apply_writes: bool,
    fail_ac: bool,
}

#[async_trait]
impl RestoreActionExecutor for FakeRestoreExecutor {
    async fn current_output_state(
        &self,
        _device_key: &str,
    ) -> Result<(Option<bool>, Option<bool>)> {
        Ok(*self.state.lock().unwrap())
    }
    async fn set_output(
        &self,
        _device_key: &str,
        output: ControlAlias,
        enabled: bool,
    ) -> Result<()> {
        self.writes.lock().unwrap().push((output, enabled));
        if output == ControlAlias::Ac && self.fail_ac {
            return Err(PecronError::Command {
                message: "synthetic AC failure".into(),
                code: None,
            });
        }
        if self.apply_writes {
            let mut state = self.state.lock().unwrap();
            match output {
                ControlAlias::Ac => state.0 = Some(enabled),
                ControlAlias::Dc => state.1 = Some(enabled),
                ControlAlias::Ups => {}
            }
        }
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn restore_verifies_observed_state_clears_snapshot_and_isolates_ac_failure() {
    let path = state_path();
    let state_store = OutputStateStore::at_path(path.clone()).unwrap();
    state_store
        .save("DK", OutputSnapshot::at(true, true, Some(2), None, 1_000))
        .unwrap();
    let config = RestoreOutputsConfig {
        enabled: true,
        state_path: Some(path.clone()),
        retry_interval_seconds: Some(1),
        retry_timeout_seconds: Some(3),
        ..RestoreOutputsConfig::default()
    };
    let mut manager = RestoreManager::with_store(config, state_store.clone());
    let plan = manager.device_online("DK", 1_001).unwrap().unwrap();
    let executor = Arc::new(FakeRestoreExecutor {
        state: Mutex::new((Some(false), Some(false))),
        apply_writes: true,
        ..FakeRestoreExecutor::default()
    });
    let (sender, mut cancel) = watch::channel(false);
    let task = tokio::spawn(async move {
        manager
            .run_restore(&plan, executor.as_ref(), &mut cancel)
            .await
            .unwrap()
    });
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(1)).await;
    let report = task.await.unwrap();
    assert_eq!(report.outcome, RestoreOutcome::Restored);
    assert_eq!(report.attempts, 2);
    assert!(state_store.get("DK").is_none());
    drop(sender);

    let path2 = state_path();
    let store2 = OutputStateStore::at_path(path2.clone()).unwrap();
    store2
        .save("DK2", OutputSnapshot::at(true, true, Some(2), None, 1_000))
        .unwrap();
    let config2 = RestoreOutputsConfig {
        enabled: true,
        state_path: Some(path2.clone()),
        retry_interval_seconds: Some(1),
        retry_timeout_seconds: Some(1),
        ..RestoreOutputsConfig::default()
    };
    let mut manager2 = RestoreManager::with_store(config2, store2.clone());
    let plan2 = manager2.device_online("DK2", 1_001).unwrap().unwrap();
    let executor2 = Arc::new(FakeRestoreExecutor {
        state: Mutex::new((Some(false), Some(false))),
        fail_ac: true,
        ..FakeRestoreExecutor::default()
    });
    let observed_executor2 = executor2.clone();
    let (_s2, mut c2) = watch::channel(false);
    let task2 = tokio::spawn(async move {
        manager2
            .run_restore(&plan2, executor2.as_ref(), &mut c2)
            .await
            .unwrap()
    });
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(1)).await;
    let report2 = task2.await.unwrap();
    assert_eq!(report2.outcome, RestoreOutcome::TimedOut);
    assert!(
        report2
            .failures
            .iter()
            .any(|failure| failure.contains("set_ac failed"))
    );
    assert_eq!(
        observed_executor2.writes.lock().unwrap().as_slice(),
        &[(ControlAlias::Ac, true), (ControlAlias::Dc, true)],
        "a failed AC write does not suppress the DC restore"
    );
    assert!(
        store2.get("DK2").is_none(),
        "timed-out snapshots are discarded"
    );
    let _ = std::fs::remove_file(path);
    let _ = std::fs::remove_file(path2);
}

#[tokio::test]
async fn already_matching_outputs_clear_snapshot_without_writing() {
    let path = state_path();
    let state = OutputStateStore::at_path(path.clone()).unwrap();
    state
        .save("DK", OutputSnapshot::at(true, false, Some(2), None, 1_000))
        .unwrap();
    let config = RestoreOutputsConfig {
        enabled: true,
        state_path: Some(path.clone()),
        ..RestoreOutputsConfig::default()
    };
    let mut manager = RestoreManager::with_store(config, state.clone());
    let plan = manager.device_online("DK", 1_001).unwrap().unwrap();
    let executor = FakeRestoreExecutor {
        state: Mutex::new((Some(true), Some(false))),
        ..FakeRestoreExecutor::default()
    };
    let (_sender, mut cancellation) = watch::channel(false);
    let report = manager
        .run_restore(&plan, &executor, &mut cancellation)
        .await
        .unwrap();
    assert_eq!(report.outcome, RestoreOutcome::Restored);
    assert_eq!(report.attempts, 1);
    assert!(executor.writes.lock().unwrap().is_empty());
    assert!(state.get("DK").is_none());
    let _ = std::fs::remove_file(path);
}

struct StallingRestoreExecutor {
    stall_read: bool,
    started: tokio::sync::mpsc::UnboundedSender<&'static str>,
}

#[async_trait]
impl RestoreActionExecutor for StallingRestoreExecutor {
    async fn current_output_state(
        &self,
        _device_key: &str,
    ) -> Result<(Option<bool>, Option<bool>)> {
        self.started.send("read").unwrap();
        if self.stall_read {
            std::future::pending().await
        } else {
            Ok((Some(false), Some(false)))
        }
    }

    async fn set_output(
        &self,
        _device_key: &str,
        output: ControlAlias,
        _enabled: bool,
    ) -> Result<()> {
        self.started
            .send(if output == ControlAlias::Ac {
                "ac"
            } else {
                "dc"
            })
            .unwrap();
        std::future::pending().await
    }
}

#[tokio::test(start_paused = true)]
async fn restore_executor_waits_do_not_outlive_deadline_or_shutdown() {
    enum Stop {
        Deadline,
        Signal,
        ChannelClosed,
    }
    for stall_read in [true, false] {
        for stop in [Stop::Deadline, Stop::Signal, Stop::ChannelClosed] {
            let path = state_path();
            let store = OutputStateStore::at_path(path.clone()).unwrap();
            let original = OutputSnapshot::at(true, true, Some(2), None, 1_000);
            store.save("station", original.clone()).unwrap();
            let mut manager = RestoreManager::with_store(
                restore_config(
                    path.clone(),
                    RestoreOutputsConfig {
                        retry_timeout_seconds: Some(1),
                        ..RestoreOutputsConfig::default()
                    },
                ),
                store.clone(),
            );
            let plan = manager.device_online("station", 1_001).unwrap().unwrap();
            let (started, mut observed) = tokio::sync::mpsc::unbounded_channel();
            let executor = StallingRestoreExecutor {
                stall_read,
                started,
            };
            let (sender, mut cancellation) = watch::channel(false);
            let task = tokio::spawn(async move {
                let report = manager
                    .run_restore(&plan, &executor, &mut cancellation)
                    .await
                    .unwrap();
                (manager, report)
            });
            assert_eq!(observed.recv().await, Some("read"));
            if !stall_read {
                assert_eq!(observed.recv().await, Some("ac"));
            }
            let expected = match stop {
                Stop::Deadline => {
                    tokio::time::advance(Duration::from_secs(1)).await;
                    RestoreOutcome::TimedOut
                }
                Stop::Signal => {
                    sender.send(true).unwrap();
                    RestoreOutcome::Cancelled
                }
                Stop::ChannelClosed => {
                    drop(sender);
                    RestoreOutcome::Cancelled
                }
            };
            let (mut manager, report) = tokio::time::timeout(Duration::from_secs(1), task)
                .await
                .expect("an executor cannot hold restoration indefinitely")
                .unwrap();
            assert_eq!(report.outcome, expected);
            assert_eq!(report.attempts, 1);
            assert!(
                observed.try_recv().is_err(),
                "DC and retries must never start"
            );
            if expected == RestoreOutcome::Cancelled {
                assert_eq!(store.get("station"), Some(original));
                assert!(manager.device_online("station", 1_002).unwrap().is_some());
            } else {
                assert!(store.get("station").is_none());
            }
            let _ = std::fs::remove_file(path);
        }
    }
}

#[tokio::test]
async fn cancellation_preserves_snapshot_for_a_later_recovery_attempt() {
    let path = state_path();
    let store = OutputStateStore::at_path(path.clone()).unwrap();
    store
        .save("DK", OutputSnapshot::at(true, false, Some(2), None, 1_000))
        .unwrap();
    let config = RestoreOutputsConfig {
        enabled: true,
        state_path: Some(path.clone()),
        ..RestoreOutputsConfig::default()
    };
    let mut manager = RestoreManager::with_store(config, store.clone());
    let plan = manager.device_online("DK", 1_001).unwrap().unwrap();
    let executor = FakeRestoreExecutor::default();
    let (sender, mut cancel) = watch::channel(true);
    let report = manager
        .run_restore(&plan, &executor, &mut cancel)
        .await
        .unwrap();
    assert_eq!(report.outcome, RestoreOutcome::Cancelled);
    assert!(store.get("DK").is_some());
    drop(sender);
    let _ = std::fs::remove_file(path);
}

#[tokio::test(start_paused = true)]
async fn restore_worker_rejects_unclaimed_disabled_or_replayed_plan() {
    let path = state_path();
    let store = OutputStateStore::at_path(path.clone()).unwrap();
    store
        .save(
            "station",
            OutputSnapshot::at(true, false, Some(2), None, 1_000),
        )
        .unwrap();
    let config = restore_config(path.clone(), RestoreOutputsConfig::default());
    let mut manager = RestoreManager::with_store(config.clone(), store.clone());
    let mut other = RestoreManager::with_store(config.clone(), store.clone());
    let mut disabled = RestoreManager::with_store(
        RestoreOutputsConfig {
            enabled: false,
            ..config
        },
        store.clone(),
    );
    let released = manager.device_online("station", 1_001).unwrap().unwrap();
    manager.release_plan(&released);
    let current = manager.device_online("station", 1_001).unwrap().unwrap();
    let foreign = other.device_online("station", 1_001).unwrap().unwrap();
    let mut altered = current.clone();
    altered.target_ac = !altered.target_ac;

    let (started, mut observed) = tokio::sync::mpsc::unbounded_channel();
    let forbidden = StallingRestoreExecutor {
        stall_read: true,
        started,
    };
    let (_sender, mut cancellation) = watch::channel(false);
    for plan in [&released, &foreign, &altered] {
        assert!(matches!(
            manager
                .run_restore(plan, &forbidden, &mut cancellation)
                .await,
            Err(PecronError::InvalidInput(_))
        ));
    }
    assert!(matches!(
        disabled
            .run_restore(&current, &forbidden, &mut cancellation)
            .await,
        Err(PecronError::InvalidInput(_))
    ));
    manager.release_plan(&foreign);
    manager.release_plan(&altered);
    assert!(manager.device_online("station", 1_002).unwrap().is_none());
    let executor = FakeRestoreExecutor {
        state: Mutex::new((Some(false), Some(false))),
        apply_writes: true,
        ..Default::default()
    };
    assert_eq!(
        manager
            .run_restore(&current, &executor, &mut cancellation)
            .await
            .unwrap()
            .outcome,
        RestoreOutcome::Restored
    );
    assert_eq!(
        &*executor.writes.lock().unwrap(),
        &[(ControlAlias::Ac, true)]
    );
    assert!(matches!(
        manager
            .run_restore(&current, &forbidden, &mut cancellation)
            .await,
        Err(PecronError::InvalidInput(_))
    ));
    assert!(
        observed.try_recv().is_err(),
        "invalid plans must never reach the executor"
    );
    assert!(store.get("station").is_none());
    std::fs::remove_file(path).unwrap();
}
