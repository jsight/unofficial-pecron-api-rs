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
fn snapshot_timestamps_are_utc_iso_and_malformed_dates_age_as_infinity() {
    let epoch = OutputSnapshot::at(true, false, Some(1), None, 0);
    assert_eq!(epoch.snapshotted_at, "1970-01-01T00:00:00+00:00");
    assert_eq!(epoch.age_seconds(10), 10.0);
    let offset = OutputSnapshot {
        snapshotted_at: "1970-01-01T01:00:00+01:00".into(),
        ..epoch.clone()
    };
    assert_eq!(offset.age_seconds(10), 10.0);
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
    assert!(
        restarted
            .device_online("persisted", 5_002)
            .unwrap()
            .is_some()
    );
    let _ = std::fs::remove_file(path);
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
