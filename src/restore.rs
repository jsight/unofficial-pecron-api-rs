//! Explicit output capture and retry-based AC/DC restoration.
//!
//! [`RestoreManager`] is driven by the host's online/offline events. It never
//! starts a thread or task. An online event yields a bounded [`RestorePlan`];
//! the application decides when to run that plan and supplies a cancellable
//! future plus a live output reader/writer.

use std::{
    collections::{HashMap, HashSet},
    path::Path,
    time::Duration,
};

use async_trait::async_trait;
use tokio::{
    sync::watch,
    time::{Instant, sleep},
};

use crate::{
    ControlAlias, DeviceTelemetry, PecronError, Result,
    config::RestoreOutputsConfig,
    output_state::{OutputSnapshot, OutputStateStore},
};

/// Reconciles observed states through the already configured control path.
#[async_trait]
pub trait RestoreActionExecutor: Send + Sync {
    async fn current_output_state(&self, device_key: &str) -> Result<(Option<bool>, Option<bool>)>;
    async fn set_output(&self, device_key: &str, output: ControlAlias, enabled: bool)
    -> Result<()>;
}

/// Target values captured when the device shut down at low battery.
#[derive(Debug, Clone, PartialEq)]
pub struct RestorePlan {
    pub device_key: String,
    pub target_ac: bool,
    pub target_dc: bool,
    pub snapshot_age_seconds: f64,
}

/// Outcome after running a restore plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RestoreOutcome {
    Restored,
    TimedOut,
    Cancelled,
}

/// Summary of a restore attempt, including isolated AC/DC command failures.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreReport {
    pub outcome: RestoreOutcome,
    pub attempts: u32,
    pub failures: Vec<String>,
}

/// State machine matching the upstream low-battery snapshot and online retry
/// policy. Defaults are 10% SoC, 120 seconds offline, 30-second retries, a
/// 600-second retry window, and a one-day snapshot age limit.
pub struct RestoreManager {
    config: RestoreOutputsConfig,
    store: OutputStateStore,
    last_offline: HashMap<String, i64>,
    last_online: HashMap<String, i64>,
    claimed: HashSet<String>,
}

impl RestoreManager {
    pub fn new(config: RestoreOutputsConfig) -> Result<Self> {
        validate_restore_limits(&config)?;
        let store = OutputStateStore::new(config.state_path.as_deref())?;
        Ok(Self::with_store(config, store))
    }

    pub fn with_store(config: RestoreOutputsConfig, store: OutputStateStore) -> Self {
        Self {
            config,
            store,
            last_offline: HashMap::new(),
            last_online: HashMap::new(),
            claimed: HashSet::new(),
        }
    }

    pub fn state_path(&self) -> &Path {
        self.store.path()
    }

    /// Record every offline transition and snapshot only when configured
    /// low-SoC or low-voltage evidence indicates a battery shutdown.
    pub fn device_offline(
        &mut self,
        device_key: &str,
        values: &serde_json::Value,
        now_unix_seconds: i64,
    ) -> Result<bool> {
        self.last_offline
            .insert(device_key.to_owned(), now_unix_seconds);
        if !self.config.enabled {
            return Ok(false);
        }
        let telemetry = DeviceTelemetry::from_json(values).unwrap_or_default();
        let threshold_pct = self.config.shutdown_threshold_pct.unwrap_or(10) as i64;
        let pct_crossed = telemetry
            .battery_percentage
            .is_some_and(|soc| soc as i64 <= threshold_pct);
        let voltage_crossed = self
            .config
            .shutdown_threshold_voltage
            .zip(telemetry.voltage)
            .is_some_and(|(threshold, voltage)| voltage <= threshold);
        if !pct_crossed && !voltage_crossed {
            return Ok(false);
        }
        let snapshot = OutputSnapshot::at(
            telemetry.ac_switch.unwrap_or(false),
            telemetry.dc_switch.unwrap_or(false),
            telemetry.battery_percentage.map(i64::from),
            telemetry.voltage,
            now_unix_seconds,
        );
        self.store.save(device_key, snapshot)?;
        Ok(true)
    }

    /// Record every online transition and return a plan only when a saved
    /// snapshot is fresh, restoration is enabled, and the offline gap is long
    /// enough. A persisted snapshot remains eligible after process restart.
    pub fn device_online(
        &mut self,
        device_key: &str,
        now_unix_seconds: i64,
    ) -> Result<Option<RestorePlan>> {
        self.last_online
            .insert(device_key.to_owned(), now_unix_seconds);
        if !self.config.enabled {
            return Ok(None);
        }
        if self.claimed.contains(device_key) {
            return Ok(None);
        }
        let Some(snapshot) = self.store.get(device_key) else {
            return Ok(None);
        };
        let age = snapshot.age_seconds(now_unix_seconds);
        let max_age = self.config.snapshot_max_age_seconds.unwrap_or(86_400) as f64;
        if age > max_age {
            self.store.clear(device_key)?;
            return Ok(None);
        }
        let minimum_offline = self.config.minimum_offline_seconds.unwrap_or(120) as i64;
        if self
            .last_offline
            .get(device_key)
            .is_some_and(|offline| now_unix_seconds - offline < minimum_offline)
        {
            return Ok(None);
        }
        self.claimed.insert(device_key.to_owned());
        Ok(Some(RestorePlan {
            device_key: device_key.to_owned(),
            target_ac: snapshot.ac_on,
            target_dc: snapshot.dc_on,
            snapshot_age_seconds: age,
        }))
    }

    /// Release an online-event plan that the host chose not to execute.
    pub fn release_plan(&mut self, plan: &RestorePlan) {
        self.claimed.remove(&plan.device_key);
    }

    /// Retry until observed outputs match, the configured timeout expires, or
    /// the caller's watch channel is set/closed. AC and DC failures are isolated
    /// so one failed output does not prevent attempting the other.
    pub async fn run_restore(
        &mut self,
        plan: &RestorePlan,
        executor: &dyn RestoreActionExecutor,
        cancellation: &mut watch::Receiver<bool>,
    ) -> Result<RestoreReport> {
        let interval = Duration::from_secs(self.config.retry_interval_seconds.unwrap_or(30).max(1));
        let timeout = Duration::from_secs(self.config.retry_timeout_seconds.unwrap_or(600));
        let started = Instant::now();
        let mut attempts = 0;
        let mut failures = Vec::new();
        let outcome = loop {
            if *cancellation.borrow() {
                break RestoreOutcome::Cancelled;
            }
            if started.elapsed() >= timeout {
                self.store.clear(&plan.device_key)?;
                break RestoreOutcome::TimedOut;
            }
            attempts += 1;
            let current = executor
                .current_output_state(&plan.device_key)
                .await
                .unwrap_or((None, None));
            if current == (Some(plan.target_ac), Some(plan.target_dc)) {
                self.store.clear(&plan.device_key)?;
                break RestoreOutcome::Restored;
            }
            if current.0 != Some(plan.target_ac) {
                if let Err(error) = executor
                    .set_output(&plan.device_key, ControlAlias::Ac, plan.target_ac)
                    .await
                {
                    failures.push(format!("set_ac failed: {error}"));
                }
            }
            if current.1 != Some(plan.target_dc) {
                if let Err(error) = executor
                    .set_output(&plan.device_key, ControlAlias::Dc, plan.target_dc)
                    .await
                {
                    failures.push(format!("set_dc failed: {error}"));
                }
            }
            let wait_for = interval.min(timeout.saturating_sub(started.elapsed()));
            if wait_for.is_zero() {
                continue;
            }
            tokio::select! {
                _ = sleep(wait_for) => {},
                changed = cancellation.changed() => {
                    if changed.is_err() || *cancellation.borrow() { break RestoreOutcome::Cancelled; }
                }
            }
        };
        self.claimed.remove(&plan.device_key);
        Ok(RestoreReport {
            outcome,
            attempts,
            failures,
        })
    }
}

/// Adapter allowing rule-engine's TSL-gated router to execute restore plans.
#[async_trait]
impl RestoreActionExecutor for crate::rules::RoutedRuleExecutor {
    async fn current_output_state(&self, device_key: &str) -> Result<(Option<bool>, Option<bool>)> {
        self.read_outputs(device_key).await
    }

    async fn set_output(
        &self,
        device_key: &str,
        output: ControlAlias,
        enabled: bool,
    ) -> Result<()> {
        crate::rules::RuleActionExecutor::set_control(self, device_key, output, enabled).await
    }
}

pub(crate) fn validate_restore_limits(config: &RestoreOutputsConfig) -> Result<()> {
    if config.shutdown_threshold_pct.is_some_and(|pct| pct > 100)
        || config
            .shutdown_threshold_voltage
            .is_some_and(|volts| !volts.is_finite() || volts <= 0.0)
    {
        return Err(PecronError::InvalidInput(
            "restore-output thresholds must be a percentage up to 100 or a positive voltage".into(),
        ));
    }
    Ok(())
}
