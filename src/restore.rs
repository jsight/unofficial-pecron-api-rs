//! Explicit output capture and retry-based AC/DC restoration.
//!
//! [`RestoreManager`] is driven by the host's online/offline events. It never
//! starts a thread or task. An online event yields a bounded [`RestorePlan`];
//! the application decides when to run that plan and supplies a cancellable
//! future plus a live output reader/writer.

use std::{
    collections::HashMap,
    path::Path,
    sync::Arc,
    time::{Duration, SystemTime},
};

use async_trait::async_trait;
use tokio::{
    sync::watch,
    time::{Instant, sleep, sleep_until},
};

use crate::{
    ControlAlias, DeviceTelemetry, PecronError, Result,
    config::RestoreOutputsConfig,
    output_state::{
        MICROSECONDS_PER_SECOND, OutputSnapshot, OutputStateStore, microseconds_as_seconds,
        unix_microseconds,
    },
};

mod managed;

pub use managed::{ManagedOutputRestore, OutputRestoreEvents, OutputRestoreRuntime};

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
    claim: Arc<()>,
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
    healthy_outputs: HashMap<String, (Option<bool>, Option<bool>)>,
    last_offline: HashMap<String, i128>,
    last_online: HashMap<String, i128>,
    claimed: HashMap<String, RestorePlan>,
    running: HashMap<String, bool>,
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
            healthy_outputs: HashMap::new(),
            last_offline: HashMap::new(),
            last_online: HashMap::new(),
            claimed: HashMap::new(),
            running: HashMap::new(),
        }
    }

    pub fn state_path(&self) -> &Path {
        self.store.path()
    }

    /// Remember the latest independently observed AC/DC states while the
    /// battery is above the configured restore thresholds. Hosts should call
    /// this with fresh, merged device readings during normal monitoring.
    /// Missing switch fields leave their last healthy observation intact.
    ///
    /// Returns `true` when this reading is healthy enough to update the
    /// remembered output state, even if neither switch field is present.
    pub fn observe_outputs_while_healthy(
        &mut self,
        device_key: &str,
        values: &serde_json::Value,
    ) -> bool {
        if !self.config.enabled {
            return false;
        }
        let telemetry = DeviceTelemetry::from_json(values).unwrap_or_default();
        let threshold_pct = i32::from(self.config.shutdown_threshold_pct.unwrap_or(10));
        let soc_is_healthy = restore_soc(values).is_some_and(|soc| soc > i64::from(threshold_pct));
        let voltage_is_healthy = self
            .config
            .shutdown_threshold_voltage
            .is_none_or(|threshold| telemetry.voltage.is_some_and(|voltage| voltage > threshold));
        if !soc_is_healthy || !voltage_is_healthy {
            return false;
        }

        let remembered = self
            .healthy_outputs
            .entry(device_key.to_owned())
            .or_default();
        if let Some(ac_on) = restore_switch(values, "ac_switch_hm", telemetry.ac_switch) {
            remembered.0 = Some(ac_on);
        }
        if let Some(dc_on) = restore_switch(values, "dc_switch_hm", telemetry.dc_switch) {
            remembered.1 = Some(dc_on);
        }
        true
    }

    /// Clear a device's remembered healthy switch values when the host starts
    /// a new observation session or discards its local monitoring state.
    pub fn clear_observed_outputs(&mut self, device_key: &str) -> bool {
        self.healthy_outputs.remove(device_key).is_some()
    }

    /// Record every offline transition and snapshot only when configured
    /// low-SoC or low-voltage evidence indicates a battery shutdown.
    pub fn device_offline(
        &mut self,
        device_key: &str,
        values: &serde_json::Value,
        now_unix_seconds: i64,
    ) -> Result<bool> {
        self.device_offline_at(
            device_key,
            values,
            i128::from(now_unix_seconds) * MICROSECONDS_PER_SECOND,
        )
    }

    /// Record an offline event at wall-clock microsecond precision.
    pub fn device_offline_at_time(
        &mut self,
        device_key: &str,
        values: &serde_json::Value,
        now: SystemTime,
    ) -> Result<bool> {
        self.device_offline_at(device_key, values, unix_microseconds(now))
    }

    fn device_offline_at(
        &mut self,
        device_key: &str,
        values: &serde_json::Value,
        now_unix_microseconds: i128,
    ) -> Result<bool> {
        self.last_offline
            .insert(device_key.to_owned(), now_unix_microseconds);
        if !self.config.enabled {
            return Ok(false);
        }
        let telemetry = DeviceTelemetry::from_json(values).unwrap_or_default();
        let threshold_pct = self.config.shutdown_threshold_pct.unwrap_or(10) as i64;
        let soc = restore_soc(values);
        let pct_crossed = soc.is_some_and(|soc| soc <= threshold_pct);
        let voltage_crossed = self
            .config
            .shutdown_threshold_voltage
            .zip(telemetry.voltage)
            .is_some_and(|(threshold, voltage)| voltage <= threshold);
        if !pct_crossed && !voltage_crossed {
            return Ok(false);
        }
        // Keep the healthy observation until a new online period explicitly
        // starts another session. Upstream receives duplicate offline events
        // without consuming its pre-shutdown output record, and a failed disk
        // write must leave that record available for the next attempt.
        let (remembered_ac, remembered_dc) = self
            .healthy_outputs
            .get(device_key)
            .copied()
            .unwrap_or_default();
        let snapshot = OutputSnapshot::at_unix_microseconds(
            remembered_ac
                .or_else(|| restore_switch(values, "ac_switch_hm", telemetry.ac_switch))
                .unwrap_or(false),
            remembered_dc
                .or_else(|| restore_switch(values, "dc_switch_hm", telemetry.dc_switch))
                .unwrap_or(false),
            soc,
            telemetry.voltage,
            now_unix_microseconds,
        );
        self.store.save(device_key, snapshot)?;
        if let Some(superseded) = self.running.get_mut(device_key) {
            *superseded = true;
        }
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
        self.device_online_with_timestamp(
            device_key,
            i128::from(now_unix_seconds) * MICROSECONDS_PER_SECOND,
        )
    }

    /// Check restore eligibility at wall-clock microsecond precision.
    pub fn device_online_at_time(
        &mut self,
        device_key: &str,
        now: SystemTime,
    ) -> Result<Option<RestorePlan>> {
        self.device_online_with_timestamp(device_key, unix_microseconds(now))
    }

    fn device_online_with_timestamp(
        &mut self,
        device_key: &str,
        now_unix_microseconds: i128,
    ) -> Result<Option<RestorePlan>> {
        // Start a new observation session for hosts delivering a transition.
        self.clear_observed_outputs(device_key);
        self.device_online_at(device_key, now_unix_microseconds, None)
    }

    fn device_online_at(
        &mut self,
        device_key: &str,
        now_unix_microseconds: i128,
        offline_elapsed: Option<Duration>,
    ) -> Result<Option<RestorePlan>> {
        self.last_online
            .insert(device_key.to_owned(), now_unix_microseconds);
        if !self.config.enabled {
            return Ok(None);
        }
        if self.claimed.contains_key(device_key) || self.running.contains_key(device_key) {
            return Ok(None);
        }
        let Some(snapshot) = self.store.get(device_key) else {
            return Ok(None);
        };
        let age = snapshot.age_microseconds(now_unix_microseconds);
        let max_age = i128::from(self.config.snapshot_max_age_seconds.unwrap_or(86_400))
            * MICROSECONDS_PER_SECOND;
        let Some(age) = age.filter(|age| *age <= max_age) else {
            self.store.clear(device_key)?;
            return Ok(None);
        };
        let minimum_offline = self.config.minimum_offline_seconds.unwrap_or(120);
        let too_brief = match offline_elapsed {
            Some(elapsed) => elapsed < Duration::from_secs(minimum_offline),
            None => self.last_offline.get(device_key).is_some_and(|offline| {
                now_unix_microseconds - offline
                    < i128::from(minimum_offline) * MICROSECONDS_PER_SECOND
            }),
        };
        if too_brief {
            return Ok(None);
        }
        let plan = RestorePlan {
            device_key: device_key.to_owned(),
            target_ac: snapshot.ac_on,
            target_dc: snapshot.dc_on,
            snapshot_age_seconds: microseconds_as_seconds(age),
            claim: Arc::new(()),
        };
        self.claimed.insert(device_key.to_owned(), plan.clone());
        Ok(Some(plan))
    }

    fn owns_plan(&self, plan: &RestorePlan) -> bool {
        self.claimed
            .get(&plan.device_key)
            .is_some_and(|claimed| Arc::ptr_eq(&claimed.claim, &plan.claim) && claimed == plan)
    }

    /// Release an online-event plan that the host chose not to execute.
    pub fn release_plan(&mut self, plan: &RestorePlan) {
        if self.owns_plan(plan) {
            self.claimed.remove(&plan.device_key);
        }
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
        let attempt = self.begin_restore(plan)?;
        let guard = RestoreRunGuard {
            manager: self,
            device_key: &plan.device_key,
        };
        let report = attempt.run(executor, cancellation, true).await;
        guard.manager.finish_restore(plan, report)
    }

    fn begin_restore(&mut self, plan: &RestorePlan) -> Result<RestoreAttempt> {
        if !self.config.enabled || !self.owns_plan(plan) {
            return Err(PecronError::InvalidInput(
                "output restore requires a current plan issued by this manager".into(),
            ));
        }
        self.claimed.remove(&plan.device_key);
        let timeout = Duration::from_secs(self.config.retry_timeout_seconds.unwrap_or(600));
        let Some(deadline) = Instant::now().checked_add(timeout) else {
            return Err(PecronError::InvalidInput(
                "output restore timeout is too large".into(),
            ));
        };
        self.running.insert(plan.device_key.clone(), false);
        Ok(RestoreAttempt {
            plan: plan.clone(),
            interval: Duration::from_secs(self.config.retry_interval_seconds.unwrap_or(30).max(1)),
            deadline,
        })
    }

    fn finish_restore(
        &mut self,
        plan: &RestorePlan,
        report: RestoreReport,
    ) -> Result<RestoreReport> {
        let superseded = self
            .running
            .remove(&plan.device_key)
            .expect("a restore attempt remains tracked until it finishes");
        if report.outcome != RestoreOutcome::Cancelled && !superseded {
            self.store.clear(&plan.device_key)?;
        }
        Ok(report)
    }
}

struct RestoreRunGuard<'a> {
    manager: &'a mut RestoreManager,
    device_key: &'a str,
}

impl Drop for RestoreRunGuard<'_> {
    fn drop(&mut self) {
        self.manager.running.remove(self.device_key);
    }
}

struct RestoreAttempt {
    plan: RestorePlan,
    interval: Duration,
    deadline: Instant,
}

impl RestoreAttempt {
    async fn run(
        &self,
        executor: &dyn RestoreActionExecutor,
        cancellation: &mut watch::Receiver<bool>,
        retry_unobserved_outputs: bool,
    ) -> RestoreReport {
        let Self {
            plan,
            interval,
            deadline,
        } = self;
        let (interval, deadline) = (*interval, *deadline);
        let mut attempts = 0;
        let mut failures = Vec::new();
        let outcome = 'restore: loop {
            if *cancellation.borrow() || cancellation.has_changed().is_err() {
                break RestoreOutcome::Cancelled;
            }
            if Instant::now() >= deadline {
                break RestoreOutcome::TimedOut;
            }
            attempts += 1;
            let current = match restore_operation(
                deadline,
                cancellation,
                executor.current_output_state(&plan.device_key),
            )
            .await
            {
                Ok(result) => result.unwrap_or((None, None)),
                Err(outcome) => break outcome,
            };
            if current == (Some(plan.target_ac), Some(plan.target_dc)) {
                break RestoreOutcome::Restored;
            }
            for (alias, label, observed, desired) in [
                (ControlAlias::Ac, "set_ac", current.0, plan.target_ac),
                (ControlAlias::Dc, "set_dc", current.1, plan.target_dc),
            ] {
                if observed == Some(desired) || (observed.is_none() && !retry_unobserved_outputs) {
                    continue;
                }
                match restore_operation(
                    deadline,
                    cancellation,
                    executor.set_output(&plan.device_key, alias, desired),
                )
                .await
                {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => failures.push(format!("{label} failed: {error}")),
                    Err(outcome) => {
                        failures.push(format!(
                            "{label} did not complete before restoration stopped"
                        ));
                        break 'restore outcome;
                    }
                }
            }
            if let Err(outcome) = restore_operation(deadline, cancellation, sleep(interval)).await {
                break outcome;
            }
        };
        RestoreReport {
            outcome,
            attempts,
            failures,
        }
    }
}

async fn restore_operation<T>(
    deadline: Instant,
    cancellation: &mut watch::Receiver<bool>,
    operation: impl std::future::Future<Output = T>,
) -> std::result::Result<T, RestoreOutcome> {
    if *cancellation.borrow() || cancellation.has_changed().is_err() {
        return Err(RestoreOutcome::Cancelled);
    }
    if Instant::now() >= deadline {
        return Err(RestoreOutcome::TimedOut);
    }
    let result = tokio::select! {
        biased;
        _ = async { let _ = cancellation.wait_for(|cancelled| *cancelled).await; } => Err(RestoreOutcome::Cancelled),
        _ = sleep_until(deadline) => Err(RestoreOutcome::TimedOut),
        result = operation => Ok(result),
    }?;
    if *cancellation.borrow() || cancellation.has_changed().is_err() {
        Err(RestoreOutcome::Cancelled)
    } else if Instant::now() >= deadline {
        Err(RestoreOutcome::TimedOut)
    } else {
        Ok(result)
    }
}

/// Match `monitor_data.extract_soc`: inspect the nested host packet first,
/// accept numeric JSON values and decimal strings, truncate toward zero, then
/// fall back to the top-level battery percentage when the host value is not
/// usable.
fn restore_soc(values: &serde_json::Value) -> Option<i64> {
    let host_soc = values
        .get("host_packet_data_jdb")
        .and_then(|host| match host {
            serde_json::Value::Object(object) => {
                object.get("host_packet_electric_percentage").cloned()
            }
            serde_json::Value::String(encoded) => {
                serde_json::from_str::<serde_json::Value>(encoded)
                    .ok()?
                    .get("host_packet_electric_percentage")
                    .cloned()
            }
            _ => None,
        });
    host_soc
        .as_ref()
        .and_then(python_float_to_integer)
        .or_else(|| {
            values
                .get("battery_percentage")
                .and_then(python_float_to_integer)
        })
}

fn python_float_to_integer(value: &serde_json::Value) -> Option<i64> {
    let number = match value {
        serde_json::Value::Number(number) => number.as_f64()?,
        serde_json::Value::String(text) => text.trim().parse::<f64>().ok()?,
        serde_json::Value::Bool(value) => f64::from(u8::from(*value)),
        _ => return None,
    };
    number.is_finite().then_some(number.trunc() as i64)
}

/// Preserve the source helper's raw `dict.get` semantics for saved output
/// switches. A present null or unrecognized scalar is observed as false;
/// absent fields remain eligible for the final shutdown sample. Python treats
/// non-empty JSON arrays and objects as truthy; empty containers are false.
fn restore_switch(
    values: &serde_json::Value,
    key: &str,
    nested_fallback: Option<bool>,
) -> Option<bool> {
    values
        .get(key)
        .map(|value| match value {
            serde_json::Value::Null => false,
            serde_json::Value::Bool(value) => *value,
            serde_json::Value::Number(value) => value.as_f64().is_some_and(|number| number != 0.0),
            serde_json::Value::String(value) => {
                matches!(value.to_ascii_uppercase().as_str(), "ON" | "TRUE" | "1")
            }
            serde_json::Value::Array(values) => !values.is_empty(),
            serde_json::Value::Object(values) => !values.is_empty(),
        })
        .or(nested_fallback)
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
