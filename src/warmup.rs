//! Bounded, model-aware cloud reporting warm-up for MQTT monitoring.
//!
//! This is an explicit monitor policy. It writes only the TSL-gated cloud
//! `high_frequency_reporting` property, never routes through Wi-Fi/BLE/MQTT
//! controls, and schedules a value-zero cleanup even if the owning future is
//! cancelled or dropped.

use std::{collections::HashMap, sync::Arc, time::Duration};

use async_trait::async_trait;
use tokio::{
    sync::{Mutex, oneshot},
    task::JoinHandle,
    time::{Instant, sleep, timeout},
};

use crate::{CloudClient, Device, PecronError, PropertyValue, Result, TslProperty};

const MAX_WARMUP: Duration = Duration::from_secs(60 * 60);
const MAX_STAGGER: Duration = Duration::from_secs(30);
const MAX_WRITE_TIME: Duration = Duration::from_secs(10);

/// Policy for the temporary MQTT reporting cadence boost.
#[derive(Debug, Clone, Copy)]
pub struct HighFrequencyWarmupPolicy {
    /// Callers set this only when the MQTT session is connected and the
    /// selected mode permits cloud control writes.
    pub enabled: bool,
    /// Maximum time to leave high-frequency reporting enabled.
    pub duration: Duration,
    /// Delay between writes to different devices to limit cloud request bursts.
    pub stagger: Duration,
}

impl Default for HighFrequencyWarmupPolicy {
    fn default() -> Self {
        Self {
            enabled: true,
            duration: Duration::from_secs(60),
            stagger: Duration::from_secs(1),
        }
    }
}

/// One device considered by the warm-up policy.
#[derive(Debug, Clone)]
pub struct HighFrequencyWarmupTarget {
    /// Bound cloud device identity.
    pub device: Device,
    /// Product model used for model-specific behavior.
    pub model: String,
    /// Latest cloud online flag, if known.
    pub online: Option<bool>,
}

/// Observable counts for warm-up and cleanup without retaining vendor error
/// bodies or other cloud response text.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HighFrequencyWarmupReport {
    /// Devices successfully switched to reporting value 3.
    pub enabled_devices: usize,
    /// Known-offline devices skipped without a write.
    pub skipped_offline: usize,
    /// Models where the setting is a documented no-op.
    pub skipped_ineffective_model: usize,
    /// Enable requests that failed, timed out, or were rejected.
    pub enable_failures: usize,
    /// Devices sent the restore value 0.
    pub restored_devices: usize,
    /// Restore requests that failed, timed out, or were rejected.
    pub restore_failures: usize,
}

/// Injectable cloud write boundary for hardware-free tests and embeddings.
#[async_trait]
pub trait HighFrequencyReportingControl: Send + Sync {
    /// Set the transient reporting cadence. `true` means the cloud accepted
    /// the write; `false` means the TSL did not advertise the writable field
    /// or the cloud rejected the device command.
    async fn set_reporting(&self, device: &Device, value: i64) -> Result<bool>;
}

/// Cloud REST implementation that requires a writable TSL property before
/// sending any cadence command.
pub struct CloudHighFrequencyReportingControl {
    client: Arc<Mutex<CloudClient>>,
    properties: Mutex<HashMap<String, Option<TslProperty>>>,
}

impl CloudHighFrequencyReportingControl {
    pub fn new(client: Arc<Mutex<CloudClient>>) -> Self {
        Self {
            client,
            properties: Mutex::new(HashMap::new()),
        }
    }

    async fn writable_property(&self, device: &Device) -> Result<Option<TslProperty>> {
        let key = device.product_key.to_ascii_lowercase();
        if let Some(property) = self.properties.lock().await.get(&key).cloned() {
            return Ok(property);
        }
        let properties = self.client.lock().await.get_product_tsl(device).await?;
        let property = properties
            .into_iter()
            .find(|property| property.code == "high_frequency_reporting" && property.writable);
        self.properties.lock().await.insert(key, property.clone());
        Ok(property)
    }
}

#[async_trait]
impl HighFrequencyReportingControl for CloudHighFrequencyReportingControl {
    async fn set_reporting(&self, device: &Device, value: i64) -> Result<bool> {
        let Some(property) = self.writable_property(device).await? else {
            return Ok(false);
        };
        let result = self
            .client
            .lock()
            .await
            .set_tsl_property(device, &property, PropertyValue::Integer(value))
            .await?;
        Ok(result.success)
    }
}

/// Active one-shot cadence warm-up. Drop starts best-effort cleanup in a
/// runtime-owned task; callers should use [`Self::finish`] to await it and read
/// the cleanup report.
pub struct HighFrequencyWarmupSession {
    report: HighFrequencyWarmupReport,
    deadline: Option<Instant>,
    cleanup_signal: Option<oneshot::Sender<()>>,
    cleanup_task: Option<JoinHandle<(usize, usize)>>,
}

impl HighFrequencyWarmupSession {
    /// Enable the transient cadence for effective, not-known-offline devices.
    /// The caller is responsible for setting `policy.enabled` only for a
    /// connected MQTT session in Automatic/CloudOnly mode.
    pub async fn start(
        policy: HighFrequencyWarmupPolicy,
        targets: impl IntoIterator<Item = HighFrequencyWarmupTarget>,
        control: Arc<dyn HighFrequencyReportingControl>,
    ) -> Result<Self> {
        if policy.duration > MAX_WARMUP || policy.stagger > MAX_STAGGER {
            return Err(PecronError::InvalidInput(
                "high-frequency warm-up duration or write stagger exceeds its bound".into(),
            ));
        }
        let mut report = HighFrequencyWarmupReport::default();
        let targets = targets.into_iter().collect::<Vec<_>>();
        let mut eligible = Vec::new();
        for target in targets {
            if !high_frequency_reporting_effective(&target.model) {
                report.skipped_ineffective_model += 1;
            } else if target.online == Some(false) {
                report.skipped_offline += 1;
            } else {
                eligible.push(target.device);
            }
        }
        if !policy.enabled || policy.duration.is_zero() || eligible.is_empty() {
            return Ok(Self {
                report,
                deadline: None,
                cleanup_signal: None,
                cleanup_task: None,
            });
        }

        let attempted = Arc::new(Mutex::new(Vec::<Device>::new()));
        let cleanup_targets = attempted.clone();
        let cleanup_control = control.clone();
        let cleanup_stagger = policy.stagger;
        let (cleanup_signal, cleanup_receiver) = oneshot::channel();
        let cleanup_task = tokio::spawn(async move {
            if cleanup_receiver.await.is_err() {
                // Dropping the session cancels the sender; that is the cleanup
                // signal for early return or task cancellation.
            }
            let devices = cleanup_targets.lock().await.clone();
            let mut restored = 0;
            let mut failures = 0;
            for (index, device) in devices.iter().enumerate() {
                let result =
                    timeout(MAX_WRITE_TIME, cleanup_control.set_reporting(device, 0)).await;
                match result {
                    Ok(Ok(true)) => restored += 1,
                    Ok(Ok(false)) | Ok(Err(_)) | Err(_) => failures += 1,
                }
                if !cleanup_stagger.is_zero() && index + 1 < devices.len() {
                    sleep(cleanup_stagger).await;
                }
            }
            (restored, failures)
        });

        for (index, device) in eligible.iter().enumerate() {
            // Track before the request so cancellation with an uncertain HTTP
            // result still schedules a value-zero restore.
            attempted.lock().await.push(device.clone());
            match timeout(MAX_WRITE_TIME, control.set_reporting(device, 3)).await {
                Ok(Ok(true)) => report.enabled_devices += 1,
                Ok(Ok(false)) | Ok(Err(_)) | Err(_) => report.enable_failures += 1,
            }
            if !policy.stagger.is_zero() && index + 1 < eligible.len() {
                sleep(policy.stagger).await;
            }
        }

        Ok(Self {
            report,
            deadline: Some(Instant::now() + policy.duration),
            cleanup_signal: Some(cleanup_signal),
            cleanup_task: Some(cleanup_task),
        })
    }

    /// Deadline after which the caller should restore the normal cadence.
    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    /// Counts collected while attempting to enable reporting. The returned
    /// reference is stable for the rest of this session.
    pub fn report(&self) -> &HighFrequencyWarmupReport {
        &self.report
    }

    /// Await the restore requests and return their sanitized counts.
    pub async fn finish(mut self) -> HighFrequencyWarmupReport {
        if let Some(signal) = self.cleanup_signal.take() {
            let _ = signal.send(());
        }
        if let Some(task) = self.cleanup_task.take() {
            match task.await {
                Ok((restored, failures)) => {
                    self.report.restored_devices = restored;
                    self.report.restore_failures = failures;
                }
                Err(_) => self.report.restore_failures += 1,
            }
        }
        self.report.clone()
    }
}

/// Return false for the upstream models where the control has no effect.
pub fn high_frequency_reporting_effective(model: &str) -> bool {
    let normalized = model
        .chars()
        .filter(|character| character.is_ascii_alphanumeric())
        .flat_map(char::to_uppercase)
        .collect::<String>();
    !matches!(normalized.as_str(), "E3600" | "E3600LFP")
}

#[cfg(test)]
#[path = "warmup_tests.rs"]
mod tests;
