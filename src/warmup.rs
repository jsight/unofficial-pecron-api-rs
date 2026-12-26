//! Bounded, model-aware cloud reporting warm-up for MQTT monitoring.
//!
//! This is an explicit monitor policy. It writes only the TSL-gated cloud
//! `high_frequency_reporting` property, uses REST first with typed cloud-MQTT
//! fallback when configured, and schedules a value-zero cleanup even if the
//! owning future is cancelled or dropped.

use std::{collections::HashMap, sync::Arc, time::Duration};

use async_trait::async_trait;
use tokio::{
    sync::{Mutex, oneshot, watch},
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

/// Cloud implementation that requires a writable TSL property before sending
/// a cadence command, preferring REST and optionally falling back to typed MQTT.
pub struct CloudHighFrequencyReportingControl {
    client: Arc<Mutex<CloudClient>>,
    properties: Mutex<HashMap<String, Option<ReportingProperty>>>,
    #[cfg(feature = "cloud-mqtt")]
    mqtt_session: Option<crate::CloudMqttControlSession>,
}

type ReportingProperty = (TslProperty, Option<u16>);

impl CloudHighFrequencyReportingControl {
    pub fn new(client: Arc<Mutex<CloudClient>>) -> Self {
        Self {
            client,
            properties: Mutex::new(HashMap::new()),
            #[cfg(feature = "cloud-mqtt")]
            mqtt_session: None,
        }
    }

    /// Enable the same REST-first, typed MQTT fallback used by ordinary
    /// non-boolean controls. Warm-up calls this with the managed monitor's
    /// replaceable MQTT session so recovery and shutdown remain consistent.
    #[cfg(feature = "cloud-mqtt")]
    pub fn with_mqtt_session(mut self, session: crate::CloudMqttControlSession) -> Self {
        self.mqtt_session = Some(session);
        self
    }

    async fn writable_property(
        &self,
        device: &Device,
    ) -> Result<Option<(TslProperty, Option<u16>)>> {
        let key = device.product_key.clone();
        if let Some(property) = self.properties.lock().await.get(&key).cloned() {
            return Ok(property);
        }
        let catalog = self
            .client
            .lock()
            .await
            .get_product_tsl_catalog(device)
            .await?;
        if !catalog.is_complete() {
            return Ok(None);
        }
        let properties = catalog.into_properties();
        let mqtt_datapoints = crate::controls::control_datapoints_for_tsl(&properties, None)?;
        let property = properties
            .into_iter()
            .find(|property| property.code == "high_frequency_reporting" && property.writable);
        let property = property.map(|property| {
            let datapoint_id = mqtt_datapoints.get(&property.code).copied();
            (property, datapoint_id)
        });
        self.properties.lock().await.insert(key, property.clone());
        Ok(property)
    }
}

#[async_trait]
impl HighFrequencyReportingControl for CloudHighFrequencyReportingControl {
    async fn set_reporting(&self, device: &Device, value: i64) -> Result<bool> {
        let Some((property, mqtt_datapoint)) = self.writable_property(device).await? else {
            return Ok(false);
        };

        #[cfg(feature = "cloud-mqtt")]
        if let (Some(session), Some(datapoint_id)) = (self.mqtt_session.as_ref(), mqtt_datapoint) {
            let rest = Arc::new(crate::CloudRestControlBackend::new_shared(
                self.client.clone(),
            ));
            let mqtt = Arc::new(crate::CloudMqttControlBackend::new_for_device_session(
                session.clone(),
                device,
                HashMap::from([(property.code.clone(), datapoint_id)]),
            )?);
            let router = crate::ControlRouter::new(vec![rest, mqtt]);
            return router
                .set(device, &property, PropertyValue::Integer(value), false)
                .await
                .map(|_| true);
        }

        #[cfg(not(feature = "cloud-mqtt"))]
        let _ = mqtt_datapoint;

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
    renewal_requested: Option<watch::Receiver<bool>>,
}

/// The renewal worker's handle for requesting an early reporting reset.
pub struct WarmupRenewal {
    request: watch::Sender<bool>,
    finished: oneshot::Receiver<()>,
}

/// Owned by the warm-up through its last reset attempt.
pub struct WarmupRenewalLease {
    request: watch::Receiver<bool>,
    _finished: oneshot::Sender<()>,
}

impl WarmupRenewal {
    /// Pair a renewal worker with the work that must drain before it suspends
    /// either cloud transport. Drop the lease if warm-up does not start.
    pub fn coordinate() -> (Self, WarmupRenewalLease) {
        let (request, requested) = watch::channel(false);
        let (finished, completion) = oneshot::channel();
        (
            Self {
                request,
                finished: completion,
            },
            WarmupRenewalLease {
                request: requested,
                _finished: finished,
            },
        )
    }

    pub(crate) async fn finish_warmup(self) {
        self.request.send_replace(true);
        let _ = self.finished.await;
    }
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
        Self::start_interruptible(policy, targets, control, None).await
    }

    /// Start with a host shutdown signal so a cancelled enable still schedules
    /// a reset. Call [`Self::finish`] before tearing down cloud transports.
    pub async fn start_interruptible(
        policy: HighFrequencyWarmupPolicy,
        targets: impl IntoIterator<Item = HighFrequencyWarmupTarget>,
        control: Arc<dyn HighFrequencyReportingControl>,
        stop: Option<watch::Receiver<bool>>,
    ) -> Result<Self> {
        Self::start_coordinated(policy, targets, control, stop, None).await
    }

    /// Keep the current cloud routes usable until this warm-up's reset exits.
    /// The host must finish the session when renewal is requested.
    pub async fn start_coordinated(
        policy: HighFrequencyWarmupPolicy,
        targets: impl IntoIterator<Item = HighFrequencyWarmupTarget>,
        control: Arc<dyn HighFrequencyReportingControl>,
        mut stop: Option<watch::Receiver<bool>>,
        renewal: Option<WarmupRenewalLease>,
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
                renewal_requested: None,
            });
        }

        let attempted = Arc::new(Mutex::new(Vec::<Device>::new()));
        let cleanup_targets = attempted.clone();
        let cleanup_control = control.clone();
        let cleanup_stagger = policy.stagger;
        let mut renewal_requested = renewal.as_ref().map(|lease| lease.request.clone());
        let (cleanup_signal, cleanup_receiver) = oneshot::channel();
        let cleanup_task = tokio::spawn(async move {
            let _renewal = renewal;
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
            if stop.as_ref().is_some_and(|stop| *stop.borrow())
                || renewal_requested
                    .as_ref()
                    .is_some_and(|request| *request.borrow())
            {
                break;
            }
            // Track before the request so cancellation with an uncertain HTTP
            // result still schedules a value-zero restore.
            attempted.lock().await.push(device.clone());
            let result = tokio::select! {
                biased;
                _ = wait_for_warmup_stop(&mut stop) => break,
                // Renewal waits for an enable that already started. Let it
                // settle before sending a reset on the same credentials.
                result = timeout(MAX_WRITE_TIME, control.set_reporting(device, 3)) => result,
            };
            match result {
                Ok(Ok(true)) => report.enabled_devices += 1,
                Ok(Ok(false)) | Ok(Err(_)) | Err(_) => report.enable_failures += 1,
            }
            if !policy.stagger.is_zero() && index + 1 < eligible.len() {
                tokio::select! {
                    biased;
                    _ = wait_for_warmup_stop(&mut stop) => break,
                    _ = wait_for_warmup_stop(&mut renewal_requested) => break,
                    _ = sleep(policy.stagger) => {}
                }
            }
        }

        Ok(Self {
            report,
            deadline: Some(Instant::now() + policy.duration),
            cleanup_signal: Some(cleanup_signal),
            cleanup_task: Some(cleanup_task),
            renewal_requested,
        })
    }

    /// Wait until the renewal worker requests an early reset.
    pub async fn renewal_requested(&mut self) {
        wait_for_warmup_stop(&mut self.renewal_requested).await;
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

async fn wait_for_warmup_stop(stop: &mut Option<tokio::sync::watch::Receiver<bool>>) {
    if let Some(stop) = stop {
        let _ = stop.wait_for(|stop| *stop).await;
    } else {
        std::future::pending::<()>().await;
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
