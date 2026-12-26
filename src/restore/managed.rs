use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
};

use async_trait::async_trait;
use serde_json::Value;
use tokio::{
    sync::{broadcast, watch},
    task::{JoinHandle, JoinSet},
};

use super::*;

const EVENT_CAPACITY: usize = 256;

#[derive(Clone)]
#[cfg_attr(not(feature = "cloud-mqtt"), allow(dead_code))]
enum Event {
    Telemetry(String, u64, Arc<DeviceTelemetry>),
    Online(String, bool, u64, Instant, i128),
    MqttConnected,
    MqttDisconnected,
    Gap,
}

/// Feed continuous monitor telemetry and Pecron MQTT events to one restore worker.
#[derive(Clone)]
pub struct OutputRestoreEvents(broadcast::Sender<Event>);

impl OutputRestoreEvents {
    pub(crate) fn observe_poll_packet(
        &self,
        key: &str,
        packet: &crate::transport::selection::FreshTelemetryObservation,
    ) {
        let _ = self.0.send(Event::Telemetry(
            key.to_owned(),
            packet.arrival_id,
            Arc::new(packet.telemetry.clone()),
        ));
    }

    #[cfg(feature = "cloud-mqtt")]
    pub(crate) fn observe_mqtt(&self, ingress: &crate::cloud::mqtt::CloudMqttIngressEvent) {
        use crate::cloud::mqtt::CloudMqttEvent;

        let event = match &ingress.event {
            CloudMqttEvent::Telemetry {
                device_key, delta, ..
            } => Event::Telemetry(
                device_key.clone(),
                ingress.arrival_id,
                Arc::new(DeviceTelemetry::from_kv(delta)),
            ),
            CloudMqttEvent::Online { device_key, online } => Event::Online(
                device_key.clone(),
                *online,
                ingress.arrival_id,
                ingress.observed_at,
                i128::from(ingress.observed_at_unix_nanos / 1_000),
            ),
            CloudMqttEvent::Connected => Event::MqttConnected,
            CloudMqttEvent::Disconnected { .. } => Event::MqttDisconnected,
            _ => return,
        };
        let _ = self.0.send(event);
    }

    #[cfg(feature = "cloud-mqtt")]
    pub(crate) fn note_mqtt_gap(&self) {
        let _ = self.0.send(Event::Gap);
    }
}

/// Prepare an opt-in restore event stream before starting the MQTT producer.
pub struct ManagedOutputRestore {
    manager: RestoreManager,
    events: OutputRestoreEvents,
    receiver: broadcast::Receiver<Event>,
    devices: HashMap<String, DeviceState>,
}

#[derive(Default)]
struct DeviceState {
    telemetry: DeviceTelemetry,
    telemetry_order: u64,
    availability_order: u64,
    online: Option<bool>,
    requires_offline: bool,
    offline_at: Option<Instant>,
    active: Option<ActiveRestore>,
}

struct ActiveRestore {
    cancel: watch::Sender<bool>,
    online_while_stopping: Option<OnlineObservation>,
}

struct OnlineObservation {
    unix_microseconds: i128,
    offline_elapsed: Option<Duration>,
}

type RestoreJobs = JoinSet<(RestorePlan, RestoreReport)>;

impl ManagedOutputRestore {
    /// Return no worker for disabled configuration. Ignore ingress for devices
    /// outside the configured set.
    pub fn configured(
        config: &RestoreOutputsConfig,
        devices: impl IntoIterator<Item = String>,
    ) -> Result<Option<Self>> {
        if !config.enabled {
            return Ok(None);
        }
        let (sender, receiver) = broadcast::channel(EVENT_CAPACITY);
        Ok(Some(Self {
            manager: RestoreManager::new(config.clone())?,
            events: OutputRestoreEvents(sender),
            receiver,
            devices: devices
                .into_iter()
                .map(|key| (key, DeviceState::default()))
                .collect(),
        }))
    }

    /// Obtain the producer handle before starting consumers or transports.
    pub fn events(&self) -> OutputRestoreEvents {
        self.events.clone()
    }

    /// Start one tracked event task. Restore attempts for different devices
    /// can wait for their controls independently of each other and of polling.
    pub fn start(self, executor: Arc<dyn RestoreActionExecutor>) -> OutputRestoreRuntime {
        let (shutdown, stop) = watch::channel(false);
        let (routing, current) = watch::channel(executor);
        let task = tokio::spawn(self.run(
            Arc::new(LiveExecutor {
                routing: current,
                observations: RwLock::new(HashMap::new()),
            }),
            stop,
        ));
        OutputRestoreRuntime {
            shutdown,
            routing,
            task,
        }
    }

    async fn run(mut self, executor: Arc<LiveExecutor>, mut shutdown: watch::Receiver<bool>) {
        let default_tsl = crate::controls::default_control_tsl();
        let mut jobs = RestoreJobs::new();
        let mut mqtt_connected = false;
        loop {
            tokio::select! {
                biased;
                _ = shutdown.changed() => break,
                joined = jobs.join_next(), if !jobs.is_empty() => match joined {
                    Some(Ok((plan, report))) => {
                        let key = &plan.device_key;
                        if self.manager.finish_restore(&plan, report).is_err() {
                            eprintln!("Output restore could not clear its saved snapshot");
                        }
                        let state = self.devices.get_mut(key).expect("tracked restore device");
                        if let Some(online) = state.active.take().and_then(|active| active.online_while_stopping) {
                            self.start_online(key, online, &executor, &mut jobs);
                        }
                    }
                    _ => {
                        eprintln!("Output restore worker terminated unexpectedly");
                        break;
                    }
                },
                event = self.receiver.recv() => match event {
                    Ok(Event::Telemetry(key, order, telemetry)) => {
                        let Some(state) = self.devices.get_mut(&key) else { continue };
                        if order <= state.telemetry_order || order <= state.availability_order {
                            continue;
                        }
                        state.telemetry_order = order;
                        state.telemetry = state.telemetry.merge_partial_with_tsl(&telemetry, &default_tsl);
                        executor.observe(&key, &state.telemetry);
                        self.manager.observe_outputs_while_healthy(
                            &key,
                            &Value::Object(state.telemetry.raw.clone()),
                        );
                    }
                    Ok(Event::Online(key, online, order, observed_at, unix_microseconds)) => {
                        let Some(state) = self.devices.get_mut(&key) else { continue };
                        if order <= state.availability_order { continue }
                        state.availability_order = order;
                        let changed = state.online.replace(online) != Some(online);
                        if !changed {
                            continue;
                        }
                        if !online {
                            state.requires_offline = false;
                            state.offline_at = Some(observed_at);
                            if let Some(active) = state.active.as_mut() {
                                active.cancel.send_replace(true);
                                active.online_while_stopping = None;
                            }
                            let values = if state.telemetry_order < order {
                                Value::Object(state.telemetry.raw.clone())
                            } else {
                                self.manager.clear_observed_outputs(&key);
                                Value::Null
                            };
                            if self.manager.device_offline_at(&key, &values, unix_microseconds).is_err() {
                                eprintln!("Output restore could not persist a shutdown snapshot");
                            }
                            executor.forget(&key);
                            continue;
                        }
                        if state.telemetry_order <= order {
                            state.telemetry = DeviceTelemetry::default();
                            executor.forget(&key);
                        }
                        self.manager.clear_observed_outputs(&key);
                        if state.requires_offline {
                            continue;
                        }
                        let online = OnlineObservation {
                            unix_microseconds,
                            offline_elapsed: state.offline_at.map(|offline| {
                                observed_at.saturating_duration_since(offline)
                            }),
                        };
                        if let Some(active) = state.active.as_mut() {
                            if *active.cancel.borrow() {
                                active.online_while_stopping = Some(online);
                            }
                        } else {
                            self.start_online(&key, online, &executor, &mut jobs);
                        }
                    }
                    Ok(Event::MqttConnected) => mqtt_connected = true,
                    Ok(Event::MqttDisconnected) if std::mem::take(&mut mqtt_connected) => {
                        self.invalidate_stream(&executor);
                    }
                    Ok(Event::MqttDisconnected) => {},
                    Ok(Event::Gap) | Err(broadcast::error::RecvError::Lagged(_)) => {
                        self.invalidate_stream(&executor);
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                },
            }
        }
        for state in self.devices.values() {
            if let Some(active) = &state.active {
                active.cancel.send_replace(true);
            }
        }
        while jobs.join_next().await.is_some() {}
    }

    fn invalidate_stream(&mut self, executor: &LiveExecutor) {
        for (key, state) in &mut self.devices {
            self.manager.clear_observed_outputs(key);
            state.telemetry = DeviceTelemetry::default();
            state.online = None;
            executor.forget(key);
            state.requires_offline = true;
            if let Some(active) = state.active.as_mut() {
                active.cancel.send_replace(true);
                active.online_while_stopping = None;
            }
        }
    }

    fn start_online(
        &mut self,
        key: &str,
        online: OnlineObservation,
        executor: &Arc<LiveExecutor>,
        jobs: &mut RestoreJobs,
    ) {
        let attempt = self
            .manager
            .device_online_at(key, online.unix_microseconds, online.offline_elapsed)
            .and_then(|plan| {
                plan.map(|plan| self.manager.begin_restore(&plan))
                    .transpose()
            });
        let attempt = match attempt {
            Ok(Some(attempt)) => attempt,
            Ok(None) => return,
            Err(_) => {
                eprintln!("Output restore could not start reconciliation");
                return;
            }
        };
        let (cancel, mut cancelled) = watch::channel(false);
        self.devices.get_mut(key).expect("configured device").active = Some(ActiveRestore {
            cancel,
            online_while_stopping: None,
        });
        let executor = executor.clone();
        jobs.spawn(async move {
            let report = attempt.run(executor.as_ref(), &mut cancelled, false).await;
            (attempt.plan, report)
        });
    }
}

type ObservedOutputs = (Option<bool>, Option<bool>);

struct LiveExecutor {
    routing: watch::Receiver<Arc<dyn RestoreActionExecutor>>,
    observations: RwLock<HashMap<String, ObservedOutputs>>,
}

impl LiveExecutor {
    fn observe(&self, key: &str, telemetry: &DeviceTelemetry) {
        self.observations
            .write()
            .unwrap()
            .insert(key.to_owned(), (telemetry.ac_switch, telemetry.dc_switch));
    }

    fn forget(&self, key: &str) {
        self.observations.write().unwrap().remove(key);
    }
}

#[async_trait]
impl RestoreActionExecutor for LiveExecutor {
    async fn current_output_state(&self, key: &str) -> Result<(Option<bool>, Option<bool>)> {
        let observed = self
            .observations
            .read()
            .unwrap()
            .get(key)
            .copied()
            .unwrap_or_default();
        if observed.0.is_some() && observed.1.is_some() {
            return Ok(observed);
        }
        let executor = self.routing.borrow().clone();
        let live = executor.current_output_state(key).await.unwrap_or_default();
        Ok((observed.0.or(live.0), observed.1.or(live.1)))
    }

    async fn set_output(&self, key: &str, output: ControlAlias, enabled: bool) -> Result<()> {
        let executor = self.routing.borrow().clone();
        executor.set_output(key, output, enabled).await
    }
}

/// Own the restore task and shut it down before tearing down control transports.
pub struct OutputRestoreRuntime {
    shutdown: watch::Sender<bool>,
    routing: watch::Sender<Arc<dyn RestoreActionExecutor>>,
    task: JoinHandle<()>,
}

impl OutputRestoreRuntime {
    /// Update the verified control map when the managed cloud session recovers.
    pub fn replace_executor(&self, executor: Arc<dyn RestoreActionExecutor>) {
        self.routing.send_replace(executor);
    }

    /// Signal shutdown before stopping polling or network transports.
    pub fn request_stop(&self) {
        self.shutdown.send_replace(true);
    }

    /// Cancel active attempts and wait for them to drop any pending I/O.
    pub async fn stop(mut self) {
        self.request_stop();
        let _ = (&mut self.task).await;
    }
}

impl Drop for OutputRestoreRuntime {
    fn drop(&mut self) {
        self.request_stop();
    }
}

#[cfg(all(test, feature = "cloud-mqtt"))]
mod tests {
    use super::*;
    use crate::cloud::mqtt::{CloudMqttEvent, CloudMqttIngressEvent};

    #[test]
    fn managed_restore_preserves_subsecond_mqtt_event_time() {
        let (sender, mut receiver) = broadcast::channel(2);
        let events = OutputRestoreEvents(sender);
        let observed_at = Instant::now();
        events.observe_mqtt(&CloudMqttIngressEvent {
            event: CloudMqttEvent::Online {
                device_key: "DK".into(),
                online: false,
            },
            observed_at,
            observed_at_unix_nanos: 10_900_123_987,
            observed_at_unix_ms: 10_900,
            local_time: "00:00".into(),
            arrival_id: 1,
            mqtt_field_versions: HashMap::new(),
        });
        assert!(matches!(
            receiver.try_recv().unwrap(),
            Event::Online(key, false, 1, at, 10_900_123) if key == "DK" && at == observed_at
        ));
    }
}
