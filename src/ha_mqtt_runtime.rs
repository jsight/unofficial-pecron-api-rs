//! Home Assistant broker transport shared by the CLI and Supervisor app.
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use rumqttc_ha::{
    AsyncClient, Broker, Event, Incoming, LastWill, MqttOptions, Outgoing, QoS, Transport,
};
use tokio::sync::{Mutex, Notify, mpsc, oneshot, watch};
use unofficial_pecron_api_rs::{
    Device, HaMqttMessage, HaMqttPublisher, HomeAssistantBridge, HomeAssistantConfig,
    HomeAssistantMqttConfig, PecronError, Result, TslProperty,
};

use super::log_safe;

pub(super) struct HaMqttService {
    pub(super) bridge: Arc<Mutex<HomeAssistantBridge<RumqttPublisher>>>,
    pub(super) client: AsyncClient,
    pub(super) stop_replay: watch::Sender<bool>,
    pub(super) shutdown: watch::Sender<bool>,
    pub(super) task: tokio::task::JoinHandle<()>,
}

impl HaMqttService {
    pub(super) fn start<'a>(
        config: &HomeAssistantConfig,
        client_id: &str,
        devices: impl IntoIterator<Item = (&'a Device, &'a [TslProperty])>,
        commands: mpsc::Sender<(String, String)>,
    ) -> Result<Self> {
        let options = home_assistant_mqtt_options(config, client_id)?;
        let (client, event_loop) = AsyncClient::new(options, 4096);
        let (publisher, publish_requests) = RumqttPublisher::new();
        let publish_acks = publisher.acks.clone();
        let stop_replay = publish_acks.stop_replay.clone();
        let mut bridge = HomeAssistantBridge::new(
            Arc::new(publisher),
            HomeAssistantMqttConfig::from_app_config(config)?,
        )?;
        let mut device_keys = Vec::new();
        for (device, properties) in devices {
            bridge.register_device(device, properties)?;
            device_keys.push(device.device_key.clone());
        }
        bridge.begin_connection_replay();
        let bridge = Arc::new(Mutex::new(bridge));
        let (shutdown, stop) = watch::channel(false);
        let task = tokio::spawn(run_ha_mqtt(
            (client.clone(), event_loop),
            bridge.clone(),
            (publish_acks, publish_requests),
            device_keys,
            commands,
            stop,
            || {},
        ));
        Ok(Self {
            bridge,
            client,
            stop_replay,
            shutdown,
            task,
        })
    }
}

pub(super) async fn stop_ha_mqtt(
    bridge: &Mutex<HomeAssistantBridge<RumqttPublisher>>,
    stop_replay: watch::Sender<bool>,
    shutdown: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
) {
    // Keep the event loop running until retained offline availability is acknowledged.
    stop_replay.send_replace(true);
    if let Err(error) = bridge.lock().await.mark_bridge_offline().await {
        log_safe("could not publish offline bridge availability", &error);
    }
    let _ = shutdown.send(true);
    if task.await.is_err() {
        eprintln!("Home Assistant MQTT task failed");
    }
}

const HA_MQTT_DISPATCH_TIMEOUT: &str = "Home Assistant MQTT publish dispatch timed out";

tokio::task_local! {
    // Discovery retries within one broker generation skip configs already
    // admitted for that generation. Storage is proportional to the catalog.
    static HA_DISCOVERY_PROGRESS: std::cell::RefCell<HashMap<(String, bool), HaMqttMessage>>;
}

pub(super) struct RumqttPublisher {
    pub(super) requests: mpsc::Sender<RumqttPublishRequest>,
    pub(super) acks: Arc<RumqttPublishAcks>,
}

pub(super) struct RumqttPublishRequest {
    pub(super) message: HaMqttMessage,
    pub(super) acknowledgement: Option<oneshot::Sender<bool>>,
    pub(super) dispatched: oneshot::Sender<bool>,
}

#[derive(Default)]
pub(super) struct RumqttPublishAcks {
    pub(super) stop_replay: watch::Sender<bool>,
    // Serializes the connected check with queue admission. Disconnect closes
    // this gate before draining requests, so a concurrent availability task
    // cannot enqueue a new waiter after the drain has completed.
    pub(super) admission: Mutex<()>,
    pub(super) connected: AtomicBool,
    // A clean CONNACK invalidates rumqttc's pending packet map, but its
    // application-visible Outgoing events can still be buffered. Hold new
    // requests until the event stream is quiet so those old events cannot
    // claim packet IDs reused by the new session.
    pub(super) clean_session_draining: AtomicBool,
    pub(super) queued: Mutex<VecDeque<Option<oneshot::Sender<bool>>>>,
    pub(super) in_flight: Mutex<HashMap<u16, Option<oneshot::Sender<bool>>>>,
}

impl RumqttPublishAcks {
    async fn close_and_reject_queued(&self, requests: &mut mpsc::Receiver<RumqttPublishRequest>) {
        let _admission = self.admission.lock().await;
        self.set_connected(false);
        while let Ok(request) = requests.try_recv() {
            let _ = request.dispatched.send(false);
        }
    }

    pub(super) fn set_connected(&self, connected: bool) {
        self.connected.store(connected, Ordering::Release);
    }

    pub(super) fn begin_clean_session_drain(&self) {
        self.clean_session_draining.store(true, Ordering::Release);
    }

    pub(super) fn finish_clean_session_drain(&self) {
        self.clean_session_draining.store(false, Ordering::Release);
    }

    fn is_clean_session_draining(&self) -> bool {
        self.clean_session_draining.load(Ordering::Acquire)
    }

    pub(super) async fn outgoing_publish(&self, packet_id: u16) {
        if packet_id == 0 || self.is_clean_session_draining() {
            return;
        }
        // rumqttc emits the same packet ID again when it retransmits an
        // unacknowledged packet from a resumed session. Keep that packet's
        // existing association instead of consuming the next queued publish.
        if self.in_flight.lock().await.contains_key(&packet_id) {
            return;
        }
        let waiter = self.queued.lock().await.pop_front().flatten();
        self.in_flight
            .lock()
            .await
            .entry(packet_id)
            .or_insert(waiter);
    }

    pub(super) async fn acknowledge(&self, packet_id: u16) {
        if let Some(Some(waiter)) = self.in_flight.lock().await.remove(&packet_id) {
            let _ = waiter.send(true);
        }
    }

    pub(super) async fn fail_waiters_preserving_packets(&self) {
        for waiter in self.queued.lock().await.iter_mut() {
            if let Some(waiter) = waiter.take() {
                let _ = waiter.send(false);
            }
        }
        for waiter in self.in_flight.lock().await.values_mut() {
            if let Some(waiter) = waiter.take() {
                let _ = waiter.send(false);
            }
        }
    }

    pub(super) async fn fail_pending(&self) {
        for waiter in self.queued.lock().await.drain(..).flatten() {
            let _ = waiter.send(false);
        }
        for (_, waiter) in self.in_flight.lock().await.drain() {
            if let Some(waiter) = waiter {
                let _ = waiter.send(false);
            }
        }
    }
}

impl RumqttPublisher {
    pub(super) fn new() -> (Self, mpsc::Receiver<RumqttPublishRequest>) {
        let (requests, receiver) = mpsc::channel(256);
        let publisher = Self {
            requests,
            acks: Arc::new(RumqttPublishAcks::default()),
        };
        (publisher, receiver)
    }

    async fn publish_inner(&self, message: HaMqttMessage, confirm: bool) -> Result<()> {
        let discovery_key = HA_DISCOVERY_PROGRESS
            .try_with(|_| (message.topic.clone(), confirm))
            .ok();
        if discovery_key.as_ref().is_some_and(|key| {
            HA_DISCOVERY_PROGRESS.with(|sent| sent.borrow().get(key) == Some(&message))
        }) {
            return Ok(());
        }
        let _admission = self.acks.admission.lock().await;
        if !self.acks.connected.load(Ordering::Acquire) {
            return Err(PecronError::Transport(
                "Home Assistant MQTT is not connected".into(),
            ));
        }
        let (acknowledgement, receiver) = if message.qos == 1 && confirm {
            let (sender, receiver) = oneshot::channel();
            (Some(sender), Some(receiver))
        } else {
            (None, None)
        };
        let (dispatched, dispatch_result) = oneshot::channel();
        let discovery_message = discovery_key.map(|key| (key, message.clone()));
        self.requests
            .try_send(RumqttPublishRequest {
                message,
                acknowledgement,
                dispatched,
            })
            .map_err(|_| {
                PecronError::Transport("Home Assistant MQTT publish queue is unavailable".into())
            })?;
        drop(_admission);
        let accepted = tokio::time::timeout(Duration::from_secs(5), dispatch_result)
            .await
            .map_err(|_| PecronError::Transport(HA_MQTT_DISPATCH_TIMEOUT.into()))?
            .map_err(|_| {
                PecronError::Transport("Home Assistant MQTT publish dispatcher stopped".into())
            })?;
        if !accepted {
            return Err(PecronError::Transport(
                "Home Assistant MQTT publish queue is unavailable".into(),
            ));
        }

        if let Some(receiver) = receiver {
            match tokio::time::timeout(Duration::from_secs(5), receiver).await {
                Ok(Ok(true)) => {}
                Ok(Ok(false)) | Ok(Err(_)) => {
                    return Err(PecronError::Transport(
                        "Home Assistant MQTT publish was not acknowledged".into(),
                    ));
                }
                Err(_) => {
                    return Err(PecronError::Transport(
                        "Home Assistant MQTT publish acknowledgement timed out".into(),
                    ));
                }
            }
        }
        if let Some((key, message)) = discovery_message {
            HA_DISCOVERY_PROGRESS.with(|sent| sent.borrow_mut().insert(key, message));
        }
        Ok(())
    }
}

/// Try one bounded rumqttc queue admission. A full queue leaves the request
/// with the event-loop owner so it can poll for progress before trying again.
async fn dispatch_ha_publish(
    client: &AsyncClient,
    publish_acks: &RumqttPublishAcks,
    request: RumqttPublishRequest,
) -> Option<RumqttPublishRequest> {
    if request.dispatched.is_closed() {
        return None;
    }
    let message = &request.message;
    if !rumqttc_ha::valid_topic(&message.topic) {
        let _ = request.dispatched.send(false);
        return None;
    }
    let qos = match message.qos {
        0 => QoS::AtMostOnce,
        1 => QoS::AtLeastOnce,
        _ => QoS::ExactlyOnce,
    };
    if client
        .try_publish(&message.topic, qos, message.retain, message.payload.clone())
        .is_err()
    {
        return Some(request);
    }
    // Only this event-loop owner polls Outgoing::Publish, so the ACK marker
    // is visible before the next poll can assign an MQTT packet identifier.
    if message.qos > 0 {
        publish_acks
            .queued
            .lock()
            .await
            .push_back(request.acknowledgement);
    }
    let _ = request.dispatched.send(true);
    None
}

#[unofficial_pecron_api_rs::async_trait]
impl HaMqttPublisher for RumqttPublisher {
    async fn publish(&self, message: HaMqttMessage) -> Result<()> {
        self.publish_inner(message, false).await
    }

    async fn publish_confirmed(&self, message: HaMqttMessage) -> Result<()> {
        self.publish_inner(message, true).await
    }
}

pub(super) fn home_assistant_mqtt_options(
    ha: &unofficial_pecron_api_rs::HomeAssistantConfig,
    client_id: &str,
) -> Result<MqttOptions> {
    let host = ha
        .mqtt_host
        .as_deref()
        .ok_or_else(|| PecronError::InvalidInput("Home Assistant MQTT host is required".into()))?;
    let default_port = if ha.mqtt_tls { 8883 } else { 1883 };
    let mut options = MqttOptions::new(
        client_id,
        Broker::tcp(host, ha.mqtt_port.unwrap_or(default_port)),
    );
    options.set_keep_alive(30);
    if ha.mqtt_tls {
        options.set_transport(Transport::tls_with_default_config());
    }
    if let Some(username) = ha
        .mqtt_username
        .as_deref()
        .filter(|username| !username.is_empty())
    {
        let password = ha.mqtt_password.as_ref().map_or_else(Vec::new, |password| {
            password.expose_secret().as_bytes().to_vec()
        });
        options.set_credentials(username, password);
    }
    let bridge_topic = HomeAssistantMqttConfig::from_app_config(ha)?.bridge_availability_topic();
    options.set_last_will(LastWill::new(
        bridge_topic,
        "offline",
        QoS::AtLeastOnce,
        true,
    ));
    Ok(options)
}

pub(super) async fn graceful_mqtt_disconnect(
    client: &AsyncClient,
    event_loop: &mut rumqttc_ha::EventLoop,
    publish_acks: &RumqttPublishAcks,
) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let mut disconnect_queued = client.try_disconnect().is_ok();
    loop {
        if !disconnect_queued {
            disconnect_queued = client.try_disconnect().is_ok();
        }
        if tokio::time::Instant::now() >= deadline {
            break;
        }
        match tokio::time::timeout_at(deadline, event_loop.poll()).await {
            Ok(Ok(Event::Outgoing(Outgoing::Disconnect))) => {
                // rumqttc has flushed DISCONNECT. Drain late broker replies until
                // it closes the transport so unread ACKs cannot turn our close
                // into a TCP reset. Stop at the original shutdown deadline.
                if let Some(network) = &mut event_loop.network {
                    let _ = tokio::time::timeout_at(deadline, async {
                        while network.read().await.is_ok() {}
                    })
                    .await;
                }
                break;
            }
            Ok(Ok(Event::Outgoing(Outgoing::Publish(packet_id)))) => {
                publish_acks.outgoing_publish(packet_id).await;
            }
            Ok(Ok(Event::Incoming(Incoming::PubAck(puback)))) => {
                publish_acks.acknowledge(puback.pkid).await;
            }
            Ok(Ok(_)) => {}
            Ok(Err(_)) => {
                tokio::time::sleep_until(
                    deadline.min(tokio::time::Instant::now() + Duration::from_millis(100)),
                )
                .await;
            }
            Err(_) => break,
        }
    }
}

async fn wait_for_retained_state_settle(
    retained_state_applied: &Notify,
    retained_state_delivered: &Arc<StdMutex<HashMap<String, u64>>>,
    expected_devices: &HashSet<String>,
    connection_generation: u64,
    cancel: &mut watch::Receiver<bool>,
) -> bool {
    const MAX_WAIT: Duration = Duration::from_secs(2);
    let deadline = tokio::time::Instant::now() + MAX_WAIT;
    loop {
        if *cancel.borrow() {
            return false;
        }
        let all_retained_delivered = {
            let delivered = retained_state_delivered
                .lock()
                .expect("retained-state delivery mutex is not poisoned");
            expected_devices
                .iter()
                .all(|device_key| delivered.get(device_key) == Some(&connection_generation))
        };
        if all_retained_delivered {
            return true;
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            eprintln!("retained Home Assistant state wait reached its 2s bound");
            return true;
        }
        tokio::select! {
            biased;
            changed = cancel.changed() => {
                if changed.is_err() || *cancel.borrow() {
                    return false;
                }
            }
            _ = retained_state_applied.notified() => {}
            _ = tokio::time::sleep(remaining) => {
                eprintln!("retained Home Assistant state wait reached its 2s bound");
                return true;
            }
        }
    }
}

#[derive(Default)]
pub(super) struct StateUnsubscribeRetries {
    pub(super) pending: HashSet<String>,
}

impl StateUnsubscribeRetries {
    pub(super) fn request(&mut self, client: &AsyncClient, topic: String) {
        if client.try_unsubscribe(topic.as_str()).is_ok() {
            self.pending.remove(&topic);
        } else {
            self.pending.insert(topic);
        }
    }

    pub(super) fn retry(&mut self, client: &AsyncClient) {
        self.pending
            .retain(|topic| client.try_unsubscribe(topic.as_str()).is_err());
    }

    pub(super) fn reset(&mut self) {
        self.pending.clear();
    }
}

pub(super) fn schedule_availability_check(
    checks: &mut tokio::task::JoinSet<()>,
    check: impl std::future::Future<Output = ()> + Send + 'static,
) {
    // The interval continues to drive broker work while one availability
    // check is running. Drop overlapping checks instead of queuing them.
    let _ = checks.try_join_next();
    if checks.is_empty() {
        checks.spawn(check);
    }
}

pub(super) fn is_ha_command_topic(topic: &str, prefix_with_separator: &str) -> bool {
    let Some(suffix) = topic.strip_prefix(prefix_with_separator) else {
        return false;
    };
    let mut segments = suffix.split('/');
    matches!(
        (segments.next(), segments.next(), segments.next(), segments.next()),
        (Some(device), Some(control), Some("set"), None)
            if !device.is_empty() && !control.is_empty()
    )
}

pub(super) struct HaMqttReconnect {
    pub(super) retry_interval: Duration,
    pub(super) attempt_started_at: tokio::time::Instant,
    pub(super) automatic_delay: Option<Duration>,
}

impl HaMqttReconnect {
    pub(super) fn new(retry_interval: Duration, now: tokio::time::Instant) -> Self {
        Self {
            retry_interval,
            attempt_started_at: now,
            automatic_delay: None,
        }
    }

    pub(super) fn connected(&mut self) {
        self.automatic_delay = Some(Duration::from_secs(1).min(self.retry_interval));
    }

    pub(super) fn failed(&mut self, now: tokio::time::Instant) -> tokio::time::Instant {
        if let Some(delay) = self.automatic_delay {
            self.automatic_delay = Some(delay.saturating_mul(2).min(self.retry_interval));
            now + delay
        } else {
            (self.attempt_started_at + self.retry_interval).max(now)
        }
    }
}

pub(super) async fn run_ha_mqtt<F>(
    (client, mut event_loop): (AsyncClient, rumqttc_ha::EventLoop),
    bridge: Arc<Mutex<HomeAssistantBridge<RumqttPublisher>>>,
    (publish_acks, mut publish_requests): (
        Arc<RumqttPublishAcks>,
        mpsc::Receiver<RumqttPublishRequest>,
    ),
    device_keys: Vec<String>,
    commands: mpsc::Sender<(String, String)>,
    mut shutdown: watch::Receiver<bool>,
    mut on_disconnect_error: F,
) where
    F: FnMut() + Send + 'static,
{
    const CLEAN_SESSION_EVENT_QUIET_PERIOD: Duration = Duration::from_millis(50);
    let (state_topics, command_prefix, retry_interval) = {
        let mut bridge = bridge.lock().await;
        bridge.begin_connection_replay();
        (
            bridge.state_topics(),
            format!("{}/", bridge.topic_prefix()),
            bridge.retry_interval(),
        )
    };
    let state_topic_devices = state_topics.iter().cloned().collect::<HashMap<_, _>>();
    let expected_retained_devices = state_topics
        .iter()
        .map(|(_, device_key)| device_key.clone())
        .collect::<HashSet<_>>();
    // Keep retained-state handoff bounded to one latest payload per selected
    // device. The MQTT event loop never waits for the bridge mutex: a status
    // publisher can be holding it while waiting for a PUBACK that only this
    // same event loop can process.
    let pending_retained_states = Arc::new(StdMutex::new(HashMap::<String, (u64, Vec<u8>)>::new()));
    let retained_state_notify = Arc::new(Notify::new());
    let retained_state_applied = Arc::new(Notify::new());
    let retained_state_delivered = Arc::new(StdMutex::new(HashMap::<String, u64>::new()));
    let retained_state_generation = Arc::new(AtomicU64::new(0));
    let mut retained_state_shutdown = shutdown.clone();
    let retained_states = pending_retained_states.clone();
    let retained_notify = retained_state_notify.clone();
    let retained_applied_notify = retained_state_applied.clone();
    let retained_delivered = retained_state_delivered.clone();
    let retained_generation = retained_state_generation.clone();
    let retained_bridge = bridge.clone();
    let retained_state_worker = tokio::spawn(async move {
        loop {
            tokio::select! {
                changed = retained_state_shutdown.changed() => {
                    if changed.is_err() || *retained_state_shutdown.borrow() {
                        break;
                    }
                }
                _ = retained_notify.notified() => {
                    loop {
                        let updates = {
                            let mut pending = retained_states
                                .lock()
                                .expect("retained-state queue mutex is not poisoned");
                            std::mem::take(&mut *pending)
                        };
                        if updates.is_empty() {
                            break;
                        }
                        for (device_key, (generation, payload)) in updates {
                            let mut bridge = retained_bridge.lock().await;
                            // Take the bridge lock before checking the
                            // connection generation. A queued payload may have
                            // been removed from the handoff map just before a
                            // CONNACK advanced the generation while this task
                            // was waiting for the lock.
                            if retained_generation.load(Ordering::Acquire) != generation {
                                continue;
                            }
                            let seeded = bridge.seed_retained_state(&device_key, true, &payload);
                            if seeded {
                                if let Err(error) = bridge
                                    .replay_late_retained_state(&device_key)
                                    .await
                                {
                                    log_safe("Late retained Home Assistant state replay failed", &error);
                                }
                            }
                            drop(bridge);
                            if retained_generation.load(Ordering::Acquire) == generation {
                                retained_delivered
                                    .lock()
                                    .expect("retained-state delivery mutex is not poisoned")
                                    .insert(device_key, generation);
                            }
                            retained_applied_notify.notify_one();
                        }
                    }
                }
            }
        }
    });
    let mut state_unsubscribes = StateUnsubscribeRetries::default();
    let mut last_connection_notice = None;
    let mut availability_tick = tokio::time::interval(Duration::from_secs(1));
    availability_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut availability_checks = tokio::task::JoinSet::new();
    let mut replay_task: Option<tokio::task::JoinHandle<()>> = None;
    let mut replay_cancel: Option<watch::Sender<bool>> = None;
    let mut clean_session_quiet_deadline: Option<tokio::time::Instant> = None;
    let mut reset_clean_session_state = false;
    let mut pending_publish = None;
    let mut reconnect = HaMqttReconnect::new(retry_interval, tokio::time::Instant::now());
    'run: loop {
        if std::mem::take(&mut reset_clean_session_state) {
            // rumqttc returns CONNACK before draining state.events. At this
            // point the prior poll has released its borrow of the event loop,
            // and every queued PUBLISH still belongs to the lost session.
            event_loop
                .state
                .events
                .retain(|event| !matches!(event, Event::Incoming(Incoming::Publish(_))));
            // A clean session has discarded the pending publish that could
            // resolve this collision. Leaving it set prevents rumqttc from
            // accepting fresh outgoing requests.
            event_loop.state.collision = None;
        }
        if let Some(request) = pending_publish.take() {
            pending_publish = dispatch_ha_publish(&client, &publish_acks, request).await;
        }
        let poll = event_loop.poll();
        tokio::pin!(poll);
        loop {
            tokio::select! {
                biased;
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break 'run;
                    }
                }
                _ = availability_tick.tick() => {
                    if publish_acks.connected.load(Ordering::Acquire) {
                        state_unsubscribes.retry(&client);
                    }
                    let bridge = bridge.clone();
                    schedule_availability_check(&mut availability_checks, async move {
                        if let Ok(mut bridge) = bridge.try_lock() {
                            if let Err(error) = bridge.check_availability().await {
                                log_safe("Home Assistant availability check failed", &error);
                            }
                        }
                    });
                }
                event = &mut poll => {
                    // rumqttc returns queued state.events before polling the
                    // network or request channels. Reset the quiet window for
                    // every event observed while draining; request dispatch is
                    // paused until this window elapses with poll pending.
                    if publish_acks.is_clean_session_draining() {
                        clean_session_quiet_deadline = Some(
                            tokio::time::Instant::now() + CLEAN_SESSION_EVENT_QUIET_PERIOD,
                        );
                    }
                    match event {
                Ok(Event::Incoming(Incoming::ConnAck(connack))) => {
                    reconnect.connected();
                    if let Some(cancel) = replay_cancel.take() {
                        let _ = cancel.send(true);
                    }
                    if let Some(task) = replay_task.take() {
                        task.abort();
                        let _ = task.await;
                    }
                    // A clean broker session discards any requests retained by rumqttc
                    // while offline. Clear their ACK markers before the bridge replays
                    // discovery for the new session. The event loop may still have
                    // buffered Outgoing::Publish events from those old requests, so
                    // drain its event queue before admitting new publishes whose
                    // packet IDs may be reused.
                    if !connack.session_present {
                        reset_clean_session_state = true;
                        publish_acks.fail_pending().await;
                        publish_acks.begin_clean_session_drain();
                        clean_session_quiet_deadline = Some(
                            tokio::time::Instant::now() + CLEAN_SESSION_EVENT_QUIET_PERIOD,
                        );
                    } else if publish_acks.is_clean_session_draining() {
                        clean_session_quiet_deadline = Some(
                            tokio::time::Instant::now() + CLEAN_SESSION_EVENT_QUIET_PERIOD,
                        );
                    }
                    let connection_generation = retained_state_generation
                        .fetch_add(1, Ordering::AcqRel)
                        .wrapping_add(1);
                    // Replay subscribes anew even when the broker resumes its
                    // session. Only this generation's retained delivery can
                    // schedule an unsubscribe retry.
                    state_unsubscribes.reset();
                    retained_state_delivered
                        .lock()
                        .expect("retained-state delivery mutex is not poisoned")
                        .clear();
                    pending_retained_states
                        .lock()
                        .expect("retained-state queue mutex is not poisoned")
                        .clear();
                    publish_acks.set_connected(true);
                    last_connection_notice = None;
                    let bridge = bridge.clone();
                    let client = client.clone();
                    let device_keys = device_keys.clone();
                    let state_topics = state_topics.clone();
                    let retained_state_applied = retained_state_applied.clone();
                    let retained_state_delivered = retained_state_delivered.clone();
                    let expected_retained_devices = expected_retained_devices.clone();
                    let (cancel, mut cancel_rx) = watch::channel(false);
                    replay_cancel = Some(cancel);
                    let mut stop_replay = publish_acks.stop_replay.subscribe();
                    let replay = async move {
                        let discovery = HA_DISCOVERY_PROGRESS.scope(Default::default(), async {
                            loop {
                                let (result, cleanup_pending) = {
                                    let mut bridge = bridge.lock().await;
                                    let result = bridge.publish_connection_discovery().await;
                                    (result, bridge.initial_discovery_cleanup_pending())
                                };
                                let Err(error) = result else { break true };
                                log_safe("Home Assistant discovery replay failed", &error);
                                if matches!(&error, PecronError::Transport(reason) if reason == HA_MQTT_DISPATCH_TIMEOUT) {
                                    // The next pass skips messages already sent.
                                    // Yield the bridge so polling and commands
                                    // can proceed while the broker is slow.
                                    tokio::select! {
                                        _ = cancel_rx.changed() => break false,
                                        _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                                    }
                                } else {
                                    // Broker ACKs, not queue admission, are
                                    // required for initial cleanup tombstones.
                                    break !cleanup_pending;
                                }
                            }
                        }).await;
                        if !discovery {
                            return;
                        }
                        for device_key in &device_keys {
                            let topics = bridge.lock().await.command_topics(device_key);
                            for topic in topics {
                                if *cancel_rx.borrow() {
                                    return;
                                }
                                // Match the upstream bridge: enqueue every
                                // command subscription, then immediately
                                // publish retained availability. Availability
                                // must not depend on a broker sending a SUBACK
                                // for every topic; one rejected or lost ACK
                                // cannot hold the bridge offline forever.
                                if client.subscribe(topic, QoS::AtLeastOnce).await.is_err() {
                                    eprintln!("Home Assistant command subscription could not be queued");
                                }
                            }
                        }
                        if *cancel_rx.borrow() {
                            return;
                        }
                        if let Err(error) = bridge
                            .lock()
                            .await
                            .on_connected_after_discovery_deferred_state()
                            .await
                        {
                            log_safe("Home Assistant connected-state replay failed", &error);
                        }
                        for (topic, _) in state_topics {
                            if *cancel_rx.borrow() {
                                return;
                            }
                            if client.subscribe(topic, QoS::AtLeastOnce).await.is_err() {
                                eprintln!("Home Assistant retained-state subscription could not be queued");
                            }
                        }
                        if !wait_for_retained_state_settle(
                            &retained_state_applied,
                            &retained_state_delivered,
                            &expected_retained_devices,
                            connection_generation,
                            &mut cancel_rx,
                        )
                        .await
                        {
                            return;
                        }
                        if let Err(error) = bridge
                            .lock()
                            .await
                            .replay_cached_state_after_retained_seed()
                            .await
                        {
                            log_safe("Home Assistant retained-state replay failed", &error);
                        }
                    };
                    replay_task = Some(tokio::spawn(async move {
                        tokio::select! {
                            biased;
                            _ = stop_replay.wait_for(|stop| *stop) => {},
                            _ = replay => {},
                        }
                    }));
                }
                Ok(Event::Outgoing(Outgoing::Publish(packet_id))) => {
                    publish_acks.outgoing_publish(packet_id).await;
                }
                Ok(Event::Incoming(Incoming::PubAck(puback))) => {
                    publish_acks.acknowledge(puback.pkid).await;
                }
                Ok(Event::Incoming(Incoming::PubComp(pubcomp))) => {
                    publish_acks.acknowledge(pubcomp.pkid).await;
                }
                Ok(Event::Incoming(Incoming::Publish(message))) => {
                    let Ok(topic) = std::str::from_utf8(&message.topic) else {
                        continue 'run;
                    };
                    if let Some(device_key) = state_topic_devices.get(topic) {
                        if message.retain {
                            let generation = retained_state_generation.load(Ordering::Acquire);
                            pending_retained_states
                                .lock()
                                .expect("retained-state queue mutex is not poisoned")
                                .insert(device_key.clone(), (generation, message.payload.to_vec()));
                            retained_state_notify.notify_one();
                            state_unsubscribes.request(&client, topic.to_owned());
                        }
                    } else if !is_ha_command_topic(topic, &command_prefix) {
                        // Ignore out-of-scope messages before bounded command
                        // admission. TSL binding still happens at dispatch.
                    } else if message.retain {
                        eprintln!("ignoring retained Home Assistant command");
                    } else {
                        let payload = String::from_utf8_lossy(&message.payload).into_owned();
                        match commands.try_send((topic.to_owned(), payload)) {
                            Ok(()) => {}
                            Err(mpsc::error::TrySendError::Full(_)) => {
                                eprintln!("Home Assistant command queue is full; dropping command");
                            }
                            Err(mpsc::error::TrySendError::Closed(_)) => break 'run,
                        }
                    }
                }
                Ok(_) => {}
                Err(_) => {
                    if let Some(request) = pending_publish.take() {
                        let _ = request.dispatched.send(false);
                    }
                    state_unsubscribes.reset();
                    // Wake publisher waiters before taking the bridge lock.
                    // The availability check may hold that lock while
                    // awaiting MQTT publication. Resolving its publisher
                    // first lets the check release the lock
                    // promptly so reconnect bookkeeping cannot deadlock.
                    publish_acks
                        .close_and_reject_queued(&mut publish_requests)
                        .await;
                    publish_acks.fail_waiters_preserving_packets().await;
                    if let Some(cancel) = replay_cancel.take() {
                        let _ = cancel.send(true);
                    }
                    if let Some(task) = replay_task.take() {
                        task.abort();
                        let _ = task.await;
                    }
                    bridge.lock().await.on_disconnected();
                    // Keep packet-ID/FIFO markers for rumqttc requests moved into its
                    // pending queue by EventLoop::clean. Fail current confirmations,
                    // but preserve their positions until reconnect tells us whether the
                    // broker retained the session.
                    on_disconnect_error();
                    let now = tokio::time::Instant::now();
                    if last_connection_notice
                        .is_none_or(|last: tokio::time::Instant| now.duration_since(last) >= Duration::from_secs(30))
                    {
                        eprintln!("Home Assistant MQTT disconnected; reconnecting");
                        last_connection_notice = Some(now);
                    }
                    let backoff = tokio::time::sleep_until(reconnect.failed(now));
                    tokio::pin!(backoff);
                    loop {
                        tokio::select! {
                            biased;
                            changed = shutdown.changed() => {
                                if changed.is_err() || *shutdown.borrow() {
                                    break 'run;
                                }
                            }
                            _ = &mut backoff => break,
                            Some(request) = publish_requests.recv() => {
                                let _ = request.dispatched.send(false);
                            }
                        }
                    }
                    reconnect.attempt_started_at = tokio::time::Instant::now();
                }
                    }
                    break;
                },
                _ = async {
                    if let Some(deadline) = clean_session_quiet_deadline {
                        tokio::time::sleep_until(deadline).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                }, if publish_acks.is_clean_session_draining() => {
                    publish_acks.finish_clean_session_drain();
                    clean_session_quiet_deadline = None;
                }
                request = publish_requests.recv(), if pending_publish.is_none() && !publish_acks.is_clean_session_draining() => {
                    if let Some(request) = request {
                        if publish_acks.connected.load(Ordering::Acquire)
                            && !publish_acks.is_clean_session_draining()
                        {
                            pending_publish = dispatch_ha_publish(&client, &publish_acks, request).await;
                        } else {
                            let _ = request.dispatched.send(false);
                        }
                    }
                }
            }
        }
    }
    if let Some(request) = pending_publish.take() {
        let _ = request.dispatched.send(false);
    }
    publish_acks
        .close_and_reject_queued(&mut publish_requests)
        .await;
    if let Some(cancel) = replay_cancel.take() {
        let _ = cancel.send(true);
    }
    if let Some(task) = replay_task.take() {
        task.abort();
        let _ = task.await;
    }
    retained_state_worker.abort();
    let _ = retained_state_worker.await;
    publish_acks.fail_pending().await;
    availability_checks.shutdown().await;
    if reconnect.automatic_delay.is_some() {
        graceful_mqtt_disconnect(&client, &mut event_loop, &publish_acks).await;
    }
}

pub(super) async fn refresh_recovered_discovery(
    bridge: &Arc<Mutex<HomeAssistantBridge<RumqttPublisher>>>,
    client: &AsyncClient,
    devices: Vec<(Device, Vec<TslProperty>)>,
) {
    for (device, tsl) in devices {
        let command_topics = {
            let mut bridge = bridge.lock().await;
            if let Err(error) = bridge.publish_discovery(&device, &tsl).await {
                log_safe(
                    "Home Assistant catalog refresh after Pecron recovery failed",
                    &error,
                );
            }
            bridge.command_topics(&device.device_key)
        };
        for topic in command_topics {
            if client.subscribe(topic, QoS::AtLeastOnce).await.is_err() {
                eprintln!("Home Assistant recovered command subscription could not be queued");
            }
        }
    }
}
