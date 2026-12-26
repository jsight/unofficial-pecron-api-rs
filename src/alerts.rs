//! Explicit low-battery notifications for applications embedding the client.
//!
//! [`AlertManager`] evaluates caller-supplied telemetry and time. It does not
//! start a timer, poll a device, log secrets, or retry in a background task.
//! Delivery failures are returned per channel so one destination cannot block
//! the others.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    fmt,
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use reqwest::{Client, Method, header};
use serde::Serialize;
use url::Url;

use crate::{
    AlertConfig, DeviceStatus, DeviceTelemetry, MonitorSnapshot, PecronError, Result,
    TransportKind, is_local_shutdown_zero_frame,
};

const DEFAULT_LOW_BATTERY_PERCENT: u8 = 20;
const DEFAULT_COOLDOWN_MINUTES: u64 = 30;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_LOCAL_ALERT_SOURCE_HISTORY: usize = 512;

/// Notification destination, ordered in the same order as upstream delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AlertChannel {
    Telegram,
    Ntfy,
    Webhook,
}

impl AlertChannel {
    fn label(self) -> &'static str {
        match self {
            Self::Telegram => "Telegram",
            Self::Ntfy => "ntfy",
            Self::Webhook => "Webhook",
        }
    }
}

/// A low-battery warning or, when explicitly enabled, the one-time notice
/// when that condition clears.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AlertKind {
    LowBattery,
    BatteryRecovered,
}

/// One formatted notification delivered to each enabled channel.
#[derive(Debug, Clone, PartialEq)]
pub struct AlertNotification {
    pub kind: AlertKind,
    pub device_key: String,
    pub device_name: String,
    pub battery_percent: f64,
    pub voltage: Option<f64>,
    pub remain_minutes: Option<i64>,
    pub message: String,
}

/// Sanitized class of destination failure. It intentionally carries no
/// reqwest error or URL, because those may contain a token or signed query.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AlertFailureKind {
    InvalidEndpoint,
    Transport,
    Rejected,
}

/// Delivery error safe to display or store in logs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AlertDeliveryError {
    pub channel: AlertChannel,
    pub kind: AlertFailureKind,
}

impl fmt::Display for AlertDeliveryError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let cause = match self.kind {
            AlertFailureKind::InvalidEndpoint => "has an invalid endpoint",
            AlertFailureKind::Transport => "could not reach its endpoint",
            AlertFailureKind::Rejected => "was rejected by its endpoint",
        };
        write!(formatter, "{} alert {cause}", self.channel.label())
    }
}

impl std::error::Error for AlertDeliveryError {}

/// Injectable boundary for channel delivery. Hosts can provide their own
/// transport while tests use a recording sender and never perform network I/O.
#[async_trait]
pub trait AlertSender: Send + Sync {
    async fn send(
        &self,
        config: &AlertConfig,
        channel: AlertChannel,
        notification: &AlertNotification,
    ) -> std::result::Result<(), AlertDeliveryError>;
}

/// HTTPS-aware HTTP sender for Telegram, ntfy, and webhook notifications.
/// Redirects are disabled so a Telegram bot token in the URL cannot be
/// forwarded to another host.
pub struct ReqwestAlertSender {
    client: Client,
}

impl ReqwestAlertSender {
    pub fn new() -> Result<Self> {
        let client = Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| PecronError::Transport("could not initialize alert HTTP client".into()))?;
        Ok(Self { client })
    }
}

#[async_trait]
impl AlertSender for ReqwestAlertSender {
    async fn send(
        &self,
        config: &AlertConfig,
        channel: AlertChannel,
        notification: &AlertNotification,
    ) -> std::result::Result<(), AlertDeliveryError> {
        let request = build_alert_request(config, channel, notification)?;
        let response = self
            .client
            .request(request.method, request.url)
            .headers(request.headers)
            .body(request.body)
            .timeout(REQUEST_TIMEOUT)
            .send()
            .await
            .map_err(|_| AlertDeliveryError {
                channel,
                kind: AlertFailureKind::Transport,
            })?;
        if !response.status().is_success() {
            return Err(AlertDeliveryError {
                channel,
                kind: AlertFailureKind::Rejected,
            });
        }
        Ok(())
    }
}

/// Delivery result for one enabled destination.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlertDeliveryReport {
    pub channel: AlertChannel,
    pub result: std::result::Result<(), AlertDeliveryError>,
}

/// Result of observing one valid device battery sample.
#[derive(Debug, Clone, PartialEq)]
pub struct AlertReport {
    /// `None` means no alert transition was due for this sample.
    pub notification: Option<AlertNotification>,
    pub deliveries: Vec<AlertDeliveryReport>,
}

/// Per-device low-battery cooldown and recovery tracking.
///
/// Call [`observe_at`](Self::observe_at) for each usable battery sample. A
/// warning fires at or below the configured threshold, defaulting to 20%.
/// Cooldown uses the upstream strict boundary (`elapsed > cooldown`), defaults
/// to 30 minutes, and starts before delivery attempts even when they fail.
/// Recovery fires once when a previously low device rises above the threshold
/// only when [`AlertConfig::recovery_notifications`] is enabled. Upstream
/// emits no recovery event, so the default remains parity-compatible.
pub struct AlertManager {
    config: AlertConfig,
    sender: Arc<dyn AlertSender>,
    last_alert: HashMap<String, f64>,
    low_devices: HashSet<String>,
    last_processed_event_id: HashMap<(String, crate::TransportKind), u64>,
    /// Upstream calls `_merge_device_data` across local, REST, and MQTT
    /// events, then processes each MQTT event against that shared state. Keep
    /// the same per-device accumulated view while evaluating managed source
    /// observations, independently of the status snapshot's display merge.
    shared_source_data: HashMap<String, DeviceTelemetry>,
    /// Last MQTT-only accumulator seen for each device. Comparing successive
    /// snapshots lets managed alert processing recover changes missed by its
    /// bounded event reader without replaying unchanged cloud fields over
    /// newer local/REST data.
    last_mqtt_accumulated_data: HashMap<String, DeviceTelemetry>,
    /// Source order of the retained MQTT accumulator and its individual
    /// leaves. Legacy observations without producer field stamps use these
    /// orders to avoid restoring inherited fields erased by a later local or
    /// REST shape replacement.
    last_mqtt_accumulated_orders: HashMap<String, AlertEventOrder>,
    last_mqtt_field_orders: HashMap<String, HashMap<String, AlertEventOrder>>,
    /// Per-field event time of the value currently represented by
    /// `shared_source_data`. This prevents an accumulator recovery packet from
    /// replaying an older cloud value over a newer local/REST value.
    shared_source_field_orders: HashMap<String, HashMap<String, AlertEventOrder>>,
    /// Latest source order at which a scalar/object shape replacement occurred
    /// for a JSON path. These tombstones outlive the replaced leaf so an old
    /// accumulated MQTT child cannot reappear after a later object update.
    shared_source_shape_barriers: HashMap<String, HashMap<String, AlertEventOrder>>,
    /// Recent local/REST observations let a delayed MQTT alert-only event be
    /// evaluated against fields available at its ingress time, excluding
    /// later local values processed before delayed delivery.
    local_source_history: HashMap<String, AlertLocalSourceHistory>,
    cloud_routes: Option<Arc<crate::CloudAvailabilityCache>>,
    cloud_route_floors: HashMap<String, u64>,
}

type AlertEventOrder = (u64, u64);

struct AlertSourceHistoryEvent {
    order: AlertEventOrder,
    telemetry: DeviceTelemetry,
}

#[derive(Default)]
struct AlertLocalSourceHistory {
    /// Compact state through `checkpoint_order`; older MQTT events before
    /// that order are conservatively evaluated without this checkpoint.
    checkpoint: DeviceTelemetry,
    checkpoint_field_orders: HashMap<String, AlertEventOrder>,
    checkpoint_shape_barriers: HashMap<String, AlertEventOrder>,
    checkpoint_order: Option<AlertEventOrder>,
    events: VecDeque<AlertSourceHistoryEvent>,
    /// Bounded late-arriving samples older than the checkpoint's overall
    /// order. They may still be newer than it for a particular field.
    late_events: VecDeque<AlertSourceHistoryEvent>,
}

impl AlertManager {
    /// Create an alert manager with the standard no-redirect HTTP sender.
    pub fn new(config: AlertConfig) -> Result<Self> {
        Self::with_sender(config, Arc::new(ReqwestAlertSender::new()?))
    }

    /// Create an alert manager with a host-supplied or test sender.
    pub fn with_sender(config: AlertConfig, sender: Arc<dyn AlertSender>) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            config,
            sender,
            last_alert: HashMap::new(),
            low_devices: HashSet::new(),
            last_processed_event_id: HashMap::new(),
            shared_source_data: HashMap::new(),
            last_mqtt_accumulated_data: HashMap::new(),
            last_mqtt_accumulated_orders: HashMap::new(),
            last_mqtt_field_orders: HashMap::new(),
            shared_source_field_orders: HashMap::new(),
            shared_source_shape_barriers: HashMap::new(),
            local_source_history: HashMap::new(),
            cloud_routes: None,
            cloud_route_floors: HashMap::new(),
        })
    }

    /// Follow managed cloud route changes while retaining delivery cooldowns.
    pub fn with_cloud_routes(mut self, cloud_routes: Arc<crate::CloudAvailabilityCache>) -> Self {
        self.cloud_routes = Some(cloud_routes);
        self
    }

    fn invalidate_cloud_route(&mut self, key: &str, floor: u64) {
        self.cloud_route_floors.insert(key.to_owned(), floor);
        self.low_devices.remove(key);
        self.shared_source_data.remove(key);
        self.last_mqtt_accumulated_data.remove(key);
        self.last_mqtt_accumulated_orders.remove(key);
        self.last_mqtt_field_orders.remove(key);
        self.shared_source_field_orders.remove(key);
        self.shared_source_shape_barriers.remove(key);
        self.local_source_history.remove(key);
    }

    /// Check one battery sample at an explicit Unix timestamp.
    ///
    /// The explicit clock keeps embedded applications in control and makes
    /// cooldown boundary behavior deterministic. Invalid telemetry returns an
    /// input error and does not change per-device alert state.
    pub async fn observe_at(
        &mut self,
        device_key: &str,
        device_name: Option<&str>,
        battery_percent: f64,
        voltage: Option<f64>,
        remain_minutes: Option<i64>,
        now_unix_seconds: f64,
    ) -> Result<AlertReport> {
        if device_key.trim().is_empty()
            || !battery_percent.is_finite()
            || !(0.0..=100.0).contains(&battery_percent)
            || !now_unix_seconds.is_finite()
            || now_unix_seconds < 0.0
            || voltage.is_some_and(|value| !value.is_finite())
        {
            return Err(PecronError::InvalidInput(
                "alert observation has an invalid device key, battery, voltage, or timestamp"
                    .into(),
            ));
        }

        let threshold = f64::from(
            self.config
                .low_battery_percent
                .unwrap_or(DEFAULT_LOW_BATTERY_PERCENT),
        );
        let (kind, due) = if battery_percent <= threshold {
            self.low_devices.insert(device_key.to_owned());
            let cooldown = self
                .config
                .cooldown_minutes
                .unwrap_or(DEFAULT_COOLDOWN_MINUTES) as f64
                * 60.0;
            let last = self.last_alert.get(device_key).copied().unwrap_or(0.0);
            let due = now_unix_seconds - last > cooldown;
            if due {
                // Upstream starts cooldown before attempting any destination.
                self.last_alert
                    .insert(device_key.to_owned(), now_unix_seconds);
            }
            (AlertKind::LowBattery, due)
        } else {
            let recovered = self.low_devices.remove(device_key);
            if self.config.recovery_notifications {
                (AlertKind::BatteryRecovered, recovered)
            } else {
                // Upstream has no recovery event. Clear the episode marker so
                // a later low sample starts a fresh episode, but do not emit
                // or deliver anything for the healthy sample.
                (AlertKind::LowBattery, false)
            }
        };

        if !due {
            return Ok(AlertReport {
                notification: None,
                deliveries: Vec::new(),
            });
        }

        let device_name = device_name
            .filter(|name| !name.trim().is_empty())
            .unwrap_or(device_key)
            .to_owned();
        let message = format_message(
            kind,
            device_name.clone(),
            battery_percent,
            voltage,
            remain_minutes,
        );
        let notification = AlertNotification {
            kind,
            device_key: device_key.to_owned(),
            device_name,
            battery_percent,
            voltage,
            remain_minutes,
            message,
        };

        let mut deliveries = Vec::new();
        for (channel, enabled) in [
            (AlertChannel::Telegram, self.config.telegram.enabled),
            (AlertChannel::Ntfy, self.config.ntfy.enabled),
            (AlertChannel::Webhook, self.config.webhook.enabled),
        ] {
            if !enabled {
                continue;
            }
            let result = self.sender.send(&self.config, channel, &notification).await;
            deliveries.push(AlertDeliveryReport { channel, result });
        }
        Ok(AlertReport {
            notification: Some(notification),
            deliveries,
        })
    }

    /// Evaluate every device in a monitor snapshot using the same source-aware
    /// filtering used by the managed CLI. Local shutdown zero-frames are
    /// skipped before alert state/cooldown changes; cloud telemetry remains
    /// eligible for the same values.
    pub async fn observe_snapshot(&mut self, snapshot: &MonitorSnapshot) -> Vec<String> {
        let mut notices = Vec::new();
        let now = snapshot.collected_at_unix_ms as f64 / 1000.0;
        for device in &snapshot.devices {
            let floor = if let Some(routes) = self.cloud_routes.as_ref() {
                routes.cloud_route_floor(&device.device_key).await
            } else {
                None
            };
            if let Some(floor) = floor {
                if self.cloud_route_floors.get(&device.device_key) != Some(&floor) {
                    self.invalidate_cloud_route(&device.device_key, floor);
                }
                if snapshot
                    .arrival_id_cutoff
                    .is_some_and(|cutoff| cutoff <= floor)
                {
                    continue;
                }
            }
            // Managed monitor statuses distinguish “no new source packet”
            // (`Some(empty)`) from a caller-supplied snapshot with no
            // provenance (`None`). Cached telemetry remains useful for
            // display, but upstream does not re-run _process_data on a
            // cache-only poll, so it must not mutate alert or recovery state.
            if device
                .fresh_observations
                .as_ref()
                .is_some_and(Vec::is_empty)
            {
                continue;
            }
            if let Some(observations) = &device.fresh_observations {
                for observation in observations {
                    if matches!(
                        observation.source,
                        crate::TransportKind::CloudMqtt | crate::TransportKind::CloudRest
                    ) && floor.is_some_and(|floor| observation.arrival_id <= floor)
                    {
                        continue;
                    }
                    // Snapshot retries and serialized monitor views can carry
                    // previously observed events forward. Watermark each
                    // source independently: an MQTT callback can be stamped
                    // before a local response but reach the cache later. A
                    // per-device global arrival high-water mark would mistake
                    // that previously unseen MQTT event for a replay.
                    let event_id = if observation.source
                        == crate::transport::selection::TransportKind::CloudMqtt
                    {
                        observation.mqtt_sequence.unwrap_or(observation.arrival_id)
                    } else {
                        observation.arrival_id
                    };
                    if event_id != 0 {
                        let key = (device.device_key.clone(), observation.source);
                        let last = self.last_processed_event_id.get(&key).copied().unwrap_or(0);
                        if event_id <= last {
                            continue;
                        }
                        self.last_processed_event_id.insert(key, event_id);
                    }
                    let event_time_unix_nanos = if observation.observed_at_unix_nanos == 0 {
                        // Older serialized snapshots and caller-built source
                        // observations do not carry an event wall clock.
                        // Keep their established collection-time behavior.
                        snapshot.collected_at_unix_ms.saturating_mul(1_000_000)
                    } else {
                        observation.observed_at_unix_nanos
                    };
                    let observation_time = event_time_unix_nanos as f64 / 1_000_000_000.0;
                    let event_order = (event_time_unix_nanos, observation.arrival_id);

                    // Upstream merges every real local/REST/MQTT event into
                    // `latest_data`, but calls `_process_data` with the raw
                    // local/REST response and with accumulated shared state
                    // for each MQTT event. Track that shared map in event
                    // order so an MQTT delta can use earlier local/REST
                    // fields without letting cross-source backfill change a
                    // local packet's own alert eligibility.
                    let telemetry = if observation.source
                        == crate::transport::selection::TransportKind::CloudMqtt
                    {
                        let key = device.device_key.clone();
                        let previous_accumulated_order =
                            self.last_mqtt_accumulated_orders.get(&key).copied();
                        let previous_accumulated = previous_accumulated_order
                            .is_none_or(|previous| previous <= event_order)
                            .then(|| self.last_mqtt_accumulated_data.get(&key).cloned())
                            .flatten();
                        let previous_mqtt_field_orders = self
                            .last_mqtt_field_orders
                            .get(&key)
                            .cloned()
                            .unwrap_or_default();
                        if observation.alert_only {
                            // Delayed MQTT packets are evaluated against the
                            // source fields available at their ingress time.
                            // Never reuse the current shared map here because
                            // it may contain a later local/REST reading.
                            let (mut event_view, mut local_field_orders, mut local_shape_barriers) =
                                self.local_source_data_at(&key, event_order);
                            let field_versions = observation
                                .mqtt_field_versions
                                .as_ref()
                                .filter(|versions| !versions.is_empty());
                            if let (Some(accumulated), Some(field_versions)) =
                                (observation.accumulated_telemetry.as_ref(), field_versions)
                            {
                                let (patch, accepted_orders) = mqtt_telemetry_patch(
                                    accumulated,
                                    field_versions,
                                    event_order,
                                    &local_field_orders,
                                    &local_shape_barriers,
                                    Some(event_order),
                                );
                                apply_source_patch_with_orders(
                                    &mut event_view,
                                    &mut local_field_orders,
                                    &mut local_shape_barriers,
                                    &patch,
                                    accepted_orders,
                                );
                            } else {
                                // Older serialized/synthetic observations lack
                                // per-field MQTT stamps. Reuse only inherited
                                // accumulator leaves whose known callback time
                                // still precedes this event and every local or
                                // REST shape barrier. The actual delta is
                                // applied below at this callback's event time.
                                let accumulated = observation
                                    .accumulated_telemetry
                                    .as_ref()
                                    .or(previous_accumulated.as_ref());
                                if let Some(accumulated) = accumulated {
                                    let accumulated_fields = raw_merge_members(&accumulated.raw);
                                    let delta_fields =
                                        raw_merge_members(&observation.telemetry.raw);
                                    let event_fields = raw_merge_members(&event_view.raw);
                                    let accepted_orders = accumulated_fields
                                        .keys()
                                        .filter_map(|path| {
                                            if delta_fields.keys().any(|delta_path| {
                                                json_pointer_paths_conflict(path, delta_path)
                                            }) {
                                                return None;
                                            }
                                            let known_order =
                                                previous_mqtt_field_orders.get(path).copied();
                                            let inherited_order =
                                                known_order.unwrap_or(event_order);
                                            if inherited_order > event_order
                                                || (known_order.is_none()
                                                    && shape_barrier_order(
                                                        &local_shape_barriers,
                                                        path,
                                                    )
                                                    .is_some())
                                                || shape_barrier_order(&local_shape_barriers, path)
                                                    .is_some_and(|barrier| {
                                                        barrier > inherited_order
                                                    })
                                                || local_field_orders.iter().any(
                                                    |(local_path, local_order)| {
                                                        json_pointer_paths_conflict(
                                                            path, local_path,
                                                        ) && *local_order > inherited_order
                                                    },
                                                )
                                                || event_fields.keys().any(|event_path| {
                                                    json_pointer_paths_conflict(path, event_path)
                                                        && event_path != path
                                                })
                                            {
                                                return None;
                                            }
                                            Some((path.clone(), inherited_order))
                                        })
                                        .collect::<HashMap<_, _>>();
                                    if !accepted_orders.is_empty() {
                                        let paths = accepted_orders.keys().cloned().collect();
                                        let patch = telemetry_patch_for_paths(accumulated, &paths);
                                        apply_source_patch_with_orders(
                                            &mut event_view,
                                            &mut local_field_orders,
                                            &mut local_shape_barriers,
                                            &patch,
                                            accepted_orders,
                                        );
                                    }
                                }
                                apply_source_event_ordered(
                                    &mut event_view,
                                    &mut local_field_orders,
                                    &mut local_shape_barriers,
                                    &AlertSourceHistoryEvent {
                                        order: event_order,
                                        telemetry: observation.telemetry.clone(),
                                    },
                                );
                            }
                            // Alert-only means this callback arrived after a
                            // newer display sample, not that its fields are
                            // irrelevant to upstream's shared accumulator.
                            // Advance shared MQTT state at this event's own
                            // source order so a later power-only packet can
                            // reconcile the accumulator even when its delta
                            // no longer contains an earlier SOC field.
                            let shared = self.shared_source_data.entry(key.clone()).or_default();
                            let shared_orders = self
                                .shared_source_field_orders
                                .entry(key.clone())
                                .or_default();
                            let shared_shape_barriers = self
                                .shared_source_shape_barriers
                                .entry(key.clone())
                                .or_default();
                            if let (Some(accumulated), Some(field_versions)) =
                                (observation.accumulated_telemetry.as_ref(), field_versions)
                            {
                                let (patch, accepted_orders) = mqtt_telemetry_patch(
                                    accumulated,
                                    field_versions,
                                    event_order,
                                    shared_orders,
                                    shared_shape_barriers,
                                    Some(event_order),
                                );
                                apply_source_patch_with_orders(
                                    shared,
                                    shared_orders,
                                    shared_shape_barriers,
                                    &patch,
                                    accepted_orders,
                                );
                            } else {
                                // Legacy observations have no per-field
                                // callback stamps. Seed only accumulator
                                // fields absent from shared state; known
                                // values retain their own callback order and
                                // cannot cross a newer local/REST shape
                                // barrier. The actual delta then advances at
                                // this callback's source order.
                                if let Some(accumulated) =
                                    observation.accumulated_telemetry.as_ref()
                                {
                                    let accumulated_fields = raw_merge_members(&accumulated.raw);
                                    let delta_fields =
                                        raw_merge_members(&observation.telemetry.raw);
                                    let accepted_orders = accumulated_fields
                                        .keys()
                                        .filter_map(|path| {
                                            if delta_fields.keys().any(|delta_path| {
                                                json_pointer_paths_conflict(path, delta_path)
                                            }) {
                                                return None;
                                            }
                                            let known_order =
                                                previous_mqtt_field_orders.get(path).copied();
                                            let inherited_order =
                                                known_order.unwrap_or(event_order);
                                            if inherited_order > event_order
                                                || shape_barrier_order(shared_shape_barriers, path)
                                                    .is_some_and(|barrier| {
                                                        barrier > inherited_order
                                                    })
                                                || shared_orders.iter().any(
                                                    |(existing_path, existing_order)| {
                                                        json_pointer_paths_conflict(
                                                            path,
                                                            existing_path,
                                                        ) && *existing_order > inherited_order
                                                    },
                                                )
                                                || (known_order.is_none()
                                                    && shared_orders.keys().any(|existing_path| {
                                                        json_pointer_paths_conflict(
                                                            path,
                                                            existing_path,
                                                        )
                                                    }))
                                            {
                                                return None;
                                            }
                                            source_field_orders(
                                                shared,
                                                accumulated,
                                                inherited_order,
                                            )
                                            .contains_key(path)
                                            .then(|| (path.clone(), inherited_order))
                                        })
                                        .collect::<HashMap<_, _>>();
                                    if !accepted_orders.is_empty() {
                                        let paths = accepted_orders.keys().cloned().collect();
                                        let patch = telemetry_patch_for_paths(accumulated, &paths);
                                        apply_source_patch_with_orders(
                                            shared,
                                            shared_orders,
                                            shared_shape_barriers,
                                            &patch,
                                            accepted_orders,
                                        );
                                    }
                                }
                                apply_source_event_ordered(
                                    shared,
                                    shared_orders,
                                    shared_shape_barriers,
                                    &AlertSourceHistoryEvent {
                                        order: event_order,
                                        telemetry: observation.telemetry.clone(),
                                    },
                                );
                            }
                            event_view
                        } else {
                            let current_field_orders = self
                                .shared_source_field_orders
                                .get(&key)
                                .cloned()
                                .unwrap_or_default();
                            let current_shape_barriers = self
                                .shared_source_shape_barriers
                                .get(&key)
                                .cloned()
                                .unwrap_or_default();
                            let field_versions = observation
                                .mqtt_field_versions
                                .as_ref()
                                .filter(|versions| !versions.is_empty());
                            let (patch, accepted_orders, versioned_patch) =
                                if let (Some(accumulated), Some(field_versions)) =
                                    (observation.accumulated_telemetry.as_ref(), field_versions)
                                {
                                    let (patch, accepted_orders) = mqtt_telemetry_patch(
                                        accumulated,
                                        field_versions,
                                        event_order,
                                        &current_field_orders,
                                        &current_shape_barriers,
                                        Some(event_order),
                                    );
                                    (patch, accepted_orders, true)
                                } else if let Some(accumulated) = &observation.accumulated_telemetry
                                {
                                    let patch = legacy_mqtt_alert_patch(
                                        previous_accumulated.as_ref(),
                                        accumulated,
                                        &observation.telemetry,
                                    );
                                    (patch, HashMap::new(), false)
                                } else {
                                    let patch = observation.telemetry.clone();
                                    (patch, HashMap::new(), false)
                                };
                            let shared = self.shared_source_data.entry(key.clone()).or_default();
                            if versioned_patch {
                                let shared_orders = self
                                    .shared_source_field_orders
                                    .entry(key.clone())
                                    .or_default();
                                let shared_shape_barriers = self
                                    .shared_source_shape_barriers
                                    .entry(key.clone())
                                    .or_default();
                                apply_source_patch_with_orders(
                                    shared,
                                    shared_orders,
                                    shared_shape_barriers,
                                    &patch,
                                    accepted_orders,
                                );
                            } else {
                                let shared_orders = self
                                    .shared_source_field_orders
                                    .entry(key.clone())
                                    .or_default();
                                let shared_shape_barriers = self
                                    .shared_source_shape_barriers
                                    .entry(key.clone())
                                    .or_default();
                                apply_source_event_ordered(
                                    shared,
                                    shared_orders,
                                    shared_shape_barriers,
                                    &AlertSourceHistoryEvent {
                                        order: event_order,
                                        telemetry: patch,
                                    },
                                );
                            }
                            shared.clone()
                        }
                    } else {
                        let key = device.device_key.clone();
                        let shared = self.shared_source_data.entry(key.clone()).or_default();
                        let shared_orders = self
                            .shared_source_field_orders
                            .entry(key.clone())
                            .or_default();
                        let shared_shape_barriers = self
                            .shared_source_shape_barriers
                            .entry(key.clone())
                            .or_default();
                        apply_source_event_ordered(
                            shared,
                            shared_orders,
                            shared_shape_barriers,
                            &AlertSourceHistoryEvent {
                                order: event_order,
                                telemetry: observation.telemetry.clone(),
                            },
                        );
                        self.record_local_source_event(
                            &device.device_key,
                            event_order,
                            observation.telemetry.clone(),
                        );
                        observation.telemetry.clone()
                    };
                    if observation.source == crate::transport::selection::TransportKind::CloudMqtt {
                        self.record_mqtt_accumulator_order(
                            &device.device_key,
                            event_order,
                            &observation.telemetry,
                            observation.accumulated_telemetry.as_ref(),
                            observation.mqtt_field_versions.as_ref(),
                        );
                    }
                    self.observe_snapshot_sample(
                        device,
                        Some(observation.source),
                        &telemetry,
                        observation_time,
                        &mut notices,
                    )
                    .await;
                }
            } else if let Some(telemetry) = &device.telemetry {
                // Preserve the public embedding path for callers that provide
                // a normalized status without producer provenance.
                self.observe_snapshot_sample(device, device.source, telemetry, now, &mut notices)
                    .await;
            }
        }
        notices
    }

    fn local_source_data_at(
        &self,
        device_key: &str,
        event_order: AlertEventOrder,
    ) -> (
        DeviceTelemetry,
        HashMap<String, AlertEventOrder>,
        HashMap<String, AlertEventOrder>,
    ) {
        let Some(history) = self.local_source_history.get(device_key) else {
            return (DeviceTelemetry::default(), HashMap::new(), HashMap::new());
        };
        let checkpoint_fields = raw_merge_members(&history.checkpoint.raw)
            .into_keys()
            .filter(|path| {
                history
                    .checkpoint_field_orders
                    .get(path)
                    .is_some_and(|order| *order <= event_order)
            })
            .collect::<HashSet<_>>();
        let mut telemetry = telemetry_patch_for_paths(&history.checkpoint, &checkpoint_fields);
        let mut field_orders = history
            .checkpoint_field_orders
            .iter()
            .filter(|(path, order)| checkpoint_fields.contains(*path) && **order <= event_order)
            .map(|(path, order)| (path.clone(), *order))
            .collect::<HashMap<_, _>>();
        let mut shape_barriers = history
            .checkpoint_shape_barriers
            .iter()
            .filter(|(_, order)| **order <= event_order)
            .map(|(path, order)| (path.clone(), *order))
            .collect::<HashMap<_, _>>();
        for event in history
            .late_events
            .iter()
            .filter(|event| event.order <= event_order)
        {
            apply_source_event_ordered(
                &mut telemetry,
                &mut field_orders,
                &mut shape_barriers,
                event,
            );
        }
        for event in history.events.iter().filter(|event| {
            history
                .checkpoint_order
                .is_none_or(|checkpoint_order| event.order > checkpoint_order)
                && event.order <= event_order
        }) {
            apply_source_event_ordered(
                &mut telemetry,
                &mut field_orders,
                &mut shape_barriers,
                event,
            );
        }
        (telemetry, field_orders, shape_barriers)
    }

    fn record_mqtt_accumulator_order(
        &mut self,
        device_key: &str,
        event_order: AlertEventOrder,
        delta: &DeviceTelemetry,
        accumulated: Option<&DeviceTelemetry>,
        field_versions: Option<&HashMap<String, crate::transport::selection::MqttFieldVersion>>,
    ) {
        let previous_fields = self
            .last_mqtt_accumulated_data
            .get(device_key)
            .map(|telemetry| raw_merge_members(&telemetry.raw))
            .unwrap_or_default();
        let current = accumulated.unwrap_or(delta);
        let current_fields = raw_merge_members(&current.raw);
        let delta_fields = raw_merge_members(&delta.raw);
        let field_orders = self
            .last_mqtt_field_orders
            .entry(device_key.to_owned())
            .or_default();
        for (path, value) in &current_fields {
            let observed_version = field_versions
                .and_then(|versions| mqtt_member_order_range(path, value, versions))
                .map(|(_, latest)| latest);
            let value_changed = previous_fields
                .get(path)
                .is_none_or(|previous| previous != value);
            let delta_refreshes_value = delta_fields.get(path).is_some_and(|delta_value| {
                source_value_is_meaningful(
                    path,
                    delta_value,
                    previous_fields
                        .get(path)
                        .unwrap_or(&serde_json::Value::Null),
                )
            });
            let candidate = observed_version.or_else(|| {
                (value_changed || delta_refreshes_value)
                    .then_some(event_order)
                    .or_else(|| field_orders.get(path).copied())
                    .or(Some(event_order))
            });
            let Some(candidate) = candidate else {
                continue;
            };
            field_orders
                .entry(path.clone())
                .and_modify(|existing| *existing = (*existing).max(candidate))
                .or_insert(candidate);
        }

        if accumulated.is_some()
            && self
                .last_mqtt_accumulated_orders
                .get(device_key)
                .is_none_or(|previous| event_order >= *previous)
        {
            self.last_mqtt_accumulated_data
                .insert(device_key.to_owned(), current.clone());
            self.last_mqtt_accumulated_orders
                .insert(device_key.to_owned(), event_order);
        }
    }

    fn record_local_source_event(
        &mut self,
        device_key: &str,
        order: AlertEventOrder,
        telemetry: DeviceTelemetry,
    ) {
        let history = self
            .local_source_history
            .entry(device_key.to_owned())
            .or_default();
        if history.checkpoint_order.is_some_and(|floor| order <= floor) {
            let event = AlertSourceHistoryEvent { order, telemetry };
            let insertion_index = history
                .late_events
                .iter()
                .position(|existing| existing.order > order)
                .unwrap_or(history.late_events.len());
            history.late_events.insert(insertion_index, event);
            while history.late_events.len() > MAX_LOCAL_ALERT_SOURCE_HISTORY {
                history.late_events.pop_front();
            }
            return;
        }
        let event = AlertSourceHistoryEvent { order, telemetry };
        let insertion_index = history
            .events
            .iter()
            .position(|existing| existing.order > order)
            .unwrap_or(history.events.len());
        history.events.insert(insertion_index, event);
        while history.events.len() > MAX_LOCAL_ALERT_SOURCE_HISTORY {
            let Some(evicted) = history.events.pop_front() else {
                break;
            };
            apply_source_event_ordered(
                &mut history.checkpoint,
                &mut history.checkpoint_field_orders,
                &mut history.checkpoint_shape_barriers,
                &evicted,
            );
            history.checkpoint_order = Some(
                history
                    .checkpoint_order
                    .map_or(evicted.order, |previous| previous.max(evicted.order)),
            );
        }
    }

    async fn observe_snapshot_sample(
        &mut self,
        device: &DeviceStatus,
        source: Option<TransportKind>,
        telemetry: &DeviceTelemetry,
        now: f64,
        notices: &mut Vec<String>,
    ) {
        if is_local_shutdown_zero_frame(source, telemetry) {
            return;
        }
        let Some(battery) = alert_battery_percent(telemetry).filter(|battery| *battery >= 0) else {
            return;
        };
        let Some(voltage) = alert_voltage(telemetry) else {
            return;
        };
        // Upstream returns before _check_alerts when the observed voltage is
        // the 0.0 placeholder. Check exact zero here: the normalizer
        // independently filters negative/non-finite voltage values, while
        // upstream's alert branch only tests equality with zero.
        if voltage == 0.0 || !voltage.is_finite() {
            return;
        }
        let remain = if device.fresh_observations.is_some() {
            managed_alert_remaining_time(telemetry, source, battery)
        } else {
            telemetry
                .remain_time
                .filter(|minutes| (0..65_535).contains(minutes))
        };
        match self
            .observe_at(
                &device.device_key,
                Some(&device.device_name),
                f64::from(battery),
                Some(voltage),
                remain,
                now,
            )
            .await
        {
            Ok(report) => {
                if let Some(notification) = report.notification {
                    notices.push(notification.message);
                }
                for delivery in report.deliveries {
                    if let Err(error) = delivery.result {
                        notices.push(error.to_string());
                    }
                }
            }
            Err(_) => notices.push("Alert sample ignored because telemetry was invalid".into()),
        }
    }
}

fn managed_alert_remaining_time(
    telemetry: &DeviceTelemetry,
    source: Option<TransportKind>,
    battery: i32,
) -> Option<i64> {
    let raw = telemetry.raw.get("remain_time");
    let minutes = if telemetry.rest_value_is_empty("remain_time") {
        0
    } else if telemetry.rest_value_is_nonnumeric("remain_time") {
        return None;
    } else if let Some(minutes) = telemetry.remain_time {
        minutes
    } else if raw.is_none_or(serde_json::Value::is_null) {
        0
    } else {
        // Python int() also accepts boolean values. Reject other malformed
        // inputs without losing an otherwise valid battery notification.
        i64::from(raw?.as_bool()?)
    };
    if matches!(source, Some(TransportKind::Wifi | TransportKind::Ble))
        && battery > 50
        && minutes <= 5
    {
        Some(-1)
    } else {
        Some(minutes)
    }
}

/// Return the source voltage used by the upstream alert gate. The original
/// monitor reads only `host_packet_data_jdb.host_packet_voltage`; the broader
/// Rust display alias must not make a partial reading alert-eligible. Inspect
/// that raw value so exact zero remains distinct from a negative value that
/// the telemetry normalizer filters out of its positive-voltage field.
fn alert_voltage(telemetry: &DeviceTelemetry) -> Option<f64> {
    // The upstream monitor reads voltage only from
    // host_packet_data_jdb.host_packet_voltage. A top-level `voltage` value is
    // a useful Rust display alias, but must not make a partial cloud reading
    // alert-eligible. Raw-less snapshots can still carry an explicitly
    // normalized voltage from an embedding caller.
    if telemetry.raw.is_empty() {
        return telemetry.voltage;
    }
    telemetry
        .monitor_host_voltage()
        .and_then(|voltage| voltage.ok())
}

fn alert_battery_percent(telemetry: &DeviceTelemetry) -> Option<i32> {
    if telemetry.raw.is_empty() {
        // Preserve the explicit normalized-value embedding API when a caller
        // supplies a telemetry struct without source payload provenance.
        return telemetry.battery_percentage;
    }

    // Match SENSOR_FIELDS/_get_kv: select the first non-null source path
    // before converting it. A malformed preferred nested value must not be
    // skipped in favor of a lower-priority flat display alias.
    let nested = (!telemetry.rest_value_is_nonnumeric("host_packet_data_jdb"))
        .then(|| {
            telemetry
                .raw
                .get("host_packet_data_jdb")
                .and_then(serde_json::Value::as_object)
                .and_then(|host| host.get("host_packet_electric_percentage"))
                .filter(|value| !value.is_null())
        })
        .flatten();
    let value = nested.or_else(|| {
        telemetry
            .raw
            .get("battery_percentage")
            .filter(|value| !value.is_null())
            .filter(|_| !telemetry.rest_value_is_nonnumeric("battery_percentage"))
    })?;

    let integer = match value {
        serde_json::Value::String(text) => crate::model::parse_python_int_string(text)?,
        serde_json::Value::Number(_) | serde_json::Value::Bool(_) => {
            crate::model::parse_python_integer(value)?
        }
        serde_json::Value::Null | serde_json::Value::Array(_) | serde_json::Value::Object(_) => {
            return None;
        }
    };
    i32::try_from(integer).ok()
}

fn legacy_mqtt_alert_patch(
    previous: Option<&DeviceTelemetry>,
    accumulated: &DeviceTelemetry,
    delta: &DeviceTelemetry,
) -> DeviceTelemetry {
    let inherited = if let Some(previous) = previous {
        crate::telemetry::telemetry_map_delta(&previous.raw, &accumulated.raw)
    } else {
        accumulated.raw.clone()
    };
    // Explicit observations remain fresh even when the MQTT accumulator
    // repeats its own value. A local/REST observation may have changed the
    // shared view since the earlier MQTT packet. Prefer the actual delta to
    // inferred changes at the same path or across a container shape change.
    let observed_fields = raw_merge_members(&delta.raw);
    let mut raw = serde_json::Map::new();
    for (path, value) in raw_merge_members(&inherited) {
        if !observed_fields
            .keys()
            .any(|observed| json_pointer_paths_conflict(&path, observed))
        {
            insert_json_pointer(&mut raw, &path, value);
        }
    }
    for (path, value) in observed_fields {
        insert_json_pointer(&mut raw, &path, value);
    }
    DeviceTelemetry::from_kv(&raw)
}

fn source_field_orders(
    existing: &DeviceTelemetry,
    update: &DeviceTelemetry,
    order: AlertEventOrder,
) -> HashMap<String, AlertEventOrder> {
    let existing_fields = raw_merge_members(&existing.raw);
    let update_fields = raw_merge_members(&update.raw);
    update_fields
        .into_iter()
        .filter_map(|(path, value)| {
            let root_code = path
                .strip_prefix('/')
                .and_then(|path| path.split('/').next())
                .map(|code| code.replace("~1", "/").replace("~0", "~"))
                .unwrap_or_default();
            if update.rest_value_is_empty(&root_code) {
                return None;
            }
            let opaque_rest_value = update.rest_value_is_nonnumeric(&root_code)
                && value.as_str().is_some_and(|text| !text.is_empty());
            if update.rest_value_is_nonnumeric(&root_code) && !opaque_rest_value {
                return None;
            }
            let accepted = opaque_rest_value
                || existing_fields
                    .get(&path)
                    .is_none_or(|previous| source_value_is_meaningful(&path, &value, previous));
            accepted.then_some((path, order))
        })
        .collect()
}

fn apply_source_event_ordered(
    telemetry: &mut DeviceTelemetry,
    field_orders: &mut HashMap<String, AlertEventOrder>,
    shape_barriers: &mut HashMap<String, AlertEventOrder>,
    event: &AlertSourceHistoryEvent,
) {
    let accepted_orders = source_field_orders(telemetry, &event.telemetry, event.order)
        .into_iter()
        .filter(|(path, order)| {
            !field_orders.iter().any(|(existing_path, existing_order)| {
                json_pointer_paths_conflict(path, existing_path) && order <= existing_order
            }) && !shape_barriers.iter().any(|(barrier_path, barrier_order)| {
                json_pointer_paths_conflict(path, barrier_path) && barrier_order > order
            })
        })
        .collect::<HashMap<_, _>>();
    if accepted_orders.is_empty() {
        return;
    }
    let allowed_paths = accepted_orders.keys().cloned().collect::<HashSet<_>>();
    let patch = telemetry_patch_for_paths(&event.telemetry, &allowed_paths);
    apply_source_patch_with_orders(
        telemetry,
        field_orders,
        shape_barriers,
        &patch,
        accepted_orders,
    );
}

fn apply_source_patch_with_orders(
    telemetry: &mut DeviceTelemetry,
    field_orders: &mut HashMap<String, AlertEventOrder>,
    shape_barriers: &mut HashMap<String, AlertEventOrder>,
    patch: &DeviceTelemetry,
    accepted_orders: HashMap<String, AlertEventOrder>,
) {
    if accepted_orders.is_empty() {
        return;
    }
    let existing_paths = raw_merge_members(&telemetry.raw)
        .into_keys()
        .collect::<Vec<_>>();
    for (path, order) in &accepted_orders {
        for existing_path in &existing_paths {
            if path == existing_path || !json_pointer_paths_conflict(path, existing_path) {
                continue;
            }
            let barrier = if path.starts_with(&format!("{existing_path}/")) {
                existing_path
            } else {
                path
            };
            shape_barriers
                .entry(barrier.clone())
                .and_modify(|existing| *existing = (*existing).max(*order))
                .or_insert(*order);
        }
    }
    for (path, order) in &accepted_orders {
        field_orders.retain(|existing_path, existing_order| {
            !json_pointer_paths_conflict(path, existing_path)
                || existing_path == path
                || *existing_order > *order
        });
        field_orders
            .entry(path.clone())
            .and_modify(|existing| *existing = (*existing).max(*order))
            .or_insert(*order);
    }
    *telemetry = telemetry.merge_partial_with_tsl(patch, &[]);
}

fn shape_barrier_order(
    shape_barriers: &HashMap<String, AlertEventOrder>,
    path: &str,
) -> Option<AlertEventOrder> {
    shape_barriers
        .iter()
        .filter(|(barrier_path, _)| json_pointer_paths_conflict(path, barrier_path))
        .map(|(_, order)| *order)
        .max()
}

fn telemetry_patch_for_paths(
    telemetry: &DeviceTelemetry,
    allowed_paths: &HashSet<String>,
) -> DeviceTelemetry {
    let fields = raw_merge_members(&telemetry.raw);
    let mut raw = serde_json::Map::new();
    for path in allowed_paths {
        if let Some(value) = fields.get(path) {
            insert_json_pointer(&mut raw, path, value.clone());
        }
    }
    let mut patch = telemetry.clone();
    patch.raw = raw;
    patch
}

fn source_value_is_meaningful(
    path: &str,
    value: &serde_json::Value,
    previous: &serde_json::Value,
) -> bool {
    if value.is_boolean() || value.is_array() {
        return true;
    }
    match value {
        serde_json::Value::Null => false,
        serde_json::Value::String(text) => !text.is_empty(),
        serde_json::Value::Number(number) => number.as_f64().is_none_or(|number| number != 0.0),
        serde_json::Value::Array(_) => true,
        serde_json::Value::Object(_) => {
            value != previous
                || path
                    .strip_prefix('/')
                    .is_some_and(|parts| parts.contains('/'))
        }
        serde_json::Value::Bool(_) => true,
    }
}

fn raw_merge_members(
    values: &serde_json::Map<String, serde_json::Value>,
) -> HashMap<String, serde_json::Value> {
    let mut result = HashMap::new();
    for (key, value) in values {
        let escaped = key.replace('~', "~0").replace('/', "~1");
        let path = format!("/{escaped}");
        if let Some(object) = value.as_object().filter(|object| !object.is_empty()) {
            for (key, child) in object {
                let escaped = key.replace('~', "~0").replace('/', "~1");
                result.insert(format!("{path}/{escaped}"), child.clone());
            }
        } else {
            result.insert(path, value.clone());
        }
    }
    result
}

fn json_pointer_paths_conflict(left: &str, right: &str) -> bool {
    left == right
        || left
            .strip_prefix(right)
            .is_some_and(|suffix| suffix.starts_with('/'))
        || right
            .strip_prefix(left)
            .is_some_and(|suffix| suffix.starts_with('/'))
}

fn insert_json_pointer(
    root: &mut serde_json::Map<String, serde_json::Value>,
    pointer: &str,
    value: serde_json::Value,
) {
    let mut parts = pointer
        .strip_prefix('/')
        .unwrap_or(pointer)
        .split('/')
        .map(|part| part.replace("~1", "/").replace("~0", "~"))
        .peekable();
    let Some(first) = parts.next() else {
        return;
    };
    let mut current = root;
    let mut key = first;
    for next in parts {
        let entry = current
            .entry(key)
            .or_insert_with(|| serde_json::Value::Object(serde_json::Map::new()));
        let Some(object) = entry.as_object_mut() else {
            return;
        };
        current = object;
        key = next;
    }
    current.insert(key, value);
}

fn mqtt_telemetry_patch(
    accumulated: &DeviceTelemetry,
    field_versions: &HashMap<String, crate::transport::selection::MqttFieldVersion>,
    fallback_order: AlertEventOrder,
    existing_field_orders: &HashMap<String, AlertEventOrder>,
    existing_shape_barriers: &HashMap<String, AlertEventOrder>,
    cutoff: Option<AlertEventOrder>,
) -> (DeviceTelemetry, HashMap<String, AlertEventOrder>) {
    let fields = raw_merge_members(&accumulated.raw);
    let mut patch = serde_json::Map::new();
    let mut accepted_orders = HashMap::new();
    for (path, value) in fields {
        let (earliest, latest) = mqtt_member_order_range(&path, &value, field_versions)
            .unwrap_or((fallback_order, fallback_order));
        if cutoff.is_some_and(|cutoff| latest > cutoff)
            || existing_field_orders
                .iter()
                .any(|(existing_path, existing)| {
                    json_pointer_paths_conflict(&path, existing_path) && earliest < *existing
                })
            || shape_barrier_order(existing_shape_barriers, &path)
                .is_some_and(|barrier| earliest < barrier)
        {
            continue;
        }
        insert_json_pointer(&mut patch, &path, value);
        accepted_orders.insert(path, latest);
    }
    (
        DeviceTelemetry::from_json(&serde_json::Value::Object(patch)).unwrap_or_default(),
        accepted_orders,
    )
}

fn mqtt_member_order_range(
    path: &str,
    member: &serde_json::Value,
    versions: &HashMap<String, crate::transport::selection::MqttFieldVersion>,
) -> Option<(AlertEventOrder, AlertEventOrder)> {
    let Some(children) = member.as_object().filter(|children| !children.is_empty()) else {
        let version = versions.get(path)?;
        let order = (version.observed_at_unix_nanos, version.arrival_id);
        return Some((order, order));
    };
    // MQTT publishes leaf versions. A nested object is an indivisible
    // member of the merge, so a patch must pass the ordering checks for
    // the whole member before applying any of its leaves.
    let mut orders = children.iter().filter_map(|(key, child)| {
        let escaped = key.replace('~', "~0").replace('/', "~1");
        mqtt_member_order_range(&format!("{path}/{escaped}"), child, versions)
    });
    let first = orders.next()?;
    Some(
        orders.fold(first, |(earliest, latest), (child_min, child_max)| {
            (earliest.min(child_min), latest.max(child_max))
        }),
    )
}

fn format_message(
    kind: AlertKind,
    device_name: String,
    battery_percent: f64,
    voltage: Option<f64>,
    remain_minutes: Option<i64>,
) -> String {
    let voltage = voltage
        .map(|value| format!("{value:.1}V"))
        .unwrap_or_else(|| "unknown".to_owned());
    let remain = remain_minutes
        .map(|minutes| format!("{}h {}m", minutes.div_euclid(60), minutes.rem_euclid(60)))
        .unwrap_or_else(|| "unknown".to_owned());
    let percent = format_percent(battery_percent);
    match kind {
        AlertKind::LowBattery => format!(
            "⚠️ Pecron Low Battery Alert\nDevice: {device_name}\nBattery: {percent}%\nVoltage: {voltage}\nRemaining: {remain}"
        ),
        AlertKind::BatteryRecovered => format!(
            "✅ Pecron Battery Recovered\nDevice: {device_name}\nBattery: {percent}%\nVoltage: {voltage}\nRemaining: {remain}"
        ),
    }
}

fn format_percent(value: f64) -> String {
    if value.fract() == 0.0 {
        format!("{value:.0}")
    } else {
        value.to_string()
    }
}

struct AlertHttpRequest {
    method: Method,
    url: Url,
    headers: header::HeaderMap,
    body: Vec<u8>,
}

#[derive(Serialize)]
struct WebhookPayload<'a> {
    #[serde(serialize_with = "serialize_compact_percent")]
    battery_percent: f64,
    voltage: Option<f64>,
    remain_minutes: Option<i64>,
    device_key: &'a str,
    message: &'a str,
}

fn serialize_compact_percent<S>(value: &f64, serializer: S) -> std::result::Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    if value.fract() == 0.0 {
        serializer.serialize_i64(*value as i64)
    } else {
        serializer.serialize_f64(*value)
    }
}

fn build_alert_request(
    config: &AlertConfig,
    channel: AlertChannel,
    notification: &AlertNotification,
) -> std::result::Result<AlertHttpRequest, AlertDeliveryError> {
    let invalid = || AlertDeliveryError {
        channel,
        kind: AlertFailureKind::InvalidEndpoint,
    };
    let mut headers = header::HeaderMap::new();
    let (url, body) = match channel {
        AlertChannel::Telegram => {
            let token = config
                .telegram
                .bot_token
                .as_ref()
                .ok_or_else(invalid)?
                .expose_secret();
            let url = Url::parse(&format!("https://api.telegram.org/bot{token}/sendMessage"))
                .map_err(|_| invalid())?;
            let chat_id = config.telegram.chat_id.as_deref().ok_or_else(invalid)?;
            let body = url::form_urlencoded::Serializer::new(String::new())
                .append_pair("chat_id", chat_id)
                .append_pair("text", &notification.message)
                .finish()
                .into_bytes();
            headers.insert(
                header::CONTENT_TYPE,
                header::HeaderValue::from_static("application/x-www-form-urlencoded"),
            );
            (url, body)
        }
        AlertChannel::Ntfy => {
            let endpoint = config.ntfy.url.as_ref().ok_or_else(invalid)?;
            let url = parse_endpoint(endpoint.expose_secret()).map_err(|_| invalid())?;
            let title = match notification.kind {
                AlertKind::LowBattery => format!(
                    "Pecron Battery {}%",
                    format_percent(notification.battery_percent)
                ),
                AlertKind::BatteryRecovered => "Pecron Battery Recovered".to_owned(),
            };
            headers.insert(
                header::HeaderName::from_static("title"),
                header::HeaderValue::from_str(&title).map_err(|_| invalid())?,
            );
            (url, notification.message.as_bytes().to_vec())
        }
        AlertChannel::Webhook => {
            let endpoint = config.webhook.url.as_ref().ok_or_else(invalid)?;
            let url = parse_endpoint(endpoint.expose_secret()).map_err(|_| invalid())?;
            let body = serde_json::to_vec(&WebhookPayload {
                battery_percent: notification.battery_percent,
                voltage: notification.voltage,
                remain_minutes: notification.remain_minutes,
                device_key: &notification.device_key,
                message: &notification.message,
            })
            .map_err(|_| invalid())?;
            headers.insert(
                header::CONTENT_TYPE,
                header::HeaderValue::from_static("application/json"),
            );
            (url, body)
        }
    };
    Ok(AlertHttpRequest {
        method: Method::POST,
        url,
        headers,
        body,
    })
}

fn parse_endpoint(value: &str) -> std::result::Result<Url, ()> {
    let url = Url::parse(value).map_err(|_| ())?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(());
    }
    Ok(url)
}

#[cfg(test)]
mod tests {
    use serde_json::Value;

    #[test]
    fn mqtt_nested_object_replacement_drops_stale_fields_without_erasing_newer_alert_members() {
        use super::{
            AlertSourceHistoryEvent, DeviceTelemetry, HashMap, apply_source_event_ordered,
            apply_source_patch_with_orders, mqtt_telemetry_patch,
        };
        use crate::transport::selection::MqttFieldVersion;
        use serde_json::json;

        let telemetry = |value: Value| DeviceTelemetry::from_json(&value).unwrap();
        let mut shared = DeviceTelemetry::default();
        let mut orders = HashMap::new();
        let mut barriers = HashMap::new();
        apply_source_event_ordered(
            &mut shared,
            &mut orders,
            &mut barriers,
            &AlertSourceHistoryEvent {
                order: (20, 2),
                telemetry: telemetry(json!({"vendor":{"group":{"b":90}}})),
            },
        );
        let mqtt = telemetry(json!({"vendor":{"group":{"a":1,"b":0},"power":42}}));
        let version = |observed_at_unix_nanos, arrival_id| MqttFieldVersion {
            observed_at_unix_nanos,
            arrival_id,
        };
        let mut versions = HashMap::from([
            ("/vendor/group/a".to_owned(), version(30, 3)),
            ("/vendor/group/b".to_owned(), version(10, 1)),
            ("/vendor/power".to_owned(), version(30, 3)),
        ]);
        let (patch, accepted) =
            mqtt_telemetry_patch(&mqtt, &versions, (30, 3), &orders, &barriers, Some((30, 3)));
        apply_source_patch_with_orders(&mut shared, &mut orders, &mut barriers, &patch, accepted);
        assert_eq!(shared.raw["vendor"], json!({"group":{"b":90},"power":42}));
        assert_eq!(orders["/vendor/group"], (20, 2));

        versions.insert("/vendor/group/b".into(), version(30, 3));
        // Older serialized observations could still carry a stamp for a
        // removed leaf or the old scalar occupying the member path.
        versions.insert("/vendor/group/removed".into(), version(1, 1));
        versions.insert("/vendor/group".into(), version(1, 1));
        let (patch, accepted) =
            mqtt_telemetry_patch(&mqtt, &versions, (30, 3), &orders, &barriers, Some((30, 3)));
        apply_source_patch_with_orders(&mut shared, &mut orders, &mut barriers, &patch, accepted);
        assert_eq!(
            shared.raw["vendor"],
            json!({"group":{"a":1,"b":0},"power":42})
        );
        assert_eq!(orders["/vendor/group"], (30, 3));

        apply_source_event_ordered(
            &mut shared,
            &mut orders,
            &mut barriers,
            &AlertSourceHistoryEvent {
                order: (40, 5),
                telemetry: telemetry(json!({"vendor":{"group":{"a":1,"b":0}}})),
            },
        );
        assert_eq!(orders["/vendor/group"], (40, 5));
        let delayed = telemetry(json!({"vendor":{"group":{"a":2}}}));
        let delayed_versions = HashMap::from([("/vendor/group/a".to_owned(), version(35, 4))]);
        let (patch, accepted) = mqtt_telemetry_patch(
            &delayed,
            &delayed_versions,
            (35, 4),
            &orders,
            &barriers,
            Some((35, 4)),
        );
        apply_source_patch_with_orders(&mut shared, &mut orders, &mut barriers, &patch, accepted);
        assert_eq!(shared.raw["vendor"]["group"], json!({"a":1,"b":0}));
    }

    #[cfg(feature = "cloud-mqtt")]
    #[tokio::test]
    async fn cloud_token_renewal_rebinds_corrected_product_resets_alert_input() {
        use crate::{
            Device, Monitor, MonitorDevice, MonitorPolicy, MqttStatusCache, TransportCoordinator,
            TransportMode, TransportPolicy,
        };

        let cache = Arc::new(MqttStatusCache::default());
        let mut alerts = AlertManager::new(AlertConfig::default())
            .unwrap()
            .with_cloud_routes(cache.cloud_availability());
        let coordinator =
            TransportCoordinator::new(TransportPolicy::default(), "E300LFP", vec![cache.clone()])
                .unwrap();
        let device = Device {
            device_key: "device".into(),
            product_key: "original-product".into(),
            ..Device::default()
        };
        let monitor = Monitor::new(
            MonitorPolicy::new(std::time::Duration::from_secs(70), TransportMode::Automatic)
                .unwrap(),
            vec![MonitorDevice::new(device, Arc::new(coordinator))],
        )
        .unwrap();
        let values = serde_json::json!({"battery_percentage":12,"host_packet_data_jdb":{"host_packet_voltage":49}});
        cache
            .record("device", values.as_object().unwrap().clone())
            .await;
        let previous = monitor.poll_once().await.unwrap();
        alerts.observe_snapshot(&previous).await;
        assert_eq!(
            alerts.shared_source_data["device"].battery_percentage,
            Some(12)
        );
        alerts.last_alert.insert("device".into(), 12.0);
        cache.invalidate_device_route("device").await;
        monitor
            .replace_cloud_sources("device", Vec::new(), vec![cache.clone()])
            .await
            .unwrap();
        alerts.observe_snapshot(&previous).await;
        assert!(!alerts.shared_source_data.contains_key("device"));
        let values = serde_json::json!({"total_output_power":12});
        cache
            .record("device", values.as_object().unwrap().clone())
            .await;
        alerts
            .observe_snapshot(&monitor.poll_once().await.unwrap())
            .await;
        let updated = &alerts.shared_source_data["device"];
        assert_eq!(updated.battery_percentage, None);
        assert_eq!(updated.total_output_power, Some(12));
        assert!(!updated.raw.contains_key("host_packet_data_jdb"));
        assert_eq!(alerts.last_alert["device"], 12.0);
    }

    use super::*;
    use crate::{AlertEndpointConfig, SecretString, TelegramAlertConfig};

    fn notification() -> AlertNotification {
        AlertNotification {
            kind: AlertKind::LowBattery,
            device_key: "device-a".into(),
            device_name: "Garage Power".into(),
            battery_percent: 7.0,
            voltage: Some(51.26),
            remain_minutes: Some(125),
            message: "⚠️ Pecron Low Battery Alert\nDevice: Garage Power\nBattery: 7%\nVoltage: 51.3V\nRemaining: 2h 5m".into(),
        }
    }

    fn all_channels() -> AlertConfig {
        AlertConfig {
            low_battery_percent: Some(20),
            cooldown_minutes: Some(30),
            recovery_notifications: false,
            telegram: TelegramAlertConfig {
                enabled: true,
                bot_token: Some(SecretString::new("bot-token:secret")),
                chat_id: Some("-12345".into()),
            },
            ntfy: AlertEndpointConfig {
                enabled: true,
                url: Some(SecretString::new("https://ntfy.example/pecron")),
            },
            webhook: AlertEndpointConfig {
                enabled: true,
                url: Some(SecretString::new("https://hooks.example/low-battery")),
            },
        }
    }

    #[test]
    fn legacy_accumulator_seed_rejects_shape_conflicts_but_keeps_nested_siblings() {
        assert!(json_pointer_paths_conflict(
            "/host_packet_data_jdb",
            "/host_packet_data_jdb/host_packet_voltage"
        ));
        assert!(json_pointer_paths_conflict(
            "/host_packet_data_jdb/host_packet_voltage",
            "/host_packet_data_jdb"
        ));
        assert!(!json_pointer_paths_conflict(
            "/host_packet_data_jdb/host_packet_temp",
            "/host_packet_data_jdb/host_packet_voltage"
        ));

        let shared = DeviceTelemetry::from_json(&serde_json::json!({
            "host_packet_data_jdb": {"host_packet_voltage": 48.2}
        }))
        .unwrap();
        let accumulated = DeviceTelemetry::from_json(&serde_json::json!({
            "host_packet_data_jdb": {"host_packet_temp": 24}
        }))
        .unwrap();
        let shared_fields = raw_merge_members(&shared.raw);
        let accumulated_fields = raw_merge_members(&accumulated.raw);
        let allowed_paths = accumulated_fields
            .keys()
            .filter(|path| {
                !shared_fields
                    .keys()
                    .any(|occupied| json_pointer_paths_conflict(path, occupied))
            })
            .cloned()
            .collect::<HashSet<_>>();
        assert!(allowed_paths.contains("/host_packet_data_jdb/host_packet_temp"));
        let patch = telemetry_patch_for_paths(&accumulated, &allowed_paths);
        let merged = shared.merge_partial_with_tsl(&patch, &[]);
        assert_eq!(
            merged.raw["host_packet_data_jdb"]["host_packet_voltage"],
            48.2
        );
        assert_eq!(merged.raw["host_packet_data_jdb"]["host_packet_temp"], 24);

        let mut replaced_scalar = DeviceTelemetry::from_api(&[serde_json::json!({
            "resourceCode": "host_packet_data_jdb",
            "resourceValce": "not-json",
            "dataType": "STRING"
        })]);
        let mut field_orders = HashMap::from([("/host_packet_data_jdb".into(), (10, 10))]);
        let mut shape_barriers = HashMap::new();
        apply_source_event_ordered(
            &mut replaced_scalar,
            &mut field_orders,
            &mut shape_barriers,
            &AlertSourceHistoryEvent {
                order: (20, 20),
                telemetry: DeviceTelemetry::from_json(&serde_json::json!({
                    "host_packet_data_jdb": {"host_packet_voltage": 48.2}
                }))
                .unwrap(),
            },
        );
        assert!(!field_orders.contains_key("/host_packet_data_jdb"));
        assert_eq!(shape_barriers["/host_packet_data_jdb"], (20, 20));
        assert_eq!(
            field_orders["/host_packet_data_jdb/host_packet_voltage"],
            (20, 20)
        );
    }

    #[test]
    fn older_conflicting_source_event_cannot_replace_newer_shared_field() {
        let mut shared = DeviceTelemetry::default();
        let mut field_orders = HashMap::new();
        let mut shape_barriers = HashMap::new();
        apply_source_event_ordered(
            &mut shared,
            &mut field_orders,
            &mut shape_barriers,
            &AlertSourceHistoryEvent {
                order: (20, 20),
                telemetry: DeviceTelemetry::from_json(&serde_json::json!({
                    "battery_percentage": 80
                }))
                .unwrap(),
            },
        );
        apply_source_event_ordered(
            &mut shared,
            &mut field_orders,
            &mut shape_barriers,
            &AlertSourceHistoryEvent {
                order: (10, 30),
                telemetry: DeviceTelemetry::from_json(&serde_json::json!({
                    "battery_percentage": 10
                }))
                .unwrap(),
            },
        );
        assert_eq!(shared.battery_percentage, Some(80));
        assert_eq!(field_orders["/battery_percentage"], (20, 20));
    }

    #[test]
    fn ordered_history_keeps_nonempty_rest_shape_markers_opaque() {
        let rest = DeviceTelemetry::from_api(&[serde_json::json!({
            "resourceCode": "host_packet_data_jdb",
            "resourceValce": "{\"host_packet_voltage\":48.2}",
            "dataType": "STRING"
        })]);
        let mut history = DeviceTelemetry::default();
        let mut field_orders = HashMap::new();
        let mut shape_barriers = HashMap::new();
        apply_source_event_ordered(
            &mut history,
            &mut field_orders,
            &mut shape_barriers,
            &AlertSourceHistoryEvent {
                order: (10, 10),
                telemetry: rest,
            },
        );

        let stale_mqtt = DeviceTelemetry::from_json(&serde_json::json!({
            "host_packet_data_jdb": {"host_packet_voltage": 48.2}
        }))
        .unwrap();
        let event_view = history.fill_missing_from(&stale_mqtt);
        assert!(event_view.raw["host_packet_data_jdb"].is_string());
        assert!(event_view.rest_value_is_nonnumeric("host_packet_data_jdb"));
        assert_eq!(alert_voltage(&event_view), None);

        let (patch, accepted) = mqtt_telemetry_patch(
            &stale_mqtt,
            &HashMap::from([(
                "/host_packet_data_jdb/host_packet_voltage".into(),
                crate::transport::selection::MqttFieldVersion {
                    observed_at_unix_nanos: 5,
                    arrival_id: 5,
                },
            )]),
            (20, 20),
            &field_orders,
            &shape_barriers,
            Some((20, 20)),
        );
        assert!(patch.raw.is_empty());
        assert!(accepted.is_empty());
    }

    #[test]
    fn test_alert_message_and_destination_requests_match_upstream_contract() {
        let config = all_channels();
        let notification = notification();

        let telegram = build_alert_request(&config, AlertChannel::Telegram, &notification).unwrap();
        assert_eq!(telegram.method, Method::POST);
        assert_eq!(
            telegram.url.as_str(),
            "https://api.telegram.org/botbot-token:secret/sendMessage"
        );
        assert_eq!(
            telegram.headers[header::CONTENT_TYPE],
            "application/x-www-form-urlencoded"
        );
        let telegram_form: std::collections::HashMap<_, _> =
            url::form_urlencoded::parse(&telegram.body)
                .into_owned()
                .collect();
        assert_eq!(telegram_form.get("chat_id").unwrap(), "-12345");
        assert_eq!(telegram_form.get("text").unwrap(), &notification.message);

        let ntfy = build_alert_request(&config, AlertChannel::Ntfy, &notification).unwrap();
        assert_eq!(ntfy.method, Method::POST);
        assert_eq!(ntfy.url.as_str(), "https://ntfy.example/pecron");
        assert_eq!(ntfy.body, notification.message.as_bytes());
        assert_eq!(ntfy.headers["title"], "Pecron Battery 7%");

        let webhook = build_alert_request(&config, AlertChannel::Webhook, &notification).unwrap();
        assert_eq!(webhook.method, Method::POST);
        assert_eq!(webhook.url.as_str(), "https://hooks.example/low-battery");
        assert_eq!(webhook.headers[header::CONTENT_TYPE], "application/json");
        assert_eq!(
            serde_json::from_slice::<Value>(&webhook.body).unwrap(),
            serde_json::json!({
                "battery_percent": 7,
                "voltage": 51.26,
                "remain_minutes": 125,
                "device_key": "device-a",
                "message": notification.message,
            })
        );
    }

    #[test]
    fn url_request_construction_never_debug_formats_secret_endpoints() {
        let mut config = all_channels();
        config.webhook.url = Some(SecretString::new(
            "https://hooks.example/private?token=webhook-secret",
        ));
        let request = build_alert_request(&config, AlertChannel::Webhook, &notification()).unwrap();
        assert!(request.url.as_str().contains("webhook-secret"));
        assert!(!format!("{config:?}").contains("webhook-secret"));
        assert!(
            !format!(
                "{}",
                AlertDeliveryError {
                    channel: AlertChannel::Webhook,
                    kind: AlertFailureKind::Transport,
                }
            )
            .contains("webhook-secret")
        );
    }
}
