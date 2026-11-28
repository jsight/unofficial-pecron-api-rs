//! One-shot and continuous multi-device monitoring.
//!
//! A monitor coordinates already configured [`TransportCoordinator`] values;
//! it does not log in, create transports, start a runtime, or perform controls.
//! Applications own their Tokio runtime and can stop [`Monitor::run`] through
//! a Tokio watch channel. Each coordinator retains the source cache and
//! reconnect policy between cycles.

use std::{
    collections::HashSet,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::{
    sync::{mpsc, watch},
    task::JoinSet,
    time::{Instant, sleep_until},
};

use crate::{
    CloudPollMode, CloudPollPolicy, Device, PecronError, Result,
    telemetry::DeviceTelemetry,
    transport::selection::{
        CoordinatedStatus, SourceOutcome, TelemetryQuality, TransportCoordinator, TransportKind,
        TransportMode,
    },
};

const DEFAULT_POLL_INTERVAL: Duration = Duration::from_secs(70);
const DEFAULT_COLLECTION_TIMEOUT: Duration = Duration::from_secs(45);
const DEFAULT_COLLECTION_RETRY_INTERVAL: Duration = Duration::from_secs(10);
const MAX_MONITOR_INTERVAL: Duration = Duration::from_secs(86_400);

/// Timing policy for monitor cycles and the one-shot data collection window.
#[derive(Debug, Clone)]
pub struct MonitorPolicy {
    /// Delay between continuous poll-cycle starts.
    pub poll_interval: Duration,
    /// Maximum time a one-shot request waits for telemetry to accumulate.
    pub collection_timeout: Duration,
    /// Interval between one-shot retries for devices without telemetry.
    pub collection_retry_interval: Duration,
    /// Transport policy used to enforce the cloud REST request floor.
    pub transport_mode: TransportMode,
}

impl MonitorPolicy {
    /// Build a policy with the upstream 70s default and 45s/10s one-shot
    /// collection bounds.
    pub fn new(poll_interval: Duration, transport_mode: TransportMode) -> Result<Self> {
        let cloud_mode = if matches!(
            transport_mode,
            TransportMode::Automatic | TransportMode::CloudOnly | TransportMode::RestOnly
        ) {
            CloudPollMode::Cloud
        } else {
            CloudPollMode::LocalOnly
        };
        CloudPollPolicy::new(poll_interval, cloud_mode)?;
        if poll_interval > MAX_MONITOR_INTERVAL {
            return Err(PecronError::InvalidInput(
                "monitor poll interval cannot exceed 86400 seconds".into(),
            ));
        }
        Ok(Self {
            poll_interval,
            collection_timeout: DEFAULT_COLLECTION_TIMEOUT,
            collection_retry_interval: DEFAULT_COLLECTION_RETRY_INTERVAL,
            transport_mode,
        })
    }

    /// Set the one-shot collection window. A zero timeout means perform the
    /// initial status request only, without waiting for later telemetry.
    pub fn with_collection_window(
        mut self,
        timeout: Duration,
        retry_interval: Duration,
    ) -> Result<Self> {
        if timeout > MAX_MONITOR_INTERVAL
            || retry_interval.is_zero()
            || retry_interval > MAX_MONITOR_INTERVAL
        {
            return Err(PecronError::InvalidInput(
                "collection timeout and retry interval must be bounded; retry interval must be nonzero"
                    .into(),
            ));
        }
        self.collection_timeout = timeout;
        self.collection_retry_interval = retry_interval;
        Ok(self)
    }
}

impl Default for MonitorPolicy {
    fn default() -> Self {
        Self::new(DEFAULT_POLL_INTERVAL, TransportMode::Automatic)
            .expect("the default Pecron monitor interval is valid")
    }
}

/// A selected Pecron device and its model-aware coordinator.
#[derive(Clone)]
pub struct MonitorDevice {
    /// Cloud identity and display name.
    pub device: Device,
    /// Model name used for capacity and model-specific status display.
    pub model: String,
    /// Caller-configured source selector for this device.
    pub coordinator: std::sync::Arc<TransportCoordinator>,
}

impl MonitorDevice {
    /// Create a monitor entry, deriving the model name from the cloud product.
    pub fn new(device: Device, coordinator: std::sync::Arc<TransportCoordinator>) -> Self {
        let model = device.product_name.clone();
        Self {
            device,
            model,
            coordinator,
        }
    }

    /// Override the model name when the product catalog name is an alias.
    pub fn with_model(mut self, model: impl Into<String>) -> Self {
        self.model = model.into();
        self
    }
}

/// Data availability for one monitor result.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MonitorQuality {
    /// Usable device telemetry was received during this collection cycle.
    Telemetry,
    /// Some device fields arrived, but not enough for operating telemetry.
    Partial,
    /// The coordinator returned last-known data older than its freshness bound.
    Stale,
    /// No source has returned any status data for the device.
    Offline,
}

/// Status and derived operating estimates for one device.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeviceStatus {
    /// Stable Pecron device key.
    pub device_key: String,
    /// Friendly name returned by the account API.
    pub device_name: String,
    /// Product catalog name.
    pub product_name: String,
    /// Model name selected for capacity calculations.
    pub model: String,
    /// Primary data source, if a source returned data.
    pub source: Option<TransportKind>,
    /// Latest account/MQTT cloud state, independent of local telemetry.
    #[serde(default)]
    pub cloud_availability: Option<crate::transport::selection::CloudAvailabilitySnapshot>,
    /// Current data quality or offline state.
    pub quality: MonitorQuality,
    /// Age of the selected observation, in whole seconds.
    pub observed_age_seconds: Option<u64>,
    /// Normalized sensors and unmodified source fields.
    pub telemetry: Option<DeviceTelemetry>,
    /// Per-source attempt health without transport error bodies.
    pub source_outcomes: Vec<SourceOutcome>,
    /// Rated battery capacity from the upstream model table, when known.
    pub battery_capacity_wh: Option<f64>,
    /// Positive power means charging; negative power means discharging.
    pub net_battery_power_w: Option<f64>,
    /// Source-reported discharge time, in minutes, if it passes sanity checks.
    pub discharge_time_minutes: Option<i64>,
    /// Whether a short local discharge estimate was discarded as unreliable.
    pub discharge_time_unreliable_from_local: bool,
    /// Source-reported charge time, in minutes.
    pub charge_time_minutes: Option<i64>,
    /// Estimated time until empty, in minutes.
    pub estimated_empty_minutes: Option<u64>,
    /// Estimated time until full, in minutes.
    pub estimated_full_minutes: Option<u64>,
    /// Per-pack battery status exposed by supported models.
    pub charging_packs: Vec<ChargingPackStatus>,
}

/// Parsed external battery pack details.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChargingPackStatus {
    /// Zero-based pack index from the upstream response.
    pub index: usize,
    /// Battery percentage, when available.
    pub battery_percentage: Option<i64>,
    /// Pack voltage, when available.
    pub voltage: Option<f64>,
    /// Decoded pack status (for example, `Cascade Charging`).
    pub status: Option<String>,
}

/// A single multi-device polling cycle.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MonitorSnapshot {
    /// Unix time in milliseconds when this snapshot was assembled.
    pub collected_at_unix_ms: u64,
    /// Device results, in the configured order.
    pub devices: Vec<DeviceStatus>,
}

impl MonitorSnapshot {
    /// Render a stable, pretty-printed JSON representation for scripts.
    pub fn to_json(&self) -> Result<String> {
        Ok(serde_json::to_string_pretty(self)?)
    }

    /// Render the operator-oriented multi-device status view used by the
    /// upstream monitor's one-shot status command.
    pub fn to_human(&self) -> String {
        if self.devices.iter().all(|device| device.telemetry.is_none()) {
            return "No data received — device may be offline.\n".into();
        }
        let mut output = String::new();
        for device in &self.devices {
            let Some(telemetry) = &device.telemetry else {
                continue;
            };
            let status_value = raw_integer(&telemetry.raw, "device_status_hm").unwrap_or(-1);
            let status_label = telemetry
                .resolved_device_status()
                .unwrap_or_else(|| device_status_label(status_value));
            let battery = telemetry
                .battery_percentage
                .map(|value| value.to_string())
                .unwrap_or_else(|| "?".into());
            let temperature = telemetry
                .temperature
                .map(format_number)
                .unwrap_or_else(|| "?".into());
            let voltage = telemetry.voltage.unwrap_or_default();
            let discharge = if device.discharge_time_unreliable_from_local {
                "N/A (unreliable from local)".into()
            } else {
                format_reported_time(device.discharge_time_minutes)
            };
            let charge = format_reported_time(device.charge_time_minutes);
            let net_power = device.net_battery_power_w.unwrap_or_default();
            let (net_label, net_value) = if net_power < 0.0 {
                ("Net Drain: ", -net_power)
            } else {
                ("Net Charge:", net_power)
            };
            let source = device.source.map(source_label).unwrap_or("UNKNOWN");

            output.push_str("\n==================================================\n");
            output.push_str(&format!("Device: {}\n", device.device_key));
            output.push_str(&format!("Connection: {source}\n"));
            output.push_str(&format!(
                "Quality:       {}\n",
                quality_label(device.quality)
            ));
            if let Some(cloud) = &device.cloud_availability {
                match cloud.online {
                    Some(false) if device.telemetry.is_some() => {
                        output.push_str("Cloud:         OFFLINE (local telemetry available)\n");
                    }
                    Some(false) => {
                        output.push_str("Cloud:         OFFLINE — check device power and Wi-Fi\n");
                    }
                    Some(true) => output.push_str("Cloud:         ONLINE\n"),
                    None => {}
                }
                if cloud.mqtt_connected == Some(false) {
                    output.push_str("Cloud MQTT:    DISCONNECTED (reconnecting)\n");
                }
                if let Some(code) = cloud.system_error_code {
                    output.push_str(&format!("Cloud notice:  Pecron system code {code}\n"));
                }
            }
            output.push_str("==================================================\n");
            output.push_str(&format!("Status:        {status_label} ({status_value})\n"));
            output.push_str(&format!("Battery:       {battery}%\n"));
            output.push_str(&format!("Voltage:       {voltage:.1}V\n"));
            output.push_str(&format!("Temperature:   {temperature}°C\n"));
            output.push_str(&format!("Discharge time:{discharge}\n"));
            output.push_str(&format!("Charge time:   {charge}\n"));
            output.push_str(&format!("{net_label}    {net_value:.1}W\n"));
            if let Some(capacity) = device.battery_capacity_wh {
                output.push_str(&format!("Capacity:      {capacity:.0}Wh\n"));
                if net_power < 0.0 {
                    output.push_str(&format!(
                        "Est. Empty:    {}\n",
                        format_estimate(device.estimated_empty_minutes)
                    ));
                } else if net_power > 0.0 {
                    output.push_str(&format!(
                        "Est. Full:     {}\n",
                        format_estimate(device.estimated_full_minutes)
                    ));
                }
            } else {
                output.push_str("Capacity:      Unknown (not in BATTERY_CAPACITY_WH)\n");
            }
            output.push_str(&format!(
                "Total Input:   {}W\n",
                telemetry.total_input_power.unwrap_or_default()
            ));
            output.push_str(&format!(
                "Total Output:  {}W\n",
                telemetry.total_output_power.unwrap_or_default()
            ));
            let ac_voltage = telemetry
                .sensor("ac_output_voltage")
                .and_then(value_number)
                .map(format_number)
                .unwrap_or_else(|| "?".into());
            output.push_str(&format!(
                "AC Output:     {}W @ {ac_voltage}V\n",
                telemetry.ac_output_power.unwrap_or_default()
            ));
            output.push_str(&format!(
                "DC Output:     {}W\n",
                telemetry.dc_output_power.unwrap_or_default()
            ));
            output.push_str(&format!(
                "AC Input:      {}W\n",
                telemetry.ac_input_power.unwrap_or_default()
            ));
            output.push_str(&format!(
                "DC Input:      {}W\n",
                telemetry.dc_input_power.unwrap_or_default()
            ));
            output.push_str(&format!(
                "AC Switch:     {}\n",
                switch_label(telemetry.ac_switch)
            ));
            output.push_str(&format!(
                "DC Switch:     {}\n",
                switch_label(telemetry.dc_switch)
            ));
            output.push_str(&format!(
                "UPS Mode:      {}\n",
                switch_label(telemetry.ups_mode)
            ));
            for pack in &device.charging_packs {
                let battery = pack
                    .battery_percentage
                    .filter(|percent| *percent > 0)
                    .map(|percent| percent.to_string())
                    .unwrap_or_else(|| "?".into());
                let voltage = pack.voltage.unwrap_or_default();
                output.push_str(&format!(
                    "Pack {}:        {battery}% {voltage:.1}V\n",
                    pack.index
                ));
            }
        }
        output
    }
}

/// Explicit multi-device monitor over caller-configured source coordinators.
pub struct Monitor {
    policy: MonitorPolicy,
    devices: Vec<MonitorDevice>,
}

/// Commands accepted by an interactive monitor host.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(not(feature = "tui"), allow(dead_code))]
pub(crate) enum MonitorControl {
    Pause,
    Resume,
    PollNow,
}

impl Monitor {
    /// Construct a monitor and reject duplicate device keys before polling.
    pub fn new(policy: MonitorPolicy, devices: Vec<MonitorDevice>) -> Result<Self> {
        if policy.poll_interval.is_zero()
            || policy.poll_interval > MAX_MONITOR_INTERVAL
            || policy.collection_retry_interval.is_zero()
            || policy.collection_retry_interval > MAX_MONITOR_INTERVAL
            || policy.collection_timeout > MAX_MONITOR_INTERVAL
        {
            return Err(PecronError::InvalidInput(
                "monitor timing values must be nonzero where required and at most one day".into(),
            ));
        }
        let cloud_mode = if matches!(
            policy.transport_mode,
            TransportMode::Automatic | TransportMode::CloudOnly | TransportMode::RestOnly
        ) {
            CloudPollMode::Cloud
        } else {
            CloudPollMode::LocalOnly
        };
        CloudPollPolicy::new(policy.poll_interval, cloud_mode)?;
        let mut seen = HashSet::new();
        for monitored in &devices {
            if monitored.device.device_key.trim().is_empty() {
                return Err(PecronError::InvalidInput(
                    "monitor device key cannot be empty".into(),
                ));
            }
            if !seen.insert(monitored.device.device_key.to_ascii_lowercase()) {
                return Err(PecronError::InvalidInput(
                    "monitor device keys must be unique".into(),
                ));
            }
        }
        Ok(Self { policy, devices })
    }

    /// Perform one concurrent poll cycle for all configured devices.
    pub async fn poll_once(&self) -> Result<MonitorSnapshot> {
        let mut tasks = JoinSet::new();
        for monitored in &self.devices {
            let monitored = monitored.clone();
            tasks.spawn(async move {
                let coordinated = monitored
                    .coordinator
                    .poll(&monitored.device.device_key)
                    .await;
                to_device_status(monitored, coordinated)
            });
        }
        let mut statuses = Vec::with_capacity(self.devices.len());
        while let Some(result) = tasks.join_next().await {
            statuses.push(result.map_err(|_| {
                PecronError::Transport("a monitor poll task terminated unexpectedly".into())
            })?);
        }
        statuses.sort_by_key(|status| {
            self.devices
                .iter()
                .position(|device| device.device.device_key == status.device_key)
                .unwrap_or(usize::MAX)
        });
        Ok(MonitorSnapshot {
            collected_at_unix_ms: unix_time_ms(),
            devices: statuses,
        })
    }

    /// Request and collect a one-shot status snapshot. Devices without usable
    /// telemetry are retried every configured collection interval up to the
    /// collection timeout; a zero timeout performs only the initial poll.
    pub async fn status_once(&self) -> Result<MonitorSnapshot> {
        let started = Instant::now();
        let deadline = started + self.policy.collection_timeout;
        let mut snapshot = self.poll_once().await?;
        if self.policy.collection_timeout.is_zero() {
            return Ok(snapshot);
        }
        let mut next_retry = started + self.policy.collection_retry_interval;
        while snapshot.devices.iter().any(|device| {
            !device
                .telemetry
                .as_ref()
                .is_some_and(DeviceTelemetry::has_telemetry_fields)
        }) {
            let wake_at = next_retry.min(deadline);
            tokio::time::sleep_until(wake_at).await;
            if Instant::now() >= deadline {
                break;
            }
            snapshot = self.poll_once().await?;
            next_retry += self.policy.collection_retry_interval;
            if next_retry <= Instant::now() {
                next_retry = Instant::now() + self.policy.collection_retry_interval;
            }
        }
        Ok(snapshot)
    }

    /// Run continuous poll cycles until the caller sends `true` on the watch
    /// channel or drops its sender. The first cycle is immediate. Missed ticks
    /// are skipped instead of causing a burst of catch-up cloud requests.
    /// Shutdown is observed between cycles, after bounded coordinator reads
    /// finish, so transport state is not abandoned mid-frame.
    pub async fn run<F>(&self, mut shutdown: watch::Receiver<bool>, mut on_cycle: F) -> Result<()>
    where
        F: FnMut(MonitorSnapshot) + Send,
    {
        if *shutdown.borrow() {
            return Ok(());
        }
        let mut next_cycle = Instant::now();
        loop {
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        return Ok(());
                    }
                    continue;
                }
                _ = sleep_until(next_cycle) => {}
            }
            if *shutdown.borrow() {
                return Ok(());
            }
            let cycle_started = Instant::now();
            on_cycle(self.poll_once().await?);
            if *shutdown.borrow() {
                return Ok(());
            }
            next_cycle = next_cycle_after(cycle_started, Instant::now(), self.policy.poll_interval);
        }
    }

    /// Run continuous polling and publish each snapshot to a host-owned Tokio
    /// channel. This is a state stream without a hidden background task: the
    /// embedding application must poll this future on its own runtime, decide
    /// whether to spawn it, and own the shutdown sender and output receiver.
    ///
    /// The bounded channel applies backpressure when the consumer is slow.
    /// Shutdown interrupts a blocked send and is otherwise observed between
    /// completed monitor cycles, after bounded source reads finish.
    pub async fn run_to_channel(
        &self,
        shutdown: watch::Receiver<bool>,
        snapshots: mpsc::Sender<MonitorSnapshot>,
    ) -> Result<()> {
        self.run_to_channel_controlled(shutdown, snapshots, None)
            .await
    }

    /// Run continuous polling with optional host controls for a live terminal
    /// dashboard. Poll requests reuse the configured source coordinators, so
    /// their normal bounded reconnect and fallback behavior still applies.
    pub(crate) async fn run_to_channel_controlled(
        &self,
        mut shutdown: watch::Receiver<bool>,
        snapshots: mpsc::Sender<MonitorSnapshot>,
        mut controls: Option<mpsc::Receiver<MonitorControl>>,
    ) -> Result<()> {
        if *shutdown.borrow() || snapshots.is_closed() {
            return Ok(());
        }
        let mut next_cycle = Instant::now();
        let mut paused = false;
        let mut poll_requested = false;
        loop {
            let poll_at = if poll_requested {
                Instant::now()
            } else {
                next_cycle
            };
            let poll_due = tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        return Ok(());
                    }
                    false
                }
                command = async {
                    match controls.as_mut() {
                        Some(receiver) => receiver.recv().await,
                        None => std::future::pending().await,
                    }
                }, if controls.is_some() => {
                    match command {
                        Some(MonitorControl::Pause) => paused = true,
                        Some(MonitorControl::Resume) => {
                            paused = false;
                            next_cycle = Instant::now();
                        }
                        Some(MonitorControl::PollNow) => poll_requested = true,
                        None => controls = None,
                    }
                    false
                }
                _ = sleep_until(poll_at), if !paused || poll_requested => true,
            };
            if !poll_due {
                continue;
            }
            poll_requested = false;
            if *shutdown.borrow() || snapshots.is_closed() {
                return Ok(());
            }
            let cycle_started = Instant::now();
            let mut pending = Some(self.poll_once().await?);
            loop {
                tokio::select! {
                    permit = snapshots.reserve() => match permit {
                        Ok(permit) => {
                            if let Some(snapshot) = pending.take() {
                                permit.send(snapshot);
                                break;
                            }
                            return Err(PecronError::Transport(
                                "monitor stream snapshot was already consumed".into(),
                            ));
                        }
                        Err(_) => return Ok(()),
                    },
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() {
                            return Ok(());
                        }
                    }
                }
            }
            if *shutdown.borrow() {
                return Ok(());
            }
            next_cycle = next_cycle_after(cycle_started, Instant::now(), self.policy.poll_interval);
        }
    }

    /// Read-only configured device list.
    pub fn devices(&self) -> &[MonitorDevice] {
        &self.devices
    }

    /// Monitor timing and transport configuration.
    pub fn policy(&self) -> &MonitorPolicy {
        &self.policy
    }
}

fn next_cycle_after(cycle_started: Instant, now: Instant, interval: Duration) -> Instant {
    let scheduled_cycle = cycle_started + interval;
    if scheduled_cycle > now {
        scheduled_cycle
    } else {
        // Do not issue a catch-up burst if a full cycle exceeded the interval.
        // Resume one interval after the completed cycle.
        now + interval
    }
}

/// Return the rated capacity in watt-hours for an upstream-recognized model.
/// Model aliases are normalized by removing punctuation and spaces.
pub fn battery_capacity_wh(model: &str) -> Option<f64> {
    let normalized: String = model
        .chars()
        .filter(|character| character.is_ascii_alphanumeric())
        .flat_map(char::to_uppercase)
        .collect();
    let capacity = match normalized.as_str() {
        "E300LFP" => 288.0,
        "E500LFP" => 576.0,
        "E600LFP" => 614.0,
        "F1000LFP" => 1004.0,
        "E1000LFP" => 1024.0,
        "E1500LFP" => 1536.0,
        "E2000LFP" => 1920.0,
        "E2400LFP" => 2048.0,
        "F3000LFP" | "E3600" | "E3600LFP" => 3072.0,
        "E3800LFP" => 3840.0,
        "F5000LFP" => 5120.0,
        _ => return None,
    };
    Some(capacity)
}

/// Format a duration expressed in whole minutes using the upstream status
/// view's `1h 20m` / `2d 1h 20m` convention.
pub fn format_duration_minutes(minutes: u64) -> String {
    let days = minutes / (24 * 60);
    let remaining = minutes % (24 * 60);
    let hours = remaining / 60;
    let minutes = remaining % 60;
    if days > 0 {
        format!("{days}d {hours}h {minutes}m")
    } else {
        format!("{hours}h {minutes}m")
    }
}

fn to_device_status(monitored: MonitorDevice, result: CoordinatedStatus) -> DeviceStatus {
    let source = result.primary_source.or_else(|| {
        result
            .outcomes
            .iter()
            .find(|outcome| outcome.returned_data)
            .map(|outcome| outcome.source)
    });
    let quality = match result.quality {
        Some(TelemetryQuality::Telemetry) => MonitorQuality::Telemetry,
        Some(TelemetryQuality::Partial) => MonitorQuality::Partial,
        Some(TelemetryQuality::Stale) => MonitorQuality::Stale,
        None => MonitorQuality::Offline,
    };
    let observed_age_seconds = result
        .observed_at
        .map(|instant| Instant::now().saturating_duration_since(instant).as_secs());
    let telemetry = result.telemetry;
    let capacity = battery_capacity_wh(&monitored.model)
        .or_else(|| battery_capacity_wh(&monitored.device.product_name))
        .or_else(|| battery_capacity_wh(&monitored.device.device_name));
    let net_power = telemetry
        .as_ref()
        .and_then(|state| Some(state.voltage? * state.current?))
        .filter(|value| value.is_finite());
    let battery_percent = telemetry
        .as_ref()
        .and_then(|state| state.battery_percentage)
        .filter(|percent| (0..=100).contains(percent));
    let empty_minutes =
        capacity
            .zip(battery_percent)
            .zip(net_power)
            .and_then(|((capacity, battery), power)| {
                (power < 0.0)
                    .then(|| minutes_estimate(capacity * f64::from(battery) / 100.0, -power))?
            });
    let full_minutes =
        capacity
            .zip(battery_percent)
            .zip(net_power)
            .and_then(|((capacity, battery), power)| {
                (power > 0.0)
                    .then(|| minutes_estimate(capacity * f64::from(100 - battery) / 100.0, power))?
            });
    let local = matches!(source, Some(TransportKind::Ble | TransportKind::Wifi));
    let discharge_time_unreliable_from_local = telemetry.as_ref().is_some_and(|state| {
        local
            && state
                .remain_time
                .is_some_and(|value| (1..=5).contains(&value))
            && state.battery_percentage.unwrap_or_default() > 50
    });
    let discharge_time_minutes = telemetry.as_ref().and_then(|state| {
        let value = state.remain_time?;
        if value <= 0 || value >= 65_535 {
            return None;
        }
        if discharge_time_unreliable_from_local {
            return None;
        }
        Some(value)
    });
    let charge_time_minutes = telemetry
        .as_ref()
        .and_then(|state| state.remain_charging_time)
        .filter(|value| *value > 0 && *value < 65_535);
    let charging_packs = telemetry
        .as_ref()
        .map(parse_charging_packs)
        .unwrap_or_default();

    DeviceStatus {
        device_key: monitored.device.device_key,
        device_name: monitored.device.device_name,
        product_name: monitored.device.product_name,
        model: monitored.model,
        source,
        cloud_availability: result.cloud_availability,
        quality,
        observed_age_seconds,
        telemetry,
        source_outcomes: result.outcomes,
        battery_capacity_wh: capacity,
        net_battery_power_w: net_power,
        discharge_time_minutes,
        discharge_time_unreliable_from_local,
        charge_time_minutes,
        estimated_empty_minutes: empty_minutes,
        estimated_full_minutes: full_minutes,
        charging_packs,
    }
}

fn parse_charging_packs(state: &DeviceTelemetry) -> Vec<ChargingPackStatus> {
    state
        .sensor("charging_packs")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .enumerate()
        .filter_map(|(index, pack)| {
            let status = pack.get("charging_pack_status").and_then(value_integer);
            if status.unwrap_or(4) == 4 {
                return None;
            }
            let mut battery = pack.get("charging_pack_battery").and_then(value_integer);
            if battery.unwrap_or_default() == 0
                && status.is_some_and(|value| (5..=100).contains(&value))
            {
                battery = status;
            }
            Some(ChargingPackStatus {
                index,
                battery_percentage: battery,
                voltage: pack.get("charging_pack_voltage").and_then(value_number),
                status: status.map(pack_status_label),
            })
        })
        .collect()
}

fn minutes_estimate(watt_hours: f64, watts: f64) -> Option<u64> {
    let minutes = watt_hours / watts * 60.0;
    (minutes.is_finite() && minutes >= 0.0 && minutes <= u64::MAX as f64)
        .then(|| minutes.floor() as u64)
}

fn unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u128::from(u64::MAX)) as u64
}

fn source_label(source: TransportKind) -> &'static str {
    match source {
        TransportKind::Ble => "BLE",
        TransportKind::Wifi => "LOCAL TCP",
        TransportKind::CloudMqtt => "CLOUD MQTT",
        TransportKind::CloudRest => "REST API",
    }
}

fn quality_label(quality: MonitorQuality) -> &'static str {
    match quality {
        MonitorQuality::Telemetry => "TELEMETRY",
        MonitorQuality::Partial => "PARTIAL",
        MonitorQuality::Stale => "STALE",
        MonitorQuality::Offline => "OFFLINE",
    }
}

fn device_status_label(value: i64) -> String {
    match value {
        0 => "Shut Down",
        1 => "Charging",
        2 => "DC Discharge",
        3 => "AC Discharge",
        4 => "Standby",
        5 => "Conservation",
        -1 => "Unknown",
        _ => return value.to_string(),
    }
    .to_owned()
}

fn pack_status_label(value: i64) -> String {
    match value {
        0 => "No Charge",
        1 => "Cascade Charging",
        2 => "Balance No Charge",
        3 => "Balanced Charging",
        4 => "No Connection",
        _ => return value.to_string(),
    }
    .to_owned()
}

fn format_reported_time(minutes: Option<i64>) -> String {
    match minutes.filter(|value| *value > 0) {
        Some(minutes) => format_duration_minutes(minutes as u64),
        None => "N/A".into(),
    }
}

fn format_estimate(minutes: Option<u64>) -> String {
    minutes
        .map(format_duration_minutes)
        .unwrap_or_else(|| "N/A".into())
}

fn switch_label(value: Option<bool>) -> &'static str {
    if value.unwrap_or(false) { "ON" } else { "OFF" }
}

fn format_number(value: f64) -> String {
    if value.fract() == 0.0 {
        format!("{value:.0}")
    } else {
        value.to_string()
    }
}

fn raw_integer(object: &serde_json::Map<String, Value>, key: &str) -> Option<i64> {
    object.get(key).and_then(value_integer)
}

fn value_integer(value: &Value) -> Option<i64> {
    value
        .as_i64()
        .or_else(|| value.as_u64().and_then(|value| i64::try_from(value).ok()))
        .or_else(|| {
            value
                .as_f64()
                .filter(|value| value.is_finite())
                .map(|value| value as i64)
        })
        .or_else(|| value.as_str()?.parse().ok())
}

fn value_number(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_i64().map(|value| value as f64))
        .or_else(|| value.as_u64().map(|value| value as f64))
        .or_else(|| value.as_str()?.parse().ok())
        .filter(|value: &f64| value.is_finite())
}

#[cfg(test)]
#[path = "monitor_tests.rs"]
mod tests;
