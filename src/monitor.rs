//! One-shot and continuous multi-device monitoring.
//!
//! A monitor coordinates already configured [`TransportCoordinator`] values;
//! it does not log in, create transports, start a runtime, or perform controls.
//! Applications own their Tokio runtime and can stop [`Monitor::run`] through
//! a Tokio watch channel. Each coordinator retains the source cache and
//! reconnect policy between cycles.

use std::{
    collections::{HashMap, HashSet},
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
const DEFAULT_COLLECTION_CHECK_INTERVAL: Duration = Duration::from_secs(5);
const MAX_ONE_SHOT_CACHE_PROBE_RETRY_GRACE: Duration = Duration::from_millis(10);
const ONE_SHOT_MQTT_CACHE_READ_RESERVE: Duration = Duration::from_millis(100);
const ONE_SHOT_MQTT_WATERMARK_READ_RESERVE: Duration = Duration::from_millis(50);

pub(crate) fn one_shot_cache_probe_join_deadline(
    now: Instant,
    next_retry: Instant,
    collection_deadline: Instant,
) -> Instant {
    if now >= next_retry {
        (now + MAX_ONE_SHOT_CACHE_PROBE_RETRY_GRACE).min(collection_deadline)
    } else {
        next_retry.min(collection_deadline)
    }
}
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

    pub(crate) fn collection_check_interval(&self) -> Duration {
        DEFAULT_COLLECTION_CHECK_INTERVAL.min(self.collection_retry_interval)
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
    /// Indicates that per-device MQTT telemetry deltas were skipped. The
    /// accumulated state remains available, but SOC/pack provenance that may
    /// have been lost must be invalidated by stateful consumers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mqtt_resync: Option<crate::transport::selection::MqttStatusResync>,
    /// Indicates a discontinuity between the cloud MQTT session's broadcast
    /// and the managed cache. The gap may include telemetry and availability
    /// events for any device, including a device with no cached telemetry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mqtt_ingress_resync: Option<crate::transport::selection::MqttIngressResync>,
    /// Persistent per-device MQTT gap epoch for consumers that start after
    /// the one-poll resync details have already been consumed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mqtt_gap_generation: Option<u64>,
    /// Fresh, unmerged source packets for consumers that need field ownership
    /// or original packet shape. `Some(empty)` means a managed poll saw no new
    /// source packets; `None` means the caller supplied no provenance. Packet
    /// provenance is serialized so hosts that forward/round-trip a monitor
    /// snapshot do not turn accumulated MQTT state into a false fresh packet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fresh_observations: Option<Vec<crate::transport::selection::FreshTelemetryObservation>>,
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

impl DeviceStatus {
    pub(crate) fn operation_status(&self) -> Option<String> {
        let telemetry = self.telemetry.as_ref()?;
        let code = raw_integer(&telemetry.raw, "device_status_hm");
        if let Some(code) = code.filter(|code| *code >= 0) {
            let label = telemetry
                .device_status
                .clone()
                .unwrap_or_else(|| device_status_label(code));
            return Some(format!("{label} ({code})"));
        }
        if code.is_none() {
            if let Some(status) = &telemetry.device_status {
                return Some(status.clone());
            }
        }
        let Some(current) = telemetry.current.filter(|current| current.is_finite()) else {
            return Some("Not reported".into());
        };
        let label = if current > 0.0 {
            "Charging"
        } else if current < 0.0 {
            "Discharging"
        } else {
            "Idle"
        };
        Some(format!("{label} (inferred from battery current)"))
    }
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

/// Returns whether a local transport produced the shutdown-window placeholder
/// that the upstream monitor excludes from alert and state processing.
///
/// During low-battery shutdown, BLE and local TCP can report a fresh zero
/// battery frame while all power and remaining-time fields are zero. Cloud
/// telemetry remains authoritative for that transition, so callers should
/// skip alert/state side effects for this local-only shape.
pub fn is_local_shutdown_zero_frame(
    source: Option<TransportKind>,
    telemetry: &DeviceTelemetry,
) -> bool {
    matches!(source, Some(TransportKind::Ble | TransportKind::Wifi))
        && shutdown_frame_battery_percent(telemetry) == Some(0)
        && shutdown_frame_total_power(
            &telemetry.raw,
            "total_input_power",
            telemetry.ac_input_power,
            telemetry.dc_input_power,
        ) == 0
        && shutdown_frame_total_power(
            &telemetry.raw,
            "total_output_power",
            telemetry.ac_output_power,
            telemetry.dc_output_power,
        ) == 0
        && telemetry.remain_time.unwrap_or_default() <= 0
}

fn shutdown_frame_battery_percent(telemetry: &DeviceTelemetry) -> Option<i64> {
    let nested = telemetry
        .raw
        .get("host_packet_data_jdb")
        .and_then(serde_json::Value::as_object)
        .and_then(|host| host.get("host_packet_electric_percentage"))
        .filter(|value| !value.is_null());
    let value = nested.or_else(|| {
        telemetry
            .raw
            .get("battery_percentage")
            .filter(|value| !value.is_null())
    });
    let Some(value) = value else {
        return telemetry.battery_percentage.map(i64::from);
    };
    match value {
        serde_json::Value::String(text) => crate::model::parse_python_int_string(text),
        serde_json::Value::Number(_) | serde_json::Value::Bool(_) => {
            crate::model::parse_python_integer(value)
        }
        serde_json::Value::Null | serde_json::Value::Array(_) | serde_json::Value::Object(_) => {
            None
        }
    }
}

fn shutdown_frame_total_power(
    raw: &serde_json::Map<String, serde_json::Value>,
    field: &str,
    ac_power: Option<i64>,
    dc_power: Option<i64>,
) -> i128 {
    let reported = raw
        .get(field)
        .and_then(|value| {
            value
                .as_i64()
                .or_else(|| {
                    value
                        .as_f64()
                        .filter(|number| number.is_finite())
                        .map(|number| number.trunc() as i64)
                })
                .or_else(|| {
                    value
                        .as_str()
                        .and_then(|text| text.trim().parse::<i64>().ok())
                })
        })
        .unwrap_or_default();
    if reported != 0 {
        return i128::from(reported);
    }

    positive_component_power(ac_power, dc_power)
}

fn positive_component_power(ac: Option<i64>, dc: Option<i64>) -> i128 {
    (i128::from(ac.unwrap_or_default()) + i128::from(dc.unwrap_or_default())).max(0)
}

fn human_status_total_power(
    telemetry: &DeviceTelemetry,
    field: &str,
    normalized_total: Option<i64>,
    ac: Option<i64>,
    dc: Option<i64>,
) -> i128 {
    // A normalized total can already contain the signed sum of two
    // components. Check the reported total first when a raw packet exists.
    let reported = if telemetry.raw.is_empty() {
        normalized_total
    } else if telemetry.rest_value_is_nonnumeric(field) {
        None
    } else {
        telemetry
            .raw
            .get(field)
            .and_then(crate::telemetry::integer_value)
    };
    reported
        .filter(|total| *total != 0)
        .map_or_else(|| positive_component_power(ac, dc), i128::from)
}

pub(crate) fn human_status_power_totals(telemetry: &DeviceTelemetry) -> (i128, i128) {
    (
        human_status_total_power(
            telemetry,
            "total_input_power",
            telemetry.total_input_power,
            telemetry.ac_input_power,
            telemetry.dc_input_power,
        ),
        human_status_total_power(
            telemetry,
            "total_output_power",
            telemetry.total_output_power,
            telemetry.ac_output_power,
            telemetry.dc_output_power,
        ),
    )
}

/// A single multi-device polling cycle.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MonitorSnapshot {
    /// Unix time in milliseconds when this snapshot was assembled.
    pub collected_at_unix_ms: u64,
    /// Highest cross-source callback-arrival identity present when collection
    /// completed. Managed MQTT consumers use it as a stable snapshot cut.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arrival_id_cutoff: Option<u64>,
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
        Self::append_human_devices(&mut output, &self.devices);
        output
    }

    pub(crate) fn append_human_devices<'a>(
        output: &mut String,
        devices: impl IntoIterator<Item = &'a DeviceStatus>,
    ) {
        for device in devices {
            let Some(telemetry) = &device.telemetry else {
                continue;
            };
            let status_label = device
                .operation_status()
                .unwrap_or_else(|| "Not reported".into());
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
            output.push_str(&format!("Device: {}\n", device_label(device)));
            output.push_str(&format!("Connection: {source}\n"));
            output.push_str(&format!(
                "Quality:       {}\n",
                quality_label(device.quality)
            ));
            Self::append_human_cloud_status(output, device, true);
            output.push_str("==================================================\n");
            output.push_str(&format!("Status:        {status_label}\n"));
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
            let (total_input, total_output) = human_status_power_totals(telemetry);
            output.push_str(&format!("Total Input:   {total_input}W\n"));
            output.push_str(&format!("Total Output:  {total_output}W\n"));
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
    }

    pub(crate) fn append_human_cloud_status(
        output: &mut String,
        device: &DeviceStatus,
        telemetry_available: bool,
    ) {
        if let Some(cloud) = &device.cloud_availability {
            match cloud.online {
                Some(false) if telemetry_available => {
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
    }
}

/// Explicit multi-device monitor over caller-configured source coordinators.
#[derive(Clone)]
pub struct Monitor {
    policy: MonitorPolicy,
    devices: Vec<MonitorDevice>,
    output_restore: Option<crate::restore::OutputRestoreEvents>,
}

struct ScheduledPollGuard<'a> {
    devices: &'a [MonitorDevice],
    closed: bool,
}

impl Drop for ScheduledPollGuard<'_> {
    fn drop(&mut self) {
        if self.closed {
            return;
        }
        let pending: Vec<_> = self
            .devices
            .iter()
            .filter(|device| !device.coordinator.close_idle_scheduled_status())
            .map(|device| device.coordinator.clone())
            .collect();
        if !pending.is_empty() {
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                // A cancelled poll worker may still own its device lock.
                // Close once it releases ownership, even if it just retained a link.
                for coordinator in pending {
                    runtime.spawn(async move {
                        coordinator.close_scheduled_status().await;
                    });
                }
            }
        }
    }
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
        Self::new_inner(policy, devices, true)
    }

    #[cfg(test)]
    pub(crate) fn new_for_test(policy: MonitorPolicy, devices: Vec<MonitorDevice>) -> Result<Self> {
        Self::new_inner(policy, devices, false)
    }

    fn new_inner(
        policy: MonitorPolicy,
        devices: Vec<MonitorDevice>,
        enforce_cloud_poll_floor: bool,
    ) -> Result<Self> {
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
        if enforce_cloud_poll_floor {
            CloudPollPolicy::new(policy.poll_interval, cloud_mode)?;
        }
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
        Ok(Self {
            policy,
            devices,
            output_restore: None,
        })
    }

    /// Forward fresh local and REST observations from continuous polling to
    /// the managed output restore runtime.
    pub fn with_output_restore(mut self, events: crate::restore::OutputRestoreEvents) -> Self {
        self.output_restore = Some(events);
        self
    }

    /// Perform one concurrent poll cycle for all configured devices.
    pub async fn poll_once(&self) -> Result<MonitorSnapshot> {
        self.poll_once_inner(false, None, None, false, None, None)
            .await
    }

    pub(crate) async fn poll_once_until(&self, deadline: Instant) -> Result<MonitorSnapshot> {
        self.poll_once_inner(false, Some(deadline), None, false, None, None)
            .await
    }

    pub(crate) async fn poll_cached_mqtt_through(
        &self,
        cutoff: crate::transport::selection::SourceEventCutoff,
        join_deadline: Instant,
    ) -> Result<MonitorSnapshot> {
        let terminal_cut = cutoff.wait_for_ingress;
        let cutoffs = self
            .freeze_mqtt_cutoff_at_processed_ingress(cutoff, join_deadline)
            .await;
        self.poll_once_inner(
            true,
            Some(join_deadline),
            Some(cutoffs),
            terminal_cut,
            None,
            None,
        )
        .await
    }

    async fn freeze_mqtt_cutoff_at_processed_ingress(
        &self,
        cutoff: crate::transport::selection::SourceEventCutoff,
        join_deadline: Instant,
    ) -> Vec<crate::transport::selection::SourceEventCutoff> {
        if !cutoff.wait_for_ingress {
            return vec![cutoff; self.devices.len()];
        }

        // Drain all configured MQTT sources concurrently. Reserve the final
        // 100ms of the shared terminal budget for the cache reads and snapshot
        // assembly, so partial pump progress can still reach both consumers.
        let watermark_deadline = join_deadline
            .checked_sub(ONE_SHOT_MQTT_CACHE_READ_RESERVE)
            .unwrap_or(join_deadline);
        let drain_deadline = watermark_deadline
            .checked_sub(ONE_SHOT_MQTT_WATERMARK_READ_RESERVE)
            .unwrap_or(watermark_deadline);
        let mut waiters = JoinSet::new();
        for monitored in &self.devices {
            let coordinator = monitored.coordinator.clone();
            let arrival_id_cutoff = cutoff.arrival_id;
            waiters.spawn(async move {
                coordinator
                    .wait_for_mqtt_ingress_through(arrival_id_cutoff)
                    .await
            });
        }
        while !waiters.is_empty() {
            tokio::select! {
                biased;
                result = waiters.join_next() => {
                    if result.is_none() {
                        break;
                    }
                }
                _ = sleep_until(drain_deadline) => break,
            }
        }
        waiters.abort_all();

        // Keep a separate processed boundary per source. Distinct public MQTT
        // caches need not have equal watermarks even though they share the
        // process-wide arrival identity space.
        let mut source_presence = Vec::with_capacity(self.devices.len());
        let mut source_streams = Vec::with_capacity(self.devices.len());
        for monitored in &self.devices {
            let has_mqtt = monitored.coordinator.has_cloud_mqtt_source().await;
            source_presence.push(has_mqtt);
            source_streams.push(if has_mqtt {
                monitored
                    .coordinator
                    .processed_mqtt_arrival_stream_id()
                    .await
            } else {
                None
            });
        }

        // Read each shared cache watermark exactly once. Its subscribers can
        // otherwise observe different values if the pump commits between two
        // device coordinators' sequential reads.
        let mut stream_watermarks = HashMap::new();
        let mut timed_out_streams = HashSet::new();
        for (index, stream_id) in source_streams.iter().enumerate() {
            if let Some(stream_id) = stream_id {
                if !stream_watermarks.contains_key(stream_id) {
                    let watermark = match tokio::time::timeout_at(
                        watermark_deadline,
                        self.devices[index]
                            .coordinator
                            .processed_mqtt_arrival_watermark(),
                    )
                    .await
                    {
                        Ok(watermark) => watermark,
                        Err(_) => {
                            timed_out_streams.insert(*stream_id);
                            Some(0)
                        }
                    };
                    stream_watermarks.insert(*stream_id, watermark);
                }
            }
        }

        let mut cutoffs = Vec::with_capacity(self.devices.len());
        for (index, monitored) in self.devices.iter().enumerate() {
            if !source_presence[index] {
                cutoffs.push(crate::transport::selection::SourceEventCutoff {
                    observed_at: cutoff.observed_at,
                    arrival_id: u64::MAX,
                    wait_for_ingress: false,
                });
                continue;
            }
            let processed = match source_streams[index] {
                Some(stream_id) if timed_out_streams.contains(&stream_id) => Some(0),
                Some(stream_id) => stream_watermarks.get(&stream_id).copied().flatten(),
                None => {
                    match tokio::time::timeout_at(
                        watermark_deadline,
                        monitored.coordinator.processed_mqtt_arrival_watermark(),
                    )
                    .await
                    {
                        Ok(processed) => processed,
                        Err(_) => Some(0),
                    }
                }
            };
            let processed_cutoff = processed
                .map(|processed| processed.min(cutoff.arrival_id))
                .unwrap_or(cutoff.arrival_id);
            cutoffs.push(crate::transport::selection::SourceEventCutoff {
                observed_at: cutoff.observed_at,
                arrival_id: processed_cutoff,
                wait_for_ingress: false,
            });
        }
        cutoffs
    }

    async fn poll_once_inner(
        &self,
        cached_mqtt_only: bool,
        deadline: Option<Instant>,
        event_cutoffs: Option<Vec<crate::transport::selection::SourceEventCutoff>>,
        terminal_cut: bool,
        restore: Option<&crate::restore::OutputRestoreEvents>,
        scheduled_rest: Option<watch::Receiver<bool>>,
    ) -> Result<MonitorSnapshot> {
        let mut tasks = JoinSet::new();
        for (index, monitored) in self.devices.iter().enumerate() {
            let monitored = monitored.clone();
            let event_cutoff = event_cutoffs
                .as_ref()
                .and_then(|cutoffs| cutoffs.get(index).copied());
            let active_cutoff =
                deadline.map(
                    |observed_at| crate::transport::selection::SourceEventCutoff {
                        observed_at,
                        arrival_id: u64::MAX,
                        wait_for_ingress: false,
                    },
                );
            let restore = restore.cloned();
            let scheduled = scheduled_rest.clone().map(|shutdown| {
                (
                    shutdown,
                    self.policy.poll_interval
                        < crate::transport::selection::WIFI_SESSION_REUSE_INTERVAL,
                )
            });
            tasks.spawn(async move {
                let coordinated = if restore.is_some() || scheduled.is_some() {
                    monitored
                        .coordinator
                        .poll_for_monitor(&monitored.device.device_key, restore.as_ref(), scheduled)
                        .await
                } else if cached_mqtt_only {
                    match event_cutoff {
                        Some(cutoff) => {
                            monitored
                                .coordinator
                                .poll_cached_mqtt_through(&monitored.device.device_key, cutoff)
                                .await
                        }
                        None => {
                            monitored
                                .coordinator
                                .poll_cached_mqtt(&monitored.device.device_key)
                                .await
                        }
                    }
                } else {
                    match active_cutoff {
                        Some(cutoff) => {
                            monitored
                                .coordinator
                                .poll_through(&monitored.device.device_key, cutoff)
                                .await
                        }
                        None => {
                            monitored
                                .coordinator
                                .poll(&monitored.device.device_key)
                                .await
                        }
                    }
                };
                to_device_status(monitored, coordinated)
            });
        }
        let mut statuses = Vec::with_capacity(self.devices.len());
        while !tasks.is_empty() {
            let result = if let Some(deadline) = deadline {
                tokio::select! {
                    biased;
                    result = tasks.join_next() => result,
                    _ = tokio::time::sleep_until(deadline) => break,
                }
            } else {
                tasks.join_next().await
            };
            let Some(result) = result else {
                break;
            };
            statuses.push(result.map_err(|_| {
                PecronError::Transport("a monitor poll task terminated unexpectedly".into())
            })?);
        }
        let completed = statuses
            .iter()
            .map(|status| status.device_key.clone())
            .collect::<std::collections::HashSet<_>>();
        for monitored in &self.devices {
            if !completed.contains(&monitored.device.device_key) {
                let outcomes =
                    if terminal_cut && monitored.coordinator.has_cloud_mqtt_source().await {
                        vec![SourceOutcome {
                            source: TransportKind::CloudMqtt,
                            attempted: false,
                            returned_data: false,
                            timed_out: true,
                            failed: false,
                            attempts: 0,
                        }]
                    } else {
                        Vec::new()
                    };
                statuses.push(to_device_status(
                    monitored.clone(),
                    crate::transport::selection::CoordinatedStatus {
                        telemetry: None,
                        fresh_observations: Vec::new(),
                        mqtt_resync: None,
                        mqtt_ingress_resync: None,
                        mqtt_gap_generation: None,
                        primary_source: None,
                        quality: None,
                        observed_at: None,
                        outcomes,
                        cloud_availability: None,
                    },
                ));
            }
        }
        statuses.sort_by_key(|status| {
            self.devices
                .iter()
                .position(|device| device.device.device_key == status.device_key)
                .unwrap_or(usize::MAX)
        });
        Ok(MonitorSnapshot {
            collected_at_unix_ms: unix_time_ms(),
            arrival_id_cutoff: match event_cutoffs.as_ref() {
                Some(cutoffs) => {
                    let mqtt_cutoffs = cutoffs
                        .iter()
                        .filter(|cutoff| cutoff.arrival_id != u64::MAX)
                        .collect::<Vec<_>>();
                    mqtt_cutoffs
                        .first()
                        .and_then(|first| {
                            mqtt_cutoffs
                                .iter()
                                .all(|cutoff| cutoff.arrival_id == first.arrival_id)
                                .then_some(first.arrival_id)
                        })
                        .or_else(|| {
                            mqtt_cutoffs
                                .is_empty()
                                .then(crate::transport::selection::source_arrival_watermark)
                        })
                }
                None => Some(crate::transport::selection::source_arrival_watermark()),
            },
            devices: statuses,
        })
    }

    /// Request and collect a one-shot status snapshot. Newly received MQTT
    /// data is checked every five seconds, and active full-device polling is
    /// repeated at the configured retry interval while any device lacks
    /// telemetry. A zero timeout performs only the initial poll.
    pub async fn status_once(&self) -> Result<MonitorSnapshot> {
        let started = Instant::now();
        let deadline = started + self.policy.collection_timeout;
        if self.policy.collection_timeout.is_zero() {
            return self.poll_once().await;
        }
        let mut snapshot = self.poll_once_until(deadline).await?;
        self.restrict_snapshot_to_event_deadline(&mut snapshot, deadline);
        let check_interval = self.policy.collection_check_interval();
        let mut next_check = started + check_interval;
        let mut next_retry = started + self.policy.collection_retry_interval;
        let mut terminal_sampled = false;
        loop {
            let complete = snapshot.devices.iter().all(|device| {
                device
                    .telemetry
                    .as_ref()
                    .is_some_and(DeviceTelemetry::has_telemetry_fields)
            });
            if complete && Instant::now() < deadline || terminal_sampled {
                break;
            }
            let wake_at = next_check.min(deadline);
            tokio::time::sleep_until(wake_at).await;

            // The final check is also the collection cutoff. Give an MQTT
            // callback that was scheduled before that cutoff one executor turn
            // to finish updating the shared cache before taking the snapshot.
            // Without this handoff, a timer wake at the same instant as the
            // callback can read the old cache and return an incomplete result
            // even though the packet arrived during the final no-request
            // portion of the collection window.
            let at_deadline = Instant::now() >= deadline;
            if at_deadline {
                tokio::task::yield_now().await;
            }

            // Upstream checks its asynchronous MQTT cache before asking the
            // device again. Reading this cache-only snapshot also advances the
            // subscription cursor so fresh packet provenance is retained.
            let cutoff = if at_deadline {
                crate::transport::selection::source_event_cutoff(deadline)
            } else {
                crate::transport::selection::source_event_time_cutoff(deadline)
            };
            let join_deadline = if at_deadline {
                deadline + crate::transport::selection::ONE_SHOT_MQTT_INGRESS_BUDGET
            } else {
                one_shot_cache_probe_join_deadline(Instant::now(), next_retry, deadline)
            };
            let mut cached_snapshot = self.poll_cached_mqtt_through(cutoff, join_deadline).await?;
            terminal_sampled |= at_deadline;
            self.restrict_snapshot_to_event_deadline(&mut cached_snapshot, deadline);
            self.preserve_retry_provenance(&snapshot, &mut cached_snapshot);
            snapshot = cached_snapshot;
            let complete = snapshot.devices.iter().all(|device| {
                device
                    .telemetry
                    .as_ref()
                    .is_some_and(DeviceTelemetry::has_telemetry_fields)
            });
            if terminal_sampled || complete && Instant::now() < deadline {
                break;
            }

            if Instant::now() >= deadline {
                continue;
            }

            if Instant::now() >= next_retry {
                let mut next_snapshot = self.poll_once_until(deadline).await?;
                self.restrict_snapshot_to_event_deadline(&mut next_snapshot, deadline);
                self.preserve_retry_provenance(&snapshot, &mut next_snapshot);
                snapshot = next_snapshot;
                next_retry += self.policy.collection_retry_interval;
                if next_retry <= Instant::now() {
                    next_retry = Instant::now() + self.policy.collection_retry_interval;
                }
            }

            next_check += check_interval;
            if next_check <= Instant::now() {
                next_check = Instant::now() + check_interval;
            }
        }
        Ok(snapshot)
    }

    /// Remove observations created after a one-shot collection cutoff. A cache
    /// read can finish after the cutoff, so filtering only by read completion
    /// would let a post-deadline MQTT callback change the returned status.
    pub(crate) fn restrict_snapshot_to_event_deadline(
        &self,
        snapshot: &mut MonitorSnapshot,
        deadline: Instant,
    ) {
        for status in &mut snapshot.devices {
            let observations = status.fresh_observations.take().unwrap_or_default();
            let has_late_display_observation = observations
                .iter()
                .any(|observation| !observation.alert_only && observation.observed_at > deadline);
            let has_late_alert_observation = observations
                .iter()
                .any(|observation| observation.alert_only && observation.observed_at > deadline);
            if !has_late_display_observation && !has_late_alert_observation {
                status.fresh_observations = Some(observations);
                continue;
            }
            let mut eligible = observations
                .iter()
                .filter(|observation| {
                    !observation.alert_only && observation.observed_at <= deadline
                })
                .cloned()
                .collect::<Vec<_>>();
            eligible.sort_by_key(|observation| observation.observed_at);
            let mut alert_only = observations
                .iter()
                .filter(|observation| observation.alert_only && observation.observed_at <= deadline)
                .cloned()
                .collect::<Vec<_>>();
            alert_only.sort_by_key(|observation| observation.observed_at);

            let coordinator = self
                .devices
                .iter()
                .find(|device| device.device.device_key == status.device_key)
                .map(|device| &device.coordinator);
            if has_late_display_observation {
                if eligible.is_empty() {
                    status.telemetry = None;
                    status.source = None;
                    status.quality = MonitorQuality::Offline;
                    status.observed_age_seconds = None;
                } else {
                    let telemetry =
                        eligible
                            .iter()
                            .fold(
                                DeviceTelemetry::default(),
                                |state, observation| match coordinator {
                                    Some(coordinator) => coordinator
                                        .merge_retry_telemetry(&state, &observation.telemetry),
                                    None => state.merge_partial(&observation.telemetry),
                                },
                            );
                    let observed_at = eligible.last().map(|observation| observation.observed_at);
                    status.source = eligible.last().map(|observation| observation.source);
                    status.quality = if telemetry.has_telemetry_fields() {
                        MonitorQuality::Telemetry
                    } else {
                        MonitorQuality::Partial
                    };
                    status.observed_age_seconds = observed_at.map(|observed_at| {
                        Instant::now()
                            .saturating_duration_since(observed_at)
                            .as_secs()
                    });
                    status.telemetry = Some(telemetry);
                }
            }
            eligible.extend(alert_only);
            eligible.sort_by_key(|observation| (observation.observed_at, observation.arrival_id));
            status.fresh_observations = Some(eligible);
            if has_late_display_observation {
                update_derived_status(status);
            }
        }
    }

    /// Keep per-device status data and packet provenance across one-shot retries.
    ///
    /// A retry polls every device again, but only devices that still need
    /// telemetry are the reason for another pass. Replacing the previous
    /// snapshot wholesale would discard fresh packets (or an MQTT overflow
    /// marker) already consumed for a different device. A newer resync starts a
    /// new trustworthy MQTT packet window, so discard earlier MQTT deltas while
    /// retaining independent local/REST observations.
    pub(crate) fn preserve_retry_provenance(
        &self,
        previous: &MonitorSnapshot,
        latest: &mut MonitorSnapshot,
    ) {
        latest.arrival_id_cutoff = match (latest.arrival_id_cutoff, previous.arrival_id_cutoff) {
            (Some(latest), Some(previous)) => Some(latest.max(previous)),
            (Some(latest), None) => Some(latest),
            (None, Some(previous)) => Some(previous),
            (None, None) => None,
        };
        for status in &mut latest.devices {
            let Some(previous_status) = previous
                .devices
                .iter()
                .find(|previous| previous.device_key == status.device_key)
            else {
                continue;
            };

            let latest_has_resync = status.mqtt_resync.is_some()
                || status.mqtt_ingress_resync.is_some_and(|latest| {
                    previous_status
                        .mqtt_ingress_resync
                        .is_none_or(|previous| latest.generation > previous.generation)
                })
                || status.mqtt_gap_generation.is_some_and(|latest| {
                    previous_status
                        .mqtt_gap_generation
                        .is_none_or(|previous| latest > previous)
                });
            let new_observations = status
                .fresh_observations
                .clone()
                .unwrap_or_default()
                .into_iter()
                .filter(|observation| !observation.alert_only)
                .collect::<Vec<_>>();

            // Upstream keeps a shared latest-data map between collection
            // passes. Preserve prior values when this cache-only snapshot has
            // no update for them, while letting newer fields win. Do not
            // restore old merged telemetry across a newer MQTT gap: its
            // packet-level SOC/pack provenance may have been lost.
            if !latest_has_resync {
                let previous_telemetry = previous_status.telemetry.as_ref();
                let latest_telemetry = status.telemetry.take();
                let coordinator = self
                    .devices
                    .iter()
                    .find(|device| device.device.device_key == status.device_key)
                    .map(|device| &device.coordinator);
                status.telemetry = match previous_telemetry {
                    Some(previous) => {
                        // The coordinator may return its cached full snapshot
                        // even when this pass observed no new packet. Merge
                        // only this pass's fresh deltas into the prior one-shot
                        // state so unchanged accumulated MQTT data cannot undo
                        // a newer local field. This also retains fields from
                        // an earlier passive check.
                        let mut merged = previous.clone();
                        for observation in &new_observations {
                            merged = match coordinator {
                                Some(coordinator) => coordinator
                                    .merge_retry_telemetry(&merged, &observation.telemetry),
                                None => merged.merge_partial(&observation.telemetry),
                            };
                        }
                        Some(merged)
                    }
                    None => latest_telemetry,
                };
                let latest_quality = status.quality;
                if latest_quality == MonitorQuality::Offline {
                    status.quality = previous_status.quality;
                }
                if let Some(telemetry) = &status.telemetry {
                    if latest_quality == MonitorQuality::Telemetry
                        || (latest_quality != MonitorQuality::Stale
                            && previous_status.quality != MonitorQuality::Stale
                            && telemetry.has_telemetry_fields())
                    {
                        status.quality = MonitorQuality::Telemetry;
                    }
                }
                if status.source.is_none() {
                    status.source = previous_status.source;
                }
                if status.observed_age_seconds.is_none() {
                    status.observed_age_seconds = previous_status.observed_age_seconds;
                }
                update_derived_status(status);
            }

            let previous_has_provenance = previous_status.fresh_observations.is_some();
            let latest_has_provenance = status.fresh_observations.is_some();
            if previous_has_provenance || latest_has_provenance {
                let mut observations = previous_status
                    .fresh_observations
                    .clone()
                    .unwrap_or_default();
                if latest_has_resync {
                    observations.retain(|observation| {
                        observation.source != crate::transport::selection::TransportKind::CloudMqtt
                    });
                }
                observations.extend(status.fresh_observations.take().unwrap_or_default());
                observations.sort_by_key(|observation| observation.observed_at);
                status.fresh_observations = Some(observations);
            }

            let previous_resync = previous_status.mqtt_resync;
            let latest_resync = status.mqtt_resync;
            status.mqtt_resync = match (previous_resync, latest_resync) {
                (Some(previous), Some(latest)) => {
                    Some(crate::transport::selection::MqttStatusResync {
                        skipped_packets: previous
                            .skipped_packets
                            .saturating_add(latest.skipped_packets),
                        sequence: latest.sequence.or(previous.sequence),
                    })
                }
                (Some(previous), None) => Some(previous),
                (None, latest) => latest,
            };

            let previous_ingress = previous_status.mqtt_ingress_resync;
            let latest_ingress = status.mqtt_ingress_resync;
            status.mqtt_ingress_resync = match (previous_ingress, latest_ingress) {
                (Some(previous), Some(latest)) => {
                    Some(crate::transport::selection::MqttIngressResync {
                        generation: latest.generation,
                        skipped_events: previous
                            .skipped_events
                            .saturating_add(latest.skipped_events),
                    })
                }
                (Some(previous), None) => Some(previous),
                (None, latest) => latest,
            };
            status.mqtt_gap_generation = status
                .mqtt_gap_generation
                .or(previous_status.mqtt_gap_generation);
        }
    }

    /// Run continuous poll cycles until the caller sends `true` on the watch
    /// channel or drops its sender. The first cycle is immediate. Missed ticks
    /// are skipped instead of causing a burst of catch-up cloud requests.
    /// Shutdown is observed between cycles, after bounded coordinator reads
    /// finish, so transport state is not abandoned mid-frame.
    pub async fn run<F>(&self, shutdown: watch::Receiver<bool>, on_cycle: F) -> Result<()>
    where
        F: FnMut(MonitorSnapshot) + Send,
    {
        let mut guard = ScheduledPollGuard {
            devices: &self.devices,
            closed: false,
        };
        let result = self.run_cycles(shutdown, on_cycle).await;
        self.close_scheduled_status().await;
        guard.closed = true;
        result
    }

    async fn run_cycles<F>(
        &self,
        mut shutdown: watch::Receiver<bool>,
        mut on_cycle: F,
    ) -> Result<()>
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
            if *shutdown.borrow() || shutdown.has_changed().is_err() {
                return Ok(());
            }
            let cycle_started = Instant::now();
            let snapshot = self
                .poll_once_inner(
                    false,
                    None,
                    None,
                    false,
                    self.output_restore.as_ref(),
                    Some(shutdown.clone()),
                )
                .await?;
            on_cycle(snapshot);
            if *shutdown.borrow() {
                return Ok(());
            }
            next_cycle = next_cycle_after(cycle_started, Instant::now(), &self.policy);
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
        self.run_to_channel_controlled(shutdown, snapshots, None, false)
            .await
    }

    /// Run continuous polling with optional host controls for a live terminal
    /// dashboard. Poll requests reuse the configured source coordinators, so
    /// their normal bounded reconnect and fallback behavior still applies.
    pub(crate) async fn run_to_channel_controlled(
        &self,
        shutdown: watch::Receiver<bool>,
        snapshots: mpsc::Sender<MonitorSnapshot>,
        controls: Option<mpsc::Receiver<MonitorControl>>,
        interrupt_poll: bool,
    ) -> Result<()> {
        let mut guard = ScheduledPollGuard {
            devices: &self.devices,
            closed: false,
        };
        let result = self
            .run_stream_cycles(shutdown, snapshots, controls, interrupt_poll)
            .await;
        self.close_scheduled_status().await;
        guard.closed = true;
        result
    }

    async fn close_scheduled_status(&self) {
        for device in &self.devices {
            device.coordinator.close_scheduled_status().await;
        }
    }

    async fn run_stream_cycles(
        &self,
        mut shutdown: watch::Receiver<bool>,
        snapshots: mpsc::Sender<MonitorSnapshot>,
        mut controls: Option<mpsc::Receiver<MonitorControl>>,
        interrupt_poll: bool,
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
            let scheduled_rest = (!poll_requested).then(|| shutdown.clone());
            poll_requested = false;
            if *shutdown.borrow() || shutdown.has_changed().is_err() || snapshots.is_closed() {
                return Ok(());
            }
            let cycle_started = Instant::now();
            let snapshot = tokio::select! {
                biased;
                _ = shutdown.wait_for(|stop| *stop), if interrupt_poll => return Ok(()),
                snapshot = self.poll_once_inner(false, None, None, false, self.output_restore.as_ref(), scheduled_rest) => snapshot?,
            };
            let mut pending = Some(snapshot);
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
            next_cycle = next_cycle_after(cycle_started, Instant::now(), &self.policy);
        }
    }

    /// Read-only configured device list.
    pub fn devices(&self) -> &[MonitorDevice] {
        &self.devices
    }

    /// Attach sources and status metadata after verifying a device's cloud
    /// binding. Local sources and their accumulated telemetry stay active.
    /// Any conflicting or non-cloud source leaves the coordinator untouched.
    pub async fn attach_recovered_cloud(
        &self,
        device_key: &str,
        properties: Vec<crate::TslProperty>,
        sources: Vec<std::sync::Arc<dyn crate::StatusSource>>,
    ) -> Result<()> {
        self.cloud_status_device(device_key)?
            .coordinator
            .attach_recovered_cloud(properties, sources)
            .await
    }

    /// Replace the verified cloud sources and status metadata for a selected
    /// device. An empty source list clears its cloud routes. The coordinator
    /// keeps local sources and local observations and discards the old cloud
    /// route's merge history. Invalid sources leave routes and metadata in place.
    pub async fn replace_cloud_sources(
        &self,
        device_key: &str,
        properties: Vec<crate::TslProperty>,
        sources: Vec<std::sync::Arc<dyn crate::StatusSource>>,
    ) -> Result<()> {
        self.cloud_status_device(device_key)?
            .coordinator
            .replace_cloud_sources(device_key, properties, sources)
            .await
    }

    fn cloud_status_device(&self, device_key: &str) -> Result<&MonitorDevice> {
        self.devices
            .iter()
            .find(|device| device.device.device_key == device_key)
            .ok_or_else(|| PecronError::DeviceNotFound(device_key.to_owned()))
    }

    /// Monitor timing and transport configuration.
    pub fn policy(&self) -> &MonitorPolicy {
        &self.policy
    }

    /// Explain unsuccessful local reads without exposing peer addresses,
    /// payloads, or raw transport error messages. Empty TCP reads become
    /// warnings when the device has no configured cloud fallback.
    pub async fn local_poll_warnings(&self, snapshot: &MonitorSnapshot) -> Vec<String> {
        let mut warnings = Vec::new();
        for status in &snapshot.devices {
            let local_only = if self.policy.transport_mode == TransportMode::Automatic {
                match self.cloud_status_device(&status.device_key) {
                    Ok(device) => !device.coordinator.has_cloud_status_source().await,
                    Err(_) => false,
                }
            } else {
                is_local_poll_mode(self.policy.transport_mode)
            };
            warnings.extend(status.source_outcomes.iter().filter_map(|outcome| {
                if !outcome.attempted || outcome.returned_data {
                    return None;
                }
                let link = match outcome.source {
                    TransportKind::Wifi if local_only => "Local TCP",
                    TransportKind::Ble if outcome.failed || outcome.timed_out => "BLE",
                    _ => return None,
                };
                let result = if outcome.timed_out {
                    "read timed out"
                } else if outcome.failed {
                    "connection or read failed"
                } else {
                    "read returned no data"
                };
                Some(format!("{link} {result} for {}", device_label(status)))
            }));
        }
        warnings
    }
}

fn is_local_poll_mode(mode: TransportMode) -> bool {
    matches!(
        mode,
        TransportMode::LocalOnly | TransportMode::WifiOnly | TransportMode::BleOnly
    )
}

pub(crate) fn device_label(device: &DeviceStatus) -> String {
    let name = if device.device_name.trim().is_empty() {
        &device.product_name
    } else {
        &device.device_name
    };
    let name: String = name.chars().filter(|ch| !ch.is_control()).collect();
    let key: String = device
        .device_key
        .chars()
        .filter(|ch| !ch.is_control())
        .collect();
    if name.trim().is_empty() || name == key {
        key
    } else {
        format!("{key} ({name})")
    }
}

fn next_cycle_after(cycle_started: Instant, now: Instant, policy: &MonitorPolicy) -> Instant {
    let scheduled_cycle = cycle_started + policy.poll_interval;
    if is_local_poll_mode(policy.transport_mode) {
        return scheduled_cycle.max(now);
    }
    if scheduled_cycle > now {
        scheduled_cycle
    } else {
        // Do not issue a catch-up burst if a full cycle exceeded the interval.
        // Resume one interval after the completed cycle.
        now + policy.poll_interval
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
    let fresh_observations = result.fresh_observations;
    let mqtt_resync = result.mqtt_resync;
    let mqtt_ingress_resync = result.mqtt_ingress_resync;
    let mut status = DeviceStatus {
        device_key: monitored.device.device_key,
        device_name: monitored.device.device_name,
        product_name: monitored.device.product_name,
        model: monitored.model,
        source,
        cloud_availability: result.cloud_availability,
        quality,
        observed_age_seconds,
        telemetry,
        fresh_observations: Some(fresh_observations),
        mqtt_resync,
        mqtt_ingress_resync,
        mqtt_gap_generation: result.mqtt_gap_generation,
        source_outcomes: result.outcomes,
        battery_capacity_wh: None,
        net_battery_power_w: None,
        discharge_time_minutes: None,
        discharge_time_unreliable_from_local: false,
        charge_time_minutes: None,
        estimated_empty_minutes: None,
        estimated_full_minutes: None,
        charging_packs: Vec::new(),
    };
    update_derived_status(&mut status);
    status
}

fn update_derived_status(status: &mut DeviceStatus) {
    let telemetry = status.telemetry.as_ref();
    let capacity = battery_capacity_wh(&status.model)
        .or_else(|| battery_capacity_wh(&status.product_name))
        .or_else(|| battery_capacity_wh(&status.device_name));
    let net_power = telemetry
        .and_then(|state| Some(state.voltage? * state.current?))
        .filter(|value| value.is_finite());
    let battery_percent = telemetry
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
    let local = matches!(
        status.source,
        Some(TransportKind::Ble | TransportKind::Wifi)
    );
    let discharge_time_unreliable_from_local = telemetry.is_some_and(|state| {
        local
            && state.remain_time.unwrap_or_default() <= 5
            && state.battery_percentage.unwrap_or_default() > 50
    });
    let discharge_time_minutes = telemetry.and_then(|state| {
        let value = state.remain_time?;
        if value <= 0 || value >= 65_535 || discharge_time_unreliable_from_local {
            return None;
        }
        Some(value)
    });
    let charge_time_minutes = telemetry
        .and_then(|state| state.remain_charging_time)
        .filter(|value| *value > 0 && *value < 65_535);
    let charging_packs = telemetry.map(parse_charging_packs).unwrap_or_default();

    status.battery_capacity_wh = capacity;
    status.net_battery_power_w = net_power;
    status.discharge_time_minutes = discharge_time_minutes;
    status.discharge_time_unreliable_from_local = discharge_time_unreliable_from_local;
    status.charge_time_minutes = charge_time_minutes;
    status.estimated_empty_minutes = empty_minutes;
    status.estimated_full_minutes = full_minutes;
    status.charging_packs = charging_packs;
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
            let battery = pack.get("charging_pack_battery").and_then(value_integer);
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
    crate::model::parse_python_integer(value)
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
