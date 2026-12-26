//! Home Assistant MQTT discovery, state and command contracts.
//!
//! The embedding application owns its MQTT connection and Tokio runtime. This
//! module only emits deterministic retained messages through [`HaMqttPublisher`]
//! and validates commands against the exact device's TSL before returning them
//! to an application for execution through [`crate::ControlRouter`].

use std::{
    collections::{BTreeSet, HashMap},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use serde_json::{Map, Value, json};

use crate::{
    DEFAULT_ENERGY_MAX_GAP, Device, DeviceStatus, ENERGY_CHANNELS, EnergyClock, EnergyIntegrator,
    MonitorQuality, MonitorSnapshot, PecronError, PropertyValue, Result, TslProperty,
    controls::validate_control_value,
    telemetry::{DeviceTelemetry, SENSOR_FIELD_MAPPINGS},
};

const DEFAULT_TOPIC_PREFIX: &str = "pecron";
/// Default stale-data window used before a device becomes unavailable in HA.
pub const DEFAULT_HA_STALE_AFTER: Duration = Duration::from_secs(600);
const DEFAULT_HA_MQTT_RETRY_INTERVAL: Duration = Duration::from_secs(60);
const QOS: u8 = 1;
const PACK_COUNT: usize = 4;

const KNOWN_DISCOVERY_ENTITIES: &[(&str, &str)] = &[
    ("sensor", "battery"),
    ("sensor", "host_battery"),
    ("sensor", "voltage"),
    ("sensor", "temperature"),
    ("sensor", "current"),
    ("sensor", "ac_charging_power"),
    ("sensor", "total_input"),
    ("sensor", "total_output"),
    ("sensor", "ac_input"),
    ("sensor", "dc_input"),
    ("sensor", "remaining_time"),
    ("sensor", "remaining_charging_time"),
    ("sensor", "battery_temp"),
    ("sensor", "charging_plate_temp"),
    ("sensor", "inverter_temp"),
    ("sensor", "ac_output"),
    ("sensor", "ac_output_voltage"),
    ("sensor", "ac_output_hz"),
    ("sensor", "ac_output_pf"),
    ("sensor", "dc_output"),
    ("sensor", "ac_input_energy"),
    ("sensor", "ac_output_energy"),
    ("sensor", "dc_output_energy"),
    ("sensor", "total_energy"),
    ("sensor", "ups_charge_threshold"),
    ("sensor", "device_status"),
    ("sensor", "standby_timeout"),
    ("sensor", "screen_brightness"),
    ("sensor", "ac_voltage_setting"),
    ("sensor", "ac_frequency_setting"),
    ("sensor", "auto_off_timer"),
    ("sensor", "charging_limit_voltage"),
    ("sensor", "discharge_limit_voltage"),
    ("sensor", "charging_current_limit"),
    ("sensor", "discharge_current_limit"),
    ("sensor", "battery_heating"),
    ("sensor", "fault_alarm"),
    ("sensor", "dc5521_input_voltage"),
    ("sensor", "dc5521_input_current"),
    ("sensor", "dc5521_input_power"),
    ("sensor", "gx16mf1_input_voltage"),
    ("sensor", "gx16mf1_input_current"),
    ("sensor", "gx16mf1_input_power"),
    ("sensor", "gx16mf2_input_voltage"),
    ("sensor", "gx16mf2_input_current"),
    ("sensor", "gx16mf2_input_power"),
    ("binary_sensor", "expansion_pack"),
    ("binary_sensor", "bypass"),
    ("binary_sensor", "beep"),
    // UPS can switch between read-only and writable TSL catalogs.
    ("binary_sensor", "ups"),
    ("switch", "ac"),
    ("switch", "dc"),
    ("switch", "ups"),
    ("switch", "eco_mode"),
    ("switch", "touch_lock"),
    ("switch", "bypass"),
    ("switch", "auto_dim"),
    ("switch", "beep"),
    ("select", "ac_charging_power"),
    ("select", "ups_charge_threshold"),
    ("sensor", "pack_0_battery"),
    ("sensor", "pack_0_voltage"),
    ("sensor", "pack_0_current"),
    ("sensor", "pack_0_temp"),
    ("sensor", "pack_0_status"),
    ("sensor", "pack_1_battery"),
    ("sensor", "pack_1_voltage"),
    ("sensor", "pack_1_current"),
    ("sensor", "pack_1_temp"),
    ("sensor", "pack_1_status"),
    ("sensor", "pack_2_battery"),
    ("sensor", "pack_2_voltage"),
    ("sensor", "pack_2_current"),
    ("sensor", "pack_2_temp"),
    ("sensor", "pack_2_status"),
    ("sensor", "pack_3_battery"),
    ("sensor", "pack_3_voltage"),
    ("sensor", "pack_3_current"),
    ("sensor", "pack_3_temp"),
    ("sensor", "pack_3_status"),
];

/// One MQTT message emitted by the Home Assistant bridge.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HaMqttMessage {
    /// Fully qualified MQTT topic.
    pub topic: String,
    /// UTF-8 JSON/text payload. An empty retained payload deletes a discovery item.
    pub payload: String,
    /// MQTT QoS (the bridge uses QoS 1).
    pub qos: u8,
    /// Retain state and discovery messages for Home Assistant reconnects.
    pub retain: bool,
}

/// Application-provided MQTT publishing boundary.
///
/// Implementations should return only after accepting the message into the
/// local broker client's bounded outbound queue. They must not log payloads.
#[async_trait]
pub trait HaMqttPublisher: Send + Sync {
    /// Publish a Home Assistant discovery, state or availability message.
    async fn publish(&self, message: HaMqttMessage) -> Result<()>;

    /// Publish a message and wait for broker delivery confirmation.
    ///
    /// The default fails explicitly because queue acceptance is not a broker
    /// PUBACK. Publishers used with initial discovery cleanup must override
    /// this method with their protocol's confirmation mechanism.
    async fn publish_confirmed(&self, _message: HaMqttMessage) -> Result<()> {
        Err(PecronError::Transport(
            "Home Assistant MQTT publisher does not support broker-confirmed publishes".into(),
        ))
    }
}

/// MQTT topic, discovery and retained-message behavior.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HomeAssistantMqttConfig {
    /// Home Assistant MQTT discovery prefix (`homeassistant` by default).
    pub discovery_prefix: String,
    /// Namespace for device state and command topics (`pecron` by default).
    pub topic_prefix: String,
    /// Clear this bridge's current retained configs before discovery on its first publish.
    pub clear_discovery_on_connect: bool,
    /// Time without a fresh reading before device availability becomes offline.
    pub stale_after: Duration,
    /// Initial MQTT retry interval and maximum established-session backoff.
    pub retry_interval: Duration,
    /// Publish and persist derived AC input, AC output and DC output energy.
    pub energy_sensors: bool,
    /// Optional energy counter state path; `PECRON_ENERGY_STATE_PATH` overrides it.
    pub energy_state_path: Option<PathBuf>,
    /// Maximum time between valid power samples that the integrator bridges.
    pub energy_max_gap: Duration,
}

impl Default for HomeAssistantMqttConfig {
    fn default() -> Self {
        Self {
            discovery_prefix: "homeassistant".into(),
            topic_prefix: DEFAULT_TOPIC_PREFIX.into(),
            clear_discovery_on_connect: true,
            stale_after: DEFAULT_HA_STALE_AFTER,
            retry_interval: DEFAULT_HA_MQTT_RETRY_INTERVAL,
            energy_sensors: false,
            energy_state_path: None,
            energy_max_gap: DEFAULT_ENERGY_MAX_GAP,
        }
    }
}

impl HomeAssistantMqttConfig {
    /// Validate MQTT single-level topic prefixes.
    pub fn validate(&self) -> Result<()> {
        for prefix in [&self.discovery_prefix, &self.topic_prefix] {
            if prefix.trim().is_empty()
                || prefix.starts_with('/')
                || prefix.ends_with('/')
                || prefix.contains(['+', '#', '\0'])
            {
                return Err(PecronError::InvalidInput(
                    "Home Assistant MQTT prefixes must be nonempty topic segments without wildcards".into(),
                ));
            }
        }
        if self.energy_sensors && self.energy_max_gap.is_zero() {
            return Err(PecronError::InvalidInput(
                "energy_max_gap_seconds must be positive and finite".into(),
            ));
        }
        if self.stale_after.is_zero() {
            return Err(PecronError::InvalidInput(
                "Home Assistant stale_after must be positive".into(),
            ));
        }
        if self.retry_interval.is_zero() {
            return Err(PecronError::InvalidInput(
                "Home Assistant MQTT retry_interval must be positive".into(),
            ));
        }
        if self.energy_sensors
            && self
                .energy_state_path
                .as_ref()
                .is_some_and(|path| path.as_os_str().is_empty())
        {
            return Err(PecronError::InvalidInput(
                "energy_state_path cannot be empty when energy sensors are enabled".into(),
            ));
        }
        Ok(())
    }

    /// Map the application's persisted Home Assistant settings to the
    /// discovery policy. Broker connection and credentials remain owned by
    /// the caller's MQTT client adapter.
    pub fn from_app_config(config: &crate::config::HomeAssistantConfig) -> Result<Self> {
        let stale_after = config
            .stale_after_seconds
            .map(Duration::try_from_secs_f64)
            .transpose()
            .map_err(|_| {
                PecronError::InvalidInput(
                    "home_assistant.stale_after_seconds must be positive and finite".into(),
                )
            })?
            .unwrap_or(DEFAULT_HA_STALE_AFTER);
        let energy_max_gap = if config.energy_sensors {
            config
                .energy_max_gap_seconds
                .map(Duration::try_from_secs_f64)
                .transpose()
                .map_err(|_| {
                    PecronError::InvalidInput(
                        "energy_max_gap_seconds must be positive and finite".into(),
                    )
                })?
                .unwrap_or(DEFAULT_ENERGY_MAX_GAP)
        } else {
            DEFAULT_ENERGY_MAX_GAP
        };
        let mapped = Self {
            discovery_prefix: config
                .discovery_prefix
                .clone()
                .unwrap_or_else(|| "homeassistant".into()),
            clear_discovery_on_connect: config.clear_discovery_on_startup.unwrap_or(true),
            stale_after,
            retry_interval: config
                .retry_interval
                .map(|seconds| Duration::from_secs(u64::from(seconds)))
                .unwrap_or(DEFAULT_HA_MQTT_RETRY_INTERVAL),
            energy_sensors: config.energy_sensors,
            energy_state_path: config.energy_state_path.clone(),
            energy_max_gap,
            ..Self::default()
        };
        mapped.validate()?;
        Ok(mapped)
    }

    /// Retained bridge-level availability topic used for Home Assistant entity gating.
    pub fn bridge_availability_topic(&self) -> String {
        format!("{}/bridge/availability", self.topic_prefix)
    }
}

/// A validated HA command to hand to the application's control router.
#[derive(Debug, Clone, PartialEq)]
pub struct HaControlCommand {
    /// Exact selected Pecron device.
    pub device: Device,
    /// Writable TSL property code.
    pub property_code: String,
    /// Parsed value; still subject to the router's normal TSL validation.
    pub value: PropertyValue,
}

#[derive(Debug, Clone, PartialEq)]
struct SelectOption {
    label: String,
    value: PropertyValue,
}

#[derive(Debug, Clone)]
struct CommandBinding {
    property_code: String,
    is_bool: bool,
    options: Vec<SelectOption>,
}

#[derive(Debug, Clone)]
struct DeviceRecord {
    device: Device,
    tsl: Vec<TslProperty>,
    config_topics: BTreeSet<String>,
    command_bindings: HashMap<String, CommandBinding>,
    deferred_ports: BTreeSet<String>,
    published_deferred_ports: BTreeSet<String>,
    deferred_packs: BTreeSet<usize>,
    published_deferred_packs: BTreeSet<usize>,
    discovery_pending: bool,
}

/// Library-first Home Assistant MQTT integration.
///
/// `P` is normally a small adapter around the embedding application's local
/// MQTT client. The bridge owns no network connection, credentials, or runtime.
pub struct HomeAssistantBridge<P: HaMqttPublisher> {
    publisher: Arc<P>,
    config: HomeAssistantMqttConfig,
    devices: HashMap<String, DeviceRecord>,
    discovery_cleared_devices: BTreeSet<String>,
    initial_discovery_tombstones: HashMap<String, BTreeSet<String>>,
    state_cache: HashMap<String, Map<String, Value>>,
    state_replay_pending: BTreeSet<String>,
    mqtt_gap_generations: HashMap<String, u64>,
    cloud_route_floors: HashMap<String, (u64, bool)>,
    energy: Option<EnergyIntegrator>,
    availability_clock: Arc<dyn EnergyClock>,
    started_at: Duration,
    last_seen: HashMap<String, Duration>,
    device_online: HashMap<String, bool>,
    broker_connected: bool,
    bridge_online_published: bool,
    connection_replay_pending: bool,
}

impl<P: HaMqttPublisher> HomeAssistantBridge<P> {
    /// Create a bridge around an application-owned publisher.
    pub fn new(publisher: Arc<P>, config: HomeAssistantMqttConfig) -> Result<Self> {
        Self::build(publisher, config, None)
    }

    /// Create a bridge with an injected monotonic energy clock.
    ///
    /// This is useful for deterministic sampling tests and embeddings that
    /// already provide a shared monotonic clock. Energy persistence remains
    /// opt-in through [`HomeAssistantMqttConfig::energy_sensors`].
    pub fn new_with_energy_clock(
        publisher: Arc<P>,
        config: HomeAssistantMqttConfig,
        clock: Arc<dyn EnergyClock>,
    ) -> Result<Self> {
        Self::build(publisher, config, Some(clock))
    }

    fn build(
        publisher: Arc<P>,
        config: HomeAssistantMqttConfig,
        clock: Option<Arc<dyn EnergyClock>>,
    ) -> Result<Self> {
        config.validate()?;
        let availability_clock = clock
            .clone()
            .unwrap_or_else(crate::energy::system_energy_clock);
        let started_at = availability_clock.now();
        let energy = if config.energy_sensors {
            let integrator = if let Some(clock) = clock {
                EnergyIntegrator::with_clock(
                    config.energy_state_path.clone(),
                    config.energy_max_gap,
                    clock,
                )?
            } else {
                EnergyIntegrator::new(config.energy_state_path.clone(), config.energy_max_gap)?
            };
            Some(integrator)
        } else {
            None
        };
        Ok(Self {
            publisher,
            config,
            devices: HashMap::new(),
            discovery_cleared_devices: BTreeSet::new(),
            initial_discovery_tombstones: HashMap::new(),
            state_cache: HashMap::new(),
            state_replay_pending: BTreeSet::new(),
            mqtt_gap_generations: HashMap::new(),
            cloud_route_floors: HashMap::new(),
            energy,
            availability_clock,
            started_at,
            last_seen: HashMap::new(),
            device_online: HashMap::new(),
            broker_connected: false,
            bridge_online_published: false,
            connection_replay_pending: false,
        })
    }

    /// Register discovery metadata before the MQTT connection starts. The
    /// first connected replay publishes it and performs retained cleanup.
    pub fn register_device(&mut self, device: &Device, tsl: &[TslProperty]) -> Result<()> {
        self.prepare_discovery(device, tsl).map(|_| ())
    }

    /// Invalidate state learned on a former cloud binding. Keep the existing
    /// entity IDs and owned topics so discovery can withdraw old dynamic
    /// entities and publish the replacement catalog.
    pub fn invalidate_cloud_route(&mut self, device_key: &str, floor: u64) {
        self.cloud_route_floors
            .insert(device_key.to_owned(), (floor, false));
        self.state_cache.insert(device_key.to_owned(), Map::new());
        self.state_replay_pending.insert(device_key.to_owned());
        self.last_seen.remove(device_key);
        if let Some(energy) = self.energy.as_mut() {
            energy.forget_sampling_baseline(device_key);
        }
        if let Some(record) = self.devices.get_mut(device_key) {
            record.deferred_ports.clear();
            record.published_deferred_ports.clear();
            record.deferred_packs.clear();
            record.published_deferred_packs.clear();
        }
    }

    /// Publish a device's discovery entities. Repeated calls are idempotent;
    /// removed entities are deleted only from this bridge's exact owned topics.
    pub async fn publish_discovery(&mut self, device: &Device, tsl: &[TslProperty]) -> Result<()> {
        let key = device.device_key.clone();
        let previously_published_packs = self
            .devices
            .get(&key)
            .map(|record| record.published_deferred_packs.clone())
            .unwrap_or_default();
        let (old_topics, new_topics, specs) = self.prepare_discovery(device, tsl)?;
        // The initial retained cleanup is a bridge-wide barrier, including
        // calls made directly by library embedders rather than the managed
        // add-on connection-replay path.
        self.clear_initial_discovery_barrier().await?;

        // Consume these acknowledgements for this pass only. A later replay
        // sweeps stale topics again, even if the earlier replay was interrupted.
        let initial_tombstones = self.initial_discovery_tombstones.remove(&key);
        let known_topics = self.known_discovery_topics(device);
        let stale_topics = old_topics
            .union(&known_topics)
            .filter(|topic| !new_topics.contains(*topic));
        for stale in stale_topics {
            if initial_tombstones
                .as_ref()
                .is_some_and(|topics| topics.contains(stale))
            {
                continue;
            }
            self.publish(stale, "", true).await?;
        }
        if let Some(record) = self.devices.get_mut(&key) {
            record.config_topics = new_topics;
        }

        for spec in specs {
            self.publish_entity_config(device, &spec).await?;
        }
        let newly_published_packs = self
            .devices
            .get(&key)
            .map(|record| {
                record
                    .deferred_packs
                    .difference(&previously_published_packs)
                    .copied()
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        if let Some(record) = self.devices.get_mut(&key) {
            record.published_deferred_ports = record.deferred_ports.clone();
            record.published_deferred_packs = record.deferred_packs.clone();
            record.discovery_pending = false;
        }
        for index in newly_published_packs {
            log::info!(
                target: "pecron",
                "Registered HA discovery for expansion pack slot {index} on {}",
                device.device_key
            );
        }
        Ok(())
    }

    async fn clear_initial_discovery(
        &mut self,
        device: &Device,
        old_topics: &BTreeSet<String>,
    ) -> Result<()> {
        let key = device.device_key.clone();
        if !self.config.clear_discovery_on_connect || self.discovery_cleared_devices.contains(&key)
        {
            return Ok(());
        }
        // Clear only this integration's known entity IDs for this exact
        // device. This also removes stale retained configs after process
        // restarts, when the previous in-memory topic registry is gone.
        let mut cleanup = old_topics.clone();
        cleanup.extend(self.known_discovery_topics(device));
        for topic in &cleanup {
            self.publish_confirmed(topic, "", true).await?;
        }
        // A failed or interrupted QoS 1 publish leaves the flag unset. Once
        // every tombstone is acknowledged, reconnect can replay active configs
        // without deleting them again.
        self.initial_discovery_tombstones
            .insert(key.clone(), cleanup);
        self.discovery_cleared_devices.insert(key);
        Ok(())
    }

    async fn clear_initial_discovery_barrier(&mut self) -> Result<()> {
        if !self.config.clear_discovery_on_connect {
            return Ok(());
        }
        let records: Vec<_> = self.devices.values().cloned().collect();
        for record in records {
            let key = record.device.device_key.clone();
            if self.discovery_cleared_devices.contains(&key) {
                continue;
            }
            let (old_topics, new_topics, _) =
                self.prepare_discovery(&record.device, &record.tsl)?;
            self.clear_initial_discovery(&record.device, &old_topics)
                .await?;
            if let Some(current) = self.devices.get_mut(&key) {
                current.config_topics = new_topics;
            }
        }
        Ok(())
    }

    /// Whether any registered device still needs its initial retained-config
    /// cleanup to be acknowledged before connection replay can proceed.
    pub fn initial_discovery_cleanup_pending(&self) -> bool {
        self.config.clear_discovery_on_connect
            && self
                .devices
                .keys()
                .any(|key| !self.discovery_cleared_devices.contains(key))
    }

    fn ensure_initial_discovery_cleanup_complete(&self) -> Result<()> {
        if self.initial_discovery_cleanup_pending() {
            return Err(PecronError::Transport(
                "Home Assistant discovery cleanup is awaiting broker confirmation".into(),
            ));
        }
        Ok(())
    }

    fn prepare_discovery(
        &mut self,
        device: &Device,
        tsl: &[TslProperty],
    ) -> Result<(BTreeSet<String>, BTreeSet<String>, Vec<EntitySpec>)> {
        validate_device_identity(device)?;
        let key = device.device_key.clone();
        if let Some(existing) = self.devices.get(&key) {
            if existing.device.product_key != device.product_key {
                return Err(PecronError::InvalidInput(
                    "a Home Assistant device key cannot be rebound to another Pecron product"
                        .into(),
                ));
            }
        }

        let old_topics = self
            .devices
            .get(&key)
            .map(|record| record.config_topics.clone())
            .unwrap_or_default();
        let mut specs = entity_specs(device, tsl, self.config.energy_sensors);
        if let Some(previous) = self.devices.get(&key) {
            for port in &previous.deferred_ports {
                specs.extend(port_entity_specs(port));
            }
            for index in &previous.deferred_packs {
                specs.extend(pack_entity_specs(*index));
            }
        }
        let new_topics: BTreeSet<_> = specs
            .iter()
            .map(|spec| self.discovery_topic(device, &spec.component, &spec.key))
            .collect();

        let mut owned_topics = old_topics.clone();
        owned_topics.extend(new_topics.iter().cloned());
        let mut record = DeviceRecord {
            device: device.clone(),
            tsl: tsl.to_vec(),
            config_topics: owned_topics,
            command_bindings: HashMap::new(),
            deferred_ports: self
                .devices
                .get(&key)
                .map(|old| old.deferred_ports.clone())
                .unwrap_or_default(),
            // Discovery is republished by this call, so every observed dynamic
            // port must be replayed until its full config set succeeds.
            published_deferred_ports: BTreeSet::new(),
            deferred_packs: self
                .devices
                .get(&key)
                .map(|old| old.deferred_packs.clone())
                .unwrap_or_default(),
            // Discovery is republished by this call, so treat every deferred
            // slot as pending until all of its retained configs are accepted.
            published_deferred_packs: BTreeSet::new(),
            discovery_pending: true,
        };
        for spec in &specs {
            if let Some(binding) = &spec.command_binding {
                let command_topic = self.command_topic(device, &spec.command_key);
                record
                    .command_bindings
                    .insert(command_topic, binding.clone());
            }
        }
        // Persist ownership and pending pack state before cleanup tombstones
        // or config publishes can fail. A later status/reconnect can retry.
        self.devices.insert(key.clone(), record);
        Ok((old_topics, new_topics, specs))
    }

    /// Re-publish all registered discovery and cached state after MQTT reconnect.
    pub async fn on_connected(&mut self) -> Result<()> {
        let mut first_error = self.publish_connection_discovery().await.err();
        if let Err(error) = self.on_connected_after_discovery().await {
            first_error.get_or_insert(error);
        }
        first_error.map_or(Ok(()), Err)
    }

    /// Defer broker state and availability until connection discovery and
    /// command subscriptions have completed. Managed hosts should call this
    /// before starting their monitor when the MQTT client may connect later.
    pub fn begin_connection_replay(&mut self) {
        self.broker_connected = false;
        self.bridge_online_published = false;
        self.connection_replay_pending = true;
        self.device_online.clear();
        self.state_replay_pending
            .extend(self.state_cache.keys().cloned());
    }

    /// Mark the broker connection active and publish discovery before the host
    /// subscribes to command topics. Hosts that need upstream connection order
    /// can call this, subscribe, then call [`Self::on_connected_after_discovery`].
    pub async fn publish_connection_discovery(&mut self) -> Result<()> {
        self.begin_connection_replay();
        self.clear_initial_discovery_barrier().await?;
        let records: Vec<_> = self.devices.values().cloned().collect();
        let mut first_error = None;
        for record in records {
            if let Err(error) = self.publish_discovery(&record.device, &record.tsl).await {
                first_error.get_or_insert(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    /// Publish the retained bridge-online state and replay cached/device state
    /// after the host has established command subscriptions.
    pub async fn on_connected_after_discovery(&mut self) -> Result<()> {
        self.on_connected_after_discovery_inner(true).await
    }

    /// Publish bridge and device availability after command subscriptions,
    /// while keeping cached state deferred until a host has subscribed to
    /// state topics and merged any retained broker state.
    pub async fn on_connected_after_discovery_deferred_state(&mut self) -> Result<()> {
        self.on_connected_after_discovery_inner(false).await
    }

    async fn on_connected_after_discovery_inner(&mut self, replay_state: bool) -> Result<()> {
        if self.initial_discovery_cleanup_pending() {
            return Err(PecronError::Transport(
                "Home Assistant discovery cleanup is awaiting broker confirmation".into(),
            ));
        }
        self.broker_connected = true;
        let records: Vec<_> = self.devices.values().cloned().collect();
        let mut first_error = None;
        if let Err(error) = self.retry_pending_dynamic_discovery().await {
            first_error.get_or_insert(error);
        }
        if let Err(error) = self.publish_bridge_online().await {
            first_error.get_or_insert(error);
        }
        if replay_state {
            self.state_replay_pending.extend(
                records
                    .iter()
                    .filter(|record| self.state_cache.contains_key(&record.device.device_key))
                    .map(|record| record.device.device_key.clone()),
            );
            if let Err(error) = self.publish_pending_states().await {
                first_error.get_or_insert(error);
            }
        }
        let stale_devices: BTreeSet<_> = self
            .stale_devices(self.availability_clock.now())
            .into_iter()
            .collect();
        let mut availability: Vec<_> = self
            .devices
            .iter()
            .filter_map(|(device_key, record)| {
                let online = if stale_devices.contains(device_key) {
                    Some(false)
                } else if self.last_seen.contains_key(device_key) {
                    Some(true)
                } else {
                    self.device_online.get(device_key).copied()
                }?;
                Some((record.device.clone(), online))
            })
            .collect();
        availability.sort_by(|(left, _), (right, _)| left.device_key.cmp(&right.device_key));
        for (device, online) in availability {
            match self
                .publish(
                    &self.availability_topic(&device),
                    if online { "online" } else { "offline" },
                    true,
                )
                .await
            {
                Ok(()) => {
                    self.device_online.insert(device.device_key.clone(), online);
                }
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }
        if replay_state {
            self.connection_replay_pending = false;
        }
        first_error.map_or(Ok(()), Err)
    }

    /// Publish the latest state cache after the host's retained-state window
    /// completes. State updates and retained fields that arrived during the
    /// window are included in the replay.
    pub async fn replay_cached_state_after_retained_seed(&mut self) -> Result<()> {
        if self.initial_discovery_cleanup_pending() {
            return Err(PecronError::Transport(
                "Home Assistant retained cleanup is awaiting broker confirmation".into(),
            ));
        }
        self.state_replay_pending.extend(
            self.devices
                .iter()
                .filter(|(device_key, _)| self.state_cache.contains_key(*device_key))
                .map(|(device_key, _)| device_key.clone()),
        );
        let result = self.publish_pending_states().await;
        self.connection_replay_pending = false;
        result
    }

    /// If a retained state arrives after the host's bounded first replay, send
    /// the newly merged cache so the broker's retained value is corrected.
    /// While connection replay is still waiting, the normal replay task will
    /// include the merged cache and this method leaves it alone.
    pub async fn replay_late_retained_state(&mut self, device_key: &str) -> Result<bool> {
        if self.connection_replay_pending
            || self.initial_discovery_cleanup_pending()
            || !self.devices.contains_key(device_key)
            || !self.state_cache.contains_key(device_key)
        {
            return Ok(false);
        }
        self.state_replay_pending.insert(device_key.to_owned());
        self.publish_pending_states().await?;
        Ok(true)
    }

    /// Record broker loss so a later accepted connection replays availability.
    pub fn on_disconnected(&mut self) {
        self.begin_connection_replay();
    }

    /// Publish one device's latest monitor result and honest availability.
    pub async fn publish_status(&mut self, device: &Device, status: &DeviceStatus) -> Result<()> {
        validate_device_identity(device)?;
        if status.device_key != device.device_key {
            return Err(PecronError::InvalidInput(
                "monitor status device key does not match the selected Pecron device".into(),
            ));
        }
        let needs_discovery = self
            .devices
            .get(&device.device_key)
            .is_none_or(|record| record.discovery_pending);
        self.remember_observed_packs(device, status)?;
        let discovery_tsl = self
            .devices
            .get(&device.device_key)
            .map(|record| record.tsl.clone())
            .unwrap_or_default();
        let mut first_error = None;
        // A managed connection is already replaying discovery. Accept
        // observations now without starting a competing publication pass.
        let replaying_discovery = self.connection_replay_pending && !self.broker_connected;
        if needs_discovery && !replaying_discovery {
            if let Err(error) = self.publish_discovery(device, &discovery_tsl).await {
                first_error.get_or_insert(error);
            }
        }

        let key = device.device_key.clone();
        let mut state = self.state_cache.get(&key).cloned().unwrap_or_default();
        let new_gap_generation = status.mqtt_gap_generation.is_some_and(|generation| {
            self.mqtt_gap_generations.get(&key).copied() != Some(generation)
        });
        if let Some(generation) = status.mqtt_gap_generation {
            self.mqtt_gap_generations.insert(key.clone(), generation);
        }
        let resynchronized = new_gap_generation
            || (status.mqtt_gap_generation.is_none()
                && (status.mqtt_resync.is_some() || status.mqtt_ingress_resync.is_some()));
        if resynchronized {
            invalidate_resynchronized_state(&mut state);
        }
        if let Some(telemetry) = &status.telemetry {
            update_state_cache(&mut state, telemetry, status);
        } else {
            state.insert("soc_percent".into(), Value::Null);
            state.insert("host_percent".into(), Value::Null);
        }
        let energy_error = self.energy.as_mut().and_then(|energy| {
            update_energy_from_status(energy, &key, status, &mut state, resynchronized).err()
        });
        state.insert("quality".into(), json!(format_quality(status.quality)));
        state.insert(
            "source".into(),
            status
                .source
                .map(|source| json!(format!("{source:?}").to_ascii_uppercase()))
                .unwrap_or(Value::Null),
        );
        state.insert(
            "observed_age_seconds".into(),
            status
                .observed_age_seconds
                .map_or(Value::Null, |age| json!(age)),
        );
        let payload = serde_json::to_string(&state)?;
        // Retain the newest local view even if the broker rejects the publish;
        // the next connection can replay this state.
        self.state_cache.insert(key.clone(), state.clone());
        if self.connection_replay_pending {
            self.state_replay_pending.insert(key.clone());
        }
        let has_fresh_observation = status
            .fresh_observations
            .as_ref()
            .is_none_or(|observations| {
                observations
                    .iter()
                    .any(|observation| !observation.alert_only)
            });
        let available = has_fresh_observation
            && status.telemetry.is_some()
            && matches!(
                status.quality,
                MonitorQuality::Telemetry | MonitorQuality::Partial
            );
        if available {
            self.last_seen
                .insert(key.clone(), self.availability_clock.now());
        }
        if let Some(telemetry) = &status.telemetry {
            self.remember_observed_ports(device, telemetry);
            if !replaying_discovery {
                if let Err(error) = self.publish_pending_deferred_ports(device).await {
                    first_error.get_or_insert(error);
                }
                if let Err(error) = self.publish_deferred_packs(device).await {
                    first_error.get_or_insert(error);
                }
            }
        }
        if self.initial_discovery_cleanup_pending() {
            self.state_replay_pending.insert(key.clone());
            if self.connection_replay_pending {
                // Managed hosts continue collecting the latest local snapshot
                // while a broker confirms cleanup. They replay it after the
                // connection barrier opens.
                return energy_error.map_or(Ok(()), Err);
            }
            return Err(first_error.unwrap_or_else(|| {
                PecronError::Transport(
                    "Home Assistant discovery cleanup is awaiting broker confirmation".into(),
                )
            }));
        }
        // A coordinator may return its accumulated cached telemetry with no
        // new packet in this polling window. Only a fresh source observation
        // may advance the Home Assistant last-seen clock. `None` preserves
        // compatibility for direct library callers that construct statuses
        // without packet provenance.
        if available && !self.connection_replay_pending {
            if let Err(error) = self.set_device_online(device, true).await {
                first_error.get_or_insert(error);
            }
        }
        if !self.connection_replay_pending {
            match self
                .publish(&self.state_topic(device), &payload, true)
                .await
            {
                Ok(()) => {
                    self.state_replay_pending.remove(&key);
                }
                Err(error) => {
                    self.state_replay_pending.insert(key.clone());
                    first_error.get_or_insert(error);
                }
            }
            if let Err(error) = self.check_availability().await {
                first_error.get_or_insert(error);
            }
        }
        if let Some(error) = energy_error {
            first_error.get_or_insert(error);
        }
        first_error.map_or(Ok(()), Err)
    }

    /// Publish every status in a monitor snapshot, continuing after an
    /// individual device failure and returning the first error afterward.
    pub async fn publish_snapshot(
        &mut self,
        snapshot: &MonitorSnapshot,
        devices: &[Device],
    ) -> Result<()> {
        let mut first_error = None;
        for status in &snapshot.devices {
            if let Some((floor, observed)) = self.cloud_route_floors.get_mut(&status.device_key) {
                if snapshot
                    .arrival_id_cutoff
                    .is_some_and(|cutoff| cutoff <= *floor)
                {
                    continue;
                }
                let observations = status.fresh_observations.as_deref().unwrap_or_default();
                if observations
                    .iter()
                    .any(|observation| observation.arrival_id <= *floor)
                {
                    continue;
                }
                if observations
                    .iter()
                    .any(|observation| !observation.alert_only)
                {
                    *observed = true;
                }
                if !*observed && status.telemetry.is_some() {
                    continue;
                }
            }
            let Some(device) = devices
                .iter()
                .find(|device| device.device_key == status.device_key)
            else {
                first_error.get_or_insert_with(|| {
                    PecronError::InvalidInput(format!(
                        "monitor snapshot contains unbound device {}",
                        status.device_key
                    ))
                });
                continue;
            };
            if let Err(error) = self.publish_status(device, status).await {
                first_error.get_or_insert(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    /// Mark a device unavailable on explicit monitor shutdown or removal.
    pub async fn mark_offline(&self, device: &Device) -> Result<()> {
        validate_device_identity(device)?;
        self.ensure_initial_discovery_cleanup_complete()?;
        self.publish(&self.availability_topic(device), "offline", true)
            .await
    }

    /// Mark the bridge itself unavailable before a graceful MQTT disconnect.
    /// The broker Last Will covers abrupt client loss.
    pub async fn mark_bridge_offline(&self) -> Result<()> {
        self.ensure_initial_discovery_cleanup_complete()?;
        self.publish_confirmed(&self.config.bridge_availability_topic(), "offline", true)
            .await
    }

    /// Check the configured stale-data window and publish offline transitions.
    /// Hosts with their own main loop should call this periodically; the add-on
    /// runs the check once per second while its MQTT event loop is active.
    pub async fn check_availability(&mut self) -> Result<()> {
        // Status updates continue to refresh the local cache while the host is
        // replaying connection state and waiting for retained-state deliveries.
        // The add-on releases this gate after retained delivery or its bounded
        // no-retained timeout, so a missing/rejected SUBACK cannot stall it.
        if self.connection_replay_pending {
            return Ok(());
        }
        self.ensure_initial_discovery_cleanup_complete()?;
        let mut first_error = None;
        if self.broker_connected && !self.bridge_online_published {
            if let Err(error) = self.publish_bridge_online().await {
                first_error.get_or_insert(error);
            }
        }
        if let Err(error) = self.publish_pending_states().await {
            first_error.get_or_insert(error);
        }
        if let Err(error) = self.retry_pending_dynamic_discovery().await {
            first_error.get_or_insert(error);
        }
        let stale_devices: BTreeSet<_> = self
            .stale_devices(self.availability_clock.now())
            .into_iter()
            .collect();
        let mut desired: Vec<_> = self
            .devices
            .iter()
            .filter_map(|(device_key, record)| {
                let online = if stale_devices.contains(device_key) {
                    Some(false)
                } else if self.last_seen.contains_key(device_key) {
                    Some(true)
                } else {
                    None
                }?;
                Some((record.device.clone(), online))
            })
            .collect();
        desired.sort_by(|(left, _), (right, _)| left.device_key.cmp(&right.device_key));
        for (device, online) in desired {
            if let Err(error) = self.set_device_online(&device, online).await {
                first_error.get_or_insert(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    async fn publish_pending_states(&mut self) -> Result<()> {
        self.ensure_initial_discovery_cleanup_complete()?;
        let pending = self
            .state_replay_pending
            .iter()
            .cloned()
            .collect::<Vec<_>>();
        let mut first_error = None;
        for device_key in pending {
            let Some(record) = self.devices.get(&device_key) else {
                self.state_replay_pending.remove(&device_key);
                continue;
            };
            let Some(state) = self.state_cache.get(&device_key) else {
                self.state_replay_pending.remove(&device_key);
                continue;
            };
            let payload = serde_json::to_string(state)?;
            let topic = self.state_topic(&record.device);
            match self.publish(&topic, &payload, true).await {
                Ok(()) => {
                    self.state_replay_pending.remove(&device_key);
                }
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    async fn publish_bridge_online(&mut self) -> Result<()> {
        self.publish(&self.config.bridge_availability_topic(), "online", true)
            .await?;
        self.bridge_online_published = true;
        Ok(())
    }

    fn stale_devices(&self, now: Duration) -> Vec<String> {
        let device_keys: Vec<_> = self.devices.keys().cloned().collect();
        device_keys
            .into_iter()
            .filter(|device_key| {
                if self
                    .cloud_route_floors
                    .get(device_key)
                    .is_some_and(|(_, observed)| !observed)
                {
                    return true;
                }
                let last_seen = self
                    .last_seen
                    .get(device_key)
                    .copied()
                    .unwrap_or(self.started_at);
                now.saturating_sub(last_seen) > self.config.stale_after
            })
            .collect()
    }

    async fn set_device_online(&mut self, device: &Device, online: bool) -> Result<()> {
        if self.device_online.get(&device.device_key) == Some(&online) {
            return Ok(());
        }
        self.publish(
            &self.availability_topic(device),
            if online { "online" } else { "offline" },
            true,
        )
        .await?;
        self.device_online.insert(device.device_key.clone(), online);
        Ok(())
    }

    /// Delete only discovery/state retained messages registered for this exact
    /// device by this bridge, and clear its availability record.
    pub async fn remove_device(&mut self, device: &Device) -> Result<()> {
        validate_device_identity(device)?;
        let Some(record) = self.devices.remove(&device.device_key) else {
            return Ok(());
        };
        if record.device.product_key != device.product_key {
            self.devices.insert(device.device_key.clone(), record);
            return Err(PecronError::InvalidInput(
                "cannot remove a Home Assistant device using a mismatched product identity".into(),
            ));
        }
        let mut topics: Vec<_> = record.config_topics.iter().cloned().collect();
        topics.push(self.state_topic(device));
        topics.push(self.availability_topic(device));
        for topic in topics {
            if let Err(error) = self.publish(&topic, "", true).await {
                self.devices.insert(device.device_key.clone(), record);
                return Err(error);
            }
        }
        self.state_cache.remove(&device.device_key);
        self.cloud_route_floors.remove(&device.device_key);
        self.initial_discovery_tombstones.remove(&device.device_key);
        self.state_replay_pending.remove(&device.device_key);
        self.last_seen.remove(&device.device_key);
        self.device_online.remove(&device.device_key);
        Ok(())
    }

    /// Decode an incoming HA command only if its exact topic belongs to a
    /// currently discovered, TSL-writable entity for this device.
    pub fn parse_command(&self, topic: &str, payload: &str) -> Result<HaControlCommand> {
        let (device, binding) = self
            .devices
            .values()
            .find_map(|record| {
                record
                    .command_bindings
                    .get(topic)
                    .map(|binding| (&record.device, binding))
            })
            .ok_or_else(|| {
                PecronError::InvalidInput("unknown Home Assistant command topic".into())
            })?;
        let property = self.devices[&device.device_key]
            .tsl
            .iter()
            .find(|property| property.code == binding.property_code)
            .ok_or_else(|| PecronError::InvalidInput("command TSL property disappeared".into()))?;
        let value = if binding.is_bool {
            match payload.trim().to_ascii_uppercase().as_str() {
                "ON" | "TRUE" | "1" => PropertyValue::Bool(true),
                "OFF" | "FALSE" | "0" => PropertyValue::Bool(false),
                _ => {
                    return Err(PecronError::InvalidInput(
                        "Home Assistant boolean command must be ON or OFF".into(),
                    ));
                }
            }
        } else {
            select_command_value(device, binding, payload.trim()).ok_or_else(|| {
                PecronError::InvalidInput("unsupported Home Assistant select option".into())
            })?
        };
        validate_control_value(property, &value)?;
        Ok(HaControlCommand {
            device: device.clone(),
            property_code: binding.property_code.clone(),
            value,
        })
    }

    /// Current retained state cache for a device, primarily useful to adapters.
    pub fn cached_state(&self, device_key: &str) -> Option<&Map<String, Value>> {
        self.state_cache.get(device_key)
    }

    /// Namespace prefix used for device state and command MQTT topics.
    pub fn topic_prefix(&self) -> &str {
        &self.config.topic_prefix
    }

    /// Initial broker retry interval and automatic reconnect delay ceiling.
    pub fn retry_interval(&self) -> Duration {
        self.config.retry_interval
    }

    /// State topics subscribed by a broker adapter for one-time retained-state
    /// seeding. The tuple is `(topic, device_key)` and is sorted for stable
    /// connection replay and tests.
    pub fn state_topics(&self) -> Vec<(String, String)> {
        let mut topics = self
            .devices
            .iter()
            .map(|(device_key, record)| (self.state_topic(&record.device), device_key.clone()))
            .collect::<Vec<_>>();
        topics.sort();
        topics
    }

    /// Seed missing fields from a retained Home Assistant state message.
    ///
    /// The caller must pass the broker's retain flag. As upstream
    /// `ha_bridge.py::_on_state_message` does, non-retained echoes, malformed
    /// JSON, non-object payloads, and unregistered devices are ignored. Existing
    /// fields win so a current-process observation cannot be overwritten by an
    /// older retained copy.
    pub fn seed_retained_state(
        &mut self,
        device_key: &str,
        retained: bool,
        payload: &[u8],
    ) -> bool {
        if !retained
            || !self.devices.contains_key(device_key)
            || self.cloud_route_floors.contains_key(device_key)
        {
            return false;
        }
        let Ok(Value::Object(retained_state)) = serde_json::from_slice::<Value>(payload) else {
            return false;
        };
        let cache = self.state_cache.entry(device_key.to_owned()).or_default();
        for (key, value) in retained_state {
            cache.entry(key).or_insert(value);
        }
        true
    }

    fn discovery_topic(&self, device: &Device, component: &str, key: &str) -> String {
        format!(
            "{}/{component}/pecron_{}/{key}/config",
            self.config.discovery_prefix, device.device_key
        )
    }

    fn state_topic(&self, device: &Device) -> String {
        format!("{}/{}/state", self.config.topic_prefix, device.device_key)
    }

    fn availability_topic(&self, device: &Device) -> String {
        format!(
            "{}/{}/availability",
            self.config.topic_prefix, device.device_key
        )
    }

    fn command_topic(&self, device: &Device, key: &str) -> String {
        format!(
            "{}/{}/{key}/set",
            self.config.topic_prefix, device.device_key
        )
    }

    /// Topics this device's published switch/select entities accept commands
    /// on. The embedding MQTT adapter subscribes to these topics and forwards
    /// payloads through [`Self::parse_command`].
    pub fn command_topics(&self, device_key: &str) -> Vec<String> {
        self.devices
            .get(device_key)
            .map(|record| {
                let mut topics: Vec<_> = record.command_bindings.keys().cloned().collect();
                topics.sort();
                topics
            })
            .unwrap_or_default()
    }

    fn known_discovery_topics(&self, device: &Device) -> BTreeSet<String> {
        KNOWN_DISCOVERY_ENTITIES
            .iter()
            .map(|(component, key)| self.discovery_topic(device, component, key))
            .collect()
    }

    fn publish<'a>(
        &'a self,
        topic: &str,
        payload: &str,
        retain: bool,
    ) -> impl std::future::Future<Output = Result<()>> + 'a {
        self.publisher.publish(HaMqttMessage {
            topic: topic.to_owned(),
            payload: payload.to_owned(),
            qos: QOS,
            retain,
        })
    }

    fn publish_confirmed<'a>(
        &'a self,
        topic: &str,
        payload: &str,
        retain: bool,
    ) -> impl std::future::Future<Output = Result<()>> + 'a {
        self.publisher.publish_confirmed(HaMqttMessage {
            topic: topic.to_owned(),
            payload: payload.to_owned(),
            qos: QOS,
            retain,
        })
    }

    fn discovery_config(&self, device: &Device, spec: &EntitySpec) -> Value {
        let mut config = Map::new();
        config.insert("name".into(), json!(spec.name));
        config.insert(
            "unique_id".into(),
            json!(format!("pecron_{}_{}", device.device_key, spec.unique_key)),
        );
        config.insert("state_topic".into(), json!(self.state_topic(device)));
        config.insert(
            "availability".into(),
            json!([
                {"topic": self.config.bridge_availability_topic()},
                {"topic": self.availability_topic(device)},
            ]),
        );
        config.insert("availability_mode".into(), json!("all"));
        config.insert(
            "value_template".into(),
            json!(format!("{{{{ value_json.{} }}}}", spec.value_field)),
        );
        if spec.key == "ac_charging_power" {
            let template = if uses_e1000_charging_steps(device) {
                let indexes: Vec<_> = spec
                    .command_binding
                    .iter()
                    .flat_map(|binding| binding.options.iter())
                    .filter_map(|option| match option.value {
                        PropertyValue::Integer(index) => Some(index),
                        _ => None,
                    })
                    .collect();
                format!(
                    "{{% set steps = {} %}}{{% set index = value_json.ac_charging_power_ios | default(none) | int(-1) %}}{{% if index in {} %}}{{{{ steps[index] ~ '%' }}}}{{% endif %}}",
                    json!(E1000_CHARGING_STEPS),
                    json!(indexes)
                )
            } else {
                "{% set value = value_json.ac_charging_power_ios | default(none) %}{% if value is not none %}{{ (value | int * 10) ~ '%' }}{% endif %}".into()
            };
            config.insert("value_template".into(), json!(template));
        } else if spec.key == "ups_charge_threshold" {
            config.insert(
                "value_template".into(),
                json!("{% set value = value_json.ups_start_charge_value_as | default(none) %}{% if value is not none %}{{ (value | int) ~ '%' }}{% endif %}"),
            );
        }
        config.insert(
            "device".into(),
            json!({
                "identifiers": [format!("pecron_{}", device.device_key)],
                "name": format!("Pecron {} ({})", device.device_name, device.device_key),
                "manufacturer": "Pecron",
                "model": device.product_name,
                "serial_number": device.device_key,
            }),
        );
        if let Some(device_class) = spec.device_class {
            config.insert("device_class".into(), json!(device_class));
        }
        if let Some(unit) = spec.unit {
            config.insert("unit_of_measurement".into(), json!(unit));
        }
        if let Some(icon) = spec.icon {
            config.insert("icon".into(), json!(icon));
        }
        if let Some(category) = entity_category(&spec.key) {
            let category = if matches!(spec.component.as_str(), "sensor" | "binary_sensor")
                && category == "config"
            {
                "diagnostic"
            } else {
                category
            };
            config.insert("entity_category".into(), json!(category));
        }
        if spec.component == "sensor"
            && spec.device_class.is_some_and(|class| {
                matches!(
                    class,
                    "power" | "voltage" | "current" | "temperature" | "battery"
                )
            })
            && !is_label_sensor(&spec.key)
        {
            config.insert("state_class".into(), json!("measurement"));
        }
        if let Some(state_class) = spec.state_class {
            config.insert("state_class".into(), json!(state_class));
        }
        if let Some(options) = &spec.options {
            config.insert(
                "options".into(),
                json!(
                    options
                        .iter()
                        .map(|option| option.label.clone())
                        .collect::<Vec<_>>()
                ),
            );
        }
        if spec.command_binding.is_some() {
            config.insert(
                "command_topic".into(),
                json!(self.command_topic(device, &spec.command_key)),
            );
        }
        if spec.component == "binary_sensor"
            || (spec.component == "switch" && spec.command_binding.is_some())
        {
            config.insert("payload_on".into(), json!("ON"));
            config.insert("payload_off".into(), json!("OFF"));
        }
        if spec.component == "switch" {
            config.insert("state_on".into(), json!("ON"));
            config.insert("state_off".into(), json!("OFF"));
        }
        Value::Object(config)
    }

    fn remember_observed_ports(&mut self, device: &Device, telemetry: &DeviceTelemetry) {
        if is_wb_device(device) {
            return;
        }
        for port in ["dc5521", "gx16mf1", "gx16mf2"] {
            let reported = ["voltage", "current", "power"]
                .iter()
                .any(|suffix| sensor_value(telemetry, &format!("{port}_input_{suffix}")).is_some());
            if !reported {
                continue;
            }
            if let Some(record) = self.devices.get_mut(&device.device_key) {
                record.deferred_ports.insert(port.to_owned());
            }
        }
    }

    async fn publish_entity_config(
        &mut self,
        device: &Device,
        spec: &EntitySpec,
    ) -> Result<String> {
        let topic = self.discovery_topic(device, &spec.component, &spec.key);
        let payload = serde_json::to_string(&self.discovery_config(device, spec))?;
        // Direct publisher calls can publish deferred configurations after
        // the bridge-wide barrier but before this device's discovery pass.
        // A later removal must be published even if startup cleared it.
        if let Some(tombstones) = self
            .initial_discovery_tombstones
            .get_mut(&device.device_key)
        {
            tombstones.remove(&topic);
        }
        self.publish(&topic, &payload, true).await?;
        Ok(topic)
    }

    async fn publish_pending_deferred_ports(&mut self, device: &Device) -> Result<()> {
        if self.connection_replay_pending && self.initial_discovery_cleanup_pending() {
            return Ok(());
        }
        self.ensure_initial_discovery_cleanup_complete()?;
        let pending = self
            .devices
            .get(&device.device_key)
            .map(|record| {
                record
                    .deferred_ports
                    .difference(&record.published_deferred_ports)
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        for port in pending {
            for spec in port_entity_specs(&port) {
                let topic = self.publish_entity_config(device, &spec).await?;
                if let Some(record) = self.devices.get_mut(&device.device_key) {
                    record.config_topics.insert(topic);
                }
            }
            if let Some(record) = self.devices.get_mut(&device.device_key) {
                record.published_deferred_ports.insert(port);
            }
        }
        Ok(())
    }

    async fn retry_pending_dynamic_discovery(&mut self) -> Result<()> {
        self.ensure_initial_discovery_cleanup_complete()?;
        let devices = self
            .devices
            .values()
            .map(|record| record.device.clone())
            .collect::<Vec<_>>();
        let mut first_error = None;
        for device in devices {
            if let Err(error) = self.publish_pending_deferred_ports(&device).await {
                first_error.get_or_insert(error);
            }
            if let Err(error) = self.publish_deferred_packs(&device).await {
                first_error.get_or_insert(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    fn remember_observed_packs(&mut self, device: &Device, status: &DeviceStatus) -> Result<()> {
        if self
            .devices
            .get(&device.device_key)
            .is_some_and(|record| record.device.product_key != device.product_key)
        {
            return Err(PecronError::InvalidInput(
                "a Home Assistant device key cannot be rebound to another Pecron product".into(),
            ));
        }
        let mut observed_slots = BTreeSet::new();
        if !is_wb_device(device) {
            let packets: Vec<&DeviceTelemetry> =
                if let Some(observations) = status.fresh_observations.as_deref() {
                    observations
                        .iter()
                        .filter(|observation| !observation.alert_only)
                        .map(|observation| &observation.telemetry)
                        .collect()
                } else if status.mqtt_resync.is_none()
                    && status.mqtt_ingress_resync.is_none()
                    && status.mqtt_gap_generation.is_none()
                {
                    status.telemetry.iter().collect()
                } else {
                    Vec::new()
                };
            for telemetry in packets {
                for (index, pack) in raw_pack_array(telemetry)
                    .into_iter()
                    .take(PACK_COUNT)
                    .enumerate()
                {
                    let Some(pack) = pack else {
                        continue;
                    };
                    if value_as_i64(pack.get("charging_pack_status")).unwrap_or(4) != 4 {
                        observed_slots.insert(index);
                    }
                }
            }
        }
        let record = self
            .devices
            .entry(device.device_key.clone())
            .or_insert_with(|| DeviceRecord {
                device: device.clone(),
                tsl: Vec::new(),
                config_topics: BTreeSet::new(),
                command_bindings: HashMap::new(),
                deferred_ports: BTreeSet::new(),
                published_deferred_ports: BTreeSet::new(),
                deferred_packs: BTreeSet::new(),
                published_deferred_packs: BTreeSet::new(),
                discovery_pending: true,
            });
        record.deferred_packs.extend(observed_slots);
        Ok(())
    }

    async fn publish_deferred_packs(&mut self, device: &Device) -> Result<()> {
        if self.connection_replay_pending && self.initial_discovery_cleanup_pending() {
            return Ok(());
        }
        self.ensure_initial_discovery_cleanup_complete()?;
        let slots: Vec<_> = self
            .devices
            .get(&device.device_key)
            .map(|record| record.deferred_packs.iter().copied().collect())
            .unwrap_or_default();
        for index in slots {
            let already_published = self
                .devices
                .get(&device.device_key)
                .is_some_and(|record| record.published_deferred_packs.contains(&index));
            if already_published {
                continue;
            }
            for spec in pack_entity_specs(index) {
                let topic = self.publish_entity_config(device, &spec).await?;
                if let Some(record) = self.devices.get_mut(&device.device_key) {
                    record.config_topics.insert(topic);
                }
            }
            if let Some(record) = self.devices.get_mut(&device.device_key) {
                record.published_deferred_packs.insert(index);
            }
            log::info!(
                target: "pecron",
                "Registered HA discovery for expansion pack slot {index} on {}",
                device.device_key
            );
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct EntitySpec {
    component: String,
    key: String,
    unique_key: String,
    name: String,
    value_field: String,
    device_class: Option<&'static str>,
    unit: Option<&'static str>,
    state_class: Option<&'static str>,
    icon: Option<&'static str>,
    command_key: String,
    command_binding: Option<CommandBinding>,
    options: Option<Vec<SelectOption>>,
}

impl EntitySpec {
    fn sensor(
        key: &str,
        name: &str,
        device_class: Option<&'static str>,
        unit: Option<&'static str>,
        value_field: &str,
    ) -> Self {
        Self {
            component: "sensor".into(),
            key: key.into(),
            unique_key: key.into(),
            name: name.into(),
            value_field: value_field.into(),
            device_class,
            unit,
            state_class: None,
            icon: None,
            command_key: key.into(),
            command_binding: None,
            options: None,
        }
    }

    fn switch(key: &str, name: &str, value_field: &str, code: &str) -> Self {
        Self {
            component: "switch".into(),
            key: key.into(),
            unique_key: key.into(),
            name: name.into(),
            value_field: value_field.into(),
            device_class: None,
            unit: None,
            state_class: None,
            icon: None,
            command_key: key.into(),
            command_binding: Some(CommandBinding {
                property_code: code.into(),
                is_bool: true,
                options: Vec::new(),
            }),
            options: None,
        }
    }

    fn select(key: &str, name: &str, code: &str, options: Vec<SelectOption>) -> Self {
        Self {
            component: "select".into(),
            key: key.into(),
            unique_key: key.into(),
            name: name.into(),
            value_field: code.into(),
            device_class: None,
            unit: None,
            state_class: None,
            icon: None,
            command_key: key.into(),
            command_binding: Some(CommandBinding {
                property_code: code.into(),
                is_bool: false,
                options: options.clone(),
            }),
            options: Some(options),
        }
    }

    fn with_icon(mut self, icon: &'static str) -> Self {
        self.icon = Some(icon);
        self
    }

    fn with_state_class(mut self, state_class: &'static str) -> Self {
        self.state_class = Some(state_class);
        self
    }

    fn with_device_class(mut self, device_class: &'static str) -> Self {
        self.device_class = Some(device_class);
        self
    }

    fn with_command_key(mut self, command_key: &str) -> Self {
        self.command_key = command_key.into();
        self
    }

    fn component(mut self, component: &str) -> Self {
        self.component = component.into();
        self
    }
}

fn port_entity_specs(port: &str) -> Vec<EntitySpec> {
    let label = match port {
        "dc5521" => "DC5521 Input",
        "gx16mf1" => "Solar Port 1",
        "gx16mf2" => "Solar Port 2",
        _ => return Vec::new(),
    };
    [
        ("voltage", "Voltage", "voltage", "V"),
        ("current", "Current", "current", "A"),
        ("power", "Power", "power", "W"),
    ]
    .into_iter()
    .map(|(suffix, name, class, unit)| {
        let key = format!("{port}_input_{suffix}");
        EntitySpec::sensor(
            &key,
            &format!("{label} {name}"),
            Some(class),
            Some(unit),
            &key,
        )
    })
    .collect()
}

fn pack_entity_specs(index: usize) -> Vec<EntitySpec> {
    [
        ("battery", "Battery", Some("battery"), Some("%")),
        ("voltage", "Voltage", Some("voltage"), Some("V")),
        ("current", "Current", Some("current"), Some("A")),
        ("temp", "Temperature", Some("temperature"), Some("°C")),
        ("status", "Status", None, None),
    ]
    .into_iter()
    .map(|(suffix, name, class, unit)| {
        let key = format!("pack_{index}_{suffix}");
        let spec = EntitySpec::sensor(&key, &format!("Pack {index} {name}"), class, unit, &key);
        if suffix == "status" {
            spec.with_icon("mdi:battery-sync")
        } else {
            spec
        }
    })
    .collect()
}

fn entity_specs(device: &Device, tsl: &[TslProperty], energy_sensors: bool) -> Vec<EntitySpec> {
    let pps = !is_wb_device(device);
    let by_code: HashMap<_, _> = tsl
        .iter()
        .map(|property| (property.code.as_str(), property))
        .collect();
    let mut specs = vec![
        EntitySpec::sensor(
            "battery",
            "Battery (SOC)",
            Some("battery"),
            Some("%"),
            "soc_percent",
        ),
        EntitySpec::sensor(
            "host_battery",
            "Host Battery",
            Some("battery"),
            Some("%"),
            "host_percent",
        ),
        EntitySpec::sensor("voltage", "Voltage", Some("voltage"), Some("V"), "voltage"),
        EntitySpec::sensor(
            "temperature",
            "Temperature",
            Some("temperature"),
            Some("°C"),
            "temperature",
        ),
        EntitySpec::sensor(
            "total_input",
            "Input Power",
            Some("power"),
            Some("W"),
            "total_input_power",
        ),
        EntitySpec::sensor(
            "total_output",
            "Output Power",
            Some("power"),
            Some("W"),
            "total_output_power",
        ),
        EntitySpec::sensor(
            "ac_input",
            "AC Input Power",
            Some("power"),
            Some("W"),
            "ac_input_power",
        ),
        EntitySpec::sensor(
            "dc_input",
            "DC Input Power",
            Some("power"),
            Some("W"),
            "dc_input_power",
        ),
        EntitySpec::sensor("remaining_time", "Remaining Time", None, None, "remain_hm")
            .with_icon("mdi:timer-outline"),
        EntitySpec::sensor(
            "remaining_charging_time",
            "Remaining Charging Time",
            None,
            None,
            "remain_charging_hm",
        )
        .with_icon("mdi:battery-clock"),
        EntitySpec::sensor("current", "Current", Some("current"), Some("A"), "current"),
        EntitySpec::sensor(
            "device_status",
            "Device Status",
            None,
            None,
            "device_status_hm",
        )
        .with_icon("mdi:battery-sync"),
        EntitySpec::sensor(
            "expansion_pack",
            "Expansion Pack",
            None,
            None,
            "add_bat_status_hm",
        )
        .component("binary_sensor")
        .with_device_class("connectivity"),
    ];
    if pps {
        specs.extend([
            EntitySpec::sensor(
                "ac_output",
                "AC Output Power",
                Some("power"),
                Some("W"),
                "ac_output_power",
            ),
            EntitySpec::sensor(
                "ac_output_voltage",
                "AC Output Voltage",
                Some("voltage"),
                Some("V"),
                "ac_output_voltage",
            ),
            EntitySpec::sensor(
                "ac_output_hz",
                "AC Output Frequency",
                None,
                Some("Hz"),
                "ac_output_hz",
            )
            .with_icon("mdi:sine-wave"),
            EntitySpec::sensor(
                "ac_output_pf",
                "AC Power Factor",
                None,
                None,
                "ac_output_pf",
            )
            .with_icon("mdi:angle-acute"),
            EntitySpec::sensor(
                "dc_output",
                "DC Output Power",
                Some("power"),
                Some("W"),
                "dc_output_power",
            ),
        ]);
        if by_code.contains_key("bypass_enable") {
            specs.push(
                EntitySpec::sensor("bypass", "Bypass Mode", None, None, "bypass_enable")
                    .component("binary_sensor")
                    .with_icon("mdi:transfer"),
            );
        }
    }
    for code in ["battery_temp", "charging_plate_temp", "inverter_temp"] {
        if pps && by_code.contains_key(code) {
            let (key, name) = match code {
                "battery_temp" => ("battery_temp", "Battery Temperature"),
                "charging_plate_temp" => ("charging_plate_temp", "Charging Plate Temperature"),
                _ => ("inverter_temp", "Inverter Temperature"),
            };
            specs.push(EntitySpec::sensor(
                key,
                name,
                Some("temperature"),
                Some("°C"),
                key,
            ));
        }
    }
    for (code, key, name, field, icon) in [
        (
            "ac_switch_hm",
            "ac",
            "AC Output",
            "ac_switch",
            "mdi:power-plug",
        ),
        (
            "dc_switch_hm",
            "dc",
            "DC Output",
            "dc_switch",
            "mdi:usb-port",
        ),
    ] {
        if writable_bool(by_code.get(code).copied()) {
            specs.push(EntitySpec::switch(key, name, field, code).with_icon(icon));
        }
    }
    let mut ups_properties = tsl
        .iter()
        .filter(|property| property.code == "ups_status_hm");
    if let Some(ups) = ups_properties
        .next()
        .filter(|_| ups_properties.next().is_none())
    {
        let access = ups.sub_type.trim().to_ascii_uppercase();
        if writable_bool(Some(ups))
            && matches!(access.as_str(), "W" | "RW" | "R/W" | "WRITE" | "READWRITE")
        {
            specs.push(
                EntitySpec::switch("ups", "UPS Mode", "ups_mode", &ups.code)
                    .with_icon("mdi:shield-battery"),
            );
        } else if !ups.writable
            && boolean_property(ups)
            && matches!(access.as_str(), "R" | "READ" | "READONLY")
        {
            specs.push(
                EntitySpec::sensor("ups", "UPS Mode", None, None, "ups_mode")
                    .component("binary_sensor")
                    .with_icon("mdi:shield-battery"),
            );
        }
    }
    for (code, key, name, icon) in [
        ("eco_quite_mode_as", "eco_mode", "Eco Mode", "mdi:leaf"),
        (
            "device_touch_locking_as",
            "touch_lock",
            "Touch Panel Lock",
            "mdi:lock",
        ),
    ] {
        if pps && writable_bool(by_code.get(code).copied()) {
            specs.push(EntitySpec::switch(key, name, code, code).with_icon(icon));
        }
    }
    // The upstream discovery catalog always publishes auto-dim, even when a
    // device's TSL omits this datapoint. The command binding remains
    // capability-gated by parse_command, so an unsupported write is rejected
    // before any transport is invoked.
    specs.push(
        EntitySpec::switch(
            "auto_dim",
            "Auto-Dim on Idle",
            "auto_light_flag_as",
            "auto_light_flag_as",
        )
        .with_icon("mdi:brightness-auto")
        .with_command_key("auto_light_flag_as"),
    );
    // These four information sensors are part of the upstream static catalog:
    // devices may omit a reading until a matching TSL property is observed,
    // but discovery remains stable across sparse/minimal capability reports.
    specs.extend([
        EntitySpec::sensor(
            "screen_brightness",
            "Screen Brightness",
            None,
            None,
            "machine_screen_light_as",
        )
        .with_icon("mdi:brightness-6"),
        EntitySpec::sensor(
            "ac_voltage_setting",
            "AC Output Voltage Setting",
            None,
            None,
            "ac_output_voltage_io",
        )
        .with_icon("mdi:flash"),
        EntitySpec::sensor(
            "ac_frequency_setting",
            "AC Output Frequency Setting",
            None,
            None,
            "ac_output_frequency_io",
        )
        .with_icon("mdi:sine-wave"),
        EntitySpec::sensor(
            "auto_off_timer",
            "No-Output Auto-Off Timer",
            None,
            None,
            "noastime_io",
        )
        .with_icon("mdi:timer-off"),
    ]);
    for (code, key, name) in [
        (
            "ac_charging_power_ios",
            "ac_charging_power",
            "AC Charging Power Setting",
        ),
        (
            "ups_start_charge_value_as",
            "ups_charge_threshold",
            "UPS Charge Threshold",
        ),
    ] {
        if pps {
            if let Some(property) = by_code.get(code).copied() {
                let options =
                    if code == "ac_charging_power_ios" && uses_e1000_charging_steps(device) {
                        e1000_charging_options(property)
                    } else {
                        select_options(property, code)
                    };
                if let Some(options) = options {
                    let mut select = EntitySpec::select(key, name, code, options);
                    if code == "ac_charging_power_ios" {
                        select.icon = Some("mdi:flash");
                    } else if code == "ups_start_charge_value_as" {
                        select.icon = Some("mdi:battery-charging");
                    }
                    specs.push(select);
                }
            }
        }
    }
    for (code, key, name, field, class, unit) in [
        (
            "device_standy_times_as",
            "standby_timeout",
            "Standby Timeout",
            "device_standy_times_as",
            None,
            None,
        ),
        (
            "total_energy",
            "total_energy",
            "Total PV Energy",
            "total_energy",
            Some("energy"),
            Some("kWh"),
        ),
    ] {
        if by_code.contains_key(code) {
            let mut spec = EntitySpec::sensor(key, name, class, unit, field);
            if code == "device_standy_times_as" {
                spec = spec.with_icon("mdi:timer-sand");
            }
            if code == "total_energy" {
                // Persistent derived counters are implemented by the dependent
                // energy task; this entity covers the device-reported counter.
                spec.unique_key = "total_energy".into();
                spec = spec.with_state_class("total_increasing");
            }
            specs.push(spec);
        }
    }
    if !pps {
        for (key, name, field, class, unit, icon) in [
            (
                "charging_limit_voltage",
                "Charging Limit Voltage",
                "charging_limit_voltage",
                Some("voltage"),
                None,
                "mdi:battery-charging-high",
            ),
            (
                "discharge_limit_voltage",
                "Discharge Limit Voltage",
                "discharge_limiting_voltage",
                Some("voltage"),
                None,
                "mdi:battery-low",
            ),
            (
                "charging_current_limit",
                "Charging Current Limit",
                "charging_current_limit",
                Some("current"),
                Some("A"),
                "mdi:current-dc",
            ),
            (
                "discharge_current_limit",
                "Discharge Current Limit",
                "discharge_limiting_current",
                Some("current"),
                Some("A"),
                "mdi:current-dc",
            ),
            (
                "battery_heating",
                "Battery Heating Mode",
                "battery_heating_mode",
                None,
                None,
                "mdi:radiator",
            ),
        ] {
            specs.push(EntitySpec::sensor(key, name, class, unit, field).with_icon(icon));
        }
        specs.push(
            EntitySpec::sensor("beep", "Beep/Voice Alert", None, None, "beep_voice_us")
                .component("binary_sensor")
                .with_icon("mdi:volume-high"),
        );
        specs.push(
            EntitySpec::sensor("fault_alarm", "Fault Alarm", None, None, "FAULT_ALARM_ENUM")
                .with_icon("mdi:alert-circle"),
        );
    }
    if pps && energy_sensors {
        for (channel, name) in [
            ("ac_input", "AC Input Energy"),
            ("ac_output", "AC Output Energy"),
            ("dc_output", "DC Output Energy"),
        ] {
            let key = format!("{channel}_energy");
            specs.push(
                EntitySpec::sensor(&key, name, Some("energy"), Some("kWh"), &key)
                    .with_state_class("total_increasing"),
            );
        }
    }
    specs
}

fn writable_bool(property: Option<&TslProperty>) -> bool {
    property.is_some_and(|property| {
        validate_control_value(property, &PropertyValue::Bool(true)).is_ok()
    })
}

fn boolean_property(property: &TslProperty) -> bool {
    property.data_type.eq_ignore_ascii_case("BOOL")
        || property.data_type.eq_ignore_ascii_case("BOOLEAN")
}

const E1000_CHARGING_STEPS: [i64; 4] = [25, 50, 75, 100];

fn uses_e1000_charging_steps(device: &Device) -> bool {
    device.product_key == "p11vxg"
        || [&device.product_name, &device.device_name]
            .into_iter()
            .any(|name| {
                name.bytes()
                    .filter(u8::is_ascii_alphanumeric)
                    .map(|character| character.to_ascii_uppercase())
                    .eq(*b"E1000LFP")
            })
}

fn e1000_charging_options(property: &TslProperty) -> Option<Vec<SelectOption>> {
    let options: Vec<_> = E1000_CHARGING_STEPS
        .into_iter()
        .enumerate()
        .filter_map(|(index, percent)| {
            let value = PropertyValue::Integer(index as i64);
            validate_control_value(property, &value).ok()?;
            Some(SelectOption {
                label: format!("{percent}%"),
                value,
            })
        })
        .collect();
    (!options.is_empty()).then_some(options)
}

fn select_options(property: &TslProperty, code: &str) -> Option<Vec<SelectOption>> {
    if !property.writable {
        return None;
    }
    if !property.enum_values.is_empty() {
        let options: Vec<_> = property
            .enum_values
            .iter()
            .map(|option| {
                let value = option.value.parse::<i64>().map_or_else(
                    |_| PropertyValue::Text(option.value.clone()),
                    PropertyValue::Integer,
                );
                let label = if option.name.is_empty() {
                    option.value.clone()
                } else {
                    option.name.clone()
                };
                if code == "ac_charging_power_ios" {
                    let label_number = option
                        .value
                        .parse::<i64>()
                        .ok()
                        .map(|value| value.saturating_mul(10));
                    SelectOption {
                        label: label_number.map_or(label, |number| format!("{number}%")),
                        value,
                    }
                } else if code == "ups_start_charge_value_as" {
                    SelectOption {
                        label: format!("{}%", option.value),
                        value,
                    }
                } else {
                    SelectOption { label, value }
                }
            })
            .collect();
        return (!options.is_empty() && options.len() <= 128).then_some(options);
    }
    if !matches!(
        property.data_type.to_ascii_uppercase().as_str(),
        "INT" | "INTEGER" | "ENUM"
    ) {
        return None;
    }
    let spec = property.int_spec.as_ref()?;
    let min = spec.min.as_deref()?.parse::<i64>().ok()?;
    let max = spec.max.as_deref()?.parse::<i64>().ok()?;
    let step = spec.step.as_deref().unwrap_or("1").parse::<i64>().ok()?;
    if step <= 0 || max < min {
        return None;
    }
    let count = max.checked_sub(min)?.checked_div(step)?.checked_add(1)?;
    if !(1..=64).contains(&count) {
        return None;
    }
    Some(
        (0..count)
            .map(|index| {
                let value = min + index * step;
                let label = match code {
                    "ac_charging_power_ios" => format!("{}%", value.saturating_mul(10)),
                    "ups_start_charge_value_as" => format!("{value}%"),
                    _ => value.to_string(),
                };
                SelectOption {
                    label,
                    value: PropertyValue::Integer(value),
                }
            })
            .collect(),
    )
}

fn property_value_label(value: &PropertyValue) -> String {
    match value {
        PropertyValue::Bool(value) => value.to_string(),
        PropertyValue::Integer(value) => value.to_string(),
        PropertyValue::Float(value) | PropertyValue::Text(value) => value.clone(),
    }
}

fn select_command_value(
    device: &Device,
    binding: &CommandBinding,
    payload: &str,
) -> Option<PropertyValue> {
    if binding.property_code == "ac_charging_power_ios" && uses_e1000_charging_steps(device) {
        let percent = payload.strip_suffix('%');
        let input = crate::model::parse_python_int_string(percent.unwrap_or(payload))?;
        let index = E1000_CHARGING_STEPS.iter().position(|step| *step == input);
        let value = PropertyValue::Integer(match (index, percent) {
            (Some(index), _) => index as i64,
            (None, None) => input,
            (None, Some(_)) => return None,
        });
        return binding
            .options
            .iter()
            .any(|option| option.value == value)
            .then_some(value);
    }
    let exact = binding.options.iter().find(|option| {
        option.label.eq_ignore_ascii_case(payload)
            || property_value_label(&option.value).eq_ignore_ascii_case(payload)
    });
    let range = match binding.property_code.as_str() {
        "ac_charging_power_ios" => 0..=10,
        "ups_start_charge_value_as" => 30..=100,
        _ => return exact.map(|option| option.value.clone()),
    };
    if let Some(PropertyValue::Integer(value)) = exact.map(|option| &option.value) {
        if range.contains(value) {
            return Some(PropertyValue::Integer(*value));
        }
    }
    let percent = payload.strip_suffix('%');
    let input = crate::model::parse_python_int_string(percent.unwrap_or(payload))?;
    let value =
        if binding.property_code == "ac_charging_power_ios" && (percent.is_some() || input > 10) {
            input.div_euclid(10)
        } else {
            input
        };
    if range.contains(&value)
        && binding
            .options
            .iter()
            .any(|option| option.value == PropertyValue::Integer(value))
    {
        Some(PropertyValue::Integer(value))
    } else {
        None
    }
}

fn validate_device_identity(device: &Device) -> Result<()> {
    for value in [&device.device_key, &device.product_key] {
        if value.trim().is_empty() || value.contains(['/', '+', '#', '\0']) {
            return Err(PecronError::InvalidInput(
                "Pecron device/product keys must be nonempty MQTT-safe segments".into(),
            ));
        }
    }
    Ok(())
}

fn entity_category(key: &str) -> Option<&'static str> {
    if key.starts_with("pack_") {
        return Some("diagnostic");
    }
    match key {
        "ups"
        | "eco_mode"
        | "touch_lock"
        | "bypass"
        | "auto_dim"
        | "beep"
        | "ac_charging_power"
        | "ups_charge_threshold"
        | "standby_timeout"
        | "screen_brightness"
        | "ac_voltage_setting"
        | "ac_frequency_setting"
        | "ac_output_hz"
        | "auto_off_timer"
        | "charging_limit_voltage"
        | "discharge_limit_voltage"
        | "charging_current_limit"
        | "discharge_current_limit"
        | "battery_heating" => Some("config"),
        "host_battery"
        | "battery_temp"
        | "charging_plate_temp"
        | "inverter_temp"
        | "ac_input"
        | "dc_input"
        | "ac_output_voltage"
        | "ac_output_pf"
        | "dc5521_input_voltage"
        | "dc5521_input_current"
        | "dc5521_input_power"
        | "remaining_charging_time"
        | "device_status"
        | "expansion_pack"
        | "fault_alarm" => Some("diagnostic"),
        _ => None,
    }
}

fn is_label_sensor(key: &str) -> bool {
    matches!(
        key,
        "charging_limit_voltage"
            | "discharge_limit_voltage"
            | "charging_current_limit"
            | "discharge_current_limit"
    )
}

fn update_state_cache(
    cache: &mut Map<String, Value>,
    telemetry: &DeviceTelemetry,
    status: &DeviceStatus,
) {
    // Keep the previous occupancy so per-packet SOC semantics can account
    // for a pack attaching or detaching partway through a multi-packet retry.
    let mut packet_pack_presence: [bool; PACK_COUNT] = std::array::from_fn(|index| {
        cache
            .get(&format!("pack_{index}_status"))
            .is_some_and(|value| !value.is_null())
    });
    let host = host_packet(telemetry);
    let packet_has_host = host.as_ref().is_some_and(|value| !value.is_empty());
    for (sensor, key, precision) in [
        ("voltage", "voltage", 1),
        ("temperature", "temperature", 0),
        ("battery_temp", "battery_temp", 0),
        ("charging_plate_temp", "charging_plate_temp", 0),
        ("inverter_temp", "inverter_temp", 0),
        ("remain_time", "remain_minutes", 0),
        ("remain_charging_time", "remain_charging_minutes", 0),
        ("current", "current", 2),
        ("ac_output_voltage", "ac_output_voltage", 0),
        ("ac_output_hz", "ac_output_hz", 1),
        ("ac_output_pf", "ac_output_pf", 2),
    ] {
        let Some(value) = sensor_value(telemetry, sensor) else {
            continue;
        };
        let Some(number) = number(&value) else {
            continue;
        };
        if matches!(sensor, "remain_time" | "remain_charging_time")
            && packet_has_host
            && number == 0.0
        {
            continue;
        }
        let truncate_to_integer = matches!(
            sensor,
            "temperature"
                | "battery_temp"
                | "charging_plate_temp"
                | "inverter_temp"
                | "remain_time"
                | "remain_charging_time"
                | "ac_output_voltage"
        );
        let value = if truncate_to_integer {
            json!(number as i64)
        } else {
            let Some(rounded) = round_ha_decimal(number, precision) else {
                continue;
            };
            if sensor == "voltage" && rounded <= 0.0 {
                continue;
            }
            json!(rounded)
        };
        cache.insert(key.into(), value);
    }
    for port in ["dc5521", "gx16mf1", "gx16mf2"] {
        for (suffix, precision) in [("voltage", 1), ("current", 2), ("power", 0)] {
            let field = format!("{port}_input_{suffix}");
            let Some(number) = sensor_value(telemetry, &field).and_then(|value| number(&value))
            else {
                continue;
            };
            let value = if suffix == "power" {
                json!(number as i64)
            } else {
                let Some(rounded) = round_ha_decimal(number, precision) else {
                    continue;
                };
                json!(rounded)
            };
            cache.insert(field, value);
        }
    }

    let power_is_current = matches!(
        status.quality,
        MonitorQuality::Telemetry | MonitorQuality::Partial
    );
    if let Some(observations) = status.fresh_observations.as_deref() {
        let mut fresh = observations
            .iter()
            .filter(|observation| !observation.alert_only)
            .collect::<Vec<_>>();
        fresh.sort_by_key(|observation| (observation.observed_at, observation.arrival_id));
        // A resync can supply an accumulated view for display. Seed missing
        // readings from that view without treating it as an accepted total.
        if power_is_current
            && observations.is_empty()
            && (status.mqtt_resync.is_some() || status.mqtt_ingress_resync.is_some())
        {
            backfill_resynchronized_power(cache, telemetry);
        }
        for observation in fresh {
            let packet = &observation.telemetry;
            update_pack_cache(cache, packet, &[]);
            update_add_bat_status_from_packet(cache, packet);
            if power_is_current {
                update_power_from_packet(cache, packet);
            }
        }
    } else if status.mqtt_resync.is_none()
        && status.mqtt_ingress_resync.is_none()
        && status.mqtt_gap_generation.is_none()
    {
        // Without packet metadata the direct caller provided one packet.
        update_pack_cache(cache, telemetry, &status.charging_packs);
        update_add_bat_status_from_packet(cache, telemetry);
        if power_is_current {
            update_power_from_packet(cache, telemetry);
        }
    }

    let has_pack = (0..PACK_COUNT).any(|index| {
        cache
            .get(&format!("pack_{index}_status"))
            .is_some_and(|value| !value.is_null())
    });
    if let Some(observations) = status.fresh_observations.as_deref() {
        // Apply every new source packet in order, matching upstream's
        // per-packet HA updates. A local retry can see a partial host frame
        // followed by an overall SOC-only frame during one monitor cycle;
        // combining those frames first erases the latter packet's shape. Use
        // pack occupancy as of each packet, since a later retry can attach or
        // detach a pack after an earlier standalone host update.
        for observation in observations {
            if observation.alert_only {
                continue;
            }
            update_packet_pack_presence(&mut packet_pack_presence, &observation.telemetry);
            let packet_has_pack = packet_pack_presence.iter().any(|present| *present);
            apply_soc_packet(cache, &observation.telemetry, packet_has_pack);
        }
    } else if status.mqtt_resync.is_none()
        && status.mqtt_ingress_resync.is_none()
        && status.mqtt_gap_generation.is_none()
    {
        // Direct library callers may build DeviceStatus from a single raw
        // packet without coordinator provenance. Preserve that path unless
        // a resync explicitly invalidated the accumulated SOC provenance.
        apply_soc_packet(cache, telemetry, has_pack);
    }
    cache.entry("host_percent").or_insert(Value::Null);
    cache.entry("soc_percent").or_insert(Value::Null);

    for (sensor, field) in [
        ("ac_switch", "ac_switch"),
        ("dc_switch", "dc_switch"),
        ("ups_mode", "ups_mode"),
    ] {
        if let Some(value) = sensor_value(telemetry, sensor)
            .and_then(|value| telemetry_switch_value(telemetry, sensor, &value))
        {
            cache.insert(field.into(), json!(if value { "ON" } else { "OFF" }));
        }
    }
    for code in [
        "eco_quite_mode_as",
        "device_touch_locking_as",
        "bypass_enable",
        "auto_light_flag_as",
        "beep_voice_us",
        "battery_indicator_us",
    ] {
        if let Some(value) = telemetry
            .raw
            .get(code)
            .and_then(|raw| telemetry_bool_value(telemetry, code, raw))
        {
            cache.insert(code.into(), json!(if value { "ON" } else { "OFF" }));
        }
    }
    for code in [
        "ac_charging_power_ios",
        "ups_start_charge_value_as",
        "total_energy",
    ] {
        if let Some(value) = telemetry.raw.get(code).filter(|value| !value.is_null()) {
            let formatted = if code == "total_energy" {
                number(value)
                    .and_then(|number| round_ha_decimal(number, 3))
                    .map(|rounded| json!(rounded))
            } else {
                Some(value.clone())
            };
            if let Some(value) = formatted {
                cache.insert(code.into(), value);
            }
        }
    }
    for code in [
        "device_standy_times_as",
        "machine_screen_light_as",
        "ac_output_voltage_io",
        "ac_output_frequency_io",
        "noastime_io",
    ] {
        if let Some(value) = telemetry.raw.get(code).filter(|value| !value.is_null()) {
            cache.insert(code.into(), read_only_setting_value(code, value));
        }
    }
    cache.insert(
        "remain_hm".into(),
        cache
            .get("remain_minutes")
            .and_then(|value| value_as_i64(Some(value)))
            .and_then(format_minutes)
            .map_or(Value::Null, |value| json!(value)),
    );
    cache.insert(
        "remain_charging_hm".into(),
        cache
            .get("remain_charging_minutes")
            .and_then(|value| value_as_i64(Some(value)))
            .and_then(format_minutes)
            .map_or(Value::Null, |value| json!(value)),
    );
    for (code, field, labels) in [
        (
            "charging_limit_voltage",
            "charging_limit_voltage",
            WB_CHARGE_VOLTAGE,
        ),
        (
            "discharge_limiting_voltage",
            "discharge_limiting_voltage",
            WB_DISCHARGE_VOLTAGE,
        ),
        (
            "charging_current_limit",
            "charging_current_limit",
            WB_CHARGE_CURRENT,
        ),
        (
            "discharge_limiting_current",
            "discharge_limiting_current",
            WB_DISCHARGE_CURRENT,
        ),
        (
            "battery_heating_mode",
            "battery_heating_mode",
            WB_HEATING_MODE,
        ),
    ] {
        if let Some(value) = telemetry.raw.get(code).filter(|value| !value.is_null()) {
            cache.insert(field.into(), json!(decode_enum(value, labels)));
        }
    }
    if let Some(value) = telemetry
        .raw
        .get("FAULT_ALARM_ENUM")
        .filter(|value| !value.is_null())
    {
        cache.insert("FAULT_ALARM_ENUM".into(), json!(fault_alarm_label(value)));
    }
    let _ = status; // The snapshot quality/source are attached by the caller.
}

fn apply_power_fields(
    cache: &mut Map<String, Value>,
    telemetry: &DeviceTelemetry,
    fill_missing: bool,
) -> [bool; 2] {
    let host = host_packet(telemetry);
    let packet_has_host = host.as_ref().is_some_and(|value| !value.is_empty());
    let mut accepted_totals = [false; 2];
    for (index, field) in [
        "total_input_power",
        "total_output_power",
        "ac_input_power",
        "dc_input_power",
        "ac_output_power",
        "dc_output_power",
    ]
    .into_iter()
    .enumerate()
    {
        if fill_missing && cache.get(field).is_some_and(|value| !value.is_null()) {
            continue;
        }
        let Some(watts) = sensor_value(telemetry, field).as_ref().and_then(number) else {
            continue;
        };
        if index < accepted_totals.len() && packet_has_host && watts == 0.0 {
            continue;
        }
        cache.insert(field.to_owned(), json!(watts as i64));
        if let Some(accepted) = accepted_totals.get_mut(index) {
            *accepted = true;
        }
    }
    accepted_totals
}

const POWER_TOTAL_FIELDS: [(&str, &str, &str); 2] = [
    ("total_input_power", "ac_input_power", "dc_input_power"),
    ("total_output_power", "ac_output_power", "dc_output_power"),
];

fn backfill_resynchronized_power(cache: &mut Map<String, Value>, telemetry: &DeviceTelemetry) {
    apply_power_fields(cache, telemetry, true);
    for (total, ac, dc) in POWER_TOTAL_FIELDS {
        if cache.get(total).is_some_and(|value| !value.is_null()) {
            continue;
        }
        let ac = sensor_value(telemetry, ac).as_ref().and_then(number);
        let dc = sensor_value(telemetry, dc).as_ref().and_then(number);
        if let (Some(ac), Some(dc)) = (ac, dc) {
            cache.insert(total.into(), json!((ac.trunc() + dc.trunc()) as i64));
        }
    }
}

fn update_power_from_packet(cache: &mut Map<String, Value>, telemetry: &DeviceTelemetry) {
    let accepted_totals = apply_power_fields(cache, telemetry, false);
    // Match pecron-monitor/ha_state.py::publish_state ordering: infer from the
    // current packet and cached totals before synthesizing totals from AC/DC
    // component fields later in the publish pass. If a host packet contains
    // only components, its newly aggregated total affects inference on the
    // next packet, just as it does upstream.
    if let Some(raw_status) = scalar(&telemetry.raw, "device_status_hm") {
        let status_code = value_as_i64(Some(&raw_status));
        let label = status_code.map(device_status_label).unwrap_or_else(|| {
            raw_status
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| raw_status.to_string())
        });
        cache.insert("device_status_hm".into(), json!(label));
    }
    if cache.get("device_status_hm").and_then(Value::as_str) == Some("Shut Down") {
        let total_in = cache
            .get("total_input_power")
            .and_then(number)
            .unwrap_or(0.0);
        let total_out = cache
            .get("total_output_power")
            .and_then(number)
            .unwrap_or(0.0);
        let ac_out = cache.get("ac_output_power").and_then(number).unwrap_or(0.0);
        let dc_out = cache.get("dc_output_power").and_then(number).unwrap_or(0.0);
        if total_in > 0.0 {
            // Charging takes precedence over simultaneous discharge
            // (passthrough mode reads as charging to Home Assistant).
            cache.insert("device_status_hm".into(), json!("Charging"));
        } else if total_out > 0.0 && ac_out > dc_out {
            cache.insert("device_status_hm".into(), json!("AC Discharge"));
        } else if total_out > 0.0 && dc_out > 0.0 {
            cache.insert("device_status_hm".into(), json!("DC Discharge"));
        }
    }

    let standalone = !(0..PACK_COUNT).any(|index| {
        cache
            .get(&format!("pack_{index}_status"))
            .is_some_and(|value| !value.is_null())
    });
    for ((total_key, ac_key, dc_key), accepted) in
        POWER_TOTAL_FIELDS.into_iter().zip(accepted_totals)
    {
        let should_aggregate =
            cache.get(total_key).is_none_or(Value::is_null) || (standalone && !accepted);
        if should_aggregate {
            if let (Some(ac), Some(dc)) = (
                cache.get(ac_key).and_then(number),
                cache.get(dc_key).and_then(number),
            ) {
                cache.insert(total_key.into(), json!((ac + dc) as i64));
            }
        }
    }
}

fn update_packet_pack_presence(presence: &mut [bool; PACK_COUNT], telemetry: &DeviceTelemetry) {
    for (index, pack) in raw_pack_array(telemetry)
        .iter()
        .take(PACK_COUNT)
        .enumerate()
    {
        let Some(pack) = pack else {
            continue;
        };
        let pack_status = value_as_i64(pack.get("charging_pack_status")).unwrap_or(4);
        presence[index] = pack_status != 4;
    }
}

fn update_add_bat_status_from_packet(cache: &mut Map<String, Value>, telemetry: &DeviceTelemetry) {
    let raw = &telemetry.raw;
    if !telemetry.rest_value_is_empty("add_bat_status_hm") {
        if let Some(explicit) = scalar(raw, "add_bat_status_hm").filter(|value| !value.is_null()) {
            if let Some(enabled) = telemetry_bool_value(telemetry, "add_bat_status_hm", &explicit) {
                cache.insert(
                    "add_bat_status_hm".into(),
                    json!(if enabled { "ON" } else { "OFF" }),
                );
            }
            return;
        }
    }
    let packs = raw_pack_array(telemetry);
    if packs.is_empty() {
        return;
    }
    let attached = packs
        .iter()
        .flatten()
        .any(|pack| value_as_i64(pack.get("charging_pack_status")).unwrap_or(4) != 4);
    cache.insert(
        "add_bat_status_hm".into(),
        json!(if attached { "ON" } else { "OFF" }),
    );
}

fn apply_soc_packet(cache: &mut Map<String, Value>, telemetry: &DeviceTelemetry, has_pack: bool) {
    let host = host_packet(telemetry);
    if host.as_ref().is_some_and(|host| !host.is_empty()) {
        let host_percent = host
            .as_ref()
            .and_then(|host| host.get("host_packet_electric_percentage"))
            .and_then(|value| value_as_i64(Some(value)));
        if let Some(host_percent) = host_percent {
            cache.insert("host_percent".into(), json!(host_percent));
            if !has_pack || cache.get("soc_percent").is_none_or(Value::is_null) {
                cache.insert("soc_percent".into(), json!(host_percent));
            }
        }
    } else if let Some(soc) = scalar(&telemetry.raw, "battery_percentage")
        .filter(|_| !telemetry.rest_value_is_nonnumeric("battery_percentage"))
        .and_then(|value| value_as_i64(Some(&value)))
    {
        cache.insert("soc_percent".into(), json!(soc));
    }
}

fn sensor_value(telemetry: &DeviceTelemetry, name: &str) -> Option<Value> {
    let mapping = SENSOR_FIELD_MAPPINGS
        .iter()
        .find(|mapping| mapping.name == name)?;
    let root = Value::Object(telemetry.raw.clone());
    mapping.paths.iter().find_map(|path| {
        if telemetry.rest_value_is_nonnumeric(path[0])
            || (path.len() == 1 && telemetry.rest_value_is_empty(path[0]))
        {
            return None;
        }
        value_at_path(&root, path)
    })
}

fn update_energy_from_status(
    energy: &mut EnergyIntegrator,
    device_key: &str,
    status: &DeviceStatus,
    state: &mut Map<String, Value>,
    resynchronized: bool,
) -> Result<()> {
    if resynchronized {
        energy.forget_sampling_baseline(device_key);
    }
    if !matches!(
        status.quality,
        MonitorQuality::Telemetry | MonitorQuality::Partial
    ) {
        return Ok(());
    }

    let mut first_error = None;
    let mut observe = |telemetry: &DeviceTelemetry,
                       ordering: Option<(tokio::time::Instant, u64)>| {
        let readings: Map<_, _> = ENERGY_CHANNELS
            .into_iter()
            .filter_map(|channel| {
                let value = observed_sensor_value(telemetry, &format!("{channel}_power"))?;
                Some((channel.to_owned(), value))
            })
            .collect();
        let totals = match ordering {
            Some((time, id)) => energy.update_observation(device_key, &readings, time, id),
            None => energy.update(device_key, &readings),
        };
        match totals {
            Ok(totals) => {
                for (channel, total) in totals {
                    if let Some(rounded) = round_ha_decimal(total, 9) {
                        state.insert(format!("{channel}_energy"), json!(rounded));
                    }
                }
            }
            Err(error) => {
                first_error.get_or_insert(error);
            }
        }
    };

    if let Some(packets) = &status.fresh_observations {
        let mut fresh = packets
            .iter()
            .filter(|packet| !packet.alert_only)
            .collect::<Vec<_>>();
        fresh.sort_by_key(|packet| (packet.observed_at, packet.arrival_id));
        for packet in fresh {
            observe(
                &packet.telemetry,
                Some((packet.observed_at, packet.arrival_id)),
            );
        }
    } else if status.mqtt_gap_generation.is_none()
        && status.mqtt_resync.is_none()
        && status.mqtt_ingress_resync.is_none()
    {
        if let Some(telemetry) = &status.telemetry {
            observe(telemetry, None);
        }
    }
    first_error.map_or(Ok(()), Err)
}

fn observed_sensor_value(telemetry: &DeviceTelemetry, name: &str) -> Option<Value> {
    let mapping = SENSOR_FIELD_MAPPINGS
        .iter()
        .find(|mapping| mapping.name == name)?;
    let root = Value::Object(telemetry.raw.clone());
    let mut unavailable = false;
    for path in mapping.paths {
        if telemetry.rest_value_is_nonnumeric(path[0]) {
            continue;
        }
        match observed_value_at_path(&root, path) {
            Some(Value::Null) => unavailable = true,
            Some(value) => return Some(value),
            None => {}
        }
    }
    unavailable.then_some(Value::Null)
}

fn observed_value_at_path(root: &Value, path: &[&str]) -> Option<Value> {
    let mut current = root.clone();
    for segment in path {
        if let Some(value) = current.get(*segment) {
            current = value.clone();
        } else {
            let parsed: Value = serde_json::from_str(current.as_str()?).ok()?;
            current = parsed.get(*segment)?.clone();
        }
    }
    Some(current)
}

fn value_at_path(root: &Value, path: &[&str]) -> Option<Value> {
    let mut current = root.clone();
    for segment in path {
        if let Some(value) = current.get(*segment) {
            current = value.clone();
        } else {
            let parsed: Value = serde_json::from_str(current.as_str()?).ok()?;
            current = parsed.get(*segment)?.clone();
        }
    }
    (!current.is_null()).then_some(current)
}

fn host_packet(telemetry: &DeviceTelemetry) -> Option<Map<String, Value>> {
    if telemetry.rest_value_is_nonnumeric("host_packet_data_jdb") {
        return None;
    }
    let value = telemetry.raw.get("host_packet_data_jdb")?;
    value.as_object().cloned().or_else(|| {
        serde_json::from_str::<Value>(value.as_str()?)
            .ok()?
            .as_object()
            .cloned()
    })
}

fn scalar(root: &Map<String, Value>, key: &str) -> Option<Value> {
    let value = root.get(key)?.clone();
    if let Some(text) = value.as_str() {
        if let Ok(parsed) = serde_json::from_str::<Value>(text) {
            if !parsed.is_object() {
                return Some(parsed);
            }
        }
    }
    Some(value)
}

fn raw_pack_array(telemetry: &DeviceTelemetry) -> Vec<Option<Map<String, Value>>> {
    if telemetry.rest_value_is_nonnumeric("charging_pack_data_jdb") {
        return Vec::new();
    }
    scalar(&telemetry.raw, "charging_pack_data_jdb")
        .and_then(|value| {
            value.as_array().cloned().or_else(|| {
                serde_json::from_str::<Value>(value.as_str()?)
                    .ok()?
                    .as_array()
                    .cloned()
            })
        })
        .unwrap_or_default()
        .into_iter()
        .map(|value| value.as_object().cloned())
        .collect()
}

fn update_pack_cache(
    cache: &mut Map<String, Value>,
    telemetry: &DeviceTelemetry,
    fallback_packs: &[crate::ChargingPackStatus],
) {
    let pack_values = raw_pack_array(telemetry);
    for (index, pack) in pack_values.iter().take(PACK_COUNT).enumerate() {
        let Some(pack) = pack else {
            continue;
        };
        let pack_status = value_as_i64(pack.get("charging_pack_status")).unwrap_or(4);
        if pack_status == 4 {
            for suffix in ["status", "battery", "voltage", "current", "temp"] {
                cache.insert(format!("pack_{index}_{suffix}"), Value::Null);
            }
            continue;
        }
        cache.insert(
            format!("pack_{index}_status"),
            json!(pack_status_label(pack_status)),
        );
        match pack.get("charging_pack_battery") {
            None => {
                // Upstream's `dict.get(key, 0)` publishes zero when the field
                // is absent, while its conversion exception handler leaves a
                // prior value intact when a present field is malformed.
                cache.insert(format!("pack_{index}_battery"), json!(0));
            }
            Some(raw_battery) => {
                if let Some(battery) = value_as_i64(Some(raw_battery)) {
                    cache.insert(format!("pack_{index}_battery"), json!(battery));
                }
            }
        }
        for (source, suffix, precision) in [
            ("charging_pack_voltage", "voltage", 1),
            ("charging_pack_current", "current", 2),
            ("charging_pack_temp", "temp", 0),
        ] {
            let measured = match pack.get(source) {
                None => 0.0,
                Some(raw) => {
                    let Some(value) = number(raw) else { continue };
                    value
                }
            };
            let decoded = if suffix == "temp" {
                json!(measured as i64)
            } else {
                let Some(rounded) = round_ha_decimal(measured, precision) else {
                    continue;
                };
                json!(rounded)
            };
            cache.insert(format!("pack_{index}_{suffix}"), decoded);
        }
    }
    if pack_values.is_empty() {
        for pack in fallback_packs {
            if pack.index >= PACK_COUNT {
                continue;
            }
            cache.insert(
                format!("pack_{}_status", pack.index),
                pack.status.clone().map_or(Value::Null, Value::String),
            );
            cache.insert(
                format!("pack_{}_battery", pack.index),
                pack.battery_percentage
                    .map_or(Value::Null, |value| json!(value)),
            );
            cache.insert(
                format!("pack_{}_voltage", pack.index),
                pack.voltage.map_or(Value::Null, |value| json!(value)),
            );
        }
    }
}

fn invalidate_resynchronized_state(cache: &mut Map<String, Value>) {
    cache.insert("soc_percent".into(), Value::Null);
    cache.insert("host_percent".into(), Value::Null);
    cache.insert("add_bat_status_hm".into(), Value::Null);
    for index in 0..PACK_COUNT {
        for suffix in ["status", "battery", "voltage", "current", "temp"] {
            cache.insert(format!("pack_{index}_{suffix}"), Value::Null);
        }
    }
}

fn number(value: &Value) -> Option<f64> {
    let number = value
        .as_f64()
        .or_else(|| value.as_str()?.trim().parse().ok())?;
    number.is_finite().then_some(number)
}

fn round_ha_decimal(value: f64, precision: usize) -> Option<f64> {
    if !value.is_finite() {
        return None;
    }
    // Finite doubles at this magnitude have no fractional bits. Returning
    // them directly also avoids expanding a large exponent into a decimal.
    if value.abs() >= 9_007_199_254_740_992.0 {
        return Some(value);
    }
    // Formatting rounds the exact binary value to decimal precision with
    // ties-to-even. Scaling first can create a tie absent from the input.
    format!("{value:.precision$}").parse().ok()
}

fn value_as_i64(value: Option<&Value>) -> Option<i64> {
    value.and_then(crate::model::parse_python_integer)
}

fn read_only_setting_value(code: &str, value: &Value) -> Value {
    let labels: &[&str] = match code {
        "device_standy_times_as" => &["24 Hours", "48 Hours", "7 Days", "14 Days", "Always On"],
        "machine_screen_light_as" => &["5%", "20%", "50%", "80%", "100%"],
        "ac_output_voltage_io" => &["100V", "110V", "120V", "220V", "230V", "240V"],
        "ac_output_frequency_io" => &["50Hz", "60Hz"],
        "noastime_io" => &["Off", "1 Hour", "2 Hours", "3 Hours", "4 Hours"],
        _ => return value.clone(),
    };
    let Some(index) = value
        .as_bool()
        .map(i64::from)
        .or_else(|| value_as_i64(Some(value)))
    else {
        return Value::String(python_str(value));
    };
    labels.get(index as usize).map_or_else(
        || Value::String(python_str(value)),
        |label| Value::String((*label).into()),
    )
}

fn python_str(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        _ => python_repr(value),
    }
}

fn python_repr(value: &Value) -> String {
    match value {
        Value::Null => "None".into(),
        Value::Bool(true) => "True".into(),
        Value::Bool(false) => "False".into(),
        Value::Number(number) => number.to_string(),
        Value::String(text) => python_string_repr(text),
        Value::Array(values) => format!(
            "[{}]",
            values
                .iter()
                .map(python_repr)
                .collect::<Vec<_>>()
                .join(", ")
        ),
        Value::Object(values) => format!(
            "{{{}}}",
            values
                .iter()
                .map(|(key, value)| format!("{}: {}", python_string_repr(key), python_repr(value)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

fn python_string_repr(value: &str) -> String {
    let quote = if value.contains('\'') && !value.contains('"') {
        '"'
    } else {
        '\''
    };
    let mut result = String::with_capacity(value.len() + 2);
    result.push(quote);
    for character in value.chars() {
        match character {
            '\\' => result.push_str("\\\\"),
            '\n' => result.push_str("\\n"),
            '\r' => result.push_str("\\r"),
            '\t' => result.push_str("\\t"),
            character if character.is_control() && character as u32 <= 0xff => {
                result.push_str(&format!("\\x{:02x}", character as u32));
            }
            character if character.is_control() && character as u32 <= 0xffff => {
                result.push_str(&format!("\\u{:04x}", character as u32));
            }
            character if character == quote => {
                result.push('\\');
                result.push(character);
            }
            character => result.push(character),
        }
    }
    result.push(quote);
    result
}

fn bool_value(value: &Value) -> Option<bool> {
    match value {
        Value::Bool(value) => Some(*value),
        Value::Number(value) => Some(value.as_f64()? != 0.0),
        Value::String(value) => match value.trim().to_ascii_lowercase().as_str() {
            "on" | "true" | "t" | "1" | "yes" | "y" | "open" | "enabled" => Some(true),
            "off" | "false" | "f" | "0" | "no" | "n" | "close" | "closed" | "disabled" | "" => {
                Some(false)
            }
            _ => Some(true),
        },
        Value::Array(value) => Some(!value.is_empty()),
        Value::Object(value) => Some(!value.is_empty()),
        Value::Null => None,
    }
}

fn telemetry_switch_value(
    telemetry: &DeviceTelemetry,
    sensor: &str,
    raw_value: &Value,
) -> Option<bool> {
    let code = match sensor {
        "ac_switch" => "ac_switch_hm",
        "dc_switch" => "dc_switch_hm",
        "ups_mode" => "ups_status_hm",
        _ => return bool_value(raw_value),
    };
    telemetry
        .rest_bool_value(code)
        .or_else(|| bool_value(raw_value))
}

fn telemetry_bool_value(
    telemetry: &DeviceTelemetry,
    code: &str,
    raw_value: &Value,
) -> Option<bool> {
    if telemetry.rest_value_is_empty(code) {
        return None;
    }
    telemetry
        .rest_bool_value(code)
        .or_else(|| bool_value(raw_value))
}

fn format_minutes(minutes: i64) -> Option<String> {
    if !(0..65_535).contains(&minutes) {
        return None;
    }
    let days = minutes / 1440;
    let hours = (minutes % 1440) / 60;
    let remainder = minutes % 60;
    Some(if days > 0 {
        format!("{days}d{hours:02}h{remainder:02}m")
    } else {
        format!("{hours}h{remainder:02}m")
    })
}

fn format_quality(quality: MonitorQuality) -> &'static str {
    match quality {
        MonitorQuality::Telemetry => "telemetry",
        MonitorQuality::Partial => "partial",
        MonitorQuality::Stale => "stale",
        MonitorQuality::Offline => "offline",
    }
}

fn is_wb_device(device: &Device) -> bool {
    let product_name = device.product_name.trim();
    let model = if product_name.is_empty() {
        &device.device_name
    } else {
        product_name
    };
    model
        .split(|character: char| !character.is_ascii_alphanumeric())
        .any(|part| part.eq_ignore_ascii_case("WB12200"))
}

fn device_status_label(code: i64) -> String {
    match code {
        0 => "Shut Down",
        1 => "Charging",
        2 => "DC Discharge",
        3 => "AC Discharge",
        4 => "Standby",
        5 => "Conservation",
        _ => return code.to_string(),
    }
    .into()
}

fn pack_status_label(code: i64) -> String {
    match code {
        0 => "No Charge",
        1 => "Cascade Charging",
        2 => "Balance No Charge",
        3 => "Balanced Charging",
        4 => "No Connection",
        _ => return code.to_string(),
    }
    .into()
}

const WB_CHARGE_VOLTAGE: &[(i64, &str)] = &[
    (0, "12.8V"),
    (1, "13.2V"),
    (2, "13.6V"),
    (3, "14.0V"),
    (4, "14.4V"),
    (5, "14.6V"),
];
const WB_DISCHARGE_VOLTAGE: &[(i64, &str)] = &[
    (0, "10.4V"),
    (1, "10.8V"),
    (2, "11.2V"),
    (3, "11.6V"),
    (4, "12.0V"),
];
const WB_CHARGE_CURRENT: &[(i64, &str)] = &[
    (0, "50A"),
    (1, "60A"),
    (2, "70A"),
    (3, "80A"),
    (4, "90A"),
    (5, "100A"),
    (6, "110A"),
    (7, "120A"),
];
const WB_DISCHARGE_CURRENT: &[(i64, &str)] = &[
    (0, "80A"),
    (1, "100A"),
    (2, "120A"),
    (3, "140A"),
    (4, "160A"),
    (5, "180A"),
    (6, "200A"),
    (7, "220A"),
];
const WB_HEATING_MODE: &[(i64, &str)] = &[(0, "Charging Heating"), (1, "Keep Warm")];

fn decode_enum(value: &Value, labels: &[(i64, &str)]) -> String {
    value_as_i64(Some(value))
        .and_then(|code| {
            labels
                .iter()
                .find(|(candidate, _)| *candidate == code)
                .map(|(_, label)| (*label).to_owned())
        })
        .unwrap_or_else(|| {
            value
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| value.to_string())
        })
}

fn fault_alarm_label(value: &Value) -> String {
    const LABELS: &[&str] = &[
        "Normal",
        "Battery Over-Temperature",
        "Battery Overvoltage",
        "Battery Undervoltage",
        "Battery Short Circuit",
        "Charge Overcurrent",
        "Discharge Overcurrent",
        "Charger Input Overvoltage",
        "Charger Input Overcurrent",
        "Charger Output Overvoltage",
        "Charger Output Overcurrent",
        "Charger Output Short Circuit",
        "Charger Input Undervoltage",
        "Charger Overheating",
        "DC Output Short Circuit",
        "DC Output Overvoltage",
        "DC Output Overcurrent",
        "DC Output Over-Temperature",
    ];
    value_as_i64(Some(value))
        .and_then(|code| usize::try_from(code).ok())
        .and_then(|index| LABELS.get(index).copied())
        .map(str::to_owned)
        .unwrap_or_else(|| format!("Fault {value}"))
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;
    use crate::ChargingPackStatus;

    #[derive(Default)]
    struct FakePublisher {
        messages: Mutex<Vec<HaMqttMessage>>,
        fail_topic: Mutex<Option<String>>,
    }

    struct QueueOnlyPublisher;

    #[async_trait]
    impl HaMqttPublisher for QueueOnlyPublisher {
        async fn publish(&self, _message: HaMqttMessage) -> Result<()> {
            Ok(())
        }
    }

    #[async_trait]
    impl HaMqttPublisher for FakePublisher {
        async fn publish(&self, message: HaMqttMessage) -> Result<()> {
            if self.fail_topic.lock().unwrap().as_deref() == Some(&message.topic) {
                return Err(PecronError::Transport("fake broker publish failure".into()));
            }
            self.messages.lock().unwrap().push(message);
            Ok(())
        }

        async fn publish_confirmed(&self, message: HaMqttMessage) -> Result<()> {
            self.publish(message).await
        }
    }

    #[derive(Default)]
    struct FakeAvailabilityClock(Mutex<Duration>);

    impl FakeAvailabilityClock {
        fn advance_seconds(&self, seconds: u64) {
            *self.0.lock().unwrap() += Duration::from_secs(seconds);
        }
    }

    impl EnergyClock for FakeAvailabilityClock {
        fn now(&self) -> Duration {
            *self.0.lock().unwrap()
        }
    }

    fn device(product: &str) -> Device {
        Device {
            device_name: "Camp Station".into(),
            product_key: product.into(),
            device_key: "AABBCCDDEEFF".into(),
            product_name: "E3800LFP".into(),
            device_sn: Some("SN-123".into()),
            firmware_version: Some("1.2.3".into()),
            ..Device::default()
        }
    }

    fn property(code: &str, data_type: &str, writable: bool) -> TslProperty {
        TslProperty {
            datapoint_id: None,
            code: code.into(),
            name: code.into(),
            data_type: data_type.into(),
            sub_type: if writable { "RW" } else { "R" }.into(),
            writable,
            specs: None,
            enum_values: Vec::new(),
            int_spec: None,
        }
    }

    fn status(
        device_key: &str,
        telemetry: Option<DeviceTelemetry>,
        quality: MonitorQuality,
    ) -> DeviceStatus {
        DeviceStatus {
            device_key: device_key.into(),
            device_name: "Camp Station".into(),
            product_name: "E3800LFP".into(),
            model: "E3800LFP".into(),
            source: None,
            cloud_availability: None,
            quality,
            observed_age_seconds: Some(0),
            telemetry,
            fresh_observations: None,
            mqtt_resync: None,
            mqtt_ingress_resync: None,
            mqtt_gap_generation: None,
            source_outcomes: Vec::new(),
            battery_capacity_wh: None,
            net_battery_power_w: None,
            discharge_time_minutes: None,
            discharge_time_unreliable_from_local: false,
            charge_time_minutes: None,
            estimated_empty_minutes: None,
            estimated_full_minutes: None,
            charging_packs: Vec::<ChargingPackStatus>::new(),
        }
    }

    fn bridge() -> (Arc<FakePublisher>, HomeAssistantBridge<FakePublisher>) {
        let publisher = Arc::new(FakePublisher::default());
        let bridge =
            HomeAssistantBridge::new(publisher.clone(), HomeAssistantMqttConfig::default())
                .unwrap();
        (publisher, bridge)
    }

    fn config_for(publisher: &FakePublisher, suffix: &str) -> Value {
        let messages = publisher.messages.lock().unwrap();
        let message = messages
            .iter()
            .rev()
            .find(|message| message.topic.ends_with(suffix) && !message.payload.is_empty())
            .unwrap_or_else(|| {
                panic!(
                    "no non-empty discovery message for {suffix}; matching messages: {:?}",
                    messages
                        .iter()
                        .filter(|message| message.topic.ends_with(suffix))
                        .map(|message| (&message.topic, &message.payload))
                        .collect::<Vec<_>>()
                )
            });
        serde_json::from_str(&message.payload).unwrap()
    }

    #[test]
    fn app_config_maps_energy_opt_in_path_gap_and_defaults() {
        let persisted = crate::config::HomeAssistantConfig {
            discovery_prefix: Some("custom-ha".into()),
            clear_discovery_on_startup: Some(false),
            stale_after_seconds: Some(420.25),
            energy_sensors: true,
            energy_state_path: Some(PathBuf::from("/tmp/energy.json")),
            energy_max_gap_seconds: Some(321.5),
            ..crate::config::HomeAssistantConfig::default()
        };
        let config = HomeAssistantMqttConfig::from_app_config(&persisted).unwrap();
        assert_eq!(config.discovery_prefix, "custom-ha");
        assert!(!config.clear_discovery_on_connect);
        assert_eq!(config.stale_after, Duration::from_millis(420_250));
        assert_eq!(
            config.bridge_availability_topic(),
            "pecron/bridge/availability"
        );
        assert!(config.energy_sensors);
        assert_eq!(
            config.energy_state_path,
            Some(PathBuf::from("/tmp/energy.json"))
        );
        assert_eq!(config.energy_max_gap, Duration::from_millis(321_500));

        let invalid = crate::config::HomeAssistantConfig {
            energy_sensors: true,
            energy_max_gap_seconds: Some(0.0),
            ..crate::config::HomeAssistantConfig::default()
        };
        assert!(HomeAssistantMqttConfig::from_app_config(&invalid).is_err());

        let invalid_stale_after = crate::config::HomeAssistantConfig {
            stale_after_seconds: Some(0.0),
            ..crate::config::HomeAssistantConfig::default()
        };
        assert!(HomeAssistantMqttConfig::from_app_config(&invalid_stale_after).is_err());

        let disabled_invalid = crate::config::HomeAssistantConfig {
            energy_max_gap_seconds: Some(f64::NAN),
            ..crate::config::HomeAssistantConfig::default()
        };
        assert_eq!(
            HomeAssistantMqttConfig::from_app_config(&disabled_invalid)
                .unwrap()
                .energy_max_gap,
            DEFAULT_ENERGY_MAX_GAP
        );
    }

    #[test]
    fn direct_energy_config_rejects_empty_path_only_when_enabled() {
        let config = HomeAssistantMqttConfig {
            energy_state_path: Some(PathBuf::new()),
            ..HomeAssistantMqttConfig::default()
        };
        assert!(config.validate().is_ok());
        let enabled = HomeAssistantMqttConfig {
            energy_sensors: true,
            ..config
        };
        assert!(enabled.validate().is_err());
    }

    #[tokio::test]
    async fn discovery_has_stable_device_identity_and_ha_metadata() {
        let (publisher, mut bridge) = bridge();
        bridge
            .publish_discovery(&device("PK-1"), &[property("total_energy", "FLOAT", false)])
            .await
            .unwrap();
        let config = config_for(&publisher, "/sensor/pecron_AABBCCDDEEFF/battery/config");
        assert_eq!(config["unique_id"], "pecron_AABBCCDDEEFF_battery");
        assert_eq!(config["device"]["manufacturer"], "Pecron");
        assert_eq!(config["device"]["serial_number"], "AABBCCDDEEFF");
        assert_eq!(
            config["device"]["identifiers"],
            json!(["pecron_AABBCCDDEEFF"])
        );
        assert_eq!(
            config["availability"],
            json!([
                {"topic": "pecron/bridge/availability"},
                {"topic": "pecron/AABBCCDDEEFF/availability"}
            ])
        );
        assert_eq!(config["availability_mode"], "all");
        assert_eq!(config["state_class"], "measurement");
        assert!(
            publisher
                .messages
                .lock()
                .unwrap()
                .iter()
                .all(|message| message.retain && message.qos == 1)
        );
    }

    #[tokio::test]
    async fn discovery_clear_once_per_process_survives_preconnect_and_reconnects() {
        let (publisher, mut bridge) = bridge();
        let target = device("PK-1");
        let tsl = [property("ac_switch_hm", "BOOL", true)];
        let battery_topic = "homeassistant/sensor/pecron_AABBCCDDEEFF/battery/config";

        // The add-on registers discovery before the MQTT event loop's first
        // ConnAck. That first pass performs cleanup and records current topics.
        bridge.publish_discovery(&target, &tsl).await.unwrap();
        let first_pass = publisher.messages.lock().unwrap().clone();
        let first_battery = first_pass
            .iter()
            .filter(|message| message.topic == battery_topic)
            .map(|message| message.payload.as_str())
            .collect::<Vec<_>>();
        assert_eq!(first_battery.len(), 2);
        assert_eq!(first_battery[0], "");
        assert!(!first_battery[1].is_empty());
        assert!(
            !bridge.devices[&target.device_key]
                .command_bindings
                .is_empty()
        );

        // Initial ConnAck replays configs/state but must not clear configs a
        // second time just because the bridge saw its first broker connection.
        publisher.messages.lock().unwrap().clear();
        bridge.on_connected().await.unwrap();
        let first_connect = publisher.messages.lock().unwrap().clone();
        let connected_battery = first_connect
            .iter()
            .filter(|message| message.topic == battery_topic)
            .map(|message| message.payload.as_str())
            .collect::<Vec<_>>();
        assert_eq!(connected_battery.len(), 1);
        assert!(!connected_battery[0].is_empty());
        assert!(
            first_connect.iter().any(|message| {
                message.topic.ends_with("/config") && message.payload.is_empty()
            })
        );

        // A later broker reconnect has the same replay behavior, including
        // stale known-topic cleanup, without clearing active configs.
        publisher.messages.lock().unwrap().clear();
        bridge.on_connected().await.unwrap();
        let reconnect = publisher.messages.lock().unwrap().clone();
        let reconnected_battery = reconnect
            .iter()
            .filter(|message| message.topic == battery_topic)
            .map(|message| message.payload.as_str())
            .collect::<Vec<_>>();
        assert_eq!(reconnected_battery.len(), 1);
        assert!(!reconnected_battery[0].is_empty());
        assert!(
            reconnect.iter().any(|message| {
                message.topic.ends_with("/config") && message.payload.is_empty()
            })
        );
        assert!(
            !bridge.devices[&target.device_key]
                .command_bindings
                .is_empty()
        );
    }

    #[tokio::test]
    async fn discovery_clear_once_per_process_retries_failed_cleanup() {
        let publisher = Arc::new(FakePublisher::default());
        let target = device("PK-1");
        let battery_topic = "homeassistant/sensor/pecron_AABBCCDDEEFF/battery/config";
        *publisher.fail_topic.lock().unwrap() = Some(battery_topic.into());
        let mut bridge =
            HomeAssistantBridge::new(publisher.clone(), HomeAssistantMqttConfig::default())
                .unwrap();

        assert!(bridge.publish_discovery(&target, &[]).await.is_err());
        assert!(
            !bridge
                .discovery_cleared_devices
                .contains(&target.device_key)
        );
        *publisher.fail_topic.lock().unwrap() = None;
        bridge.publish_discovery(&target, &[]).await.unwrap();

        let battery_payloads = publisher
            .messages
            .lock()
            .unwrap()
            .iter()
            .filter(|message| message.topic == battery_topic)
            .map(|message| message.payload.clone())
            .collect::<Vec<_>>();
        assert_eq!(battery_payloads.len(), 2);
        assert_eq!(battery_payloads[0], "");
        assert!(!battery_payloads[1].is_empty());
        assert!(
            bridge
                .discovery_cleared_devices
                .contains(&target.device_key)
        );
    }

    #[tokio::test]
    async fn discovery_clear_once_sweeps_each_inactive_topic_once_per_pass() {
        let target = device("PK-1");
        let tsl = [property("ac_switch_hm", "BOOL", true)];
        let legacy = "homeassistant/switch/pecron_AABBCCDDEEFF/beep/config";
        for managed in [false, true] {
            for clear_on_startup in [false, true] {
                let publisher = Arc::new(FakePublisher::default());
                let mut bridge = HomeAssistantBridge::new(
                    publisher.clone(),
                    HomeAssistantMqttConfig {
                        clear_discovery_on_connect: clear_on_startup,
                        ..HomeAssistantMqttConfig::default()
                    },
                )
                .unwrap();
                bridge.register_device(&target, &tsl).unwrap();

                for first_pass in [true, false] {
                    if managed {
                        bridge.publish_connection_discovery().await.unwrap();
                    } else {
                        bridge.publish_discovery(&target, &tsl).await.unwrap();
                    }
                    let active = &bridge.devices[&target.device_key].config_topics;
                    let known = bridge.known_discovery_topics(&target);
                    assert!(known.contains(legacy));
                    assert!(!active.contains(legacy));

                    let messages = std::mem::take(&mut *publisher.messages.lock().unwrap());
                    let mut by_topic: HashMap<&str, Vec<&str>> = HashMap::new();
                    for message in &messages {
                        assert!(message.retain && message.qos == 1);
                        by_topic
                            .entry(&message.topic)
                            .or_default()
                            .push(&message.payload);
                    }
                    let expected_active_count = if first_pass && clear_on_startup { 2 } else { 1 };
                    for topic in active {
                        let payloads = by_topic[topic.as_str()].as_slice();
                        assert_eq!(payloads.len(), expected_active_count, "{topic}");
                        if expected_active_count == 2 {
                            assert_eq!(payloads[0], "", "{topic}");
                        }
                        assert!(!payloads.last().unwrap().is_empty(), "{topic}");
                    }
                    for stale in known.difference(active) {
                        assert_eq!(by_topic[stale.as_str()], [""], "{stale}");
                    }
                    assert_eq!(by_topic.len(), known.union(active).count());
                }
            }
        }
    }

    #[tokio::test]
    async fn discovery_clear_once_still_sweeps_topics_outside_the_confirmed_startup_set() {
        let (publisher, mut bridge) = bridge();
        let target = device("PK-1");
        let mut later = device("PK-2");
        later.device_key = "112233445566".into();
        bridge.register_device(&target, &[]).unwrap();
        bridge.register_device(&later, &[]).unwrap();
        // A direct call for target clears both devices, but only replays target.
        bridge.publish_discovery(&target, &[]).await.unwrap();
        let late_owned_topic = "homeassistant/sensor/pecron_112233445566/old_extra/config";
        bridge
            .devices
            .get_mut(&later.device_key)
            .unwrap()
            .config_topics
            .insert(late_owned_topic.into());
        publisher.messages.lock().unwrap().clear();

        bridge.publish_discovery(&later, &[]).await.unwrap();
        let messages = publisher.messages.lock().unwrap();
        assert_eq!(
            messages
                .iter()
                .filter(|message| {
                    message.topic == late_owned_topic && message.payload.is_empty()
                })
                .count(),
            1
        );
        assert!(!messages.iter().any(|message| {
            message.topic == "homeassistant/switch/pecron_112233445566/beep/config"
        }));
    }

    #[tokio::test]
    async fn queue_only_publisher_cannot_claim_initial_cleanup_confirmation() {
        let publisher = Arc::new(QueueOnlyPublisher);
        let mut bridge =
            HomeAssistantBridge::new(publisher, HomeAssistantMqttConfig::default()).unwrap();
        let target = device("PK-1");

        let error = bridge.publish_discovery(&target, &[]).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("does not support broker-confirmed")
        );
        assert!(bridge.initial_discovery_cleanup_pending());
    }

    #[tokio::test]
    async fn direct_library_calls_cannot_publish_while_any_initial_cleanup_is_unconfirmed() {
        let (publisher, mut bridge) = bridge();
        let target = device("PK-1");
        let mut other = device("PK-2");
        other.device_key = "112233445566".into();
        bridge.register_device(&target, &[]).unwrap();
        bridge.register_device(&other, &[]).unwrap();

        let failing_cleanup = "homeassistant/sensor/pecron_112233445566/battery/config";
        *publisher.fail_topic.lock().unwrap() = Some(failing_cleanup.into());
        assert!(bridge.publish_discovery(&target, &[]).await.is_err());
        assert!(bridge.initial_discovery_cleanup_pending());
        assert!(
            publisher
                .messages
                .lock()
                .unwrap()
                .iter()
                .all(|message| message.payload.is_empty())
        );

        // The standalone bridge still accepts telemetry into its local cache,
        // but it must not publish state, availability, or deferred discovery
        // after a cleanup tombstone failed for another registered device.
        publisher.messages.lock().unwrap().clear();
        let telemetry = DeviceTelemetry::from_json(&json!({
            "battery_percentage": 73,
            "voltage": 51.8,
            "dc_data_input_hm": {
                "gx16mf2_input_voltage": 0,
                "gx16mf2_input_current": 1,
                "gx16mf2_input_power": 12
            },
            "charging_pack_data_jdb": [{
                "charging_pack_status": 3,
                "charging_pack_battery": 90,
                "charging_pack_voltage": 52,
                "charging_pack_current": 1.2,
                "charging_pack_temp": 29
            }]
        }))
        .unwrap();
        assert!(
            bridge
                .publish_status(
                    &target,
                    &status(
                        &target.device_key,
                        Some(telemetry),
                        MonitorQuality::Telemetry,
                    ),
                )
                .await
                .is_err()
        );
        assert!(bridge.cached_state(&target.device_key).is_some());
        assert!(bridge.check_availability().await.is_err());
        assert!(bridge.mark_offline(&target).await.is_err());
        assert!(bridge.mark_bridge_offline().await.is_err());
        assert!(publisher.messages.lock().unwrap().iter().all(|message| {
            message.topic.starts_with("homeassistant/") && message.payload.is_empty()
        }));
    }

    #[tokio::test]
    async fn failed_initial_cleanup_suppresses_all_discovery_and_deferred_replay() {
        let (publisher, mut bridge) = bridge();
        let target = device("PK-1");
        let mut other = device("PK-2");
        other.device_key = "112233445566".into();
        bridge.register_device(&target, &[]).unwrap();
        bridge.register_device(&other, &[]).unwrap();
        bridge.begin_connection_replay();

        let failing_cleanup = "homeassistant/sensor/pecron_112233445566/battery/config".to_owned();
        *publisher.fail_topic.lock().unwrap() = Some(failing_cleanup);
        assert!(bridge.publish_connection_discovery().await.is_err());
        assert!(bridge.initial_discovery_cleanup_pending());
        assert!(
            publisher
                .messages
                .lock()
                .unwrap()
                .iter()
                .all(|message| message.payload.is_empty())
        );

        // Telemetry still updates the local cache during the cleanup barrier,
        // but dynamic port/pack discovery and retained state remain deferred.
        publisher.messages.lock().unwrap().clear();
        let telemetry = DeviceTelemetry::from_json(&json!({
            "battery_percentage": 73,
            "voltage": 51.8,
            "dc_data_input_hm": {
                "gx16mf2_input_voltage": 0,
                "gx16mf2_input_current": 1,
                "gx16mf2_input_power": 12
            },
            "charging_pack_data_jdb": [{
                "charging_pack_status": 3,
                "charging_pack_battery": 90,
                "charging_pack_voltage": 52,
                "charging_pack_current": 1.2,
                "charging_pack_temp": 29
            }]
        }))
        .unwrap();
        bridge
            .publish_status(
                &target,
                &status(
                    &target.device_key,
                    Some(telemetry),
                    MonitorQuality::Telemetry,
                ),
            )
            .await
            .unwrap();
        assert!(bridge.cached_state(&target.device_key).is_some());
        assert!(publisher.messages.lock().unwrap().is_empty());

        *publisher.fail_topic.lock().unwrap() = None;
        bridge.publish_connection_discovery().await.unwrap();
        assert!(!bridge.initial_discovery_cleanup_pending());
        bridge.on_connected_after_discovery().await.unwrap();
        let messages = publisher.messages.lock().unwrap();
        for suffix in [
            "battery/config",
            "gx16mf2_input_power/config",
            "pack_0_voltage/config",
            "state",
        ] {
            assert!(
                messages.iter().any(|message| {
                    message.topic.ends_with(suffix)
                        && (!message.topic.ends_with("/config") || !message.payload.is_empty())
                }),
                "successful cleanup retry replays {suffix}"
            );
        }
    }

    #[tokio::test]
    async fn discovery_clear_once_per_process_respects_disabled_setting() {
        let publisher = Arc::new(FakePublisher::default());
        let target = device("PK-1");
        let battery_topic = "homeassistant/sensor/pecron_AABBCCDDEEFF/battery/config";
        let mut bridge = HomeAssistantBridge::new(
            publisher.clone(),
            HomeAssistantMqttConfig {
                clear_discovery_on_connect: false,
                ..HomeAssistantMqttConfig::default()
            },
        )
        .unwrap();

        bridge.publish_discovery(&target, &[]).await.unwrap();
        let messages = publisher.messages.lock().unwrap();
        let battery_payloads = messages
            .iter()
            .filter(|message| message.topic == battery_topic)
            .map(|message| message.payload.as_str())
            .collect::<Vec<_>>();
        assert_eq!(battery_payloads.len(), 1);
        let battery_config: Value = serde_json::from_str(battery_payloads[0]).unwrap();
        assert_eq!(battery_config["unique_id"], "pecron_AABBCCDDEEFF_battery");
        assert!(
            messages
                .iter()
                .any(|message| message.topic.ends_with("/config") && message.payload.is_empty())
        );
    }

    #[tokio::test]
    async fn controls_are_exposed_only_for_known_writable_tsl_codes() {
        let (publisher, mut bridge) = bridge();
        let mut tsl = vec![
            property("ac_switch_hm", "BOOL", true),
            property("dc_switch_hm", "BOOL", false),
            property("unrecognized_switch", "BOOL", true),
        ];
        tsl.push(property("eco_quite_mode_as", "BOOL", true));
        bridge
            .publish_discovery(&device("PK-1"), &tsl)
            .await
            .unwrap();
        let messages = publisher.messages.lock().unwrap();
        let topics: Vec<_> = messages
            .iter()
            .filter(|message| !message.payload.is_empty())
            .map(|message| message.topic.as_str())
            .collect();
        assert!(topics.contains(&"homeassistant/switch/pecron_AABBCCDDEEFF/ac/config"));
        assert!(topics.contains(&"homeassistant/switch/pecron_AABBCCDDEEFF/eco_mode/config"));
        assert!(!topics.contains(&"homeassistant/switch/pecron_AABBCCDDEEFF/dc/config"));
        assert!(
            !topics
                .iter()
                .any(|topic| topic.contains("unrecognized_switch"))
        );
    }

    #[tokio::test]
    async fn upstream_default_tsl_supports_ha_discovery_and_command_parsing() {
        let (publisher, mut bridge) = bridge();
        let target = device("PK-1");
        let defaults = crate::controls::default_control_tsl();

        bridge.publish_discovery(&target, &defaults).await.unwrap();

        let ac = config_for(&publisher, "/switch/pecron_AABBCCDDEEFF/ac/config");
        assert_eq!(ac["command_topic"], "pecron/AABBCCDDEEFF/ac/set");
        let ac_command = bridge
            .parse_command("pecron/AABBCCDDEEFF/ac/set", "ON")
            .unwrap();
        assert_eq!(ac_command.property_code, "ac_switch_hm");
        assert_eq!(ac_command.value, PropertyValue::Bool(true));
        let auto_dim = bridge
            .parse_command("pecron/AABBCCDDEEFF/auto_light_flag_as/set", "OFF")
            .unwrap();
        assert_eq!(auto_dim.property_code, "auto_light_flag_as");
        assert_eq!(auto_dim.value, PropertyValue::Bool(false));
    }

    #[tokio::test]
    async fn category_and_state_class_rules_match_upstream_contract() {
        let (publisher, mut bridge) = bridge();
        bridge
            .publish_discovery(&device("PK-1"), &[property("total_energy", "FLOAT", false)])
            .await
            .unwrap();
        let sensor = config_for(&publisher, "/sensor/pecron_AABBCCDDEEFF/ac_input/config");
        assert_eq!(sensor["entity_category"], "diagnostic");
        assert_eq!(sensor["state_class"], "measurement");
        let pack_spec = pack_entity_specs(0)
            .into_iter()
            .find(|spec| spec.key == "pack_0_voltage")
            .unwrap();
        let pack = bridge.discovery_config(&device("PK-1"), &pack_spec);
        assert_eq!(pack["entity_category"], "diagnostic");
        let label = EntitySpec::sensor(
            "charging_limit_voltage",
            "Charging Limit Voltage",
            Some("voltage"),
            Some("V"),
            "charging_limit_voltage",
        );
        let config = bridge.discovery_config(&device("WB12200"), &label);
        assert!(config.get("state_class").is_none());
        let energy = config_for(
            &publisher,
            "/sensor/pecron_AABBCCDDEEFF/total_energy/config",
        );
        assert_eq!(energy["state_class"], "total_increasing");
    }

    #[tokio::test]
    async fn unknown_model_ports_are_deferred_then_discovered_once_with_zeros() {
        let (publisher, mut bridge) = bridge();
        let target = device("PK-1");
        bridge.publish_discovery(&target, &[]).await.unwrap();
        let discovery_before = publisher
            .messages
            .lock()
            .unwrap()
            .iter()
            .filter(|message| message.topic.contains("gx16mf2") && !message.payload.is_empty())
            .count();
        assert_eq!(discovery_before, 0);
        let telemetry = DeviceTelemetry::from_json(&json!({"dc_data_input_hm":{"gx16mf2_input_voltage":0,"gx16mf2_input_current":0,"gx16mf2_input_power":0}})).unwrap();
        bridge
            .publish_status(
                &target,
                &status(
                    &target.device_key,
                    Some(telemetry.clone()),
                    MonitorQuality::Telemetry,
                ),
            )
            .await
            .unwrap();
        bridge
            .publish_status(
                &target,
                &status(
                    &target.device_key,
                    Some(telemetry),
                    MonitorQuality::Telemetry,
                ),
            )
            .await
            .unwrap();
        let topics = publisher
            .messages
            .lock()
            .unwrap()
            .iter()
            .filter(|message| {
                message.topic.ends_with("/config")
                    && message.topic.contains("gx16mf2")
                    && !message.payload.is_empty()
            })
            .count();
        assert_eq!(topics, 3);
        publisher.messages.lock().unwrap().clear();
        bridge.on_connected().await.unwrap();
        let replayed = publisher
            .messages
            .lock()
            .unwrap()
            .iter()
            .filter(|message| {
                message.topic.ends_with("/config")
                    && message.topic.contains("gx16mf2")
                    && !message.payload.is_empty()
            })
            .count();
        assert_eq!(replayed, 3);
        let state: Value = serde_json::from_str(
            &publisher
                .messages
                .lock()
                .unwrap()
                .iter()
                .rev()
                .find(|message| message.topic.ends_with("/state"))
                .unwrap()
                .payload,
        )
        .unwrap();
        assert_eq!(state["gx16mf2_input_power"].as_f64(), Some(0.0));
    }

    #[tokio::test]
    async fn failed_deferred_port_config_retries_without_a_second_sensor_observation() {
        let (publisher, mut bridge) = bridge();
        let target = device("PK-1");
        bridge.publish_discovery(&target, &[]).await.unwrap();
        let failed_topic = "homeassistant/sensor/pecron_AABBCCDDEEFF/gx16mf2_input_current/config";
        *publisher.fail_topic.lock().unwrap() = Some(failed_topic.into());
        let telemetry = DeviceTelemetry::from_json(&json!({"dc_data_input_hm":{"gx16mf2_input_voltage":0,"gx16mf2_input_current":1,"gx16mf2_input_power":12}})).unwrap();
        assert!(
            bridge
                .publish_status(
                    &target,
                    &status(
                        &target.device_key,
                        Some(telemetry),
                        MonitorQuality::Telemetry,
                    ),
                )
                .await
                .is_err()
        );

        *publisher.fail_topic.lock().unwrap() = None;
        bridge
            .publish_status(
                &target,
                &status(&target.device_key, None, MonitorQuality::Offline),
            )
            .await
            .unwrap();
        let messages = publisher.messages.lock().unwrap();
        for suffix in ["voltage", "current", "power"] {
            assert!(messages.iter().any(|message| {
                message
                    .topic
                    .ends_with(&format!("gx16mf2_input_{suffix}/config"))
                    && !message.payload.is_empty()
            }));
        }
    }

    #[tokio::test]
    async fn state_merge_preserves_observed_values_and_clears_disconnected_packs() {
        let (publisher, mut bridge) = bridge();
        let target = device("PK-1");
        bridge.publish_discovery(&target, &[]).await.unwrap();
        let first = DeviceTelemetry::from_json(&json!({
            "battery_percentage":73,
            "voltage":51.8,
            "ac_data_input_hm":{"ac_input_power":12},
            "dc_data_input_hm":{"dc_input_power":4},
            "charging_pack_data_jdb":[{"charging_pack_status":3,"charging_pack_battery":90,"charging_pack_voltage":52,"charging_pack_current":1.2,"charging_pack_temp":29},{"charging_pack_status":4}]
        })).unwrap();
        bridge
            .publish_status(
                &target,
                &status(&target.device_key, Some(first), MonitorQuality::Telemetry),
            )
            .await
            .unwrap();
        let update = DeviceTelemetry::from_json(&json!({"voltage":0,"host_packet_data_jdb":{"host_packet_voltage":0,"host_packet_electric_percentage":80},"charging_pack_data_jdb":[{"charging_pack_status":3,"charging_pack_battery":91},{"charging_pack_status":4}]})).unwrap();
        bridge
            .publish_status(
                &target,
                &status(&target.device_key, Some(update), MonitorQuality::Partial),
            )
            .await
            .unwrap();
        let state = bridge.cached_state(&target.device_key).unwrap();
        assert_eq!(state["voltage"], 51.8);
        assert_eq!(state["pack_1_battery"], Value::Null);
        assert_eq!(state["host_percent"], 80);
        assert_eq!(state["soc_percent"], 73);
        assert_eq!(state["total_input_power"], 16);
        let _ = publisher;
    }

    #[tokio::test]
    async fn host_only_standalone_soc_tracks_host_and_status_infers_live_activity() {
        let (publisher, mut bridge) = bridge();
        let target = device("PK-1");
        bridge.publish_discovery(&target, &[]).await.unwrap();
        let telemetry = DeviceTelemetry::from_json(&json!({
            "host_packet_data_jdb":{"host_packet_electric_percentage":61,"host_packet_voltage":52.1},
            "device_status_hm":0,
            "total_input_power":2,
            "ac_data_input_hm":{"ac_input_power":0},
            "dc_data_input_hm":{"dc_input_power":2},
            "ac_data_output_hm":{"ac_output_power":0},
            "dc_data_output_hm":{"dc_output_power":0}
        })).unwrap();
        bridge
            .publish_status(
                &target,
                &status(
                    &target.device_key,
                    Some(telemetry),
                    MonitorQuality::Telemetry,
                ),
            )
            .await
            .unwrap();
        let state = bridge.cached_state(&target.device_key).unwrap();
        assert_eq!(state["soc_percent"], 61);
        assert_eq!(state["device_status_hm"], "Charging");
        assert_eq!(state["remain_hm"], Value::Null);
        let latest = publisher
            .messages
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|message| message.topic.ends_with("/availability"))
            .unwrap()
            .payload
            .clone();
        assert_eq!(latest, "online");
    }

    #[tokio::test]
    async fn alert_only_delayed_mqtt_observation_cannot_regress_ha_soc_or_pack_state() {
        let (_, mut bridge) = bridge();
        let target = device("PK-1");
        bridge.publish_discovery(&target, &[]).await.unwrap();

        let current_local = DeviceTelemetry::from_json(&json!({
            "battery_percentage": 80,
            "battery_temp": 22,
            "host_packet_data_jdb": {
                "host_packet_electric_percentage": 80,
                "host_packet_voltage": 52.4
            }
        }))
        .unwrap();
        let delayed_mqtt = DeviceTelemetry::from_json(&json!({
            "battery_percentage": 10,
            "battery_temp": 20,
            "charging_pack_data_jdb": [{
                "charging_pack_status": 3,
                "charging_pack_battery": 10,
                "charging_pack_voltage": 48,
                "charging_pack_current": 1.0
            }]
        }))
        .unwrap();
        let mut delayed = crate::transport::selection::FreshTelemetryObservation {
            source: crate::transport::selection::TransportKind::CloudMqtt,
            telemetry: delayed_mqtt,
            ..crate::transport::selection::FreshTelemetryObservation::default()
        };
        delayed.alert_only = true;
        let current_packet = crate::transport::selection::FreshTelemetryObservation {
            source: crate::transport::selection::TransportKind::Wifi,
            telemetry: current_local.clone(),
            ..crate::transport::selection::FreshTelemetryObservation::default()
        };
        let mut initial = status(
            &target.device_key,
            Some(current_local.clone()),
            MonitorQuality::Telemetry,
        );
        initial.source = Some(crate::transport::selection::TransportKind::Wifi);
        initial.fresh_observations = Some(vec![current_packet]);
        bridge.publish_status(&target, &initial).await.unwrap();

        let mut observed = status(
            &target.device_key,
            Some(current_local),
            MonitorQuality::Telemetry,
        );
        observed.source = Some(crate::transport::selection::TransportKind::Wifi);
        observed.fresh_observations = Some(vec![delayed]);

        bridge.publish_status(&target, &observed).await.unwrap();
        let state = bridge.cached_state(&target.device_key).unwrap();
        assert_eq!(state["soc_percent"], 80);
        assert!(
            state
                .get("pack_0_status")
                .is_none_or(serde_json::Value::is_null)
        );
    }

    #[tokio::test]
    async fn telemetry_rounding_matches_home_assistant_upstream_state_contract() {
        let (_, mut bridge) = bridge();
        let target = device("PK-1");
        bridge.publish_discovery(&target, &[]).await.unwrap();
        let telemetry = DeviceTelemetry::from_json(&json!({
            "voltage":52.46,
            "battery_temp":24.9,
            "total_input_power":11.9,
            "host_packet_data_jdb":{"host_packet_current":1.236},
            "dc_data_input_hm":{"gx16mf1_input_power":3.9}
        }))
        .unwrap();
        bridge
            .publish_status(
                &target,
                &status(
                    &target.device_key,
                    Some(telemetry),
                    MonitorQuality::Telemetry,
                ),
            )
            .await
            .unwrap();
        let state = bridge.cached_state(&target.device_key).unwrap();
        assert_eq!(state["voltage"], 52.5);
        assert_eq!(state["battery_temp"], 24);
        assert_eq!(state["total_input_power"], 11);
        assert_eq!(state["current"], 1.24);
        assert_eq!(state["gx16mf1_input_power"], 3.0);
    }

    #[tokio::test]
    async fn rest_unknown_scalar_type_applies_best_effort_numeric_conversion_in_ha() {
        let (_, mut bridge) = bridge();
        let target = device("PK-1");
        bridge.publish_discovery(&target, &[]).await.unwrap();
        let telemetry = DeviceTelemetry::from_api(&[
            json!({"resourceCode":"total_input_power", "resourceValce":"37", "dataType":"vendorNumeric"}),
            json!({
                "resourceCode":"ac_data_output_hm",
                "resourceValce":r#"{"ac_output_power":190}"#,
                "dataType":"vendorNumeric"
            }),
            json!({
                "resourceCode":"host_packet_data_jdb",
                "resourceValce":r#"{"host_packet_voltage":52.1,"host_packet_electric_percentage":92}"#,
                "dataType":"vendorNumeric"
            }),
            json!({
                "resourceCode":"charging_pack_data_jdb",
                "resourceValce":r#"[{"charging_pack_status":1}]"#,
                "dataType":"vendorNumeric"
            }),
        ]);
        assert_eq!(
            observed_sensor_value(&telemetry, "total_input_power"),
            Some(json!(37))
        );
        assert_eq!(observed_sensor_value(&telemetry, "ac_output_power"), None);
        bridge
            .publish_status(
                &target,
                &status(
                    &target.device_key,
                    Some(telemetry),
                    MonitorQuality::Telemetry,
                ),
            )
            .await
            .unwrap();
        let state = bridge.cached_state(&target.device_key).unwrap();
        assert_eq!(state["total_input_power"], 37);
        for missing in [
            "ac_output_power",
            "voltage",
            "host_percent",
            "pack_0_status",
        ] {
            assert!(
                state.get(missing).is_none_or(Value::is_null),
                "unexpected {missing}"
            );
        }
    }

    #[tokio::test]
    async fn rest_bool_switch_state_uses_normalized_value_and_preserves_raw_input() {
        let (_, mut bridge) = bridge();
        let target = device("PK-1");
        bridge.publish_discovery(&target, &[]).await.unwrap();

        let inputs = [
            (json!("TRUE"), "ON"),
            (json!("1"), "ON"),
            (json!("On"), "ON"),
            (json!("yes"), "ON"),
            (json!("ENABLED"), "ON"),
            (json!("FALSE"), "OFF"),
            (json!("0"), "OFF"),
            (json!("Off"), "OFF"),
            (json!("no"), "OFF"),
            (json!("DISABLED"), "OFF"),
            (json!("0.9"), "OFF"),
            (json!("0.0"), "OFF"),
            (json!("1_0"), "ON"),
            (json!("١"), "ON"),
            (json!("١_٠"), "ON"),
            // Unknown strings retain the current HA truthiness fallback.
            (json!("unknown"), "ON"),
            (json!("NaN"), "ON"),
            (json!("inf"), "ON"),
            // Native values are already converted by the upstream REST path.
            (json!(true), "ON"),
            (json!(false), "OFF"),
            (json!(0), "OFF"),
            (json!(0.9), "ON"),
        ];

        for (input, expected_state) in inputs {
            let telemetry = DeviceTelemetry::from_api(&[json!({
                "resourceCode": "ac_switch_hm",
                "resourceValce": input.clone(),
                "dataType": "BOOL"
            })]);
            assert_eq!(telemetry.raw["ac_switch_hm"], input);
            bridge
                .publish_status(
                    &target,
                    &status(
                        &target.device_key,
                        Some(telemetry),
                        MonitorQuality::Telemetry,
                    ),
                )
                .await
                .unwrap();
            assert_eq!(
                bridge.cached_state(&target.device_key).unwrap()["ac_switch"],
                expected_state,
                "REST input {input:?}"
            );
        }
    }

    #[tokio::test]
    async fn rest_bool_state_normalization_covers_every_switch_and_keeps_source_semantics() {
        let (_, mut bridge) = bridge();
        let target = device("PK-1");
        bridge.publish_discovery(&target, &[]).await.unwrap();
        let cases = [
            ("ac_switch_hm", "ac_switch"),
            ("dc_switch_hm", "dc_switch"),
            ("ups_status_hm", "ups_mode"),
            ("eco_quite_mode_as", "eco_quite_mode_as"),
            ("device_touch_locking_as", "device_touch_locking_as"),
            ("bypass_enable", "bypass_enable"),
            ("auto_light_flag_as", "auto_light_flag_as"),
            ("beep_voice_us", "beep_voice_us"),
            ("battery_indicator_us", "battery_indicator_us"),
            ("add_bat_status_hm", "add_bat_status_hm"),
        ];
        for (code, state_field) in cases {
            let telemetry = DeviceTelemetry::from_api(&[json!({
                "resourceCode": code,
                "resourceValce": "0.9",
                "dataType": "BOOL"
            })]);
            assert_eq!(telemetry.raw[code], "0.9");
            bridge
                .publish_status(
                    &target,
                    &status(
                        &target.device_key,
                        Some(telemetry),
                        MonitorQuality::Telemetry,
                    ),
                )
                .await
                .unwrap();
            assert_eq!(
                bridge.cached_state(&target.device_key).unwrap()[state_field],
                "OFF",
                "REST BOOL {code} must use cloud_api.py's int(float(value)) result"
            );
        }

        let rest_switch = DeviceTelemetry::from_api(&[json!({
            "resourceCode": "ac_switch_hm",
            "resourceValce": "0.9",
            "dataType": "BOOL"
        })]);
        let empty_mqtt_switch = DeviceTelemetry::from_json(&json!({"ac_switch_hm": ""})).unwrap();
        let bool_tsl = [TslProperty {
            datapoint_id: None,
            code: "ac_switch_hm".into(),
            name: "AC switch".into(),
            data_type: "BOOL".into(),
            sub_type: "RW".into(),
            writable: true,
            specs: None,
            enum_values: Vec::new(),
            int_spec: None,
        }];
        let merged_switch = rest_switch.merge_partial_with_tsl(&empty_mqtt_switch, &bool_tsl);
        assert_eq!(merged_switch.ac_switch, None);
        bridge
            .publish_status(
                &target,
                &status(
                    &target.device_key,
                    Some(merged_switch),
                    MonitorQuality::Telemetry,
                ),
            )
            .await
            .unwrap();
        assert_eq!(
            bridge.cached_state(&target.device_key).unwrap()["ac_switch"],
            "OFF"
        );

        // REST string properties and raw MQTT/local string payloads still
        // follow HA's _truthy semantics, where an unknown nonempty string is
        // true. The REST BOOL conversion must therefore remain type-aware.
        let string_telemetry = DeviceTelemetry::from_api(&[json!({
            "resourceCode": "ac_switch_hm",
            "resourceValce": "0.9",
            "dataType": "STRING"
        })]);
        assert_eq!(string_telemetry.ac_switch, None);
        bridge
            .publish_status(
                &target,
                &status(
                    &target.device_key,
                    Some(string_telemetry),
                    MonitorQuality::Telemetry,
                ),
            )
            .await
            .unwrap();
        assert_eq!(
            bridge.cached_state(&target.device_key).unwrap()["ac_switch"],
            "ON"
        );

        // The upstream REST converter drops empty values, and HA keeps the
        // last state rather than rendering an empty value as OFF.
        let empty_telemetry = DeviceTelemetry::from_api(&[json!({
            "resourceCode": "ac_switch_hm",
            "resourceValce": "",
            "dataType": "BOOL"
        })]);
        bridge
            .publish_status(
                &target,
                &status(
                    &target.device_key,
                    Some(empty_telemetry),
                    MonitorQuality::Telemetry,
                ),
            )
            .await
            .unwrap();
        assert_eq!(
            bridge.cached_state(&target.device_key).unwrap()["ac_switch"],
            "ON"
        );

        // Python selects the first present alias before applying _truthy.
        // An unknown top-level REST string therefore wins over nested false.
        let precedence = DeviceTelemetry::from_api(&[
            json!({
                "resourceCode": "ac_switch_hm",
                "resourceValce": "future-state",
                "dataType": "BOOL"
            }),
            json!({
                "resourceCode": "host_packet_data_jdb",
                "resourceValce": "{\"host_packet_ac_switch\":false}",
                "dataType": "STRUCT"
            }),
        ]);
        bridge
            .publish_status(
                &target,
                &status(
                    &target.device_key,
                    Some(precedence),
                    MonitorQuality::Telemetry,
                ),
            )
            .await
            .unwrap();
        assert_eq!(
            bridge.cached_state(&target.device_key).unwrap()["ac_switch"],
            "ON"
        );

        let empty_with_nested = DeviceTelemetry::from_api(&[
            json!({
                "resourceCode": "ac_switch_hm",
                "resourceValce": "",
                "dataType": "BOOL"
            }),
            json!({
                "resourceCode": "host_packet_data_jdb",
                "resourceValce": "{\"host_packet_ac_switch\":false}",
                "dataType": "STRUCT"
            }),
        ]);
        bridge
            .publish_status(
                &target,
                &status(
                    &target.device_key,
                    Some(empty_with_nested),
                    MonitorQuality::Telemetry,
                ),
            )
            .await
            .unwrap();
        assert_eq!(
            bridge.cached_state(&target.device_key).unwrap()["ac_switch"],
            "OFF"
        );
    }

    #[tokio::test]
    async fn wb12200_string_enum_labels_do_not_get_numeric_state_class() {
        let (publisher, mut bridge) = bridge();
        let mut target = device("PK-1");
        target.product_name = "WB12200".into();
        bridge
            .publish_discovery(
                &target,
                &[property("charging_limit_voltage", "ENUM", false)],
            )
            .await
            .unwrap();
        let config = config_for(
            &publisher,
            "/sensor/pecron_AABBCCDDEEFF/charging_limit_voltage/config",
        );
        assert_eq!(config["device_class"], "voltage");
        assert!(config.get("state_class").is_none());
        let telemetry =
            DeviceTelemetry::from_json(&json!({"charging_limit_voltage":4,"FAULT_ALARM_ENUM":2}))
                .unwrap();
        bridge
            .publish_status(
                &target,
                &status(
                    &target.device_key,
                    Some(telemetry),
                    MonitorQuality::Telemetry,
                ),
            )
            .await
            .unwrap();
        assert_eq!(
            bridge.cached_state(&target.device_key).unwrap()["charging_limit_voltage"],
            "14.4V"
        );
        assert_eq!(
            bridge.cached_state(&target.device_key).unwrap()["FAULT_ALARM_ENUM"],
            "Battery Overvoltage"
        );
    }

    #[tokio::test]
    async fn control_unknown_type_routing_preserves_explicit_ha_switch_values() {
        let (_, mut bridge) = bridge();
        let target = device("PK-1");
        let mut unknown = property("ac_switch_hm", "vendorSwitch", true);
        unknown.datapoint_id = Some(742);
        let read_only = property("dc_switch_hm", "vendorSwitch", false);
        let unrelated = property("future_sensor", "vendorSwitch", true);
        bridge
            .publish_discovery(&target, &[unknown, read_only, unrelated])
            .await
            .unwrap();
        let ac = bridge
            .parse_command("pecron/AABBCCDDEEFF/ac/set", "ON")
            .unwrap();
        assert_eq!(ac.property_code, "ac_switch_hm");
        assert_eq!(ac.value, PropertyValue::Bool(true));
        assert!(
            bridge
                .parse_command("pecron/AABBCCDDEEFF/ac/set", "probably")
                .is_err()
        );
        assert!(
            bridge
                .parse_command("pecron/AABBCCDDEEFF/dc/set", "ON")
                .is_err()
        );
        assert!(
            bridge
                .parse_command("pecron/AABBCCDDEEFF/future_sensor/set", "ON")
                .is_err()
        );
    }

    #[tokio::test]
    async fn e1000_charging_steps_discovery_and_commands_follow_model_and_tsl() {
        let e1000_tsl = |last_index| {
            let specs: Vec<_> = (0..=last_index)
                .map(|index| json!({"value": index}))
                .collect();
            TslProperty::from_api(&json!({
                "code": "ac_charging_power_ios", "id": 89, "subType": "RW", "dataType": "ENUM",
                "specs": specs
            }))
            .unwrap()
        };
        let property = |max| {
            TslProperty::from_api(&json!({
                "code": "ac_charging_power_ios", "id": 50, "subType": "RW", "dataType": "INT",
                "specs": {"min": 0, "max": max}
            }))
            .unwrap()
        };
        let topic = "pecron/AABBCCDDEEFF/ac_charging_power/set";
        let options =
            |publisher: &FakePublisher| config_for(publisher, "/ac_charging_power/config");
        for (product_name, device_name, product_key) in [
            ("E1000 LFP", "Renamed station", "synthetic"),
            ("Unknown", "e1000-lfp", "synthetic"),
            ("Unknown", "Renamed station", "p11vxg"),
        ] {
            let (publisher, mut bridge) = bridge();
            let target = Device {
                product_name: product_name.into(),
                device_name: device_name.into(),
                ..device(product_key)
            };
            bridge
                .publish_discovery(&target, &[e1000_tsl(3)])
                .await
                .unwrap();
            let config = options(&publisher);
            assert_eq!(config["options"], json!(["25%", "50%", "75%", "100%"]));
            let template = config["value_template"].as_str().unwrap();
            assert!(template.contains("[25,50,75,100]"));
            assert!(template.contains("index in [0,1,2,3]"));
            for (index, step) in E1000_CHARGING_STEPS.into_iter().enumerate() {
                for payload in [format!("{step}%"), step.to_string(), index.to_string()] {
                    assert_eq!(
                        bridge.parse_command(topic, &payload).unwrap().value,
                        PropertyValue::Integer(index as i64)
                    );
                }
            }
            for payload in ["10%", "99", "0%", "4", "-1", "25.5%"] {
                assert!(bridge.parse_command(topic, payload).is_err());
            }
            bridge
                .publish_discovery(&target, &[e1000_tsl(1)])
                .await
                .unwrap();
            let config = options(&publisher);
            assert_eq!(config["options"], json!(["25%", "50%"]));
            assert!(
                config["value_template"]
                    .as_str()
                    .unwrap()
                    .contains("index in [0,1]")
            );
            assert!(bridge.parse_command(topic, "100%").is_err());
            let mut read_only = e1000_tsl(3);
            read_only.writable = false;
            bridge
                .publish_discovery(&target, &[read_only])
                .await
                .unwrap();
            assert!(bridge.parse_command(topic, "25%").is_err());
        }

        let (publisher, mut bridge) = bridge();
        bridge
            .publish_discovery(&device("synthetic"), &[property(10)])
            .await
            .unwrap();
        let config = options(&publisher);
        assert_eq!(config["options"].as_array().unwrap().len(), 11);
        assert_eq!(config["options"][1], "10%");
        assert_eq!(
            bridge.parse_command(topic, "100%").unwrap().value,
            PropertyValue::Integer(10)
        );
    }

    #[tokio::test]
    async fn commands_are_parsed_against_exact_writable_tsl_and_values() {
        let (_, mut bridge) = bridge();
        let target = device("PK-1");
        let mut bool_property = property("ac_switch_hm", "BOOL", true);
        let mut select_property = property("ups_start_charge_value_as", "INT", true);
        select_property.int_spec = Some(crate::TslIntSpec {
            min: Some("30".into()),
            max: Some("90".into()),
            step: Some("30".into()),
            unit: None,
        });
        bridge
            .publish_discovery(&target, &[bool_property.clone(), select_property.clone()])
            .await
            .unwrap();
        assert_eq!(
            bridge.command_topics(&target.device_key),
            vec![
                "pecron/AABBCCDDEEFF/ac/set".to_owned(),
                "pecron/AABBCCDDEEFF/auto_light_flag_as/set".to_owned(),
                "pecron/AABBCCDDEEFF/ups_charge_threshold/set".to_owned()
            ]
        );
        let parsed = bridge
            .parse_command("pecron/AABBCCDDEEFF/ac/set", "ON")
            .unwrap();
        assert_eq!(parsed.property_code, "ac_switch_hm");
        assert_eq!(parsed.value, PropertyValue::Bool(true));
        let parsed = bridge
            .parse_command("pecron/AABBCCDDEEFF/ups_charge_threshold/set", "60%")
            .unwrap();
        assert_eq!(parsed.value, PropertyValue::Integer(60));
        assert!(
            bridge
                .parse_command("pecron/AABBCCDDEEFF/ac/set", "MAYBE")
                .is_err()
        );
        assert!(bridge.parse_command("pecron/OTHER/ac/set", "ON").is_err());
        bool_property.writable = false;
        select_property.writable = false;
    }

    #[tokio::test]
    async fn offline_state_waits_for_stale_window_and_wrong_product_is_rejected() {
        let publisher = Arc::new(FakePublisher::default());
        let clock = Arc::new(FakeAvailabilityClock::default());
        let mut bridge = HomeAssistantBridge::new_with_energy_clock(
            publisher.clone(),
            HomeAssistantMqttConfig::default(),
            clock.clone(),
        )
        .unwrap();
        let target = device("PK-1");
        bridge.publish_discovery(&target, &[]).await.unwrap();
        let status = status(&target.device_key, None, MonitorQuality::Offline);
        bridge.publish_status(&target, &status).await.unwrap();
        assert!(
            publisher
                .messages
                .lock()
                .unwrap()
                .iter()
                .all(|message| { message.topic != "pecron/AABBCCDDEEFF/availability" })
        );
        clock.advance_seconds(600);
        bridge.check_availability().await.unwrap();
        assert!(
            publisher
                .messages
                .lock()
                .unwrap()
                .iter()
                .all(|message| { message.topic != "pecron/AABBCCDDEEFF/availability" })
        );
        clock.advance_seconds(1);
        bridge.check_availability().await.unwrap();
        assert_eq!(
            publisher.messages.lock().unwrap().last().unwrap().payload,
            "offline"
        );
        let mut other = target.clone();
        other.product_key = "PK-OTHER".into();
        assert!(bridge.publish_discovery(&other, &[]).await.is_err());
    }

    #[tokio::test]
    async fn device_availability_tracks_freshness_deduplicates_and_recovers() {
        let publisher = Arc::new(FakePublisher::default());
        let clock = Arc::new(FakeAvailabilityClock::default());
        let mut bridge = HomeAssistantBridge::new_with_energy_clock(
            publisher.clone(),
            HomeAssistantMqttConfig::default(),
            clock.clone(),
        )
        .unwrap();
        let target = device("PK-1");
        let telemetry = DeviceTelemetry::from_json(&json!({"voltage":52.4})).unwrap();
        bridge.publish_discovery(&target, &[]).await.unwrap();
        bridge
            .publish_status(
                &target,
                &status(
                    &target.device_key,
                    Some(telemetry.clone()),
                    MonitorQuality::Telemetry,
                ),
            )
            .await
            .unwrap();
        assert_eq!(
            publisher
                .messages
                .lock()
                .unwrap()
                .iter()
                .filter(|message| message.topic == "pecron/AABBCCDDEEFF/availability")
                .map(|message| message.payload.as_str())
                .collect::<Vec<_>>(),
            vec!["online"]
        );

        publisher.messages.lock().unwrap().clear();
        clock.advance_seconds(599);
        bridge.check_availability().await.unwrap();
        assert!(publisher.messages.lock().unwrap().is_empty());

        bridge
            .publish_status(
                &target,
                &status(
                    &target.device_key,
                    Some(telemetry.clone()),
                    MonitorQuality::Telemetry,
                ),
            )
            .await
            .unwrap();
        publisher.messages.lock().unwrap().clear();
        clock.advance_seconds(600);
        bridge.check_availability().await.unwrap();
        assert!(publisher.messages.lock().unwrap().is_empty());

        clock.advance_seconds(1);
        bridge.check_availability().await.unwrap();
        bridge.check_availability().await.unwrap();
        let offline: Vec<_> = publisher
            .messages
            .lock()
            .unwrap()
            .iter()
            .filter(|message| message.topic == "pecron/AABBCCDDEEFF/availability")
            .map(|message| message.payload.clone())
            .collect();
        assert_eq!(offline, vec!["offline".to_owned()]);

        publisher.messages.lock().unwrap().clear();
        bridge
            .publish_status(
                &target,
                &status(
                    &target.device_key,
                    Some(telemetry),
                    MonitorQuality::Telemetry,
                ),
            )
            .await
            .unwrap();
        let recovered: Vec<_> = publisher
            .messages
            .lock()
            .unwrap()
            .iter()
            .filter(|message| message.topic == "pecron/AABBCCDDEEFF/availability")
            .map(|message| message.payload.clone())
            .collect();
        assert_eq!(recovered, vec!["online".to_owned()]);
    }

    #[tokio::test]
    async fn cached_telemetry_does_not_refresh_device_availability_timer() {
        let publisher = Arc::new(FakePublisher::default());
        let clock = Arc::new(FakeAvailabilityClock::default());
        let mut bridge = HomeAssistantBridge::new_with_energy_clock(
            publisher.clone(),
            HomeAssistantMqttConfig::default(),
            clock.clone(),
        )
        .unwrap();
        let target = device("PK-1");
        let telemetry = DeviceTelemetry::from_json(&json!({"voltage":52.4})).unwrap();
        bridge.register_device(&target, &[]).unwrap();

        let mut observed = status(
            &target.device_key,
            Some(telemetry.clone()),
            MonitorQuality::Telemetry,
        );
        observed.fresh_observations = Some(vec![
            crate::transport::selection::FreshTelemetryObservation::default(),
        ]);
        bridge.publish_status(&target, &observed).await.unwrap();

        clock.advance_seconds(140);
        let mut cached = status(
            &target.device_key,
            Some(telemetry),
            MonitorQuality::Telemetry,
        );
        let delayed_alert_event = crate::transport::selection::FreshTelemetryObservation {
            alert_only: true,
            ..Default::default()
        };
        cached.fresh_observations = Some(vec![delayed_alert_event]);
        bridge.publish_status(&target, &cached).await.unwrap();

        clock.advance_seconds(460);
        bridge.check_availability().await.unwrap();
        assert!(publisher.messages.lock().unwrap().iter().all(|message| {
            message.topic != "pecron/AABBCCDDEEFF/availability" || message.payload != "offline"
        }));

        clock.advance_seconds(1);
        bridge.check_availability().await.unwrap();
        assert_eq!(
            publisher
                .messages
                .lock()
                .unwrap()
                .iter()
                .filter(|message| message.topic == "pecron/AABBCCDDEEFF/availability")
                .map(|message| message.payload.as_str())
                .collect::<Vec<_>>(),
            vec!["online", "offline"]
        );
    }

    #[tokio::test]
    async fn failed_availability_transitions_remain_retryable() {
        let publisher = Arc::new(FakePublisher::default());
        let clock = Arc::new(FakeAvailabilityClock::default());
        let mut bridge = HomeAssistantBridge::new_with_energy_clock(
            publisher.clone(),
            HomeAssistantMqttConfig::default(),
            clock.clone(),
        )
        .unwrap();
        let target = device("PK-1");
        let availability_topic = "pecron/AABBCCDDEEFF/availability";
        let telemetry = DeviceTelemetry::from_json(&json!({"voltage":52.4})).unwrap();
        bridge.register_device(&target, &[]).unwrap();
        bridge
            .publish_status(
                &target,
                &status(
                    &target.device_key,
                    Some(telemetry.clone()),
                    MonitorQuality::Telemetry,
                ),
            )
            .await
            .unwrap();
        publisher.messages.lock().unwrap().clear();

        clock.advance_seconds(601);
        *publisher.fail_topic.lock().unwrap() = Some(availability_topic.into());
        assert!(bridge.check_availability().await.is_err());
        assert_eq!(bridge.device_online.get(&target.device_key), Some(&true));
        assert!(publisher.messages.lock().unwrap().is_empty());

        *publisher.fail_topic.lock().unwrap() = None;
        bridge.check_availability().await.unwrap();
        assert_eq!(bridge.device_online.get(&target.device_key), Some(&false));
        assert_eq!(publisher.messages.lock().unwrap()[0].payload, "offline");

        *publisher.fail_topic.lock().unwrap() = Some(availability_topic.into());
        assert!(
            bridge
                .publish_status(
                    &target,
                    &status(
                        &target.device_key,
                        Some(telemetry.clone()),
                        MonitorQuality::Telemetry,
                    ),
                )
                .await
                .is_err()
        );
        assert_eq!(bridge.device_online.get(&target.device_key), Some(&false));

        *publisher.fail_topic.lock().unwrap() = None;
        bridge
            .publish_status(
                &target,
                &status(
                    &target.device_key,
                    Some(telemetry),
                    MonitorQuality::Telemetry,
                ),
            )
            .await
            .unwrap();
        assert_eq!(bridge.device_online.get(&target.device_key), Some(&true));
        assert_eq!(
            publisher
                .messages
                .lock()
                .unwrap()
                .iter()
                .filter(|message| message.topic == availability_topic)
                .map(|message| message.payload.as_str())
                .collect::<Vec<_>>(),
            vec!["offline", "online"]
        );
    }

    #[tokio::test]
    async fn failed_bridge_online_publish_is_retried_while_connection_stays_up() {
        let publisher = Arc::new(FakePublisher::default());
        let mut bridge =
            HomeAssistantBridge::new(publisher.clone(), HomeAssistantMqttConfig::default())
                .unwrap();
        *publisher.fail_topic.lock().unwrap() = Some("pecron/bridge/availability".into());

        assert!(bridge.on_connected().await.is_err());
        assert!(bridge.broker_connected);
        assert!(!bridge.bridge_online_published);
        assert!(publisher.messages.lock().unwrap().is_empty());

        *publisher.fail_topic.lock().unwrap() = None;
        bridge.check_availability().await.unwrap();
        assert!(bridge.bridge_online_published);
        assert_eq!(
            publisher
                .messages
                .lock()
                .unwrap()
                .iter()
                .filter(|message| message.topic == "pecron/bridge/availability")
                .map(|message| message.payload.as_str())
                .collect::<Vec<_>>(),
            vec!["online"]
        );
    }

    #[tokio::test]
    async fn failed_device_online_replay_is_retried_during_availability_check() {
        let publisher = Arc::new(FakePublisher::default());
        let clock = Arc::new(FakeAvailabilityClock::default());
        let mut bridge = HomeAssistantBridge::new_with_energy_clock(
            publisher.clone(),
            HomeAssistantMqttConfig::default(),
            clock,
        )
        .unwrap();
        let target = device("PK-1");
        let availability_topic = "pecron/AABBCCDDEEFF/availability";
        let telemetry = DeviceTelemetry::from_json(&json!({"voltage":52.4})).unwrap();
        bridge.register_device(&target, &[]).unwrap();
        bridge
            .publish_status(
                &target,
                &status(
                    &target.device_key,
                    Some(telemetry),
                    MonitorQuality::Telemetry,
                ),
            )
            .await
            .unwrap();
        publisher.messages.lock().unwrap().clear();

        *publisher.fail_topic.lock().unwrap() = Some(availability_topic.into());
        assert!(bridge.on_connected().await.is_err());
        assert!(!bridge.device_online.contains_key(&target.device_key));

        *publisher.fail_topic.lock().unwrap() = None;
        bridge.check_availability().await.unwrap();
        assert_eq!(bridge.device_online.get(&target.device_key), Some(&true));
        assert_eq!(
            publisher
                .messages
                .lock()
                .unwrap()
                .iter()
                .filter(|message| message.topic == availability_topic)
                .map(|message| message.payload.as_str())
                .collect::<Vec<_>>(),
            vec!["online"]
        );
    }

    #[tokio::test]
    async fn connection_replay_defers_device_state_and_availability_until_subscriptions_complete() {
        let (publisher, mut bridge) = bridge();
        let target = device("PK-1");
        bridge.publish_discovery(&target, &[]).await.unwrap();
        bridge.begin_connection_replay();
        bridge.publish_connection_discovery().await.unwrap();
        publisher.messages.lock().unwrap().clear();

        let telemetry = DeviceTelemetry::from_json(&json!({"voltage": 52.4})).unwrap();
        bridge
            .publish_status(
                &target,
                &status(
                    &target.device_key,
                    Some(telemetry),
                    MonitorQuality::Telemetry,
                ),
            )
            .await
            .unwrap();
        bridge.check_availability().await.unwrap();

        assert!(publisher.messages.lock().unwrap().iter().all(|message| {
            message.topic != "pecron/bridge/availability"
                && message.topic != "pecron/AABBCCDDEEFF/availability"
                && message.topic != "pecron/AABBCCDDEEFF/state"
        }));

        bridge.on_connected_after_discovery().await.unwrap();
        let messages = publisher.messages.lock().unwrap();
        let online_index = messages
            .iter()
            .position(|message| {
                message.topic == "pecron/bridge/availability" && message.payload == "online"
            })
            .unwrap();
        let state_index = messages
            .iter()
            .position(|message| message.topic == "pecron/AABBCCDDEEFF/state")
            .unwrap();
        let device_online_index = messages
            .iter()
            .position(|message| {
                message.topic == "pecron/AABBCCDDEEFF/availability" && message.payload == "online"
            })
            .unwrap();
        assert!(online_index < state_index);
        assert!(state_index < device_online_index);
    }

    #[tokio::test]
    async fn stale_entities_are_cleared_only_from_owned_config_topics() {
        let (publisher, mut bridge) = bridge();
        let target = device("PK-1");
        bridge
            .publish_discovery(&target, &[property("battery_temp", "INT", false)])
            .await
            .unwrap();
        publisher.messages.lock().unwrap().clear();
        bridge.publish_discovery(&target, &[]).await.unwrap();
        assert!(publisher.messages.lock().unwrap().iter().any(|message| {
            message.topic == "homeassistant/sensor/pecron_AABBCCDDEEFF/battery_temp/config"
                && message.payload.is_empty()
                && message.retain
        }));
        assert!(
            publisher
                .messages
                .lock()
                .unwrap()
                .iter()
                .all(|message| message.topic.starts_with("homeassistant/")
                    || message.topic.starts_with("pecron/AABBCCDDEEFF/"))
        );
    }

    #[tokio::test]
    async fn broker_failure_keeps_local_state_for_reconnect_replay() {
        let (publisher, mut bridge) = bridge();
        let target = device("PK-1");
        bridge.publish_discovery(&target, &[]).await.unwrap();
        *publisher.fail_topic.lock().unwrap() = Some("pecron/AABBCCDDEEFF/state".into());
        let telemetry = DeviceTelemetry::from_json(&json!({"voltage":52.4})).unwrap();
        assert!(
            bridge
                .publish_status(
                    &target,
                    &status(
                        &target.device_key,
                        Some(telemetry),
                        MonitorQuality::Telemetry
                    )
                )
                .await
                .is_err()
        );
        assert_eq!(
            bridge.cached_state(&target.device_key).unwrap()["voltage"],
            52.4
        );
        *publisher.fail_topic.lock().unwrap() = None;
        bridge.on_connected().await.unwrap();
        assert!(publisher.messages.lock().unwrap().iter().any(|message| {
            message.topic == "pecron/AABBCCDDEEFF/state"
                && serde_json::from_str::<Value>(&message.payload)
                    .is_ok_and(|state| state["voltage"] == 52.4)
        }));
        assert_eq!(
            publisher
                .messages
                .lock()
                .unwrap()
                .iter()
                .rev()
                .find(|message| message.topic == "pecron/AABBCCDDEEFF/availability")
                .unwrap()
                .payload,
            "online"
        );
    }

    #[tokio::test]
    async fn failed_cached_state_replay_retries_during_availability_check() {
        let (publisher, mut bridge) = bridge();
        let target = device("PK-1");
        bridge.register_device(&target, &[]).unwrap();
        let state_topic = "pecron/AABBCCDDEEFF/state";
        *publisher.fail_topic.lock().unwrap() = Some(state_topic.into());
        let telemetry = DeviceTelemetry::from_json(&json!({"voltage":52.4})).unwrap();
        assert!(
            bridge
                .publish_status(
                    &target,
                    &status(
                        &target.device_key,
                        Some(telemetry),
                        MonitorQuality::Telemetry,
                    ),
                )
                .await
                .is_err()
        );
        assert!(bridge.state_replay_pending.contains(&target.device_key));

        *publisher.fail_topic.lock().unwrap() = None;
        bridge.check_availability().await.unwrap();
        assert!(!bridge.state_replay_pending.contains(&target.device_key));
        assert!(publisher.messages.lock().unwrap().iter().any(|message| {
            message.topic == state_topic
                && serde_json::from_str::<Value>(&message.payload)
                    .is_ok_and(|state| state["voltage"] == 52.4)
        }));
    }

    #[tokio::test]
    async fn snapshot_publish_failure_does_not_block_other_devices() {
        let (publisher, mut bridge) = bridge();
        let first = device("PK-1");
        let mut second = device("PK-2");
        second.device_key = "112233445566".into();
        let snapshot = MonitorSnapshot {
            collected_at_unix_ms: 0,
            arrival_id_cutoff: None,
            devices: vec![
                status(
                    &first.device_key,
                    Some(DeviceTelemetry::from_json(&json!({"voltage":51.0})).unwrap()),
                    MonitorQuality::Telemetry,
                ),
                status(
                    &second.device_key,
                    Some(DeviceTelemetry::from_json(&json!({"voltage":49.0})).unwrap()),
                    MonitorQuality::Telemetry,
                ),
            ],
        };
        *publisher.fail_topic.lock().unwrap() = Some("pecron/AABBCCDDEEFF/state".into());
        assert!(
            bridge
                .publish_snapshot(&snapshot, &[first.clone(), second.clone()])
                .await
                .is_err()
        );
        assert!(bridge.cached_state(&first.device_key).is_some());
        assert!(
            publisher
                .messages
                .lock()
                .unwrap()
                .iter()
                .any(|message| message.topic == "pecron/112233445566/state")
        );
    }

    #[tokio::test]
    async fn invalid_prefixes_and_device_keys_are_rejected() {
        let publisher = Arc::new(FakePublisher::default());
        let config = HomeAssistantMqttConfig {
            topic_prefix: "bad/+".into(),
            ..HomeAssistantMqttConfig::default()
        };
        assert!(HomeAssistantBridge::new(publisher.clone(), config).is_err());
        let mut bridge =
            HomeAssistantBridge::new(publisher, HomeAssistantMqttConfig::default()).unwrap();
        let mut target = device("PK");
        target.device_key = "bad/#".into();
        assert!(bridge.publish_discovery(&target, &[]).await.is_err());
    }
}
