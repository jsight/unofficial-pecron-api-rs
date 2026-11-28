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
}

/// MQTT topic, discovery and retained-message behavior.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HomeAssistantMqttConfig {
    /// Home Assistant MQTT discovery prefix (`homeassistant` by default).
    pub discovery_prefix: String,
    /// Namespace for device state and command topics (`pecron` by default).
    pub topic_prefix: String,
    /// Re-send an empty retained config before discovery after each connect.
    pub clear_discovery_on_connect: bool,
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
            energy_sensors: config.energy_sensors,
            energy_state_path: config.energy_state_path.clone(),
            energy_max_gap,
            ..Self::default()
        };
        mapped.validate()?;
        Ok(mapped)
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
}

/// Library-first Home Assistant MQTT integration.
///
/// `P` is normally a small adapter around the embedding application's local
/// MQTT client. The bridge owns no network connection, credentials, or runtime.
pub struct HomeAssistantBridge<P: HaMqttPublisher> {
    publisher: Arc<P>,
    config: HomeAssistantMqttConfig,
    devices: HashMap<String, DeviceRecord>,
    state_cache: HashMap<String, Map<String, Value>>,
    energy: Option<EnergyIntegrator>,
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
            state_cache: HashMap::new(),
            energy,
        })
    }

    /// Publish a device's discovery entities. Repeated calls are idempotent;
    /// removed entities are deleted only from this bridge's exact owned topics.
    pub async fn publish_discovery(&mut self, device: &Device, tsl: &[TslProperty]) -> Result<()> {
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
        }
        let new_topics: BTreeSet<_> = specs
            .iter()
            .map(|spec| self.discovery_topic(device, &spec.component, &spec.key))
            .collect();

        if self.config.clear_discovery_on_connect {
            // Clear only this integration's known entity IDs for this exact
            // device. This also removes stale retained configs after process
            // restarts, when the previous in-memory topic registry is gone.
            let mut cleanup = old_topics.clone();
            cleanup.extend(self.known_discovery_topics(device));
            for topic in cleanup {
                self.publish(&topic, "", true).await?;
            }
        } else {
            let stale_topics: BTreeSet<_> = old_topics
                .difference(&new_topics)
                .cloned()
                .chain(
                    self.known_discovery_topics(device)
                        .difference(&new_topics)
                        .cloned(),
                )
                .collect();
            for stale in stale_topics {
                self.publish(&stale, "", true).await?;
            }
        }

        let mut record = DeviceRecord {
            device: device.clone(),
            tsl: tsl.to_vec(),
            config_topics: new_topics.clone(),
            command_bindings: HashMap::new(),
            deferred_ports: self
                .devices
                .get(&key)
                .map(|old| old.deferred_ports.clone())
                .unwrap_or_default(),
        };
        for spec in &specs {
            if let Some(binding) = &spec.command_binding {
                let command_topic = self.command_topic(device, &spec.command_key);
                record
                    .command_bindings
                    .insert(command_topic, binding.clone());
            }
        }
        // Record ownership before publishing so a partial broker failure can
        // be retried and cleaned up on the next connection.
        self.devices.insert(key.clone(), record);

        for spec in specs {
            let topic = self.discovery_topic(device, &spec.component, &spec.key);
            let config = self.discovery_config(device, &spec);
            let payload = serde_json::to_string(&config)?;
            self.publish(&topic, &payload, true).await?;
        }
        Ok(())
    }

    /// Re-publish all registered discovery and cached state after MQTT reconnect.
    pub async fn on_connected(&mut self) -> Result<()> {
        let records: Vec<_> = self.devices.values().cloned().collect();
        let mut first_error = None;
        for record in records {
            if let Err(error) = self.publish_discovery(&record.device, &record.tsl).await {
                first_error.get_or_insert(error);
            }
            if let Some(state) = self.state_cache.get(&record.device.device_key) {
                let payload = serde_json::to_string(state)?;
                if let Err(error) = self
                    .publish(&self.state_topic(&record.device), &payload, true)
                    .await
                {
                    first_error.get_or_insert(error);
                }
                let available = matches!(
                    state.get("quality").and_then(Value::as_str),
                    Some("telemetry" | "partial")
                );
                if let Err(error) = self
                    .publish(
                        &self.availability_topic(&record.device),
                        if available { "online" } else { "offline" },
                        true,
                    )
                    .await
                {
                    first_error.get_or_insert(error);
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    /// Publish one device's latest monitor result and honest availability.
    pub async fn publish_status(&mut self, device: &Device, status: &DeviceStatus) -> Result<()> {
        validate_device_identity(device)?;
        if status.device_key != device.device_key {
            return Err(PecronError::InvalidInput(
                "monitor status device key does not match the selected Pecron device".into(),
            ));
        }
        if !self.devices.contains_key(&device.device_key) {
            self.publish_discovery(device, &[]).await?;
        }

        let key = device.device_key.clone();
        let mut state = self.state_cache.get(&key).cloned().unwrap_or_default();
        if let Some(telemetry) = &status.telemetry {
            update_state_cache(&mut state, telemetry, status);
        } else {
            state.insert("soc_percent".into(), Value::Null);
            state.insert("host_percent".into(), Value::Null);
        }
        let mut energy_error = None;
        if matches!(
            status.quality,
            MonitorQuality::Telemetry | MonitorQuality::Partial
        ) {
            if let (Some(energy), Some(telemetry)) =
                (self.energy.as_mut(), status.telemetry.as_ref())
            {
                let mut readings = Map::new();
                for channel in ENERGY_CHANNELS {
                    let sensor = match channel {
                        "ac_input" => "ac_input_power",
                        "ac_output" => "ac_output_power",
                        "dc_output" => "dc_output_power",
                        _ => continue,
                    };
                    if let Some(value) = observed_sensor_value(telemetry, sensor) {
                        readings.insert(channel.to_owned(), value);
                    }
                }
                if !readings.is_empty() {
                    match energy.update(&key, &readings) {
                        Ok(totals) => {
                            for (channel, total) in totals {
                                state.insert(
                                    format!("{channel}_energy"),
                                    json!((total * 1_000_000_000.0).round() / 1_000_000_000.0),
                                );
                            }
                        }
                        Err(error) => energy_error = Some(error),
                    }
                }
            }
        }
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
        if let Some(telemetry) = &status.telemetry {
            self.publish_deferred_ports(device, telemetry).await?;
        }
        self.publish(&self.state_topic(device), &payload, true)
            .await?;
        let available = status.telemetry.is_some()
            && matches!(
                status.quality,
                MonitorQuality::Telemetry | MonitorQuality::Partial
            );
        self.publish(
            &self.availability_topic(device),
            if available { "online" } else { "offline" },
            true,
        )
        .await?;
        energy_error.map_or(Ok(()), Err)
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
        self.publish(&self.availability_topic(device), "offline", true)
            .await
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
            let option = binding
                .options
                .iter()
                .find(|option| {
                    option.label.eq_ignore_ascii_case(payload.trim())
                        || property_value_label(&option.value).eq_ignore_ascii_case(payload.trim())
                })
                .ok_or_else(|| {
                    PecronError::InvalidInput("unsupported Home Assistant select option".into())
                })?;
            option.value.clone()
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

    fn discovery_config(&self, device: &Device, spec: &EntitySpec) -> Value {
        let mut config = Map::new();
        config.insert("name".into(), json!(spec.name));
        config.insert(
            "unique_id".into(),
            json!(format!("pecron_{}_{}", device.device_key, spec.unique_key)),
        );
        config.insert("state_topic".into(), json!(self.state_topic(device)));
        config.insert(
            "availability_topic".into(),
            json!(self.availability_topic(device)),
        );
        config.insert("payload_available".into(), json!("online"));
        config.insert("payload_not_available".into(), json!("offline"));
        config.insert(
            "value_template".into(),
            json!(format!("{{{{ value_json.{} }}}}", spec.value_field)),
        );
        if spec.key == "ac_charging_power" {
            config.insert(
                "value_template".into(),
                json!("{{ (value_json.ac_charging_power_ios | int * 10) ~ '%' if value_json.ac_charging_power_ios is not none else none }}"),
            );
        } else if spec.key == "ups_charge_threshold" {
            config.insert(
                "value_template".into(),
                json!("{{ value_json.ups_start_charge_value_as ~ '%' if value_json.ups_start_charge_value_as is not none else none }}"),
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
            let category = if spec.component == "sensor" && category == "config" {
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

    async fn publish_deferred_ports(
        &mut self,
        device: &Device,
        telemetry: &DeviceTelemetry,
    ) -> Result<()> {
        let pps = !is_wb_device(device);
        if !pps {
            return Ok(());
        }
        for port in ["dc5521", "gx16mf1", "gx16mf2"] {
            let reported = ["voltage", "current", "power"]
                .iter()
                .any(|suffix| sensor_value(telemetry, &format!("{port}_input_{suffix}")).is_some());
            if !reported {
                continue;
            }
            let already = self
                .devices
                .get(&device.device_key)
                .is_some_and(|record| record.deferred_ports.contains(port));
            if already {
                continue;
            }
            let additions = port_entity_specs(port);
            let mut published_any = false;
            for spec in additions {
                let topic = self.discovery_topic(device, &spec.component, &spec.key);
                let payload = serde_json::to_string(&self.discovery_config(device, &spec))?;
                self.publish(&topic, &payload, true).await?;
                if let Some(record) = self.devices.get_mut(&device.device_key) {
                    record.config_topics.insert(topic);
                }
                published_any = true;
            }
            if published_any {
                if let Some(record) = self.devices.get_mut(&device.device_key) {
                    record.deferred_ports.insert(port.to_owned());
                }
            }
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
            EntitySpec::sensor("bypass", "Bypass Mode", None, None, "bypass_enable")
                .component("switch")
                .with_icon("mdi:transfer"),
        ]);
        for index in 0..PACK_COUNT {
            for (suffix, name, class, unit) in [
                ("battery", "Battery", Some("battery"), Some("%")),
                ("voltage", "Voltage", Some("voltage"), Some("V")),
                ("current", "Current", Some("current"), Some("A")),
                ("temp", "Temperature", Some("temperature"), Some("°C")),
                ("status", "Status", None, None),
            ] {
                let key = format!("pack_{index}_{suffix}");
                let spec =
                    EntitySpec::sensor(&key, &format!("Pack {index} {name}"), class, unit, &key);
                specs.push(if suffix == "status" {
                    spec.with_icon("mdi:battery-sync")
                } else {
                    spec
                });
            }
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
    for (code, key, name, field) in [
        ("ac_switch_hm", "ac", "AC Output", "ac_switch"),
        ("dc_switch_hm", "dc", "DC Output", "dc_switch"),
        ("ups_status_hm", "ups", "UPS Mode", "ups_mode"),
    ] {
        if writable_bool(by_code.get(code).copied()) {
            let icon = match key {
                "ac" => Some("mdi:power-plug"),
                "dc" => Some("mdi:usb-port"),
                "ups" => Some("mdi:shield-battery"),
                _ => None,
            };
            let spec = EntitySpec::switch(key, name, field, code);
            specs.push(icon.map_or(spec.clone(), |icon| spec.with_icon(icon)));
        }
    }
    for (code, key, name, state_key) in [
        (
            "eco_quite_mode_as",
            "eco_mode",
            "Eco Mode",
            "eco_quite_mode_as",
        ),
        (
            "device_touch_locking_as",
            "touch_lock",
            "Touch Panel Lock",
            "device_touch_locking_as",
        ),
        ("beep_voice_us", "beep", "Beep/Voice Alert", "beep_voice_us"),
    ] {
        if writable_bool(by_code.get(code).copied()) && (pps || code == "beep_voice_us") {
            let icon = match key {
                "eco_mode" => Some("mdi:leaf"),
                "touch_lock" => Some("mdi:lock"),
                "beep" => Some("mdi:volume-high"),
                _ => None,
            };
            let spec = EntitySpec::switch(key, name, state_key, code);
            specs.push(icon.map_or(spec.clone(), |icon| spec.with_icon(icon)));
        }
    }
    if writable_bool(by_code.get("auto_light_flag_as").copied()) {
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
    }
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
                if let Some(options) = select_options(property, code) {
                    let mut select = EntitySpec::select(key, name, code, options);
                    if code == "ac_charging_power_ios" {
                        select.icon = Some("mdi:flash");
                    } else if code == "ups_start_charge_value_as" {
                        select.icon = Some("mdi:battery-charging");
                        select.unit = Some("%");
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
        for (code, key, name, field, class, unit) in [
            (
                "charging_limit_voltage",
                "charging_limit_voltage",
                "Charging Limit Voltage",
                "charging_limit_voltage",
                Some("voltage"),
                Some("V"),
            ),
            (
                "discharge_limiting_voltage",
                "discharge_limit_voltage",
                "Discharge Limit Voltage",
                "discharge_limiting_voltage",
                Some("voltage"),
                Some("V"),
            ),
            (
                "charging_current_limit",
                "charging_current_limit",
                "Charging Current Limit",
                "charging_current_limit",
                Some("current"),
                Some("A"),
            ),
            (
                "discharge_limiting_current",
                "discharge_current_limit",
                "Discharge Current Limit",
                "discharge_limiting_current",
                Some("current"),
                Some("A"),
            ),
            (
                "battery_heating_mode",
                "battery_heating",
                "Battery Heating Mode",
                "battery_heating_mode",
                None,
                None,
            ),
        ] {
            if by_code.contains_key(code) {
                specs.push(EntitySpec::sensor(key, name, class, unit, field));
            }
        }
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
        property.writable
            && matches!(
                property.data_type.to_ascii_uppercase().as_str(),
                "BOOL" | "BOOLEAN"
            )
    })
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
    let count = (max - min).checked_div(step)?.checked_add(1)?;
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
    let host = object_at(&telemetry.raw, &["host_packet_data_jdb"]);
    let packet_has_host = host.as_ref().is_some_and(|value| !value.is_empty());
    for (sensor, key, precision) in [
        ("voltage", "voltage", 1),
        ("temperature", "temperature", 0),
        ("battery_temp", "battery_temp", 0),
        ("charging_plate_temp", "charging_plate_temp", 0),
        ("inverter_temp", "inverter_temp", 0),
        ("total_input_power", "total_input_power", 0),
        ("total_output_power", "total_output_power", 0),
        ("ac_input_power", "ac_input_power", 0),
        ("dc_input_power", "dc_input_power", 0),
        ("ac_output_power", "ac_output_power", 0),
        ("dc_output_power", "dc_output_power", 0),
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
        if sensor == "voltage" && number <= 0.0 {
            continue;
        }
        if matches!(sensor, "total_input_power" | "total_output_power")
            && packet_has_host
            && number == 0.0
        {
            continue;
        }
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
                | "total_input_power"
                | "total_output_power"
                | "ac_input_power"
                | "dc_input_power"
                | "ac_output_power"
                | "dc_output_power"
                | "remain_time"
                | "remain_charging_time"
                | "ac_output_voltage"
        );
        let rounded = if truncate_to_integer {
            number.trunc()
        } else {
            let scale = 10_f64.powi(precision);
            (number * scale).round() / scale
        };
        if rounded.is_finite() {
            let value = if truncate_to_integer {
                json!(rounded as i64)
            } else {
                json!(rounded)
            };
            cache.insert(key.into(), value);
        }
    }
    for port in ["dc5521", "gx16mf1", "gx16mf2"] {
        for (suffix, precision) in [("voltage", 1), ("current", 2), ("power", 0)] {
            let field = format!("{port}_input_{suffix}");
            let Some(number) = sensor_value(telemetry, &field).and_then(|value| number(&value))
            else {
                continue;
            };
            let rounded = if suffix == "power" {
                number.trunc()
            } else {
                let scale = 10_f64.powi(precision);
                (number * scale).round() / scale
            };
            if rounded.is_finite() {
                let value = if suffix == "power" {
                    json!(rounded as i64)
                } else {
                    json!(rounded)
                };
                cache.insert(field, value);
            }
        }
    }

    let input_total_observed = sensor_value(telemetry, "total_input_power")
        .and_then(|value| number(&value))
        .is_some_and(|value| !packet_has_host || value != 0.0);
    let output_total_observed = sensor_value(telemetry, "total_output_power")
        .and_then(|value| number(&value))
        .is_some_and(|value| !packet_has_host || value != 0.0);

    let pack_values = raw_pack_array(&telemetry.raw);
    for (index, pack) in pack_values.iter().take(PACK_COUNT).enumerate() {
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
        let mut battery = value_as_i64(pack.get("charging_pack_battery")).unwrap_or(0);
        if battery == 0 && (5..=100).contains(&pack_status) {
            battery = pack_status;
        }
        cache.insert(format!("pack_{index}_battery"), json!(battery));
        for (source, suffix, precision) in [
            ("charging_pack_voltage", "voltage", 1),
            ("charging_pack_current", "current", 2),
            ("charging_pack_temp", "temp", 0),
        ] {
            if let Some(number) = pack.get(source).and_then(number) {
                let scale = 10_f64.powi(precision);
                let decoded = if suffix == "temp" {
                    json!(number.trunc() as i64)
                } else {
                    json!((number * scale).round() / scale)
                };
                cache.insert(format!("pack_{index}_{suffix}"), decoded);
            }
        }
    }
    if pack_values.is_empty() && !status.charging_packs.is_empty() {
        for pack in &status.charging_packs {
            if pack.index >= PACK_COUNT {
                continue;
            }
            cache.insert(format!("pack_{}_status", pack.index), json!(pack.status));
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

    let standalone = !(0..PACK_COUNT).any(|index| {
        cache
            .get(&format!("pack_{index}_status"))
            .is_some_and(|value| !value.is_null())
    });
    for (total_key, ac_key, dc_key, accepted) in [
        (
            "total_input_power",
            "ac_input_power",
            "dc_input_power",
            input_total_observed,
        ),
        (
            "total_output_power",
            "ac_output_power",
            "dc_output_power",
            output_total_observed,
        ),
    ] {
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

    let host_percent = host
        .as_ref()
        .and_then(|host| host.get("host_packet_electric_percentage"))
        .and_then(|value| value_as_i64(Some(value)));
    if let Some(host_percent) = host_percent {
        cache.insert("host_percent".into(), json!(host_percent));
    }
    if !packet_has_host {
        if let Some(soc) = scalar(&telemetry.raw, "battery_percentage")
            .and_then(|value| value_as_i64(Some(&value)))
        {
            cache.insert("soc_percent".into(), json!(soc));
        }
    }
    let has_pack = (0..PACK_COUNT).any(|index| {
        cache
            .get(&format!("pack_{index}_status"))
            .is_some_and(|value| !value.is_null())
    });
    if !has_pack || cache.get("soc_percent").is_none_or(Value::is_null) {
        if let Some(host_percent) = host_percent {
            cache.insert("soc_percent".into(), json!(host_percent));
        }
    }
    cache.entry("host_percent").or_insert(Value::Null);
    cache.entry("soc_percent").or_insert(Value::Null);

    for (sensor, field) in [
        ("ac_switch", "ac_switch"),
        ("dc_switch", "dc_switch"),
        ("ups_mode", "ups_mode"),
        ("add_bat_status_hm", "add_bat_status_hm"),
    ] {
        if let Some(value) = sensor_value(telemetry, sensor).and_then(|value| bool_value(&value)) {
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
        if let Some(value) = telemetry.raw.get(code).and_then(bool_value) {
            cache.insert(code.into(), json!(if value { "ON" } else { "OFF" }));
        }
    }
    for code in [
        "ac_charging_power_ios",
        "ups_start_charge_value_as",
        "device_standy_times_as",
        "machine_screen_light_as",
        "ac_output_voltage_io",
        "ac_output_frequency_io",
        "noastime_io",
        "total_energy",
    ] {
        if let Some(value) = telemetry.raw.get(code).filter(|value| !value.is_null()) {
            let formatted = if code == "total_energy" {
                number(value).map(|number| json!((number * 1000.0).round() / 1000.0))
            } else {
                Some(value.clone())
            };
            if let Some(value) = formatted {
                cache.insert(code.into(), value);
            }
        }
    }
    if let Some(raw_status) = scalar(&telemetry.raw, "device_status_hm") {
        let status_code = value_as_i64(Some(&raw_status));
        let mut label = status_code.map(device_status_label).unwrap_or_else(|| {
            raw_status
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| raw_status.to_string())
        });
        if label == "Shut Down" {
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
                label = "Charging".into();
            } else if total_out > 0.0 && ac_out > dc_out {
                label = "AC Discharge".into();
            } else if total_out > 0.0 && dc_out > 0.0 {
                label = "DC Discharge".into();
            }
        }
        cache.insert("device_status_hm".into(), json!(label));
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

fn sensor_value(telemetry: &DeviceTelemetry, name: &str) -> Option<Value> {
    let mapping = SENSOR_FIELD_MAPPINGS
        .iter()
        .find(|mapping| mapping.name == name)?;
    let root = Value::Object(telemetry.raw.clone());
    mapping
        .paths
        .iter()
        .find_map(|path| value_at_path(&root, path))
}

fn observed_sensor_value(telemetry: &DeviceTelemetry, name: &str) -> Option<Value> {
    let mapping = SENSOR_FIELD_MAPPINGS
        .iter()
        .find(|mapping| mapping.name == name)?;
    let root = Value::Object(telemetry.raw.clone());
    mapping
        .paths
        .iter()
        .find_map(|path| observed_value_at_path(&root, path))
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

fn object_at(root: &Map<String, Value>, path: &[&str]) -> Option<Map<String, Value>> {
    value_at_path(&Value::Object(root.clone()), path).and_then(|value| {
        value.as_object().cloned().or_else(|| {
            serde_json::from_str::<Value>(value.as_str()?)
                .ok()?
                .as_object()
                .cloned()
        })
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

fn raw_pack_array(root: &Map<String, Value>) -> Vec<Map<String, Value>> {
    scalar(root, "charging_pack_data_jdb")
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
        .filter_map(|value| value.as_object().cloned())
        .collect()
}

fn number(value: &Value) -> Option<f64> {
    let number = value
        .as_f64()
        .or_else(|| value.as_str()?.trim().parse().ok())?;
    number.is_finite().then_some(number)
}

fn value_as_i64(value: Option<&Value>) -> Option<i64> {
    value.and_then(|value| {
        value
            .as_i64()
            .or_else(|| value.as_str()?.trim().parse::<i64>().ok())
            .or_else(|| {
                value
                    .as_str()?
                    .trim()
                    .parse::<f64>()
                    .ok()
                    .filter(|number| number.is_finite())
                    .map(|number| number as i64)
            })
            .or_else(|| {
                value
                    .as_f64()
                    .filter(|number| number.is_finite())
                    .map(|n| n as i64)
            })
    })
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
        _ => None,
    }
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
    device.product_name.to_ascii_uppercase().contains("WB")
        || device.device_name.to_ascii_uppercase().contains("WB")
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

    #[async_trait]
    impl HaMqttPublisher for FakePublisher {
        async fn publish(&self, message: HaMqttMessage) -> Result<()> {
            if self.fail_topic.lock().unwrap().as_deref() == Some(&message.topic) {
                return Err(PecronError::Transport("fake broker publish failure".into()));
            }
            self.messages.lock().unwrap().push(message);
            Ok(())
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
            .find(|message| message.topic.ends_with(suffix))
            .unwrap();
        serde_json::from_str(&message.payload).unwrap()
    }

    #[test]
    fn app_config_maps_energy_opt_in_path_gap_and_defaults() {
        let persisted = crate::config::HomeAssistantConfig {
            discovery_prefix: Some("custom-ha".into()),
            clear_discovery_on_startup: Some(false),
            energy_sensors: true,
            energy_state_path: Some(PathBuf::from("/tmp/energy.json")),
            energy_max_gap_seconds: Some(321.5),
            ..crate::config::HomeAssistantConfig::default()
        };
        let config = HomeAssistantMqttConfig::from_app_config(&persisted).unwrap();
        assert_eq!(config.discovery_prefix, "custom-ha");
        assert!(!config.clear_discovery_on_connect);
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
            config["availability_topic"],
            "pecron/AABBCCDDEEFF/availability"
        );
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
    async fn category_and_state_class_rules_match_upstream_contract() {
        let (publisher, mut bridge) = bridge();
        bridge
            .publish_discovery(&device("PK-1"), &[property("total_energy", "FLOAT", false)])
            .await
            .unwrap();
        let sensor = config_for(&publisher, "/sensor/pecron_AABBCCDDEEFF/ac_input/config");
        assert_eq!(sensor["entity_category"], "diagnostic");
        assert_eq!(sensor["state_class"], "measurement");
        let pack = config_for(
            &publisher,
            "/sensor/pecron_AABBCCDDEEFF/pack_0_voltage/config",
        );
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
    async fn stale_offline_state_is_marked_unavailable_and_wrong_product_is_rejected() {
        let (publisher, mut bridge) = bridge();
        let target = device("PK-1");
        bridge.publish_discovery(&target, &[]).await.unwrap();
        let status = status(&target.device_key, None, MonitorQuality::Offline);
        bridge.publish_status(&target, &status).await.unwrap();
        assert_eq!(
            publisher.messages.lock().unwrap().last().unwrap().payload,
            "offline"
        );
        let mut other = target.clone();
        other.product_key = "PK-OTHER".into();
        assert!(bridge.publish_discovery(&other, &[]).await.is_err());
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
    async fn snapshot_publish_failure_does_not_block_other_devices() {
        let (publisher, mut bridge) = bridge();
        let first = device("PK-1");
        let mut second = device("PK-2");
        second.device_key = "112233445566".into();
        let snapshot = MonitorSnapshot {
            collected_at_unix_ms: 0,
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
