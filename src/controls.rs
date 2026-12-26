//! Explicit, TSL-gated control routing and bounded value probing.
//!
//! Read, discovery, monitor, and setup paths do not write controls. A caller
//! must construct a [`ControlRouter`] and invoke one of its write methods with
//! an explicit device, writable TSL property, value, and verification policy.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, RwLock as StdRwLock},
    time::Duration,
};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::{
    sync::{RwLock, watch},
    time::{sleep, timeout},
};

use crate::{
    CloudClient, Device, PecronError, PropertyValue, Result, TslProperty,
    transport::{
        selection::{TransportKind, WifiSessionCoordinator},
        tcp::{ControlValue, LocalTcpDisconnectGuard, LocalTcpTransport},
    },
};

/// Typed writable fallback metadata mirrored from upstream
/// `constants.py::DEFAULT_CONTROLS`. This catalog is used only when neither a
/// live product TSL nor a nonempty cached TSL is available. A nonempty live or
/// cached catalog remains authoritative, even when sparse.
pub fn default_control_tsl() -> Vec<TslProperty> {
    [
        ("ac_switch_hm", 40, "BOOL", "AC output"),
        ("dc_switch_hm", 38, "BOOL", "DC output"),
        ("ups_status_hm", 27, "BOOL", "UPS mode"),
        ("auto_light_flag_as", 43, "BOOL", "Auto screen light"),
        ("machine_screen_light_as", 45, "ENUM", "Screen brightness"),
        ("eco_quite_mode_as", 44, "BOOL", "Eco/quiet mode"),
        (
            "ups_start_charge_value_as",
            46,
            "INT",
            "UPS charge threshold %",
        ),
        ("ac_charging_power_ios", 50, "INT", "AC charging power"),
        ("device_touch_locking_as", 42, "BOOL", "Touch panel lock"),
        ("device_standy_times_as", 51, "INT", "Standby timeout"),
        ("battery_heating_mode", 91, "INT", "Battery heating mode"),
        (
            "charging_limit_voltage",
            92,
            "INT",
            "Charging limit voltage",
        ),
        (
            "discharge_limiting_voltage",
            93,
            "INT",
            "Discharge limit voltage",
        ),
        (
            "charging_current_limit",
            94,
            "INT",
            "Charging current limit",
        ),
        (
            "discharge_limiting_current",
            95,
            "INT",
            "Discharge limit current",
        ),
    ]
    .into_iter()
    .map(|(code, id, data_type, name)| TslProperty {
        datapoint_id: Some(id),
        code: code.to_owned(),
        name: name.to_owned(),
        data_type: data_type.to_owned(),
        sub_type: "RW".to_owned(),
        writable: true,
        specs: None,
        enum_values: if code == "machine_screen_light_as" {
            [
                ("0", "5%"),
                ("1", "20%"),
                ("2", "50%"),
                ("3", "80%"),
                ("4", "100%"),
            ]
            .into_iter()
            .map(|(value, name)| crate::TslEnumValue {
                value: value.to_owned(),
                name: name.to_owned(),
            })
            .collect()
        } else {
            Vec::new()
        },
        int_spec: None,
    })
    .collect()
}

/// Whether a TSL cache is exactly the synthesized upstream fallback catalog.
/// This permits persisted fallback rows to remain distinguishable from a
/// previously verified live/user catalog during a later malformed response.
pub fn is_default_control_tsl(properties: &[TslProperty]) -> bool {
    properties == default_control_tsl()
}

/// Select available product metadata without merging catalogs. Nonempty live
/// TSL wins over cache. `None` means no cache was supplied and uses defaults;
/// `Some(empty)` means a cache was supplied but has no valid rows and fails
/// closed without granting fallback controls.
pub fn tsl_or_default_controls(
    live: Vec<TslProperty>,
    cached: Option<Vec<TslProperty>>,
) -> Vec<TslProperty> {
    if !live.is_empty() {
        live
    } else {
        match cached {
            // `Some(empty)` means a nonempty cache was explicitly supplied,
            // but none of its rows decoded. Fail closed instead of granting
            // writable fallback capabilities from malformed user metadata.
            Some(properties) => properties,
            None => default_control_tsl(),
        }
    }
}

/// Select effective control metadata while preserving whether live TSL was
/// unavailable, valid, or malformed. A nonempty complete live catalog is
/// authoritative; a complete empty catalog follows the upstream cache/default
/// fallback, including superseding a stale fail-closed empty cache. Malformed
/// live catalogs may use a nonempty cached catalog, but never restore defaults;
/// absent or unavailable live TSL retains the normal cached/default fallback
/// behavior (and an authoritative empty cache remains fail-closed).
pub fn select_control_tsl_catalog(
    live: Option<crate::cloud_api::ProductTslCatalog>,
    cached: Option<Vec<TslProperty>>,
) -> Vec<TslProperty> {
    match live {
        Some(catalog) if catalog.is_complete() && !catalog.properties().is_empty() => {
            catalog.into_properties()
        }
        Some(catalog) if catalog.is_complete() => {
            let properties = catalog.into_properties();
            if properties.is_empty() {
                cached
                    .filter(|properties| !properties.is_empty())
                    .unwrap_or_else(default_control_tsl)
            } else {
                properties
            }
        }
        Some(_) => cached
            .filter(|properties| !properties.is_empty())
            .unwrap_or_default(),
        None => tsl_or_default_controls(Vec::new(), cached),
    }
}

/// Local TTLV datapoint mappings mirrored from `constants.py::DEFAULT_CONTROLS`.
/// Only boolean controls are sent over local transports by the router.
pub fn default_control_datapoints() -> HashMap<String, u16> {
    [
        ("ac_switch_hm", 40),
        ("dc_switch_hm", 38),
        ("ups_status_hm", 27),
        ("auto_light_flag_as", 43),
        ("machine_screen_light_as", 45),
        ("eco_quite_mode_as", 44),
        ("ups_start_charge_value_as", 46),
        ("ac_charging_power_ios", 50),
        ("device_touch_locking_as", 42),
        ("device_standy_times_as", 51),
        ("battery_heating_mode", 91),
        ("charging_limit_voltage", 92),
        ("discharge_limiting_voltage", 93),
        ("charging_current_limit", 94),
        ("discharge_limiting_current", 95),
    ]
    .into_iter()
    .map(|(code, id)| (code.to_owned(), id))
    .collect()
}

/// Add caller-supplied BOOL datapoints to the upstream table. Overrides use
/// `ConfigDevice.controls`' `{code: {id, type, access}}` shape. Read-only and
/// non-boolean entries are ignored because local control is limited to BOOL.
pub fn control_datapoints_with_overrides(
    overrides: Option<&Value>,
) -> Result<HashMap<String, u16>> {
    let mut mappings = default_control_datapoints();
    apply_control_datapoint_overrides(&mut mappings, overrides, true)?;
    validate_unique_control_datapoints(&mappings)?;
    Ok(mappings)
}

/// Build per-device writable packet IDs from the already-selected control
/// TSL, then apply explicit `controls_json` overrides. The selected catalog is
/// authoritative: this function never merges static IDs into a sparse live or
/// cached TSL. Callers that want standard IDs should pass the result of
/// [`tsl_or_default_controls`], which selects `.92`'s typed fallback only when
/// live and cached catalogs are unavailable. Local adapters still restrict
/// writes to BOOL controls; cloud MQTT may use the ID for its BOOL fallback
/// when a TSL type is missing or unknown.
pub fn control_datapoints_for_tsl(
    properties: &[TslProperty],
    overrides: Option<&Value>,
) -> Result<HashMap<String, u16>> {
    // Keep every descriptor while resolving the packet map. Read-only rows
    // reserve their IDs too: a writable override for another property must
    // not redirect a packet onto a read-only datapoint.
    let mut descriptors: HashMap<&str, HashSet<(Option<u16>, bool)>> = HashMap::new();
    let mut id_owners: HashMap<u16, HashSet<&str>> = HashMap::new();
    for property in properties {
        let code = property.code.trim();
        if code.is_empty() {
            continue;
        }
        let writable = property.writable && property.sub_type.to_ascii_uppercase().contains('W');
        let id = property.datapoint_id.filter(|id| *id <= 0x1fff);
        descriptors.entry(code).or_default().insert((id, writable));
        if let Some(id) = id {
            id_owners.entry(id).or_default().insert(code);
        }
    }

    let ambiguous_codes = descriptors
        .iter()
        .filter_map(|(code, rows)| (rows.len() > 1).then_some(*code))
        .collect::<HashSet<_>>();
    let ambiguous_ids = id_owners
        .iter()
        .filter_map(|(id, owners)| (owners.len() > 1).then_some(*id))
        .collect::<HashSet<_>>();
    let mut mappings = descriptors
        .iter()
        .filter_map(|(code, rows)| {
            if ambiguous_codes.contains(code) {
                return None;
            }
            let (id, writable) = rows.iter().next().copied()?;
            let id = id.filter(|id| !ambiguous_ids.contains(id))?;
            writable.then(|| ((*code).to_owned(), id))
        })
        .collect::<HashMap<_, _>>();

    apply_tsl_control_datapoint_overrides(
        &mut mappings,
        overrides,
        &descriptors,
        &ambiguous_codes,
        &id_owners,
    )?;
    validate_unique_control_datapoints(&mappings)?;
    Ok(mappings)
}

fn apply_tsl_control_datapoint_overrides(
    mappings: &mut HashMap<String, u16>,
    overrides: Option<&Value>,
    descriptors: &HashMap<&str, HashSet<(Option<u16>, bool)>>,
    ambiguous_codes: &HashSet<&str>,
    id_owners: &HashMap<u16, HashSet<&str>>,
) -> Result<()> {
    let Some(overrides) = overrides else {
        return Ok(());
    };
    let object = overrides.as_object().ok_or_else(|| {
        PecronError::InvalidInput("local control overrides must be an object".into())
    })?;
    for (code, definition) in object {
        let Some(definition) = definition.as_object() else {
            continue;
        };
        let access = definition
            .get("access")
            .and_then(Value::as_str)
            .unwrap_or("R");
        if !access.to_ascii_uppercase().contains('W') {
            continue;
        }
        // A controls_json row can add metadata for a code absent from the
        // selected TSL, but it cannot resolve contradictory TSL rows or turn
        // a known read-only TSL property into a writable one.
        if ambiguous_codes.contains(code.as_str())
            || descriptors
                .get(code.as_str())
                .is_some_and(|rows| rows.iter().all(|(_, writable)| !writable))
        {
            continue;
        }
        let id = definition
            .get("id")
            .and_then(Value::as_u64)
            .filter(|id| *id <= 0x1fff)
            .ok_or_else(|| {
                PecronError::InvalidInput(format!(
                    "writable local control {code} needs a datapoint ID from 0 to 8191"
                ))
            })? as u16;
        if id_owners
            .get(&id)
            .is_some_and(|owners| owners.iter().any(|owner| *owner != code))
        {
            return Err(PecronError::InvalidInput(format!(
                "local control override {code} reuses datapoint ID {id} assigned to another TSL property"
            )));
        }
        mappings.insert(code.clone(), id);
    }
    Ok(())
}

fn apply_control_datapoint_overrides(
    mappings: &mut HashMap<String, u16>,
    overrides: Option<&Value>,
    boolean_only: bool,
) -> Result<()> {
    let Some(overrides) = overrides else {
        return Ok(());
    };
    let object = overrides.as_object().ok_or_else(|| {
        PecronError::InvalidInput("local control overrides must be an object".into())
    })?;
    for (code, definition) in object {
        let Some(definition) = definition.as_object() else {
            continue;
        };
        let data_type = definition
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let access = definition
            .get("access")
            .and_then(Value::as_str)
            .unwrap_or("R");
        if (boolean_only && !is_boolean_type(data_type))
            || !access.to_ascii_uppercase().contains('W')
        {
            continue;
        }
        let id = definition
            .get("id")
            .and_then(Value::as_u64)
            .filter(|id| *id <= 0x1fff)
            .ok_or_else(|| {
                PecronError::InvalidInput(format!(
                    "writable local control {code} needs a datapoint ID from 0 to 8191"
                ))
            })? as u16;
        mappings.insert(code.clone(), id);
    }
    Ok(())
}

fn validate_unique_control_datapoints(mappings: &HashMap<String, u16>) -> Result<()> {
    let mut ids = HashSet::new();
    if mappings.values().any(|id| *id > 0x1fff || !ids.insert(*id)) {
        return Err(PecronError::InvalidInput(
            "local control datapoint IDs must be unique and from 0 to 8191".into(),
        ));
    }
    Ok(())
}

/// Result of an explicit control write.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlResult {
    /// Stable device identifier selected by the caller.
    pub device_key: String,
    /// Product identifier used to scope cloud writes.
    pub product_key: String,
    /// TSL property code that was written.
    pub property_code: String,
    /// Value submitted to the transport.
    pub value: PropertyValue,
    /// Transport that accepted the write.
    pub transport: TransportKind,
    /// Whether this operation performed a matching read-back.
    pub verification: ControlVerification,
    /// Cloud REST ticket, when the API returned one.
    pub ticket: Option<String>,
}

/// What the selected write path confirmed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ControlVerification {
    /// A local status read matched the requested value.
    Verified,
    /// A local status read returned a different value.
    Mismatch,
    /// Caller explicitly requested no read-back for a transient control.
    NotRequested,
    /// Cloud accepted/submitted the command but offers no synchronous read-back.
    AcceptedOnly,
}

/// Backend result distinguishing a safe pre-write fallback from a command that
/// may already have reached the device.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BackendWrite {
    /// This backend could not connect or is not configured for this device; no
    /// control packet was sent and the router may try the next backend.
    Unavailable,
    /// A write was accepted or attempted. Successful local verification and cloud
    /// acceptance stop routing; an unsuccessful local BOOL read-back may continue
    /// to later configured backends, matching the upstream control fallback path.
    Applied {
        verification: ControlVerification,
        ticket: Option<String>,
    },
}

/// Fakeable boundary for control transports and read-back sources.
#[async_trait]
pub trait ControlBackend: Send + Sync {
    /// Backend transport identity, used to enforce BLE/Wi-Fi/cloud precedence.
    fn kind(&self) -> TransportKind;

    /// Whether this backend can send the validated property/value to the device.
    fn supports(&self, device: &Device, property: &TslProperty, value: &PropertyValue) -> bool;

    /// Send the explicit write. `Unavailable` promises that no command was sent.
    async fn write(
        &self,
        device: &Device,
        property: &TslProperty,
        value: &PropertyValue,
        verify: bool,
    ) -> Result<BackendWrite>;

    /// Send a value from an explicitly confirmed numeric probe. Backends that
    /// do not expose a separate probe path retain their normal validation.
    async fn write_probe(
        &self,
        device: &Device,
        property: &TslProperty,
        value: &PropertyValue,
        verify: bool,
    ) -> Result<BackendWrite> {
        self.write(device, property, value, verify).await
    }

    /// Check whether this route can encode a probe value without sending it.
    fn supports_probe_value(
        &self,
        device: &Device,
        property: &TslProperty,
        value: &PropertyValue,
    ) -> bool {
        self.supports(device, property, value)
    }

    /// Send a switch value originating from a managed boolean rule. Numeric
    /// TSL aliases still use their integer value for transports such as MQTT,
    /// while REST may preserve the caller's original boolean representation.
    async fn write_rule_switch(
        &self,
        device: &Device,
        property: &TslProperty,
        value: &PropertyValue,
        _enabled: bool,
        verify: bool,
    ) -> Result<BackendWrite> {
        self.write(device, property, value, verify).await
    }

    /// Read the current raw property value. Unsupported sources return `None`.
    async fn read_value(&self, _device: &Device, _property: &TslProperty) -> Result<Option<Value>> {
        Ok(None)
    }

    /// Read both output switches from fresh status on this route.
    async fn read_output_switches(&self, _device: &Device) -> Result<(Option<bool>, Option<bool>)> {
        Ok((None, None))
    }

    /// Read fresh probe data, allowing a transport to look inside structured fields.
    async fn read_probe_value(
        &self,
        device: &Device,
        property: &TslProperty,
    ) -> Result<Option<Value>> {
        self.read_value(device, property).await
    }
}

/// Routes explicit writes through the configured backends in BLE, Wi-Fi,
/// cloud MQTT, cloud REST order for BOOL controls. Numeric and ENUM controls
/// use the upstream cloud order: REST first, then MQTT only when REST returns
/// a clean rejection. Local adapters remain BOOL-only.
#[derive(Clone)]
pub struct ControlRouter {
    backends: Arc<StdRwLock<Vec<Arc<dyn ControlBackend>>>>,
}

enum ControlWriteMode<'a> {
    Explicit,
    RuleSwitch(bool),
    Probe(Option<ProbeDispatch<'a>>),
}

struct ProbeDispatch<'a> {
    may_have_sent: &'a mut bool,
    cancellation: &'a ProbeCancellation,
}

struct ProbeCancellation {
    owner: watch::Receiver<bool>,
    caller: Option<watch::Receiver<bool>>,
}

impl ProbeCancellation {
    fn stopped(&self) -> bool {
        probe_cancelled(&self.owner) || self.caller.as_ref().is_some_and(probe_cancelled)
    }

    async fn wait(&mut self) {
        if let Some(caller) = self.caller.as_mut() {
            tokio::select! {
                _ = self.owner.wait_for(|stop| *stop) => {}
                _ = caller.wait_for(|stop| *stop) => {}
            }
        } else {
            let _ = self.owner.wait_for(|stop| *stop).await;
        }
    }
}

impl ControlRouter {
    /// Create a router and sort the provided backends into safe source order.
    pub fn new(mut backends: Vec<Arc<dyn ControlBackend>>) -> Self {
        backends.sort_by_key(|backend| control_priority(backend.kind()));
        Self {
            backends: Arc::new(StdRwLock::new(backends)),
        }
    }

    #[cfg(feature = "cli")]
    pub(crate) fn attach_missing_local_backend(&self, backend: Arc<dyn ControlBackend>) {
        let kind = backend.kind();
        debug_assert!(matches!(kind, TransportKind::Wifi | TransportKind::Ble));
        let mut backends = self.backends.write().expect("control routes lock poisoned");
        if !backends.iter().any(|existing| existing.kind() == kind) {
            backends.push(backend);
            backends.sort_by_key(|backend| control_priority(backend.kind()));
        }
    }

    fn backends(&self) -> Vec<Arc<dyn ControlBackend>> {
        self.backends
            .read()
            .expect("control routes lock poisoned")
            .clone()
    }

    /// Perform one explicit TSL-gated write for exactly the supplied device.
    pub async fn set(
        &self,
        device: &Device,
        property: &TslProperty,
        value: PropertyValue,
        verify: bool,
    ) -> Result<ControlResult> {
        self.set_with_mode(device, property, value, verify, ControlWriteMode::Explicit)
            .await?
            .ok_or_else(no_control_transport)
    }

    pub(crate) async fn set_rule_switch(
        &self,
        device: &Device,
        property: &TslProperty,
        enabled: bool,
        verify: bool,
    ) -> Result<Option<ControlResult>> {
        let value = switch_alias_value(property, enabled);
        self.set_with_mode(
            device,
            property,
            value,
            verify,
            ControlWriteMode::RuleSwitch(enabled),
        )
        .await
    }

    async fn set_probe(
        &self,
        device: &Device,
        property: &TslProperty,
        value: PropertyValue,
        verify: bool,
        dispatch: Option<ProbeDispatch<'_>>,
    ) -> Result<ControlResult> {
        self.set_with_mode(
            device,
            property,
            value,
            verify,
            ControlWriteMode::Probe(dispatch),
        )
        .await?
        .ok_or_else(no_control_transport)
    }

    async fn set_with_mode(
        &self,
        device: &Device,
        property: &TslProperty,
        value: PropertyValue,
        verify: bool,
        mut mode: ControlWriteMode<'_>,
    ) -> Result<Option<ControlResult>> {
        validate_target(device)?;
        let probe = matches!(mode, ControlWriteMode::Probe(_));
        if probe {
            validate_probe_write_value(property, &value)?;
        } else {
            validate_control_value(property, &value)?;
        }
        let local_bool = is_local_boolean_type(&property.data_type);
        let rest_first = !local_bool;
        let mut last_local_mismatch = None;
        let mut last_local_error = None;
        let mut backend_order = self.backends();
        let has_cloud_route = rest_first
            && backend_order.iter().any(|backend| {
                matches!(
                    backend.kind(),
                    TransportKind::CloudRest | TransportKind::CloudMqtt
                )
            });
        if rest_first {
            backend_order.sort_by_key(|backend| match backend.kind() {
                TransportKind::CloudRest => 0,
                TransportKind::CloudMqtt => 1,
                _ => 2,
            });
        }
        for backend in backend_order {
            let local = matches!(backend.kind(), TransportKind::Ble | TransportKind::Wifi);
            if local
                && rest_first
                && (has_cloud_route
                    || matches!(value, PropertyValue::Bool(_))
                    || matches!(mode, ControlWriteMode::RuleSwitch(_)))
            {
                continue;
            }
            let supports_value = if probe {
                backend.supports_probe_value(device, property, &value)
            } else {
                backend.supports(device, property, &value)
            };
            if !supports_value {
                continue;
            }
            let write = match &mut mode {
                ControlWriteMode::RuleSwitch(enabled) => {
                    backend
                        .write_rule_switch(device, property, &value, *enabled, verify)
                        .await
                }
                ControlWriteMode::Probe(dispatch) => {
                    if dispatch
                        .as_ref()
                        .is_some_and(|dispatch| dispatch.cancellation.stopped())
                    {
                        return Ok(None);
                    }
                    let previous = dispatch
                        .as_mut()
                        .map(|dispatch| std::mem::replace(dispatch.may_have_sent, true));
                    let write = backend.write_probe(device, property, &value, verify).await;
                    let not_sent = matches!(
                        &write,
                        Ok(BackendWrite::Unavailable) | Err(PecronError::MqttPublishNotSent { .. })
                    );
                    if let (true, Some(dispatch), Some(previous)) = (not_sent, dispatch, previous) {
                        *dispatch.may_have_sent = previous;
                    }
                    write
                }
                ControlWriteMode::Explicit => backend.write(device, property, &value, verify).await,
            };
            let write = match write {
                Ok(write) => write,
                Err(
                    error @ (PecronError::MqttPublishIndeterminate { .. }
                    | PecronError::LocalControlIndeterminate),
                ) => return Err(error),
                Err(error) if local && local_bool => {
                    // Upstream treats BLE/TCP write and read-back exceptions as
                    // an unsuccessful local attempt and proceeds to cloud for
                    // boolean controls. The requested switch value is
                    // idempotent, so this is the same fallback as a false
                    // local read-back result.
                    last_local_error = Some(error);
                    continue;
                }
                Err(error) => return Err(error),
            };
            match write {
                BackendWrite::Unavailable => continue,
                BackendWrite::Applied {
                    verification,
                    ticket,
                } => {
                    let result = ControlResult {
                        device_key: device.device_key.clone(),
                        product_key: device.product_key.clone(),
                        property_code: property.code.clone(),
                        value: value.clone(),
                        transport: backend.kind(),
                        verification,
                        ticket,
                    };
                    if local && local_bool && verification == ControlVerification::Mismatch {
                        // The upstream local transports return False for a
                        // mismatched read-back, after which send_control tries
                        // the next route. Preserve the last observed mismatch
                        // if no later transport is configured, so local-only
                        // callers still receive the honest result.
                        last_local_mismatch = Some(result);
                        continue;
                    }
                    if local && verification == ControlVerification::Mismatch {
                        return Err(PecronError::Command {
                            message: "local numeric write was rejected or did not match readback"
                                .into(),
                            code: None,
                        });
                    }
                    return Ok(Some(result));
                }
            }
        }
        if let Some(result) = last_local_mismatch {
            return Ok(Some(result));
        }
        if let Some(error) = last_local_error {
            return Err(error);
        }
        Ok(None)
    }

    /// Resolve a stable control alias from the supplied product TSL and use
    /// the selected type for transport routing. Numeric switches send a
    /// boolean to REST and a numeric zero or one to MQTT.
    pub async fn set_alias(
        &self,
        device: &Device,
        properties: &[TslProperty],
        alias: ControlAlias,
        enabled: bool,
        verify: bool,
    ) -> Result<ControlResult> {
        let (property, _) = resolve_switch_alias(properties, alias, enabled)?;
        self.set_rule_switch(device, property, enabled, verify)
            .await?
            .ok_or_else(no_control_transport)
    }

    /// Read a fresh output status response from the highest-priority usable
    /// transport. An unobserved switch stays unknown.
    pub async fn read_output_switches(&self, device: &Device) -> (Option<bool>, Option<bool>) {
        for backend in self.backends() {
            let deadline = match backend.kind() {
                TransportKind::CloudMqtt => Duration::from_secs(7),
                _ => Duration::from_secs(3),
            };
            match timeout(deadline, backend.read_output_switches(device)).await {
                Ok(Ok(states)) if states != (None, None) => return states,
                _ => continue,
            }
        }
        (None, None)
    }

    /// Read the first available raw value using the same source priority.
    pub async fn read_value(
        &self,
        device: &Device,
        property: &TslProperty,
    ) -> Result<Option<Value>> {
        self.read_control_value(device, property, false).await
    }

    async fn read_control_value(
        &self,
        device: &Device,
        property: &TslProperty,
        probe: bool,
    ) -> Result<Option<Value>> {
        validate_target(device)?;
        let mut last_error = None;
        for backend in self.backends() {
            let value = if probe {
                backend.read_probe_value(device, property).await
            } else {
                backend.read_value(device, property).await
            };
            match value {
                Ok(Some(value)) => return Ok(Some(value)),
                Ok(None) => {}
                Err(error) => last_error = Some(error),
            }
        }
        match last_error {
            Some(error) => Err(error),
            None => Ok(None),
        }
    }

    /// Probe a bounded integer/enum range and restore the original value on
    /// normal stop, mismatch, write/read failure, candidate limit, or
    /// cooperative watch-channel cancellation. Dropping this future signals
    /// the owned probe to stop and complete any required restoration.
    pub async fn probe_values(
        &self,
        device: &Device,
        property: &TslProperty,
        policy: &ControlProbePolicy,
        cancellation: &mut watch::Receiver<bool>,
    ) -> Result<ControlProbeReport> {
        self.start_probe_inner(device, property, policy, Some(cancellation.clone()))?
            .finish()
            .await
    }

    /// Start a bounded probe on the current Tokio runtime. A completion
    /// receiver obtained from the operation remains usable after handle drop.
    /// Keep the runtime and transports alive, and wait for completion before
    /// writing to the same property again.
    pub fn start_probe(
        &self,
        device: &Device,
        property: &TslProperty,
        policy: &ControlProbePolicy,
    ) -> Result<ControlProbeOperation> {
        self.start_probe_inner(device, property, policy, None)
    }

    fn start_probe_inner(
        &self,
        device: &Device,
        property: &TslProperty,
        policy: &ControlProbePolicy,
        caller: Option<watch::Receiver<bool>>,
    ) -> Result<ControlProbeOperation> {
        validate_target(device)?;
        validate_probe_policy(property, policy)?;
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| {
            PecronError::InvalidInput("control probing requires a running Tokio runtime".into())
        })?;
        let router = self.clone();
        let device = device.clone();
        let property = property.clone();
        let policy = policy.clone();
        let (cancellation, owner) = watch::channel(false);
        let mut stop = ProbeCancellation { owner, caller };
        let (outcome, completion) = watch::channel(None);
        let worker = runtime.spawn(async move {
            let mut dispatched = false;
            let result = router
                .run_probe(&device, &property, &policy, &mut stop, &mut dispatched)
                .await;
            outcome.send_replace(Some(match &result {
                Ok(report) => ControlProbeCompletion::Finished(Arc::new(report.clone())),
                Err(_) if dispatched => {
                    ControlProbeCompletion::Failed(ControlProbeFailure::RestorationUnconfirmed)
                }
                Err(_) => ControlProbeCompletion::Failed(ControlProbeFailure::BeforeDispatch),
            }));
            result
        });
        Ok(ControlProbeOperation {
            cancellation,
            completion,
            worker,
        })
    }

    async fn run_probe(
        &self,
        device: &Device,
        property: &TslProperty,
        policy: &ControlProbePolicy,
        cancellation: &mut ProbeCancellation,
        dispatched: &mut bool,
    ) -> Result<ControlProbeReport> {
        let mut report = ControlProbeReport {
            device_key: device.device_key.clone(),
            property_code: property.code.clone(),
            original_value: Value::Null,
            valid_values: Vec::new(),
            stop_value: None,
            last_readback: None,
            stop_reason: ControlProbeStopReason::Cancelled,
            restoration: ProbeRestoration::NotNeeded,
        };
        let original = tokio::select! {
            biased;
            _ = cancellation.wait() => return Ok(report),
            original = timeout(policy.operation_timeout, self.read_control_value(device, property, true)) => original,
        }
            .map_err(|_| PecronError::Transport("control probe initial read timed out".into()))??
            .ok_or_else(|| {
                PecronError::InvalidInput("control has no readable original value".into())
            })?;
        report.original_value = original.clone();
        if cancellation.stopped() {
            return Ok(report);
        }
        let original_value =
            property_value_from_readback(property, &original).ok_or_else(|| {
                PecronError::InvalidInput(
                    "control's original value cannot be restored safely".into(),
                )
            })?;
        let (candidates, truncated) = probe_candidates(property, policy)?;
        if candidates.is_empty() {
            return Err(PecronError::InvalidInput(
                "probe range contains no candidate values".into(),
            ));
        }
        validate_probe_write_value(property, &original_value)?;
        if !self
            .backends()
            .iter()
            .any(|backend| backend.supports_probe_value(device, property, &original_value))
        {
            return Err(PecronError::InvalidInput(
                "no configured control transport can encode the probe's original value".into(),
            ));
        }
        let mut stop_reason = ControlProbeStopReason::RangeExhausted;

        for candidate in &candidates {
            if cancellation.stopped() {
                stop_reason = ControlProbeStopReason::Cancelled;
                break;
            }
            report.stop_value = Some(*candidate);
            // Once a write has been dispatched, cancellation must not drop
            // its future: remote transports can still apply an accepted
            // request after the client future is dropped. Let the bounded
            // operation finish, then restore before returning on cancel.
            let write = match timeout(
                policy.operation_timeout,
                self.set_probe(
                    device,
                    property,
                    PropertyValue::Integer(*candidate),
                    true,
                    Some(ProbeDispatch {
                        may_have_sent: dispatched,
                        cancellation,
                    }),
                ),
            )
            .await
            {
                Ok(Ok(result)) => result,
                Ok(Err(_)) | Err(_) => {
                    stop_reason = if cancellation.stopped() {
                        ControlProbeStopReason::Cancelled
                    } else {
                        ControlProbeStopReason::WriteFailed
                    };
                    break;
                }
            };
            if cancellation.stopped() {
                stop_reason = ControlProbeStopReason::Cancelled;
                break;
            }
            if write.verification == ControlVerification::Mismatch {
                stop_reason = ControlProbeStopReason::Mismatch;
                break;
            }
            if wait_or_cancel(policy.settle_delay, cancellation).await {
                stop_reason = ControlProbeStopReason::Cancelled;
                break;
            }
            let readback = tokio::select! {
                biased;
                _ = cancellation.wait() => None,
                result = timeout(policy.operation_timeout, self.read_control_value(device, property, true)) => Some(result),
            };
            let readback = match readback {
                None => {
                    stop_reason = ControlProbeStopReason::Cancelled;
                    break;
                }
                Some(Ok(Ok(Some(value)))) => value,
                Some(Ok(Ok(None))) => {
                    stop_reason = ControlProbeStopReason::ReadbackUnavailable;
                    break;
                }
                Some(Ok(Err(_))) | Some(Err(_)) => {
                    stop_reason = ControlProbeStopReason::ReadbackFailed;
                    break;
                }
            };
            let matches = normalize_probe_integer(&readback) == Some(*candidate);
            report.last_readback = Some(readback);
            if !matches {
                stop_reason = ControlProbeStopReason::Mismatch;
                break;
            }
            report.valid_values.push(*candidate);
            report.stop_value = None;
        }
        if stop_reason == ControlProbeStopReason::RangeExhausted && truncated {
            stop_reason = ControlProbeStopReason::CandidateLimitReached;
        }

        if *dispatched {
            let restoration_confirmed = self
                .restore_original(
                    device,
                    property,
                    &original_value,
                    policy.settle_delay,
                    policy.operation_timeout,
                )
                .await;
            if !restoration_confirmed {
                return Err(PecronError::Command {
                    message:
                        "control probe stopped but original-value restoration could not be confirmed"
                            .into(),
                    code: None,
                });
            }
            report.restoration = ProbeRestoration::Confirmed;
        }
        report.stop_reason = stop_reason;
        Ok(report)
    }

    async fn restore_original(
        &self,
        device: &Device,
        property: &TslProperty,
        original: &PropertyValue,
        settle_delay: Duration,
        operation_timeout: Duration,
    ) -> bool {
        match timeout(
            operation_timeout,
            self.set_probe(device, property, original.clone(), true, None),
        )
        .await
        {
            Ok(Ok(result)) if result.verification != ControlVerification::Mismatch => {}
            _ => return false,
        }
        sleep(settle_delay).await;
        timeout(
            operation_timeout,
            self.read_control_value(device, property, true),
        )
        .await
        .ok()
        .and_then(std::result::Result::ok)
        .flatten()
        .is_some_and(|actual| control_values_match(property, original, &actual))
    }
}

pub(crate) fn no_control_transport() -> PecronError {
    PecronError::InvalidInput(
        "no configured control transport supports this device and value".into(),
    )
}

/// Convenience control codes mirrored from the monitor's HA command surface.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlAlias {
    Ac,
    Dc,
    Ups,
}

impl ControlAlias {
    /// TSL property code for this alias.
    pub const fn code(self) -> &'static str {
        match self {
            Self::Ac => "ac_switch_hm",
            Self::Dc => "dc_switch_hm",
            Self::Ups => "ups_status_hm",
        }
    }
}

/// Bounds and pacing for a control value probe.
#[derive(Debug, Clone)]
pub struct ControlProbePolicy {
    /// Inclusive minimum candidate.
    pub min_value: i64,
    /// Inclusive maximum candidate.
    pub max_value: i64,
    /// Maximum number of candidate writes, independent of range width.
    pub max_candidates: usize,
    /// Delay between a write and its fresh read-back; also used after restore.
    pub settle_delay: Duration,
    /// Per-read/write timeout, so a stuck backend cannot make probing unbounded.
    pub operation_timeout: Duration,
}

/// Why a bounded value probe stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ControlProbeStopReason {
    RangeExhausted,
    CandidateLimitReached,
    Mismatch,
    WriteFailed,
    ReadbackUnavailable,
    ReadbackFailed,
    Cancelled,
}

/// Original-value restoration result after a bounded probe.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProbeRestoration {
    Confirmed,
    /// No candidate may have reached the device.
    NotNeeded,
}

/// Result of a bounded probe. The original value is null if cancellation
/// prevented the initial reading.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ControlProbeReport {
    pub device_key: String,
    pub property_code: String,
    pub original_value: Value,
    pub valid_values: Vec<i64>,
    pub stop_value: Option<i64>,
    pub last_readback: Option<Value>,
    pub stop_reason: ControlProbeStopReason,
    pub restoration: ProbeRestoration,
}

/// Outcome published after an owned probe stops and attempts any restoration.
#[derive(Debug, Clone, PartialEq)]
pub enum ControlProbeCompletion {
    Finished(Arc<ControlProbeReport>),
    Failed(ControlProbeFailure),
}

/// Failure category for an independent probe observer. Call `finish` on the
/// operation handle to receive the original error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlProbeFailure {
    BeforeDispatch,
    RestorationUnconfirmed,
}

/// An owned probe. Drop requests cancellation and leaves the bounded worker
/// running until it finishes cleanup on the current Tokio runtime.
pub struct ControlProbeOperation {
    cancellation: watch::Sender<bool>,
    completion: watch::Receiver<Option<ControlProbeCompletion>>,
    worker: tokio::task::JoinHandle<Result<ControlProbeReport>>,
}

impl ControlProbeOperation {
    /// Stop probing before another candidate and restore if needed.
    pub fn cancel(&self) {
        self.cancellation.send_replace(true);
    }

    /// Observe completion independently of the lifetime of this handle.
    /// A closed channel without a completion means the worker was lost.
    pub fn completion(&self) -> watch::Receiver<Option<ControlProbeCompletion>> {
        self.completion.clone()
    }

    /// Wait for the final report or error, including restoration.
    pub async fn finish(mut self) -> Result<ControlProbeReport> {
        (&mut self.worker).await.map_err(|_| {
            PecronError::Transport(
                "control probe worker stopped before reporting restoration".into(),
            )
        })?
    }
}

impl Drop for ControlProbeOperation {
    fn drop(&mut self) {
        self.cancel();
    }
}

/// Cloud REST property writer and read-back provider.
pub struct CloudRestControlBackend {
    client: CloudRestClient,
}

enum CloudRestClient {
    Shared(Arc<CloudClient>),
    Locked(Arc<tokio::sync::Mutex<CloudClient>>),
    Session(CloudRestControlSession),
}

#[derive(Clone, Default)]
pub struct CloudRestControlSession {
    runtime: Arc<RwLock<Option<CloudRestControlRuntime>>>,
}

#[derive(Clone)]
struct CloudRestControlRuntime {
    client: Arc<tokio::sync::Mutex<CloudClient>>,
    devices_by_key: HashMap<String, Device>,
}

impl CloudRestControlSession {
    /// Create a replaceable REST control session with an optional initial
    /// authenticated client and the account-bound devices it can address.
    pub fn new(client: Option<Arc<tokio::sync::Mutex<CloudClient>>>, devices: Vec<Device>) -> Self {
        let runtime = client.map(|client| CloudRestControlRuntime {
            client,
            devices_by_key: devices
                .into_iter()
                .map(|device| (device.device_key.to_ascii_lowercase(), device))
                .collect(),
        });
        Self {
            runtime: Arc::new(RwLock::new(runtime)),
        }
    }

    /// Replace or clear the authenticated runtime after cloud recovery or
    /// shutdown. Device identities are canonical account records, so callers
    /// may route through a cached device with a stale product key.
    pub async fn replace(
        &self,
        client: Option<Arc<tokio::sync::Mutex<CloudClient>>>,
        devices: Vec<Device>,
    ) {
        let runtime = client.map(|client| CloudRestControlRuntime {
            client,
            devices_by_key: devices
                .into_iter()
                .map(|device| (device.device_key.to_ascii_lowercase(), device))
                .collect(),
        });
        *self.runtime.write().await = runtime;
    }

    async fn resolve(
        &self,
        device: &Device,
    ) -> Option<(Arc<tokio::sync::Mutex<CloudClient>>, Device)> {
        self.runtime.read().await.as_ref().and_then(|runtime| {
            runtime
                .devices_by_key
                .get(&device.device_key.to_ascii_lowercase())
                .cloned()
                .map(|canonical| (runtime.client.clone(), canonical))
        })
    }
}

impl CloudRestControlBackend {
    pub fn new(client: Arc<CloudClient>) -> Self {
        Self {
            client: CloudRestClient::Shared(client),
        }
    }

    /// Reuse a managed runtime's authenticated client without copying its
    /// token state or creating a second cloud session.
    pub fn new_shared(client: Arc<tokio::sync::Mutex<CloudClient>>) -> Self {
        Self {
            client: CloudRestClient::Locked(client),
        }
    }

    /// Create a REST control backend whose authenticated client and canonical
    /// device identities can be installed after cloud recovery.
    pub fn new_for_session(session: CloudRestControlSession) -> Self {
        Self {
            client: CloudRestClient::Session(session),
        }
    }

    async fn write_property(
        &self,
        device: &Device,
        property: &TslProperty,
        rest_value: &PropertyValue,
    ) -> Result<BackendWrite> {
        let result = match &self.client {
            CloudRestClient::Shared(client) => {
                client
                    .set_single_property(device, &property.code, rest_value.clone())
                    .await
            }
            CloudRestClient::Locked(client) => {
                client
                    .lock()
                    .await
                    .set_single_property(device, &property.code, rest_value.clone())
                    .await
            }
            CloudRestClient::Session(session) => {
                let Some((client, canonical_device)) = session.resolve(device).await else {
                    return Ok(BackendWrite::Unavailable);
                };
                client
                    .lock()
                    .await
                    .set_single_property(&canonical_device, &property.code, rest_value.clone())
                    .await
            }
        }?;
        if !result.success {
            // Only a decoded command decline permits MQTT fallback. An HTTP
            // or decoding error can occur after Pecron processes the POST.
            return Ok(BackendWrite::Unavailable);
        }
        Ok(BackendWrite::Applied {
            verification: ControlVerification::AcceptedOnly,
            ticket: result.ticket,
        })
    }

    async fn read_properties(&self, device: &Device) -> Result<Option<crate::DeviceProperties>> {
        let mut device = device.clone();
        let properties = match &self.client {
            CloudRestClient::Shared(client) => client.get_device_properties(&mut device).await?,
            CloudRestClient::Locked(client) => {
                client
                    .lock()
                    .await
                    .get_device_properties(&mut device)
                    .await?
            }
            CloudRestClient::Session(session) => {
                let Some((client, canonical_device)) = session.resolve(&device).await else {
                    return Ok(None);
                };
                let mut canonical_device = canonical_device;
                client
                    .lock()
                    .await
                    .get_device_properties(&mut canonical_device)
                    .await?
            }
        };
        Ok(Some(properties))
    }
}

#[async_trait]
impl ControlBackend for CloudRestControlBackend {
    fn kind(&self) -> TransportKind {
        TransportKind::CloudRest
    }

    fn supports(&self, device: &Device, _property: &TslProperty, _value: &PropertyValue) -> bool {
        !device.product_key.is_empty() && !device.device_key.is_empty()
    }

    async fn write(
        &self,
        device: &Device,
        property: &TslProperty,
        value: &PropertyValue,
        _verify: bool,
    ) -> Result<BackendWrite> {
        validate_target(device)?;
        validate_control_value(property, value)?;
        self.write_property(device, property, value).await
    }

    async fn write_probe(
        &self,
        device: &Device,
        property: &TslProperty,
        value: &PropertyValue,
        _verify: bool,
    ) -> Result<BackendWrite> {
        validate_target(device)?;
        validate_probe_write_value(property, value)?;
        self.write_property(device, property, value).await
    }

    async fn write_rule_switch(
        &self,
        device: &Device,
        property: &TslProperty,
        value: &PropertyValue,
        enabled: bool,
        _verify: bool,
    ) -> Result<BackendWrite> {
        validate_target(device)?;
        if *value != switch_alias_value(property, enabled) {
            return Err(PecronError::InvalidInput(
                "REST switch value does not match the requested state".into(),
            ));
        }
        validate_control_value(property, value)?;
        self.write_property(device, property, &PropertyValue::Bool(enabled))
            .await
    }

    async fn read_output_switches(&self, device: &Device) -> Result<(Option<bool>, Option<bool>)> {
        Ok(self
            .read_properties(device)
            .await?
            .map_or((None, None), |properties| {
                let telemetry = crate::DeviceTelemetry::from_raw_properties(&properties.raw);
                (telemetry.ac_switch, telemetry.dc_switch)
            }))
    }

    async fn read_value(&self, device: &Device, property: &TslProperty) -> Result<Option<Value>> {
        Ok(self
            .read_properties(device)
            .await?
            .and_then(|properties| properties.get_by_code(&property.code).cloned()))
    }

    async fn read_probe_value(
        &self,
        device: &Device,
        property: &TslProperty,
    ) -> Result<Option<Value>> {
        let Some(properties) = self.read_properties(device).await? else {
            return Ok(None);
        };
        // Pecron's REST rows are first projected into an ordered object.
        // Empty rows do not mask previous values or a nested match.
        let values = properties
            .raw
            .into_iter()
            .filter(|raw| raw.value.as_str() != Some(""))
            .map(|raw| {
                let value =
                    crate::telemetry::normalize_rest_struct_string(&raw).unwrap_or(raw.value);
                (raw.code, value)
            })
            .collect();
        Ok(find_probe_value(&Value::Object(values), &property.code)
            .filter(|found| !found.is_null())
            .cloned())
    }
}

/// Wi-Fi TCP control adapter bound to one explicitly selected device.
pub struct WifiControlBackend {
    product_key: String,
    device_key: String,
    datapoints: HashMap<String, u16>,
    use_tsl_datapoint_id: bool,
    transport: tokio::sync::Mutex<LocalTcpTransport>,
    session: WifiSessionCoordinator,
    require_session_address: bool,
}

impl WifiControlBackend {
    pub fn new(
        device: &Device,
        transport: LocalTcpTransport,
        datapoints: HashMap<String, u16>,
    ) -> Result<Self> {
        Self::new_inner(
            device,
            transport,
            datapoints,
            WifiSessionCoordinator::default(),
            false,
            false,
        )
    }

    /// Build a Wi-Fi control backend sharing device-wide session ownership
    /// with its managed status source. Writes and reads stay unavailable until
    /// the shared coordinator has a configured or authenticated address.
    pub fn new_with_session(
        device: &Device,
        transport: LocalTcpTransport,
        datapoints: HashMap<String, u16>,
        session: WifiSessionCoordinator,
    ) -> Result<Self> {
        Self::new_inner(device, transport, datapoints, session, true, false)
    }

    /// Build a managed-rule Wi-Fi backend that takes the datapoint ID from
    /// the current shared TSL catalog, which cloud recovery can replace.
    pub(crate) fn new_with_session_and_tsl_catalog(
        device: &Device,
        transport: LocalTcpTransport,
        datapoints: HashMap<String, u16>,
        session: WifiSessionCoordinator,
    ) -> Result<Self> {
        Self::new_inner(device, transport, datapoints, session, true, true)
    }

    fn new_inner(
        device: &Device,
        mut transport: LocalTcpTransport,
        datapoints: HashMap<String, u16>,
        session: WifiSessionCoordinator,
        require_session_address: bool,
        use_tsl_datapoint_id: bool,
    ) -> Result<Self> {
        validate_target(device)?;
        let controls = datapoint_reverse_map(&datapoints)?;
        transport.set_controls(controls);
        Ok(Self {
            product_key: device.product_key.clone(),
            device_key: device.device_key.clone(),
            datapoints,
            use_tsl_datapoint_id,
            transport: tokio::sync::Mutex::new(transport),
            session,
            require_session_address,
        })
    }
}

#[async_trait]
impl ControlBackend for WifiControlBackend {
    fn kind(&self) -> TransportKind {
        TransportKind::Wifi
    }

    fn supports(&self, device: &Device, property: &TslProperty, value: &PropertyValue) -> bool {
        device.product_key == self.product_key
            && device.device_key == self.device_key
            && if self.use_tsl_datapoint_id {
                property.datapoint_id.is_some()
            } else {
                self.datapoints.contains_key(&property.code)
            }
            && local_explicit_value(property, value).is_some()
    }

    fn supports_probe_value(
        &self,
        device: &Device,
        property: &TslProperty,
        value: &PropertyValue,
    ) -> bool {
        is_local_boolean_type(&property.data_type) && self.supports(device, property, value)
    }

    async fn write(
        &self,
        device: &Device,
        property: &TslProperty,
        value: &PropertyValue,
        verify: bool,
    ) -> Result<BackendWrite> {
        if !self.supports(device, property, value) {
            return Ok(BackendWrite::Unavailable);
        }
        validate_control_value(property, value)?;
        let Some(value) = local_explicit_value(property, value) else {
            return Ok(BackendWrite::Unavailable);
        };
        let _session = self.session.lock().await;
        let address = self.session.address();
        if self.require_session_address && address.is_none() {
            // Managed recovery may build rule routers before its first
            // authenticated LAN scan. Never dial the placeholder host.
            return Ok(BackendWrite::Unavailable);
        }
        let mut transport = self.transport.lock().await;
        if let Some(address) = address {
            transport.set_host(address.to_string())?;
        }
        let datapoint = if self.use_tsl_datapoint_id {
            property
                .datapoint_id
                .or_else(|| self.datapoints.get(&property.code).copied())
        } else {
            self.datapoints.get(&property.code).copied()
        };
        let Some(datapoint) = datapoint else {
            return Ok(BackendWrite::Unavailable);
        };
        if self.use_tsl_datapoint_id {
            // This transport operation addresses exactly one current TSL
            // property. Reusing stale IDs for other properties can collide
            // during a valid ID swap (for example AC 40→38 while DC was 38).
            let current_datapoints = HashMap::from([(property.code.clone(), datapoint)]);
            transport.set_controls(datapoint_reverse_map(&current_datapoints)?);
        }
        transport.disconnect();
        let mut cleanup = LocalTcpDisconnectGuard::new(&mut transport);
        if cleanup.connect().await.is_err() {
            return Ok(BackendWrite::Unavailable);
        }
        if verify {
            let matched = cleanup.send_control(datapoint, value).await?;
            Ok(BackendWrite::Applied {
                verification: if matched {
                    ControlVerification::Verified
                } else {
                    ControlVerification::Mismatch
                },
                ticket: None,
            })
        } else {
            let sent = cleanup
                .send_control_without_verification(datapoint, value)
                .await?;
            if sent {
                Ok(BackendWrite::Applied {
                    verification: ControlVerification::NotRequested,
                    ticket: None,
                })
            } else {
                Ok(BackendWrite::Applied {
                    verification: ControlVerification::Mismatch,
                    ticket: None,
                })
            }
        }
    }

    async fn read_output_switches(&self, device: &Device) -> Result<(Option<bool>, Option<bool>)> {
        // This read needs both device IDs from the one-shot transport map.
        // Managed adapters use the current TSL on individual operations.
        if self.use_tsl_datapoint_id {
            return Ok((None, None));
        }
        Ok(self
            .read_status_packet(device, None)
            .await?
            .map_or((None, None), |values| {
                let telemetry = crate::DeviceTelemetry::from_kv(&values);
                (telemetry.ac_switch, telemetry.dc_switch)
            }))
    }

    async fn read_value(&self, device: &Device, property: &TslProperty) -> Result<Option<Value>> {
        let mapped = if self.use_tsl_datapoint_id {
            property.datapoint_id.is_some()
        } else {
            self.datapoints.contains_key(&property.code)
        };
        if !mapped {
            return Ok(None);
        }
        Ok(self
            .read_status_packet(device, Some(property))
            .await?
            .and_then(|mut values| values.remove(&property.code)))
    }

    async fn read_probe_value(
        &self,
        device: &Device,
        property: &TslProperty,
    ) -> Result<Option<Value>> {
        let Some(values) = self.read_status_packet(device, Some(property)).await? else {
            return Ok(None);
        };
        Ok(find_probe_value(&Value::Object(values), &property.code)
            .filter(|value| !value.is_null())
            .cloned())
    }
}

impl WifiControlBackend {
    async fn read_status_packet(
        &self,
        device: &Device,
        property: Option<&TslProperty>,
    ) -> Result<Option<serde_json::Map<String, Value>>> {
        if device.product_key != self.product_key || device.device_key != self.device_key {
            return Ok(None);
        }
        let _session = self.session.lock().await;
        let address = self.session.address();
        if self.require_session_address && address.is_none() {
            return Ok(None);
        }
        let mut transport = self.transport.lock().await;
        if let Some(address) = address {
            transport.set_host(address.to_string())?;
        }
        if self.use_tsl_datapoint_id {
            if let Some((property, datapoint)) =
                property.and_then(|property| property.datapoint_id.map(|id| (property, id)))
            {
                let current_datapoints = HashMap::from([(property.code.clone(), datapoint)]);
                transport.set_controls(datapoint_reverse_map(&current_datapoints)?);
            }
        }
        transport.disconnect();
        let mut cleanup = LocalTcpDisconnectGuard::new(&mut transport);
        cleanup.connect().await?;
        cleanup.read_status().await.map(Some)
    }
}

/// BLE control adapter bound to one explicitly selected device.
#[cfg(feature = "ble")]
pub struct BleControlBackend {
    product_key: String,
    device_key: String,
    datapoints: HashMap<String, u16>,
    use_tsl_datapoint_id: bool,
    managed: bool,
    session: crate::transport::ble::BleDeviceSession,
}

#[cfg(feature = "ble")]
impl BleControlBackend {
    pub fn new(
        device: &Device,
        mut transport: crate::transport::ble::BleTransport,
        datapoints: HashMap<String, u16>,
    ) -> Result<Self> {
        validate_target(device)?;
        transport.set_controls(datapoint_reverse_map(&datapoints)?);
        Ok(Self {
            product_key: device.product_key.clone(),
            device_key: device.device_key.clone(),
            datapoints,
            use_tsl_datapoint_id: false,
            managed: false,
            session: crate::transport::ble::BleDeviceSession::new(transport),
        })
    }

    /// Use the already-connected status session. With no explicit mapping,
    /// take datapoint IDs from the current control catalog on each operation.
    pub fn for_session(
        device: &Device,
        session: crate::transport::ble::BleDeviceSession,
        datapoints: Option<HashMap<String, u16>>,
    ) -> Result<Self> {
        validate_target(device)?;
        if let Some(datapoints) = datapoints.as_ref() {
            datapoint_reverse_map(datapoints)?;
        }
        let use_tsl_datapoint_id = datapoints.is_none();
        Ok(Self {
            product_key: device.product_key.clone(),
            device_key: device.device_key.clone(),
            datapoints: datapoints.unwrap_or_default(),
            use_tsl_datapoint_id,
            managed: true,
            session,
        })
    }
}

#[cfg(feature = "ble")]
#[async_trait]
impl ControlBackend for BleControlBackend {
    fn kind(&self) -> TransportKind {
        TransportKind::Ble
    }

    fn supports(&self, device: &Device, property: &TslProperty, value: &PropertyValue) -> bool {
        device.product_key == self.product_key
            && device.device_key == self.device_key
            && if self.use_tsl_datapoint_id {
                property.datapoint_id.is_some()
            } else {
                self.datapoints.contains_key(&property.code)
            }
            && local_explicit_value(property, value).is_some()
    }

    fn supports_probe_value(
        &self,
        device: &Device,
        property: &TslProperty,
        value: &PropertyValue,
    ) -> bool {
        is_local_boolean_type(&property.data_type) && self.supports(device, property, value)
    }

    async fn write(
        &self,
        device: &Device,
        property: &TslProperty,
        value: &PropertyValue,
        verify: bool,
    ) -> Result<BackendWrite> {
        if !self.supports(device, property, value) {
            return Ok(BackendWrite::Unavailable);
        }
        validate_control_value(property, value)?;
        let Some(value) = local_explicit_value(property, value) else {
            return Ok(BackendWrite::Unavailable);
        };
        let mut transport = self.session.operation().await;
        let datapoint = if self.use_tsl_datapoint_id {
            property
                .datapoint_id
                .or_else(|| self.datapoints.get(&property.code).copied())
        } else {
            self.datapoints.get(&property.code).copied()
        };
        let Some(datapoint) = datapoint else {
            return Ok(BackendWrite::Unavailable);
        };
        if self.managed {
            let current_datapoints = HashMap::from([(property.code.clone(), datapoint)]);
            transport.set_controls(datapoint_reverse_map(&current_datapoints)?);
        }
        if !transport.is_connected() {
            if self.managed {
                transport.complete();
                return Ok(BackendWrite::Unavailable);
            }
            if transport.connect().await.is_err() {
                return Ok(BackendWrite::Unavailable);
            }
        }
        let sent = if verify {
            transport.send_control(datapoint, value).await?
        } else {
            transport
                .send_control_without_verification(datapoint, value)
                .await?
        };
        transport.complete();
        if !sent {
            return Ok(BackendWrite::Applied {
                verification: ControlVerification::Mismatch,
                ticket: None,
            });
        }
        Ok(BackendWrite::Applied {
            verification: if verify {
                ControlVerification::Verified
            } else {
                ControlVerification::NotRequested
            },
            ticket: None,
        })
    }

    async fn read_output_switches(&self, device: &Device) -> Result<(Option<bool>, Option<bool>)> {
        // This read needs both device IDs from the one-shot transport map.
        // Managed adapters use the current TSL on individual operations.
        if self.use_tsl_datapoint_id {
            return Ok((None, None));
        }
        Ok(self
            .read_status_packet(device, None)
            .await?
            .map_or((None, None), |values| {
                let telemetry = crate::DeviceTelemetry::from_kv(&values);
                (telemetry.ac_switch, telemetry.dc_switch)
            }))
    }

    async fn read_value(&self, device: &Device, property: &TslProperty) -> Result<Option<Value>> {
        let mapped = if self.use_tsl_datapoint_id {
            property.datapoint_id.is_some()
        } else {
            self.datapoints.contains_key(&property.code)
        };
        if !mapped {
            return Ok(None);
        }
        Ok(self
            .read_status_packet(device, Some(property))
            .await?
            .and_then(|mut values| values.remove(&property.code)))
    }

    async fn read_probe_value(
        &self,
        device: &Device,
        property: &TslProperty,
    ) -> Result<Option<Value>> {
        let Some(values) = self.read_status_packet(device, Some(property)).await? else {
            return Ok(None);
        };
        Ok(find_probe_value(&Value::Object(values), &property.code)
            .filter(|value| !value.is_null())
            .cloned())
    }
}

#[cfg(feature = "ble")]
impl BleControlBackend {
    async fn read_status_packet(
        &self,
        device: &Device,
        property: Option<&TslProperty>,
    ) -> Result<Option<serde_json::Map<String, Value>>> {
        if device.product_key != self.product_key || device.device_key != self.device_key {
            return Ok(None);
        }
        let mut transport = self.session.operation().await;
        if self.use_tsl_datapoint_id {
            if let Some((property, datapoint)) =
                property.and_then(|property| property.datapoint_id.map(|id| (property, id)))
            {
                let current_datapoints = HashMap::from([(property.code.clone(), datapoint)]);
                transport.set_controls(datapoint_reverse_map(&current_datapoints)?);
            }
        } else if self.managed {
            transport.set_controls(datapoint_reverse_map(&self.datapoints)?);
        }
        if !transport.is_connected() {
            if self.managed {
                transport.complete();
                return Ok(None);
            }
            transport.connect().await?;
        }
        let values = transport.read_status().await?;
        transport.complete();
        Ok(Some(values))
    }
}

/// Cloud MQTT backend for BOOL, ENUM, INT, and LONG TTLV controls advertised
/// by the selected mapping. Non-BOOL values are reached after a clean REST
/// rejection, matching upstream's REST-first control flow.
#[cfg(feature = "cloud-mqtt")]
pub struct CloudMqttControlBackend {
    session: CloudMqttControlSession,
    status_cache: Option<Arc<crate::MqttStatusCache>>,
    datapoints: HashMap<String, u16>,
    device_key: Option<String>,
    product_key: Option<String>,
}

/// Replaceable cloud MQTT control session used by long-running managed rules.
///
/// A CLI monitor can start with cached local transports while Pecron cloud is
/// unavailable, then attach MQTT after automatic cloud recovery. Control
/// backends keep this shared session so their routes follow that recovery.
#[cfg(feature = "cloud-mqtt")]
#[derive(Clone, Default)]
pub struct CloudMqttControlSession {
    handle: Arc<RwLock<Option<crate::cloud::mqtt::CloudMqttHandle>>>,
    datapoints: Arc<RwLock<HashMap<String, HashMap<String, u16>>>>,
}

#[cfg(feature = "cloud-mqtt")]
impl CloudMqttControlSession {
    /// Create a session slot with an optional initial cloud MQTT handle.
    pub fn new(handle: Option<crate::cloud::mqtt::CloudMqttHandle>) -> Self {
        Self {
            handle: Arc::new(RwLock::new(handle)),
            datapoints: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Replace the active session after cloud recovery or shutdown.
    pub async fn replace(&self, handle: Option<crate::cloud::mqtt::CloudMqttHandle>) {
        *self.handle.write().await = handle;
    }

    /// Replace the current product's MQTT datapoint map for one device after
    /// account recovery resolves its corrected product metadata.
    pub async fn replace_device_datapoints(
        &self,
        device_key: &str,
        datapoints: HashMap<String, u16>,
    ) {
        self.datapoints
            .write()
            .await
            .insert(device_key.to_ascii_lowercase(), datapoints);
    }

    async fn device_datapoints(&self, device_key: &str) -> Option<HashMap<String, u16>> {
        self.datapoints
            .read()
            .await
            .get(&device_key.to_ascii_lowercase())
            .cloned()
    }

    async fn snapshot(&self) -> Option<crate::cloud::mqtt::CloudMqttHandle> {
        self.handle.read().await.clone()
    }
}

#[cfg(feature = "cloud-mqtt")]
impl CloudMqttControlBackend {
    #[cfg(feature = "cli")]
    pub(crate) fn with_status_cache(mut self, cache: Arc<crate::MqttStatusCache>) -> Self {
        self.status_cache = Some(cache);
        self
    }

    /// Create a MQTT BOOL writer with an unbound packet map.
    ///
    /// The map must not be reused for devices that have different TSL IDs for
    /// the same property code. Managed runtimes should use
    /// [`Self::new_for_device`] to enforce the device boundary.
    pub fn new(
        handle: crate::cloud::mqtt::CloudMqttHandle,
        datapoints: HashMap<String, u16>,
    ) -> Self {
        Self {
            session: CloudMqttControlSession::new(Some(handle)),
            status_cache: None,
            datapoints,
            device_key: None,
            product_key: None,
        }
    }

    /// Create a MQTT control backend bound to one device and its selected TSL
    /// datapoint IDs. This is the managed-runtime constructor; the older
    /// [`Self::new`] is available for callers that manage this boundary
    /// themselves.
    pub fn new_for_device(
        handle: crate::cloud::mqtt::CloudMqttHandle,
        device: &Device,
        datapoints: HashMap<String, u16>,
    ) -> Result<Self> {
        validate_target(device)?;
        datapoint_reverse_map(&datapoints)?;
        if !handle.is_configured_device(&device.product_key, &device.device_key) {
            return Err(PecronError::DeviceNotFound(format!(
                "{} / {} is not configured for this MQTT session",
                device.product_key, device.device_key
            )));
        }
        Ok(Self {
            session: CloudMqttControlSession::new(Some(handle)),
            status_cache: None,
            datapoints,
            device_key: Some(device.device_key.clone()),
            product_key: Some(device.product_key.clone()),
        })
    }

    /// Create a device-bound backend whose cloud session can be installed or
    /// replaced while a monitor remains running.
    pub fn new_for_device_session(
        session: CloudMqttControlSession,
        device: &Device,
        datapoints: HashMap<String, u16>,
    ) -> Result<Self> {
        validate_target(device)?;
        datapoint_reverse_map(&datapoints)?;
        Ok(Self {
            session,
            status_cache: None,
            datapoints,
            device_key: Some(device.device_key.clone()),
            // The account's current product key is resolved by its MQTT
            // session at publish time. A cached product key can be stale
            // even though the device remains bound to the account.
            product_key: None,
        })
    }
}

#[cfg(feature = "cloud-mqtt")]
#[async_trait]
impl ControlBackend for CloudMqttControlBackend {
    async fn read_output_switches(&self, device: &Device) -> Result<(Option<bool>, Option<bool>)> {
        let Some(cache) = self.status_cache.as_ref() else {
            return Ok((None, None));
        };
        let Some(handle) = self.session.snapshot().await else {
            return Ok((None, None));
        };
        if !handle.is_configured_device(&device.product_key, &device.device_key) {
            return Ok((None, None));
        }
        let reader = cache.subscribe();
        // Advance past cached packets before requesting status. A new cursor
        // could otherwise classify the first reply as history resynchronization.
        let _ = reader.read(&device.device_key).await;
        let after_write = crate::transport::selection::source_arrival_watermark();
        let packet = crate::protocol::build_read_request(handle.next_packet_id())?;
        handle
            .publish_device_packet_with_timeout(&device.device_key, packet, Duration::from_secs(1))
            .await?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let mut states = (None, None);
        loop {
            let read = reader.read(&device.device_key).await;
            if read.resync.is_none() {
                for observation in read
                    .packets
                    .iter()
                    .filter(|packet| packet.arrival_id > after_write)
                {
                    let telemetry = observation.telemetry();
                    states = (
                        telemetry.ac_switch.or(states.0),
                        telemetry.dc_switch.or(states.1),
                    );
                }
            }
            if states.0.is_some() && states.1.is_some() || tokio::time::Instant::now() >= deadline {
                return Ok(states);
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    fn kind(&self) -> TransportKind {
        TransportKind::CloudMqtt
    }

    fn supports(&self, device: &Device, property: &TslProperty, value: &PropertyValue) -> bool {
        !device.device_key.is_empty()
            && self
                .product_key
                .as_ref()
                .is_none_or(|product_key| product_key == &device.product_key)
            && self
                .device_key
                .as_ref()
                .is_none_or(|device_key| device_key.eq_ignore_ascii_case(&device.device_key))
            // A session-backed managed router may receive a refreshed TSL
            // after cloud recovery. Its startup map can omit a newly writable
            // property, so defer membership to the current session map in
            // `write`; the property itself still passes the TSL/type gate
            // before this backend is attempted.
            && (self.datapoints.contains_key(&property.code)
                || (self.device_key.is_some() && self.product_key.is_none()))
            && match property_type(&property.data_type) {
                Some(PropertyType::Boolean) => matches!(value, PropertyValue::Bool(_)),
                Some(PropertyType::Integer) => matches!(value, PropertyValue::Integer(_)),
                Some(PropertyType::Enum) => {
                    matches!(value, PropertyValue::Integer(_) | PropertyValue::Text(_))
                }
                None => matches!(value, PropertyValue::Bool(_)),
                _ => false,
            }
    }

    fn supports_probe_value(
        &self,
        device: &Device,
        property: &TslProperty,
        value: &PropertyValue,
    ) -> bool {
        let encodable = match value {
            PropertyValue::Integer(value) => *value >= 0,
            PropertyValue::Text(value) => value.parse::<u64>().is_ok(),
            _ => false,
        };
        encodable && self.supports(device, property, value)
    }

    async fn write(
        &self,
        device: &Device,
        property: &TslProperty,
        value: &PropertyValue,
        _verify: bool,
    ) -> Result<BackendWrite> {
        validate_target(device)?;
        if !self.supports(device, property, value) {
            return Ok(BackendWrite::Unavailable);
        }
        validate_control_value(property, value)?;
        self.write_encoded(device, property, value).await
    }

    async fn write_probe(
        &self,
        device: &Device,
        property: &TslProperty,
        value: &PropertyValue,
        _verify: bool,
    ) -> Result<BackendWrite> {
        validate_target(device)?;
        validate_probe_write_value(property, value)?;
        if !self.supports_probe_value(device, property, value) {
            return Ok(BackendWrite::Unavailable);
        }
        self.write_encoded(device, property, value).await
    }
}

#[cfg(feature = "cloud-mqtt")]
impl CloudMqttControlBackend {
    async fn write_encoded(
        &self,
        device: &Device,
        property: &TslProperty,
        value: &PropertyValue,
    ) -> Result<BackendWrite> {
        let Some(handle) = self.session.snapshot().await else {
            return Ok(BackendWrite::Unavailable);
        };
        let route = match handle.publish_route(&device.device_key) {
            Ok(route) => route,
            Err(PecronError::DeviceNotFound(_) | PecronError::MqttPublishNotSent { .. }) => {
                return Ok(BackendWrite::Unavailable);
            }
            Err(error) => return Err(error),
        };
        if self.product_key.as_ref().is_some_and(|product_key| {
            product_key != route.product_key() || device.device_key != route.device_key()
        }) {
            return Ok(BackendWrite::Unavailable);
        }
        let packet_id = handle.next_packet_id();
        let datapoints = self.session.device_datapoints(route.device_key()).await;
        let datapoint = match datapoints.as_ref() {
            Some(datapoints) => datapoints.get(&property.code).copied(),
            None => self.datapoints.get(&property.code).copied(),
        };
        let Some(datapoint) = datapoint else {
            return Ok(BackendWrite::Unavailable);
        };
        let packet = match (property_type(&property.data_type), value) {
            (Some(PropertyType::Boolean), PropertyValue::Bool(value)) => {
                crate::protocol::build_write_bool(packet_id, datapoint, *value)?
            }
            (None, PropertyValue::Bool(value)) => {
                crate::protocol::build_write_bool(packet_id, datapoint, *value)?
            }
            (Some(PropertyType::Integer | PropertyType::Enum), PropertyValue::Integer(value)) => {
                let value = u64::try_from(*value).map_err(|_| {
                    PecronError::InvalidInput(
                        "cloud MQTT control values must be non-negative integers".into(),
                    )
                })?;
                crate::protocol::build_write_enum(packet_id, datapoint, value)?
            }
            (Some(PropertyType::Enum), PropertyValue::Text(value)) => {
                let value = value.parse::<u64>().map_err(|_| {
                    PecronError::InvalidInput(
                        "cloud MQTT enum control values must be integer strings".into(),
                    )
                })?;
                crate::protocol::build_write_enum(packet_id, datapoint, value)?
            }
            _ => return Ok(BackendWrite::Unavailable),
        };
        match handle.publish_control_packet(route, packet).await {
            Ok(()) => {}
            Err(PecronError::DeviceNotFound(_)) => return Ok(BackendWrite::Unavailable),
            Err(PecronError::MqttPublishNotSent { .. }) => {
                return Ok(BackendWrite::Unavailable);
            }
            Err(error) => return Err(error),
        }
        Ok(BackendWrite::Applied {
            verification: ControlVerification::AcceptedOnly,
            ticket: None,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PropertyType {
    Boolean,
    Integer,
    Enum,
    Float,
    Text,
}

type IntegerSpec = (Option<i64>, Option<i64>, Option<i64>);
type FloatSpec = (Option<f64>, Option<f64>, Option<f64>);

fn validate_target(device: &Device) -> Result<()> {
    if device.product_key.trim().is_empty() || device.device_key.trim().is_empty() {
        return Err(PecronError::InvalidInput(
            "a control requires an explicit product key and device key".into(),
        ));
    }
    Ok(())
}

/// Validate property access and value type/enum/range before any backend call.
pub fn validate_control_value(property: &TslProperty, value: &PropertyValue) -> Result<()> {
    if property.code.trim().is_empty()
        || !property.writable
        || !property.sub_type.to_ascii_uppercase().contains('W')
    {
        return Err(PecronError::InvalidInput(
            "control is missing from the writable TSL catalog".into(),
        ));
    }
    if property.datapoint_id.is_some_and(|id| id > 0x1fff) {
        return Err(PecronError::InvalidInput(
            "TSL control datapoint ID is outside the supported range".into(),
        ));
    }
    let property_type = match property_type(&property.data_type) {
        Some(property_type) => property_type,
        // Upstream defaults missing/unknown TSL types to a BOOL packet. Keep
        // this narrow: an unknown type can only authorize an explicit bool
        // value, and the shared writable/subType checks above still apply.
        None if matches!(value, PropertyValue::Bool(_)) => PropertyType::Boolean,
        None => {
            return Err(PecronError::InvalidInput(
                "TSL control has an unsupported data type".into(),
            ));
        }
    };
    match (property_type, value) {
        (PropertyType::Boolean, PropertyValue::Bool(_)) => Ok(()),
        (PropertyType::Integer, PropertyValue::Integer(value)) => {
            validate_integer_spec(property, *value)
        }
        (PropertyType::Enum, PropertyValue::Integer(value)) => {
            if property.enum_values.is_empty()
                && ((is_numeric_switch_alias(property) && matches!(*value, 0 | 1))
                    || property
                        .int_spec
                        .as_ref()
                        .is_some_and(|spec| spec.min.is_some() || spec.max.is_some()))
            {
                return validate_integer_spec(property, *value);
            }
            validate_enum(property, &value.to_string())?;
            validate_integer_spec(property, *value)
        }
        (PropertyType::Enum, PropertyValue::Text(value)) => validate_enum(property, value),
        (PropertyType::Float, PropertyValue::Float(value)) => {
            let parsed = value.parse::<f64>().ok().filter(|value| value.is_finite());
            let Some(parsed) = parsed else {
                return Err(PecronError::InvalidInput(
                    "control value is not a finite number".into(),
                ));
            };
            validate_float_spec(property, parsed)
        }
        (PropertyType::Float, PropertyValue::Integer(value)) => {
            validate_float_spec(property, *value as f64)
        }
        (PropertyType::Text, PropertyValue::Text(_)) => Ok(()),
        _ => Err(PecronError::InvalidInput(
            "control value type does not match the product TSL".into(),
        )),
    }
}

fn is_numeric_switch_alias(property: &TslProperty) -> bool {
    matches!(
        property.code.as_str(),
        "ac_switch_hm" | "dc_switch_hm" | "ups_status_hm"
    ) && matches!(
        property.data_type.trim().to_ascii_uppercase().as_str(),
        "INT" | "INTEGER" | "LONG" | "ENUM"
    )
}

pub(crate) fn resolve_switch_alias(
    properties: &[TslProperty],
    alias: ControlAlias,
    enabled: bool,
) -> Result<(&TslProperty, PropertyValue)> {
    let code = alias.code();
    let mut matching = properties.iter().filter(|property| property.code == code);
    let property = matching
        .next()
        .ok_or_else(|| PecronError::InvalidInput(format!("TSL does not advertise {code}")))?;
    if matching.any(|candidate| candidate != property) {
        return Err(PecronError::InvalidInput(format!(
            "TSL advertises conflicting definitions for {code}"
        )));
    }
    if !matches!(
        property.sub_type.trim().to_ascii_uppercase().as_str(),
        "W" | "RW" | "WR"
    ) {
        return Err(PecronError::InvalidInput(format!(
            "TSL does not advertise writable access for {code}"
        )));
    }
    let value = switch_alias_value(property, enabled);
    validate_control_value(property, &value)?;
    Ok((property, value))
}

fn switch_alias_value(property: &TslProperty, enabled: bool) -> PropertyValue {
    match property_type(&property.data_type) {
        Some(PropertyType::Integer | PropertyType::Enum) => {
            PropertyValue::Integer(i64::from(enabled))
        }
        _ => PropertyValue::Bool(enabled),
    }
}

fn validate_enum(property: &TslProperty, value: &str) -> Result<()> {
    if !property.enum_values.is_empty()
        && property
            .enum_values
            .iter()
            .any(|option| option.value == value)
    {
        Ok(())
    } else {
        Err(PecronError::InvalidInput(
            "control value is not one of the TSL enum options".into(),
        ))
    }
}

fn validate_integer_spec(property: &TslProperty, value: i64) -> Result<()> {
    let Some((minimum, maximum, step)) = integer_spec_values(property)? else {
        return Ok(());
    };
    if minimum.is_some_and(|min| value < min) || maximum.is_some_and(|max| value > max) {
        return Err(PecronError::InvalidInput(
            "control value is outside the TSL integer range".into(),
        ));
    }
    if let Some(step) = step {
        let base = minimum.unwrap_or(0);
        if value
            .checked_sub(base)
            .is_none_or(|delta| delta.rem_euclid(step) != 0)
        {
            return Err(PecronError::InvalidInput(
                "control value does not match the TSL step".into(),
            ));
        }
    }
    Ok(())
}

fn validate_float_spec(property: &TslProperty, value: f64) -> Result<()> {
    if !value.is_finite() {
        return Err(PecronError::InvalidInput(
            "control value is not finite".into(),
        ));
    }
    let Some((minimum, maximum, step)) = float_spec_values(property)? else {
        return Ok(());
    };
    if minimum.is_some_and(|min| value < min) || maximum.is_some_and(|max| value > max) {
        return Err(PecronError::InvalidInput(
            "control value is outside the TSL numeric range".into(),
        ));
    }
    if let Some(step) = step {
        let base = minimum.unwrap_or(0.0);
        let steps = (value - base) / step;
        if !steps.is_finite() || (steps - steps.round()).abs() > 1e-8 {
            return Err(PecronError::InvalidInput(
                "control value does not match the TSL step".into(),
            ));
        }
    }
    Ok(())
}

fn integer_spec_values(property: &TslProperty) -> Result<Option<IntegerSpec>> {
    let Some(spec) = property.int_spec.as_ref() else {
        return Ok(None);
    };
    let parse = |field: &Option<String>, name: &str| -> Result<Option<i64>> {
        field
            .as_deref()
            .map(|value| {
                crate::model::normalized_tsl_integer(value).ok_or_else(|| {
                    PecronError::InvalidInput(format!("TSL integer {name} is malformed"))
                })
            })
            .transpose()
    };
    let minimum = parse(&spec.min, "minimum")?;
    let maximum = parse(&spec.max, "maximum")?;
    let step = parse(&spec.step, "step")?;
    if minimum.zip(maximum).is_some_and(|(min, max)| min > max)
        || step.is_some_and(|step| step <= 0)
    {
        return Err(PecronError::InvalidInput(
            "TSL integer range or step is invalid".into(),
        ));
    }
    Ok(Some((minimum, maximum, step)))
}

fn float_spec_values(property: &TslProperty) -> Result<Option<FloatSpec>> {
    let Some(spec) = property.int_spec.as_ref() else {
        return Ok(None);
    };
    let parse = |field: &Option<String>, name: &str| -> Result<Option<f64>> {
        field
            .as_deref()
            .map(|value| {
                value
                    .trim()
                    .parse::<f64>()
                    .ok()
                    .filter(|value| value.is_finite())
                    .ok_or_else(|| {
                        PecronError::InvalidInput(format!("TSL numeric {name} is malformed"))
                    })
            })
            .transpose()
    };
    let minimum = parse(&spec.min, "minimum")?;
    let maximum = parse(&spec.max, "maximum")?;
    let step = parse(&spec.step, "step")?;
    if minimum.zip(maximum).is_some_and(|(min, max)| min > max)
        || step.is_some_and(|step| step <= 0.0)
    {
        return Err(PecronError::InvalidInput(
            "TSL numeric range or step is invalid".into(),
        ));
    }
    Ok(Some((minimum, maximum, step)))
}

fn property_type(data_type: &str) -> Option<PropertyType> {
    match data_type.trim().to_ascii_uppercase().as_str() {
        "BOOL" | "BOOLEAN" => Some(PropertyType::Boolean),
        "INT" | "INTEGER" | "LONG" | "UINT" | "UINTEGER" => Some(PropertyType::Integer),
        "ENUM" => Some(PropertyType::Enum),
        "FLOAT" | "DOUBLE" | "DECIMAL" => Some(PropertyType::Float),
        "STRING" | "TEXT" => Some(PropertyType::Text),
        _ => None,
    }
}

fn is_boolean_type(data_type: &str) -> bool {
    property_type(data_type) == Some(PropertyType::Boolean)
}

fn is_local_boolean_type(data_type: &str) -> bool {
    // The Python managed router treats only BOOL as a local-first switch.
    data_type.eq_ignore_ascii_case("BOOL")
}

fn local_explicit_value(property: &TslProperty, value: &PropertyValue) -> Option<ControlValue> {
    match value {
        PropertyValue::Bool(value) if is_local_boolean_type(&property.data_type) => {
            Some(ControlValue::Bool(*value))
        }
        PropertyValue::Integer(value)
            if property.datapoint_id.is_some()
                && matches!(
                    property_type(&property.data_type),
                    Some(PropertyType::Integer | PropertyType::Enum)
                ) =>
        {
            Some(ControlValue::Integer(*value))
        }
        _ => None,
    }
}

fn validate_probe_policy(property: &TslProperty, policy: &ControlProbePolicy) -> Result<()> {
    if !property.writable
        || !property.sub_type.to_ascii_uppercase().contains('W')
        || !matches!(
            property_type(&property.data_type),
            Some(PropertyType::Integer | PropertyType::Enum)
        )
        || policy.min_value > policy.max_value
        || policy.max_candidates == 0
        || policy.max_candidates > 256
        || policy.settle_delay > Duration::from_secs(30)
        || policy.operation_timeout.is_zero()
        || policy.operation_timeout > Duration::from_secs(30)
    {
        return Err(PecronError::InvalidInput(
            "control probe requires a writable integer/enum, at most 256 candidates, and bounded nonzero operation timeouts".into(),
        ));
    }
    // The probe policy is the explicit, bounded diagnostic authorization. TSL
    // range/enum metadata is still enforced for ordinary writes, but a device
    // may advertise stale or narrower values than it actually accepts. Parse
    // integer metadata here so malformed TSL remains an error without using
    // its advertised bounds to reject the caller's probe range.
    integer_spec_values(property)?;
    Ok(())
}

fn probe_candidates(
    property: &TslProperty,
    policy: &ControlProbePolicy,
) -> Result<(Vec<i64>, bool)> {
    // Upstream probes every integer in the requested inclusive range, even
    // when TSL metadata advertises a narrower range, step, or enum list. The
    // packet encoding accepts an integer, and fresh read-back is the device's
    // acceptance check.
    validate_probe_candidate(property)?;
    let mut candidates = Vec::new();
    let mut candidate = policy.min_value;
    while candidate <= policy.max_value && candidates.len() <= policy.max_candidates {
        candidates.push(candidate);
        let Some(next) = candidate.checked_add(1) else {
            break;
        };
        candidate = next;
    }
    let truncated = candidates.len() > policy.max_candidates;
    candidates.truncate(policy.max_candidates);
    Ok((candidates, truncated))
}

/// Validate the part of a numeric probe that remains an authorization
/// boundary. Unlike [`validate_control_value`], this intentionally ignores
/// TSL-advertised enum members and min/max bounds; the caller's bounded policy,
/// candidate cap, and fresh read-back are the probe's confirmation boundary.
fn validate_probe_candidate(property: &TslProperty) -> Result<()> {
    if property.code.trim().is_empty()
        || !property.writable
        || !property.sub_type.to_ascii_uppercase().contains('W')
        || property.datapoint_id.is_some_and(|id| id > 0x1fff)
        || !matches!(
            property_type(&property.data_type),
            Some(PropertyType::Integer | PropertyType::Enum)
        )
    {
        return Err(PecronError::InvalidInput(
            "control probe requires a writable integer/enum".into(),
        ));
    }

    Ok(())
}

fn validate_probe_write_value(property: &TslProperty, value: &PropertyValue) -> Result<()> {
    validate_probe_candidate(property)?;
    match value {
        PropertyValue::Integer(_) => Ok(()),
        PropertyValue::Text(value)
            if property_type(&property.data_type) == Some(PropertyType::Enum)
                && property
                    .enum_values
                    .iter()
                    .any(|option| option.value == value.as_str()) =>
        {
            Ok(())
        }
        _ => Err(PecronError::InvalidInput(
            "control probe requires an encodable integer or advertised enum value".into(),
        )),
    }
}

fn property_value_from_readback(property: &TslProperty, value: &Value) -> Option<PropertyValue> {
    match property_type(&property.data_type)? {
        PropertyType::Integer | PropertyType::Enum => {
            if let Some(text) = value.as_str() {
                if text.parse::<i64>().is_err()
                    && property_type(&property.data_type) == Some(PropertyType::Enum)
                    && property
                        .enum_values
                        .iter()
                        .any(|option| option.value == text)
                {
                    return Some(PropertyValue::Text(text.to_owned()));
                }
            }
            normalize_probe_integer(value).map(PropertyValue::Integer)
        }
        PropertyType::Float => {
            let number = value.as_f64()?;
            number
                .is_finite()
                .then(|| PropertyValue::Float(number.to_string()))
        }
        PropertyType::Text => value
            .as_str()
            .map(|text| PropertyValue::Text(text.to_owned())),
        PropertyType::Boolean => value.as_bool().map(PropertyValue::Bool),
    }
}

fn control_values_match(property: &TslProperty, expected: &PropertyValue, actual: &Value) -> bool {
    match expected {
        PropertyValue::Integer(value)
            if property_type(&property.data_type) != Some(PropertyType::Float) =>
        {
            normalize_probe_integer(actual) == Some(*value)
        }
        PropertyValue::Bool(value) => actual.as_bool() == Some(*value),
        PropertyValue::Float(value) => actual
            .as_f64()
            .or_else(|| actual.as_str().and_then(|value| value.parse::<f64>().ok()))
            .zip(value.parse::<f64>().ok())
            .is_some_and(|(actual, expected)| (actual - expected).abs() < f64::EPSILON),
        PropertyValue::Text(value) => actual.as_str() == Some(value.as_str()),
        _ => false,
    }
}

/// Mirror the monitor's robust bool/number/string comparison for integer probes.
pub fn normalize_probe_integer(value: &Value) -> Option<i64> {
    match value {
        Value::Bool(value) => Some(i64::from(*value)),
        Value::Number(value) => value
            .as_i64()
            .or_else(|| crate::model::decimal_integer(value.as_str(), false)),
        Value::String(value) => {
            let value = value.trim().to_ascii_lowercase();
            match value.as_str() {
                "on" | "true" | "enabled" => Some(1),
                "off" | "false" | "disabled" => Some(0),
                _ => crate::model::decimal_integer(
                    &crate::model::normalize_python_float_text(&value)?,
                    false,
                ),
            }
        }
        _ => None,
    }
}

// An exact field wins, even when null. While traversing sibling branches,
// a null in one branch does not prevent a later branch from providing a value.
fn find_probe_value<'a>(value: &'a Value, code: &str) -> Option<&'a Value> {
    let from_child =
        |child: &'a Value| find_probe_value(child, code).filter(|value| !value.is_null());
    match value {
        Value::Object(object) => object
            .get(code)
            .or_else(|| object.values().find_map(from_child)),
        Value::Array(array) => array.iter().find_map(from_child),
        _ => None,
    }
}

fn probe_cancelled(cancellation: &watch::Receiver<bool>) -> bool {
    *cancellation.borrow() || cancellation.has_changed().is_err()
}

async fn wait_or_cancel(delay: Duration, cancellation: &mut ProbeCancellation) -> bool {
    if cancellation.stopped() {
        return true;
    }
    tokio::select! {
        biased;
        _ = cancellation.wait() => true,
        _ = sleep(delay) => false,
    }
}

fn datapoint_reverse_map(datapoints: &HashMap<String, u16>) -> Result<HashMap<u16, String>> {
    let mut reverse = HashMap::with_capacity(datapoints.len());
    for (code, id) in datapoints {
        if *id > 0x1fff || reverse.insert(*id, code.clone()).is_some() {
            return Err(PecronError::InvalidInput(
                "local control datapoint IDs must be unique and from 0 to 8191".into(),
            ));
        }
    }
    Ok(reverse)
}

fn control_priority(kind: TransportKind) -> u8 {
    match kind {
        TransportKind::Ble => 0,
        TransportKind::Wifi => 1,
        TransportKind::CloudMqtt => 2,
        TransportKind::CloudRest => 3,
    }
}

#[cfg(test)]
#[path = "controls_tests.rs"]
mod tests;
