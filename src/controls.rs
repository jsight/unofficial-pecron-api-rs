//! Explicit, TSL-gated control routing and bounded value probing.
//!
//! Read, discovery, monitor, and setup paths do not write controls. A caller
//! must construct a [`ControlRouter`] and invoke one of its write methods with
//! an explicit device, writable TSL property, value, and verification policy.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::{
    sync::watch,
    time::{sleep, timeout},
};

use crate::{
    CloudClient, CommandResult, Device, PecronError, PropertyValue, Result, TslProperty,
    transport::{
        selection::TransportKind,
        tcp::{ControlValue, LocalTcpTransport},
    },
};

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
    let Some(overrides) = overrides else {
        return Ok(mappings);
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
        if !is_boolean_type(data_type) || !access.to_ascii_uppercase().contains('W') {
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
    let mut ids = HashSet::new();
    if mappings.values().any(|id| !ids.insert(*id)) {
        return Err(PecronError::InvalidInput(
            "local control datapoint IDs must be unique".into(),
        ));
    }
    Ok(mappings)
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
    /// A write was accepted or attempted. The router must stop routing even
    /// when local read-back reports a mismatch.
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

    /// Read the current raw property value. Unsupported sources return `None`.
    async fn read_value(&self, _device: &Device, _property: &TslProperty) -> Result<Option<Value>> {
        Ok(None)
    }
}

/// Routes explicit writes through the configured backends in BLE, Wi-Fi,
/// cloud MQTT, cloud REST order. Numeric controls naturally skip local/MQTT
/// BOOL-only adapters and use REST.
pub struct ControlRouter {
    backends: Vec<Arc<dyn ControlBackend>>,
}

impl ControlRouter {
    /// Create a router and sort the provided backends into safe source order.
    pub fn new(mut backends: Vec<Arc<dyn ControlBackend>>) -> Self {
        backends.sort_by_key(|backend| control_priority(backend.kind()));
        Self { backends }
    }

    /// Perform one explicit TSL-gated write for exactly the supplied device.
    pub async fn set(
        &self,
        device: &Device,
        property: &TslProperty,
        value: PropertyValue,
        verify: bool,
    ) -> Result<ControlResult> {
        validate_target(device)?;
        validate_control_value(property, &value)?;
        for backend in &self.backends {
            if !backend.supports(device, property, &value) {
                continue;
            }
            match backend.write(device, property, &value, verify).await? {
                BackendWrite::Unavailable => continue,
                BackendWrite::Applied {
                    verification,
                    ticket,
                } => {
                    return Ok(ControlResult {
                        device_key: device.device_key.clone(),
                        product_key: device.product_key.clone(),
                        property_code: property.code.clone(),
                        value,
                        transport: backend.kind(),
                        verification,
                        ticket,
                    });
                }
            }
        }
        Err(PecronError::InvalidInput(
            "no configured control transport supports this device and value".into(),
        ))
    }

    /// Resolve a stable control alias from the supplied product TSL and use
    /// the same validation and routing path as [`Self::set`].
    pub async fn set_alias(
        &self,
        device: &Device,
        properties: &[TslProperty],
        alias: ControlAlias,
        enabled: bool,
        verify: bool,
    ) -> Result<ControlResult> {
        let code = alias.code();
        let property = properties
            .iter()
            .find(|property| property.code == code)
            .ok_or_else(|| PecronError::InvalidInput(format!("TSL does not advertise {code}")))?;
        self.set(device, property, PropertyValue::Bool(enabled), verify)
            .await
    }

    /// Read the first available raw value using the same source priority.
    pub async fn read_value(
        &self,
        device: &Device,
        property: &TslProperty,
    ) -> Result<Option<Value>> {
        validate_target(device)?;
        let mut last_error = None;
        for backend in &self.backends {
            match backend.read_value(device, property).await {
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
    /// cooperative watch-channel cancellation.
    pub async fn probe_values(
        &self,
        device: &Device,
        property: &TslProperty,
        policy: &ControlProbePolicy,
        cancellation: &mut watch::Receiver<bool>,
    ) -> Result<ControlProbeReport> {
        validate_target(device)?;
        validate_probe_policy(property, policy)?;
        let original = timeout(policy.operation_timeout, self.read_value(device, property))
            .await
            .map_err(|_| PecronError::Transport("control probe initial read timed out".into()))??
            .ok_or_else(|| {
                PecronError::InvalidInput("control has no readable original value".into())
            })?;
        let original_value =
            property_value_from_readback(property, &original).ok_or_else(|| {
                PecronError::InvalidInput(
                    "control's original value cannot be restored safely".into(),
                )
            })?;
        let (candidates, truncated) = probe_candidates(property, policy)?;
        if candidates.is_empty() {
            return Err(PecronError::InvalidInput(
                "probe range contains no values advertised by this TSL property".into(),
            ));
        }

        let mut valid_values = Vec::new();
        let mut last_readback = None;
        let mut stop_value = None;
        let mut stop_reason = ControlProbeStopReason::RangeExhausted;

        for candidate in &candidates {
            stop_value = Some(*candidate);
            if *cancellation.borrow() {
                stop_reason = ControlProbeStopReason::Cancelled;
                break;
            }
            let write = tokio::select! {
                result = timeout(policy.operation_timeout, self.set(device, property, PropertyValue::Integer(*candidate), true)) => Some(result),
                _ = cancellation.changed() => None,
            };
            let write = match write {
                None => {
                    stop_reason = ControlProbeStopReason::Cancelled;
                    break;
                }
                Some(Ok(Ok(result))) => result,
                Some(Ok(Err(_))) | Some(Err(_)) => {
                    stop_reason = ControlProbeStopReason::WriteFailed;
                    break;
                }
            };
            if write.verification == ControlVerification::Mismatch {
                stop_reason = ControlProbeStopReason::Mismatch;
                break;
            }
            if wait_or_cancel(policy.settle_delay, cancellation).await {
                stop_reason = ControlProbeStopReason::Cancelled;
                break;
            }
            let readback = tokio::select! {
                result = timeout(policy.operation_timeout, self.read_value(device, property)) => Some(result),
                _ = cancellation.changed() => None,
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
            last_readback = Some(readback);
            if !matches {
                stop_reason = ControlProbeStopReason::Mismatch;
                break;
            }
            valid_values.push(*candidate);
            stop_value = None;
        }
        if stop_reason == ControlProbeStopReason::RangeExhausted && truncated {
            stop_reason = ControlProbeStopReason::CandidateLimitReached;
        }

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
        Ok(ControlProbeReport {
            device_key: device.device_key.clone(),
            property_code: property.code.clone(),
            original_value: original,
            valid_values,
            stop_value,
            last_readback,
            stop_reason,
            restoration: ProbeRestoration::Confirmed,
        })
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
            self.set(device, property, original.clone(), true),
        )
        .await
        {
            Ok(Ok(result)) if result.verification != ControlVerification::Mismatch => {}
            _ => return false,
        }
        sleep(settle_delay).await;
        timeout(operation_timeout, self.read_value(device, property))
            .await
            .ok()
            .and_then(std::result::Result::ok)
            .flatten()
            .is_some_and(|actual| control_values_match(property, original, &actual))
    }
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

/// Original-value restoration result. A successful report always confirms it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProbeRestoration {
    Confirmed,
}

/// Result of a bounded probe after the original value has been restored.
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

/// Cloud REST property writer and read-back provider.
pub struct CloudRestControlBackend {
    client: Arc<CloudClient>,
}

impl CloudRestControlBackend {
    pub fn new(client: Arc<CloudClient>) -> Self {
        Self { client }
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
        let result: CommandResult = self
            .client
            .set_tsl_property(device, property, value.clone())
            .await?;
        if !result.success {
            return Err(PecronError::Command {
                message: "Pecron cloud rejected the requested property write".into(),
                code: None,
            });
        }
        Ok(BackendWrite::Applied {
            verification: ControlVerification::AcceptedOnly,
            ticket: result.ticket,
        })
    }

    async fn read_value(&self, device: &Device, property: &TslProperty) -> Result<Option<Value>> {
        let mut device = device.clone();
        let properties = self.client.get_device_properties(&mut device).await?;
        Ok(properties.get_by_code(&property.code).cloned())
    }
}

/// Wi-Fi TCP control adapter bound to one explicitly selected device.
pub struct WifiControlBackend {
    product_key: String,
    device_key: String,
    datapoints: HashMap<String, u16>,
    transport: tokio::sync::Mutex<LocalTcpTransport>,
}

impl WifiControlBackend {
    pub fn new(
        device: &Device,
        mut transport: LocalTcpTransport,
        datapoints: HashMap<String, u16>,
    ) -> Result<Self> {
        validate_target(device)?;
        let controls = datapoint_reverse_map(&datapoints)?;
        transport.set_controls(controls);
        Ok(Self {
            product_key: device.product_key.clone(),
            device_key: device.device_key.clone(),
            datapoints,
            transport: tokio::sync::Mutex::new(transport),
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
            && self.datapoints.contains_key(&property.code)
            && is_boolean_type(&property.data_type)
            && matches!(value, PropertyValue::Bool(_))
    }

    async fn write(
        &self,
        device: &Device,
        property: &TslProperty,
        value: &PropertyValue,
        verify: bool,
    ) -> Result<BackendWrite> {
        validate_control_value(property, value)?;
        if device.product_key != self.product_key || device.device_key != self.device_key {
            return Ok(BackendWrite::Unavailable);
        }
        let PropertyValue::Bool(value) = value else {
            return Ok(BackendWrite::Unavailable);
        };
        let mut transport = self.transport.lock().await;
        if !transport.is_connected() && transport.connect().await.is_err() {
            return Ok(BackendWrite::Unavailable);
        }
        if verify {
            let matched = transport
                .send_control(self.datapoints[&property.code], ControlValue::Bool(*value))
                .await?;
            Ok(BackendWrite::Applied {
                verification: if matched {
                    ControlVerification::Verified
                } else {
                    ControlVerification::Mismatch
                },
                ticket: None,
            })
        } else {
            let sent = transport
                .send_control_without_verification(
                    self.datapoints[&property.code],
                    ControlValue::Bool(*value),
                )
                .await?;
            if sent {
                Ok(BackendWrite::Applied {
                    verification: ControlVerification::NotRequested,
                    ticket: None,
                })
            } else {
                Ok(BackendWrite::Unavailable)
            }
        }
    }

    async fn read_value(&self, device: &Device, property: &TslProperty) -> Result<Option<Value>> {
        if device.product_key != self.product_key
            || device.device_key != self.device_key
            || !self.datapoints.contains_key(&property.code)
        {
            return Ok(None);
        }
        let mut transport = self.transport.lock().await;
        if !transport.is_connected() {
            transport.connect().await?;
        }
        Ok(transport.read_status().await?.get(&property.code).cloned())
    }
}

/// BLE control adapter bound to one explicitly selected device.
#[cfg(feature = "ble")]
pub struct BleControlBackend {
    product_key: String,
    device_key: String,
    datapoints: HashMap<String, u16>,
    transport: tokio::sync::Mutex<crate::transport::ble::BleTransport>,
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
            transport: tokio::sync::Mutex::new(transport),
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
            && self.datapoints.contains_key(&property.code)
            && is_boolean_type(&property.data_type)
            && matches!(value, PropertyValue::Bool(_))
    }

    async fn write(
        &self,
        device: &Device,
        property: &TslProperty,
        value: &PropertyValue,
        verify: bool,
    ) -> Result<BackendWrite> {
        validate_control_value(property, value)?;
        if device.product_key != self.product_key || device.device_key != self.device_key {
            return Ok(BackendWrite::Unavailable);
        }
        let PropertyValue::Bool(value) = value else {
            return Ok(BackendWrite::Unavailable);
        };
        let mut transport = self.transport.lock().await;
        if !transport.is_connected() && transport.connect().await.is_err() {
            return Ok(BackendWrite::Unavailable);
        }
        let sent = if verify {
            transport
                .send_control(self.datapoints[&property.code], ControlValue::Bool(*value))
                .await?
        } else {
            transport
                .send_control_without_verification(
                    self.datapoints[&property.code],
                    ControlValue::Bool(*value),
                )
                .await?
        };
        if !sent {
            return if verify {
                Ok(BackendWrite::Applied {
                    verification: ControlVerification::Mismatch,
                    ticket: None,
                })
            } else {
                Ok(BackendWrite::Unavailable)
            };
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

    async fn read_value(&self, device: &Device, property: &TslProperty) -> Result<Option<Value>> {
        if device.product_key != self.product_key
            || device.device_key != self.device_key
            || !self.datapoints.contains_key(&property.code)
        {
            return Ok(None);
        }
        let mut transport = self.transport.lock().await;
        if !transport.is_connected() {
            transport.connect().await?;
        }
        Ok(transport.read_status().await?.get(&property.code).cloned())
    }
}

/// Cloud MQTT backend for boolean TTLV controls advertised by the mapping.
#[cfg(feature = "cloud-mqtt")]
pub struct CloudMqttControlBackend {
    handle: crate::cloud::mqtt::CloudMqttHandle,
    datapoints: HashMap<String, u16>,
    packet_id: std::sync::atomic::AtomicU16,
}

#[cfg(feature = "cloud-mqtt")]
impl CloudMqttControlBackend {
    pub fn new(
        handle: crate::cloud::mqtt::CloudMqttHandle,
        datapoints: HashMap<String, u16>,
    ) -> Self {
        Self {
            handle,
            datapoints,
            packet_id: std::sync::atomic::AtomicU16::new(0),
        }
    }

    fn next_packet_id(&self) -> u16 {
        use std::sync::atomic::Ordering;
        let mut id = self
            .packet_id
            .fetch_add(1, Ordering::Relaxed)
            .wrapping_add(1);
        if id == 0 {
            id = self
                .packet_id
                .fetch_add(1, Ordering::Relaxed)
                .wrapping_add(1);
        }
        id
    }
}

#[cfg(feature = "cloud-mqtt")]
#[async_trait]
impl ControlBackend for CloudMqttControlBackend {
    fn kind(&self) -> TransportKind {
        TransportKind::CloudMqtt
    }

    fn supports(&self, device: &Device, property: &TslProperty, value: &PropertyValue) -> bool {
        !device.device_key.is_empty()
            && self.datapoints.contains_key(&property.code)
            && is_boolean_type(&property.data_type)
            && matches!(value, PropertyValue::Bool(_))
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
        let PropertyValue::Bool(value) = value else {
            return Ok(BackendWrite::Unavailable);
        };
        let packet = crate::protocol::build_write_bool(
            self.next_packet_id(),
            self.datapoints[&property.code],
            *value,
        )?;
        match self
            .handle
            .publish_device_packet(&device.device_key, packet)
            .await
        {
            Ok(()) => {}
            Err(PecronError::DeviceNotFound(_)) => return Ok(BackendWrite::Unavailable),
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
    let property_type = property_type(&property.data_type).ok_or_else(|| {
        PecronError::InvalidInput("TSL control has an unsupported data type".into())
    })?;
    match (property_type, value) {
        (PropertyType::Boolean, PropertyValue::Bool(_)) => Ok(()),
        (PropertyType::Integer, PropertyValue::Integer(value)) => {
            validate_integer_spec(property, *value)
        }
        (PropertyType::Enum, PropertyValue::Integer(value)) => {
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
                value.parse::<i64>().map_err(|_| {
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
    if let Some((minimum, maximum, _)) = integer_spec_values(property)? {
        if minimum.is_some_and(|min| policy.min_value < min)
            || maximum.is_some_and(|max| policy.max_value > max)
        {
            return Err(PecronError::InvalidInput(
                "control probe bounds exceed the advertised TSL range".into(),
            ));
        }
    }
    Ok(())
}

fn probe_candidates(
    property: &TslProperty,
    policy: &ControlProbePolicy,
) -> Result<(Vec<i64>, bool)> {
    if property_type(&property.data_type) == Some(PropertyType::Enum) {
        let mut candidates = property
            .enum_values
            .iter()
            .filter_map(|option| option.value.parse::<i64>().ok())
            .filter(|value| (policy.min_value..=policy.max_value).contains(value))
            .collect::<Vec<_>>();
        candidates.sort_unstable();
        candidates.dedup();
        for candidate in &candidates {
            validate_control_value(property, &PropertyValue::Integer(*candidate))?;
        }
        let truncated = candidates.len() > policy.max_candidates;
        candidates.truncate(policy.max_candidates);
        return Ok((candidates, truncated));
    }
    let step = integer_spec_values(property)?
        .and_then(|(_, _, step)| step)
        .unwrap_or(1);
    let mut candidates = Vec::new();
    let mut candidate = policy.min_value;
    while candidate <= policy.max_value && candidates.len() <= policy.max_candidates {
        validate_control_value(property, &PropertyValue::Integer(candidate))?;
        candidates.push(candidate);
        let Some(next) = candidate.checked_add(step) else {
            break;
        };
        candidate = next;
    }
    let truncated = candidates.len() > policy.max_candidates;
    candidates.truncate(policy.max_candidates);
    Ok((candidates, truncated))
}

fn property_value_from_readback(property: &TslProperty, value: &Value) -> Option<PropertyValue> {
    match property_type(&property.data_type)? {
        PropertyType::Integer | PropertyType::Enum => {
            if let Some(value) = value.as_i64() {
                Some(PropertyValue::Integer(value))
            } else if let Some(text) = value.as_str() {
                text.parse::<i64>()
                    .map(PropertyValue::Integer)
                    .ok()
                    .or_else(|| {
                        (property_type(&property.data_type) == Some(PropertyType::Enum)
                            && property
                                .enum_values
                                .iter()
                                .any(|option| option.value == text))
                        .then(|| PropertyValue::Text(text.to_owned()))
                    })
            } else {
                None
            }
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
        Value::Number(value) => value.as_i64().or_else(|| {
            value
                .as_f64()
                .filter(|value| value.is_finite())
                .map(|value| value as i64)
        }),
        Value::String(value) => {
            let value = value.trim().to_ascii_lowercase();
            match value.as_str() {
                "on" | "true" | "enabled" => Some(1),
                "off" | "false" | "disabled" => Some(0),
                _ => value.parse::<i64>().ok().or_else(|| {
                    value
                        .parse::<f64>()
                        .ok()
                        .filter(|value| value.is_finite())
                        .map(|value| value as i64)
                }),
            }
        }
        _ => None,
    }
}

async fn wait_or_cancel(delay: Duration, cancellation: &mut watch::Receiver<bool>) -> bool {
    if *cancellation.borrow() {
        return true;
    }
    tokio::select! {
        _ = sleep(delay) => false,
        _ = cancellation.changed() => true,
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
