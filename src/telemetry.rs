//! Shared telemetry normalization for REST, MQTT JSON, Wi-Fi TTLV, and BLE TTLV.
//!
//! Local transports can feed the map returned by `protocol::fields_to_map`,
//! MQTT can feed a telemetry event's accumulated `kv` map, and cloud REST can
//! feed `DeviceTelemetry::from_api`. The original input is retained so new
//! model-specific TSL fields remain available to callers.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::model::{RawProperty, TslProperty};

/// A logical sensor and the ordered source paths used to resolve it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SensorFieldMapping {
    /// Stable logical field name.
    pub name: &'static str,
    /// Candidate JSON paths in precedence order.
    pub paths: &'static [&'static [&'static str]],
}

/// Cross-model sensor paths mirrored from `pecron-monitor/constants.py`.
///
/// First matching non-null path wins. Both nested host packets and flat model
/// payloads are represented where upstream firmware uses both shapes.
pub const SENSOR_FIELD_MAPPINGS: &[SensorFieldMapping] = &[
    SensorFieldMapping {
        name: "battery_percent",
        paths: &[
            &["host_packet_data_jdb", "host_packet_electric_percentage"],
            &["battery_percentage"],
        ],
    },
    SensorFieldMapping {
        name: "voltage",
        paths: &[
            &["voltage"],
            &["host_packet_data_jdb", "host_packet_voltage"],
        ],
    },
    SensorFieldMapping {
        name: "temperature",
        paths: &[
            &["host_packet_data_jdb", "host_packet_temp"],
            &["battery_temp"],
        ],
    },
    SensorFieldMapping {
        name: "battery_temp",
        paths: &[&["battery_temp"]],
    },
    SensorFieldMapping {
        name: "charging_plate_temp",
        paths: &[&["charging_plate_temp"]],
    },
    SensorFieldMapping {
        name: "inverter_temp",
        paths: &[&["inverter_temp"]],
    },
    SensorFieldMapping {
        name: "charge_status",
        paths: &[&["host_packet_data_jdb", "host_packet_status"]],
    },
    SensorFieldMapping {
        name: "ac_charging_power",
        paths: &[&["ac_charging_power_ios"]],
    },
    SensorFieldMapping {
        name: "total_input_power",
        paths: &[&["total_input_power"]],
    },
    SensorFieldMapping {
        name: "total_output_power",
        paths: &[&["total_output_power"]],
    },
    SensorFieldMapping {
        name: "remain_time",
        paths: &[&["remain_time"]],
    },
    SensorFieldMapping {
        name: "remain_charging_time",
        paths: &[&["remain_charging_time"]],
    },
    SensorFieldMapping {
        name: "ac_output_voltage_setting",
        paths: &[&["ac_output_voltage_io"]],
    },
    SensorFieldMapping {
        name: "ac_output_hz_setting",
        paths: &[&["ac_output_frequency_io"]],
    },
    SensorFieldMapping {
        name: "ac_output_power",
        paths: &[
            &["ac_data_output_hm", "ac_output_power"],
            &["ac_output_power"],
        ],
    },
    SensorFieldMapping {
        name: "ac_output_voltage",
        paths: &[&["ac_data_output_hm", "ac_output_voltage"]],
    },
    SensorFieldMapping {
        name: "dc_output_power",
        paths: &[
            &["dc_data_output_hm", "dc_output_power"],
            &["dc_output_power"],
        ],
    },
    SensorFieldMapping {
        name: "ac_input_power",
        paths: &[
            &["ac_data_input_hm", "ac_input_power"],
            &["ac_data_input_hm", "ac_power"],
            &["ac_input_power"],
        ],
    },
    SensorFieldMapping {
        name: "dc_input_power",
        paths: &[&["dc_data_input_hm", "dc_input_power"], &["dc_input_power"]],
    },
    SensorFieldMapping {
        name: "dc5521_input_voltage",
        paths: &[&["dc_data_input_hm", "dc5521_input_voltage"]],
    },
    SensorFieldMapping {
        name: "dc5521_input_current",
        paths: &[&["dc_data_input_hm", "dc5521_input_current"]],
    },
    SensorFieldMapping {
        name: "dc5521_input_power",
        paths: &[&["dc_data_input_hm", "dc5521_input_power"]],
    },
    SensorFieldMapping {
        name: "gx16mf1_input_voltage",
        paths: &[&["dc_data_input_hm", "gx16mf1_input_voltage"]],
    },
    SensorFieldMapping {
        name: "gx16mf1_input_current",
        paths: &[&["dc_data_input_hm", "gx16mf1_input_current"]],
    },
    SensorFieldMapping {
        name: "gx16mf1_input_power",
        paths: &[&["dc_data_input_hm", "gx16mf1_input_power"]],
    },
    SensorFieldMapping {
        name: "gx16mf2_input_voltage",
        paths: &[&["dc_data_input_hm", "gx16mf2_input_voltage"]],
    },
    SensorFieldMapping {
        name: "gx16mf2_input_current",
        paths: &[&["dc_data_input_hm", "gx16mf2_input_current"]],
    },
    SensorFieldMapping {
        name: "gx16mf2_input_power",
        paths: &[&["dc_data_input_hm", "gx16mf2_input_power"]],
    },
    SensorFieldMapping {
        name: "ac_output_hz",
        paths: &[&["ac_data_output_hm", "ac_output_hz"]],
    },
    SensorFieldMapping {
        name: "ac_output_pf",
        paths: &[&["ac_data_output_hm", "ac_output_pf"]],
    },
    SensorFieldMapping {
        name: "ac_switch",
        paths: &[
            &["ac_switch_hm"],
            &["host_packet_data_jdb", "host_packet_ac_switch"],
            &["host_packet_data_jdb", "ac_switch"],
        ],
    },
    SensorFieldMapping {
        name: "dc_switch",
        paths: &[
            &["dc_switch_hm"],
            &["host_packet_data_jdb", "host_packet_dc_switch"],
            &["host_packet_data_jdb", "dc_switch"],
        ],
    },
    SensorFieldMapping {
        name: "ups_mode",
        paths: &[
            &["ups_status_hm"],
            &["host_packet_data_jdb", "host_packet_ups_status"],
            &["host_packet_data_jdb", "ups_status"],
        ],
    },
    SensorFieldMapping {
        name: "device_status_hm",
        paths: &[&["device_status_hm"]],
    },
    SensorFieldMapping {
        name: "add_bat_status_hm",
        paths: &[&["add_bat_status_hm"]],
    },
    SensorFieldMapping {
        name: "battery_heating_mode",
        paths: &[&["battery_heating_mode"]],
    },
    SensorFieldMapping {
        name: "charging_limit_voltage",
        paths: &[&["charging_limit_voltage"]],
    },
    SensorFieldMapping {
        name: "discharge_limiting_voltage",
        paths: &[&["discharge_limiting_voltage"]],
    },
    SensorFieldMapping {
        name: "charging_current_limit",
        paths: &[&["charging_current_limit"]],
    },
    SensorFieldMapping {
        name: "discharge_limiting_current",
        paths: &[&["discharge_limiting_current"]],
    },
    SensorFieldMapping {
        name: "current",
        paths: &[&["host_packet_data_jdb", "host_packet_current"]],
    },
    SensorFieldMapping {
        name: "charging_packs",
        paths: &[&["charging_pack_data_jdb"]],
    },
];

/// Normalized view of Pecron status telemetry from any supported transport.
///
/// The `sensors` map contains resolved logical fields; `raw` contains the
/// untouched source map, including unrecognized and model-specific controls.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DeviceTelemetry {
    /// Battery state of charge, truncated to the integer percent used upstream.
    pub battery_percentage: Option<i32>,
    /// Positive battery voltage; zero and negative placeholders are ignored.
    pub voltage: Option<f64>,
    /// Preferred device temperature, falling back to `battery_temp`.
    pub temperature: Option<f64>,
    /// Battery current when the host packet carries it.
    pub current: Option<f64>,
    /// Decoded charge-state label from the host packet, when present.
    pub charge_status: Option<String>,
    /// Total input/output watts, using AC+DC components when totals are absent/zero.
    pub total_input_power: Option<i64>,
    /// Total output power using AC+DC component fallback.
    pub total_output_power: Option<i64>,
    /// AC input watts.
    pub ac_input_power: Option<i64>,
    /// DC input watts.
    pub dc_input_power: Option<i64>,
    /// AC output watts.
    pub ac_output_power: Option<i64>,
    /// DC output watts.
    pub dc_output_power: Option<i64>,
    /// Remaining discharge estimate in the upstream device's displayed minutes.
    pub remain_time: Option<i64>,
    /// Remaining charge estimate in the upstream device's displayed minutes.
    pub remain_charging_time: Option<i64>,
    /// AC inverter output switch.
    pub ac_switch: Option<bool>,
    /// DC output switch.
    pub dc_switch: Option<bool>,
    /// UPS mode/status switch.
    pub ups_mode: Option<bool>,
    /// Decoded device status text, including upstream status labels.
    pub device_status: Option<String>,
    /// All resolved logical sensors, including model-specific fields.
    #[serde(default)]
    pub sensors: Map<String, Value>,
    /// Original input values without normalization or filtering.
    #[serde(default)]
    pub raw: Map<String, Value>,
}

impl DeviceTelemetry {
    /// Normalize a top-level cloud `customizeTslInfo` property list.
    pub fn from_api(properties: &[Value]) -> Self {
        let raw: Vec<_> = properties
            .iter()
            .filter_map(RawProperty::from_api)
            .collect();
        Self::from_raw_properties(&raw)
    }

    /// Normalize already-parsed cloud properties from `DeviceProperties::raw`.
    pub fn from_raw_properties(properties: &[RawProperty]) -> Self {
        let mut values = Map::new();
        for property in properties {
            values.insert(property.code.clone(), property.value.clone());
        }
        Self::from_kv(&values)
    }

    /// Normalize a cloud MQTT/TCP/BLE property map.
    pub fn from_kv(values: &Map<String, Value>) -> Self {
        let raw = values.clone();
        let root = Value::Object(values.clone());
        let mut sensors = Map::new();
        for mapping in SENSOR_FIELD_MAPPINGS {
            let resolved = mapping.paths.iter().find_map(|path| {
                let value = value_at_path(&root, path)?;
                if value.is_null() {
                    return None;
                }
                if mapping.name == "voltage"
                    && !number(&value).is_some_and(|voltage| voltage.is_finite() && voltage > 0.0)
                {
                    return None;
                }
                Some(if mapping.name == "charging_packs" {
                    value
                        .as_str()
                        .and_then(|text| serde_json::from_str(text).ok())
                        .unwrap_or(value)
                } else {
                    value
                })
            });
            if let Some(value) = resolved {
                sensors.insert(mapping.name.to_owned(), value);
            }
        }

        let battery_percentage = sensor_number(&root, "battery_percent")
            .and_then(finite_i64)
            .and_then(|value| i32::try_from(value).ok());
        let voltage = [
            &["voltage"][..],
            &["host_packet_data_jdb", "host_packet_voltage"][..],
        ]
        .iter()
        .find_map(|path| {
            value_at_path(&root, path)
                .and_then(|value| number(&value))
                .filter(|voltage| *voltage > 0.0)
        })
        .filter(|value| value.is_finite() && *value > 0.0);
        let temperature = sensor_number(&root, "temperature").filter(|value| value.is_finite());
        let ac_input_power = sensor_number(&root, "ac_input_power").and_then(finite_i64);
        let dc_input_power = sensor_number(&root, "dc_input_power").and_then(finite_i64);
        let ac_output_power = sensor_number(&root, "ac_output_power").and_then(finite_i64);
        let dc_output_power = sensor_number(&root, "dc_output_power").and_then(finite_i64);
        let total_input_power = total_power(
            sensor_number(&root, "total_input_power").and_then(finite_i64),
            ac_input_power,
            dc_input_power,
        );
        let total_output_power = total_power(
            sensor_number(&root, "total_output_power").and_then(finite_i64),
            ac_output_power,
            dc_output_power,
        );
        let device_status = value_at_path(&root, &["device_status_hm"]).and_then(status_text);

        Self {
            battery_percentage,
            voltage,
            temperature,
            current: sensor_number(&root, "current"),
            charge_status: sensor_value(&root, "charge_status").and_then(charge_status_text),
            total_input_power,
            total_output_power,
            ac_input_power,
            dc_input_power,
            ac_output_power,
            dc_output_power,
            remain_time: sensor_number(&root, "remain_time").and_then(finite_i64),
            remain_charging_time: sensor_number(&root, "remain_charging_time").and_then(finite_i64),
            ac_switch: sensor_bool(&root, "ac_switch"),
            dc_switch: sensor_bool(&root, "dc_switch"),
            ups_mode: sensor_bool(&root, "ups_mode"),
            device_status,
            sensors,
            raw,
        }
    }

    /// Normalize a JSON object, returning `None` for non-object payloads.
    pub fn from_json(value: &Value) -> Option<Self> {
        value.as_object().map(Self::from_kv)
    }

    /// Return a resolved logical sensor, including model-specific fields.
    pub fn sensor(&self, name: &str) -> Option<&Value> {
        self.sensors.get(name)
    }

    /// Whether the source contains usable telemetry rather than only settings.
    ///
    /// This mirrors the upstream monitor's status collection test: a real host
    /// packet with voltage or temperature, a non-empty power structure,
    /// positive total power, or battery percentage plus a flat temperature is
    /// enough. A bare battery percentage and switches are not.
    pub fn has_telemetry_fields(&self) -> bool {
        let root = Value::Object(self.raw.clone());
        let host = self.raw.get("host_packet_data_jdb").and_then(object_value);
        if host.as_ref().is_some_and(|host| {
            host.get("host_packet_voltage")
                .and_then(number)
                .is_some_and(|voltage| voltage > 0.0)
                || host.contains_key("host_packet_temp")
        }) {
            return true;
        }
        for key in [
            "ac_data_output_hm",
            "dc_data_output_hm",
            "ac_data_input_hm",
            "dc_data_input_hm",
        ] {
            if value_at_path(&root, &[key])
                .and_then(|value| object_value(&value))
                .is_some_and(|object| !object.is_empty())
            {
                return true;
            }
        }
        if self.total_input_power.is_some_and(|power| power > 0)
            || self.total_output_power.is_some_and(|power| power > 0)
        {
            return true;
        }
        self.battery_percentage.is_some_and(|percent| percent >= 0)
            && ["battery_temp", "charging_plate_temp", "inverter_temp"]
                .iter()
                .any(|field| self.raw.contains_key(*field))
    }

    /// Merge a partial packet, retaining cached real voltage over zero/negative
    /// voltage placeholders while allowing legitimate zero switches and power.
    pub fn merge_partial(&self, update: &Self) -> Self {
        let mut merged = self.raw.clone();
        merge_map(&mut merged, &update.raw, None);
        Self::from_kv(&merged)
    }

    /// Fill only missing values from a lower-priority transport, recursively.
    /// Existing zeroes and `false` values are meaningful and remain intact.
    pub fn fill_missing_from(&self, fallback: &Self) -> Self {
        let mut merged = self.raw.clone();
        merge_missing(&mut merged, &fallback.raw);
        Self::from_kv(&merged)
    }

    /// Resolve the display/automation status, correcting stale "Shut Down"
    /// labels when power proves the unit is charging or discharging.
    pub fn resolved_device_status(&self) -> Option<String> {
        let status = self.device_status.as_deref()?;
        if status != "Shut Down" {
            return Some(status.to_owned());
        }
        if self.total_input_power.unwrap_or_default() > 0 {
            return Some("Charging".to_owned());
        }
        if self.total_output_power.unwrap_or_default() > 0 {
            if self.ac_output_power.unwrap_or_default() > self.dc_output_power.unwrap_or_default() {
                return Some("AC Discharge".to_owned());
            }
            if self.dc_output_power.unwrap_or_default() > 0 {
                return Some("DC Discharge".to_owned());
            }
        }
        Some(status.to_owned())
    }
}

/// Whether a device's TSL advertises at least one of the requested codes.
pub fn supports_any_tsl_code(properties: &[TslProperty], codes: &[&str]) -> bool {
    properties
        .iter()
        .any(|property| codes.contains(&property.code.as_str()))
}

fn sensor_value(root: &Value, name: &str) -> Option<Value> {
    SENSOR_FIELD_MAPPINGS
        .iter()
        .find(|mapping| mapping.name == name)?
        .paths
        .iter()
        .find_map(|path| value_at_path(root, path))
        .filter(|value| !value.is_null())
}

fn sensor_number(root: &Value, name: &str) -> Option<f64> {
    SENSOR_FIELD_MAPPINGS
        .iter()
        .find(|mapping| mapping.name == name)?
        .paths
        .iter()
        .find_map(|path| value_at_path(root, path).and_then(|value| number(&value)))
}

fn sensor_bool(root: &Value, name: &str) -> Option<bool> {
    SENSOR_FIELD_MAPPINGS
        .iter()
        .find(|mapping| mapping.name == name)?
        .paths
        .iter()
        .find_map(|path| value_at_path(root, path).and_then(|value| switch_value(&value)))
}

fn value_at_path(root: &Value, path: &[&str]) -> Option<Value> {
    let (first, rest) = path.split_first()?;
    let mut current = root.get(*first)?.clone();
    for key in rest {
        if let Some(value) = current.get(*key) {
            current = value.clone();
            continue;
        }
        let parsed: Value = serde_json::from_str(current.as_str()?).ok()?;
        current = parsed.get(*key)?.clone();
    }
    Some(current)
}

fn number(value: &Value) -> Option<f64> {
    let number = match value {
        Value::Number(number) => number.as_f64()?,
        Value::String(text) => text.trim().parse().ok()?,
        _ => return None,
    };
    number.is_finite().then_some(number)
}

fn finite_i64(value: f64) -> Option<i64> {
    (value.is_finite() && value >= i64::MIN as f64 && value <= i64::MAX as f64)
        .then_some(value as i64)
}

fn total_power(total: Option<i64>, ac: Option<i64>, dc: Option<i64>) -> Option<i64> {
    if total.is_some_and(|total| total != 0) {
        return total;
    }
    match (ac, dc) {
        (Some(ac), Some(dc)) => ac.checked_add(dc).or(total),
        _ => total,
    }
}

fn switch_value(value: &Value) -> Option<bool> {
    match value {
        Value::Bool(value) => Some(*value),
        Value::Number(value) => Some(value.as_f64()? != 0.0),
        Value::String(value) => Some(matches!(
            value.to_ascii_uppercase().as_str(),
            "ON" | "TRUE" | "1"
        )),
        _ => None,
    }
}

fn status_text(value: Value) -> Option<String> {
    if let Some(code) = number(&value).and_then(finite_i64) {
        return Some(
            match code {
                0 => "Shut Down",
                1 => "Charging",
                2 => "DC Discharge",
                3 => "AC Discharge",
                4 => "Standby",
                5 => "Conservation",
                _ => return value_to_text(&value),
            }
            .to_owned(),
        );
    }
    value_to_text(&value)
}

fn charge_status_text(value: Value) -> Option<String> {
    let code = number(&value).and_then(finite_i64)?;
    Some(
        match code {
            0 => "No Charge",
            1 => "Cascade Charging",
            2 => "Balance No Charge",
            3 => "Balanced Charging",
            4 => "No Connection",
            _ => return None,
        }
        .to_owned(),
    )
}

fn value_to_text(value: &Value) -> Option<String> {
    match value {
        Value::String(value) => Some(value.clone()),
        Value::Number(_) | Value::Bool(_) => Some(value.to_string()),
        _ => None,
    }
}

fn object_value(value: &Value) -> Option<Map<String, Value>> {
    if let Some(object) = value.as_object() {
        return Some(object.clone());
    }
    let Value::String(text) = value else {
        return None;
    };
    serde_json::from_str::<Value>(text)
        .ok()?
        .as_object()
        .cloned()
}

fn merge_map(target: &mut Map<String, Value>, update: &Map<String, Value>, parent: Option<&str>) {
    for (key, incoming) in update {
        if incoming.is_null() || incoming.as_str().is_some_and(str::is_empty) {
            continue;
        }
        let voltage_field = key == "voltage"
            || (parent == Some("host_packet_data_jdb") && key == "host_packet_voltage");
        if voltage_field && !number(incoming).is_some_and(|value| value > 0.0) {
            continue;
        }
        if let (Some(existing), Some(incoming)) = (target.get_mut(key), incoming.as_object()) {
            if let Some(existing) = existing.as_object_mut() {
                merge_map(existing, incoming, Some(key));
                continue;
            }
        }
        target.insert(key.clone(), incoming.clone());
    }
}

fn merge_missing(target: &mut Map<String, Value>, fallback: &Map<String, Value>) {
    for (key, incoming) in fallback {
        if incoming.is_null() || incoming.as_str().is_some_and(str::is_empty) {
            continue;
        }
        match (target.get_mut(key), incoming.as_object()) {
            (Some(Value::Object(existing)), Some(fallback)) => merge_missing(existing, fallback),
            (Some(current), _)
                if !current.is_null() && !current.as_str().is_some_and(str::is_empty) => {}
            _ => {
                target.insert(key.clone(), incoming.clone());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Map, Value, json};

    use super::{DeviceTelemetry, SENSOR_FIELD_MAPPINGS, supports_any_tsl_code};
    use crate::{
        TslProperty,
        protocol::{TtlvField, TtlvValue, fields_to_map},
    };

    fn from_value(value: Value) -> DeviceTelemetry {
        DeviceTelemetry::from_json(&value).expect("fixture must be an object")
    }

    #[test]
    fn sensor_mapping_table_has_required_well_formed_unique_paths() {
        assert!(
            SENSOR_FIELD_MAPPINGS
                .iter()
                .any(|mapping| mapping.name == "battery_percent")
        );
        let mut names = std::collections::HashSet::new();
        for mapping in SENSOR_FIELD_MAPPINGS {
            assert!(
                names.insert(mapping.name),
                "duplicate sensor {}",
                mapping.name
            );
            assert!(!mapping.paths.is_empty(), "{} has no paths", mapping.name);
            let mut paths = std::collections::HashSet::new();
            for path in mapping.paths {
                assert!(!path.is_empty(), "{} has an empty path", mapping.name);
                assert!(path.iter().all(|part| !part.is_empty()));
                assert!(paths.insert(*path), "{} has a duplicate path", mapping.name);
            }
        }
    }

    #[test]
    fn upstream_nested_and_flat_synthetic_shapes_normalize_consistently() {
        let e1500: Value = serde_json::from_str(include_str!(
            "../tests/fixtures/mqtt_payloads/e1500_synthetic.json"
        ))
        .unwrap();
        let e300: Value = serde_json::from_str(include_str!(
            "../tests/fixtures/mqtt_payloads/e300_synthetic.json"
        ))
        .unwrap();
        let nested = from_value(e1500);
        assert_eq!(nested.battery_percentage, Some(73));
        assert_eq!(nested.voltage, Some(51.8));
        assert_eq!(nested.temperature, Some(24.0));
        assert_eq!(nested.ac_switch, Some(false));
        assert_eq!(nested.dc_switch, Some(true));
        assert_eq!(nested.charge_status.as_deref(), Some("Balance No Charge"));
        assert_eq!(nested.total_input_power, Some(145));
        assert_eq!(nested.sensor("ac_output_voltage"), Some(&json!(120)));

        let flat = from_value(e300);
        assert_eq!(flat.battery_percentage, Some(88));
        assert_eq!(flat.temperature, Some(22.0));
        assert_eq!(flat.ac_switch, Some(true));
        assert_eq!(flat.dc_switch, Some(false));
        assert_eq!(flat.total_output_power, Some(35));
    }

    #[test]
    fn rest_tsl_and_unknown_model_specific_values_are_preserved() {
        let telemetry = DeviceTelemetry::from_api(&[
            json!({"resourceCode":"battery_percentage","resourceValce":"87.9"}),
            json!({"resourceCode":"battery_temp","resourceValue":23}),
            json!({"resourceCode":"charging_limit_voltage","resourceValce":"14.4V"}),
            json!({"resourceCode":"host_packet_data_jdb","resourceValce":"{\"host_packet_voltage\":53.2,\"host_packet_electric_percentage\":87}"}),
            json!({"resourceCode":"future_sensor","resourceValce":{"opaque":true}}),
        ]);
        assert_eq!(telemetry.battery_percentage, Some(87));
        assert_eq!(telemetry.temperature, Some(23.0));
        assert_eq!(telemetry.voltage, Some(53.2));
        assert_eq!(
            telemetry.sensor("charging_limit_voltage"),
            Some(&json!("14.4V"))
        );
        assert_eq!(telemetry.raw["future_sensor"], json!({"opaque":true}));
    }

    #[test]
    fn totals_fall_back_to_ac_plus_dc_only_when_both_components_exist() {
        let components = from_value(json!({
            "ac_data_input_hm":{"ac_input_power":150},
            "dc_data_input_hm":{"dc_input_power":20},
            "ac_data_output_hm":{"ac_output_power":100},
            "dc_data_output_hm":{"dc_output_power":30}
        }));
        assert_eq!(components.total_input_power, Some(170));
        assert_eq!(components.total_output_power, Some(130));

        let top_level_wins = from_value(json!({
            "total_input_power":200,
            "ac_data_input_hm":{"ac_input_power":150},
            "dc_data_input_hm":{"dc_input_power":20}
        }));
        assert_eq!(top_level_wins.total_input_power, Some(200));

        let idle = from_value(json!({
            "ac_data_input_hm":{"ac_input_power":0},
            "dc_data_input_hm":{"dc_input_power":0}
        }));
        assert_eq!(idle.total_input_power, Some(0));

        let unknown = from_value(json!({"host_packet_data_jdb":{"host_packet_voltage":53}}));
        assert_eq!(unknown.total_input_power, None);
    }

    #[test]
    fn non_positive_voltage_is_filtered_and_does_not_replace_cached_real_reading() {
        let zero = from_value(json!({"host_packet_data_jdb":{"host_packet_voltage":0}}));
        assert_eq!(zero.voltage, None);
        assert!(!zero.sensors.contains_key("voltage"));
        let real = from_value(json!({"host_packet_data_jdb":{"host_packet_voltage":53.1}}));
        let placeholder = from_value(json!({"host_packet_data_jdb":{"host_packet_voltage":-1}}));
        assert_eq!(real.merge_partial(&placeholder).voltage, Some(53.1));
        let changed = from_value(json!({"host_packet_data_jdb":{"host_packet_voltage":52.9}}));
        assert_eq!(real.merge_partial(&changed).voltage, Some(52.9));
        let fallback = from_value(json!({
            "voltage":0,
            "battery_percentage":"74",
            "host_packet_data_jdb":{
                "host_packet_voltage":53.4,
                "host_packet_electric_percentage":"bad"
            }
        }));
        assert_eq!(fallback.voltage, Some(53.4));
        assert_eq!(fallback.battery_percentage, Some(74));
        assert_eq!(
            real.merge_partial(&from_value(json!({"ac_switch_hm":0})))
                .ac_switch,
            Some(false)
        );
    }

    #[test]
    fn ttlv_decoded_maps_feed_the_same_normalizer_as_json_payloads() {
        let fields = [
            TtlvField {
                id: 35,
                value: TtlvValue::Struct { count: 3 },
            },
            TtlvField {
                id: 1,
                value: TtlvValue::Number(73.0),
            },
            TtlvField {
                id: 2,
                value: TtlvValue::Number(51.8),
            },
            TtlvField {
                id: 4,
                value: TtlvValue::Number(24.0),
            },
        ];
        let local_map = fields_to_map(&fields, None).unwrap();
        let state = DeviceTelemetry::from_kv(&local_map);
        assert_eq!(state.battery_percentage, Some(73));
        assert_eq!(state.voltage, Some(51.8));
        assert_eq!(state.temperature, Some(24.0));
        assert!(state.has_telemetry_fields());
    }

    #[test]
    fn battery_pack_arrays_are_exposed_and_preserved() {
        let payload = json!({
            "charging_pack_data_jdb":[
                {"charging_pack_num":1,"charging_pack_battery":76,"charging_pack_status":3}
            ]
        });
        let state = from_value(payload.clone());
        assert_eq!(
            state.sensor("charging_packs"),
            Some(&payload["charging_pack_data_jdb"])
        );
        assert_eq!(
            state.raw["charging_pack_data_jdb"],
            payload["charging_pack_data_jdb"]
        );

        let serialized = payload["charging_pack_data_jdb"].to_string();
        let encoded = from_value(json!({"charging_pack_data_jdb":serialized}));
        assert_eq!(
            encoded.sensor("charging_packs"),
            Some(&payload["charging_pack_data_jdb"])
        );
    }

    #[test]
    fn telemetry_detection_rejects_settings_only_and_accepts_real_shapes() {
        let settings = from_value(json!({
            "battery_percentage":"50",
            "ac_charging_power_ios":"1",
            "ac_output_frequency_io":"1",
            "ac_output_voltage_io":"2",
            "ac_switch_hm":true,
            "auto_light_flag_as":true,
            "dc_switch_hm":true,
            "device_touch_locking_as":false,
            "eco_quite_mode_as":false,
            "high_frequency_reporting":"0",
            "machine_screen_light_as":"4",
            "noastime_io":"0",
            "ups_start_charge_value_as":"40"
        }));
        assert!(!settings.has_telemetry_fields());
        assert!(
            from_value(json!({"battery_percentage":"50","battery_temp":22})).has_telemetry_fields()
        );
        assert!(
            from_value(json!({"host_packet_data_jdb":{"host_packet_voltage":53.2}}))
                .has_telemetry_fields()
        );
        assert!(
            from_value(json!({"ac_data_input_hm":{"ac_input_power":0}})).has_telemetry_fields()
        );
        assert!(!from_value(json!({}).clone()).has_telemetry_fields());
    }

    #[test]
    fn stale_shutdown_status_is_inferred_from_power_without_overriding_other_states() {
        let cases = [
            (
                json!({"total_input_power":89,"total_output_power":233,"ac_output_power":232}),
                "Charging",
            ),
            (
                json!({"total_input_power":0,"total_output_power":200,"ac_output_power":200,"dc_output_power":0}),
                "AC Discharge",
            ),
            (
                json!({"total_input_power":0,"total_output_power":50,"ac_output_power":0,"dc_output_power":50}),
                "DC Discharge",
            ),
            (
                json!({"total_input_power":0,"total_output_power":0,"ac_output_power":0,"dc_output_power":0}),
                "Shut Down",
            ),
            (
                json!({"total_input_power":500,"total_output_power":200,"ac_output_power":200,"dc_output_power":0}),
                "Charging",
            ),
            (
                json!({"total_input_power":0,"total_output_power":100,"ac_output_power":30,"dc_output_power":70}),
                "DC Discharge",
            ),
            (
                json!({"total_input_power":0,"total_output_power":100,"ac_output_power":0,"dc_output_power":0}),
                "Shut Down",
            ),
        ];
        for (values, expected) in cases {
            let mut payload = values.as_object().unwrap().clone();
            payload.insert("device_status_hm".into(), json!(0));
            let state = DeviceTelemetry::from_kv(&payload);
            assert_eq!(state.resolved_device_status().as_deref(), Some(expected));
        }
        for status in ["Charging", "AC Discharge", "Standby"] {
            let state = from_value(json!({"device_status_hm":status,"total_input_power":500}));
            assert_eq!(state.resolved_device_status().as_deref(), Some(status));
        }
        let none_status = from_value(json!({"total_input_power":100}));
        assert_eq!(none_status.resolved_device_status(), None);
    }

    #[test]
    fn tsl_gating_has_any_code_or_semantics_and_handles_missing_catalogs() {
        let properties = [
            TslProperty::from_api(&json!({"code":"battery_temp","dataType":"INT"})).unwrap(),
            TslProperty::from_api(&json!({"code":"battery_percentage","dataType":"INT"})).unwrap(),
        ];
        assert!(supports_any_tsl_code(
            &properties,
            &["inverter_temp", "battery_temp"]
        ));
        assert!(!supports_any_tsl_code(
            &properties,
            &["inverter_temp", "unknown_code"]
        ));
        assert!(!supports_any_tsl_code(&[], &["battery_temp"]));
        assert!(!supports_any_tsl_code(&properties, &[]));
    }

    #[test]
    fn from_kv_preserves_an_unknown_nested_map_exactly() {
        let values: Map<String, Value> = json!({
            "host_packet_data_jdb":{"future_field":{"x":[1,2]},"host_packet_voltage":"51.5"},
            "new_control":{"mode":"custom"}
        })
        .as_object()
        .unwrap()
        .clone();
        let telemetry = DeviceTelemetry::from_kv(&values);
        assert_eq!(telemetry.raw, values);
        assert_eq!(telemetry.voltage, Some(51.5));
    }
}
