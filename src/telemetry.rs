//! Shared telemetry normalization for REST, MQTT JSON, Wi-Fi TTLV, and BLE TTLV.
//!
//! Local transports can feed the map returned by `protocol::fields_to_map`,
//! MQTT can feed a telemetry event's accumulated `kv` map, and cloud REST can
//! feed `DeviceTelemetry::from_api`. REST TSL numeric and structured values are
//! normalized before shared-state merging; `RawProperty` retains the exact API
//! values, while unknown telemetry fields remain available to callers.

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::model::{RawProperty, TslProperty, is_rest_struct_type, normalize_rest_numeric_string};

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
    /// Source values used by the monitor. REST numeric strings are normalized
    /// by their TSL type before entering this shared device-state map.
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
        // The API can repeat a resourceCode. Its REST converter skips empty
        // strings before assigning into the map, so retain the last nonempty
        // value (or the first empty marker when every occurrence is empty).
        let mut effective_indices = HashMap::<String, usize>::new();
        for (index, property) in properties.iter().enumerate() {
            if property.value.as_str() == Some("") {
                effective_indices
                    .entry(property.code.clone())
                    .or_insert(index);
            } else {
                effective_indices.insert(property.code.clone(), index);
            }
        }
        let mut effective_indices = effective_indices.into_values().collect::<Vec<_>>();
        effective_indices.sort_unstable();
        let effective_properties = effective_indices
            .into_iter()
            .map(|index| &properties[index])
            .collect::<Vec<_>>();

        let mut values = Map::new();
        let mut nonnumeric_codes = HashSet::new();
        for property in effective_properties.iter().copied() {
            let numeric_value = normalize_rest_numeric_string(property);
            if rest_property_needs_numeric_suppression(property, numeric_value.is_some()) {
                nonnumeric_codes.insert(property.code.clone());
            }
            let value = numeric_value
                .or_else(|| normalize_rest_struct_string(property))
                .unwrap_or_else(|| property.value.clone());
            values.insert(property.code.clone(), value);
        }
        let mut telemetry = Self::from_kv(&values);
        for property in effective_properties {
            let bool_key = rest_bool_key(&property.code);
            let empty_key = rest_empty_key(&property.code);
            telemetry.sensors.remove(&bool_key);
            telemetry.sensors.remove(&empty_key);
            if property.value.as_str() == Some("") {
                // cloud_api.py drops empty REST values before merging them
                // into the live state. Keep raw provenance but tell consumers
                // this value must not replace their cached state.
                telemetry.sensors.insert(empty_key, Value::Bool(true));
            } else {
                let parsed = crate::model::parse_api_bool_value(property);
                if property.data_type.eq_ignore_ascii_case("BOOL")
                    || property.data_type.eq_ignore_ascii_case("BOOLEAN")
                {
                    if let Some(value) = parsed {
                        telemetry.sensors.insert(bool_key, Value::Bool(value));
                    }
                }
                match property.code.as_str() {
                    "ac_switch_hm" => telemetry.ac_switch = parsed,
                    "dc_switch_hm" => telemetry.dc_switch = parsed,
                    "ups_status_hm" => telemetry.ups_mode = parsed,
                    _ => {}
                }
            }
        }
        for code in nonnumeric_codes {
            telemetry
                .sensors
                .insert(rest_nonnumeric_key(&code), Value::Bool(true));
        }
        apply_rest_typed_metadata(&mut telemetry);
        telemetry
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

        let battery_percentage =
            sensor_integer(&root, "battery_percent").and_then(|value| i32::try_from(value).ok());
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
        let ac_input_power = sensor_integer(&root, "ac_input_power");
        let dc_input_power = sensor_integer(&root, "dc_input_power");
        let ac_output_power = sensor_integer(&root, "ac_output_power");
        let dc_output_power = sensor_integer(&root, "dc_output_power");
        let total_input_power = total_power(
            sensor_integer(&root, "total_input_power"),
            ac_input_power,
            dc_input_power,
        );
        let total_output_power = total_power(
            sensor_integer(&root, "total_output_power"),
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
            remain_time: sensor_integer(&root, "remain_time"),
            remain_charging_time: sensor_integer(&root, "remain_charging_time"),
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
    /// positive total power, or flat battery percentage plus a flat temperature is
    /// enough. A bare battery percentage and switches are not.
    pub fn has_telemetry_fields(&self) -> bool {
        let structured_value = |key| {
            self.raw
                .get(key)
                .filter(|_| !self.rest_value_is_nonnumeric(key))
                .and_then(object_value)
        };
        let host = structured_value("host_packet_data_jdb");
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
            if structured_value(key).is_some_and(|object| !object.is_empty()) {
                return true;
            }
        }
        if self.total_input_power.is_some_and(|power| power > 0)
            || self.total_output_power.is_some_and(|power| power > 0)
        {
            return true;
        }
        ["battery_temp", "charging_plate_temp", "inverter_temp"]
            .iter()
            .any(|field| self.raw.contains_key(*field))
            && !self.rest_value_is_nonnumeric("battery_percentage")
            && self
                .raw
                .get("battery_percentage")
                .and_then(|value| match value {
                    Value::String(text) => crate::model::parse_python_float(text),
                    Value::Bool(value) => Some(f64::from(u8::from(*value))),
                    _ => value.as_f64(),
                })
                .is_some_and(|percent| percent.is_finite() && percent.trunc() >= 0.0)
    }

    /// Merge a partial packet, retaining cached real voltage over zero/negative
    /// voltage placeholders. Numeric zero placeholders do not replace cached
    /// readings; known Pecron boolean control codes still accept integer zero.
    pub fn merge_partial(&self, update: &Self) -> Self {
        self.merge_partial_policy(update, &[], false)
    }

    /// Merge a partial packet using the device TSL to recognize integer-coded
    /// BOOL controls. The upstream merge treats a top-level zero as meaningful
    /// for fields advertised as BOOL, while ordinary numeric zero is a packet
    /// placeholder. Actual JSON booleans always update, including nested
    /// switch fields. Managed MQTT accumulation also retains a finite negative
    /// raw host voltage for upstream alert eligibility while keeping the
    /// normalized positive display voltage cached.
    pub fn merge_partial_with_tsl(&self, update: &Self, tsl: &[TslProperty]) -> Self {
        self.merge_partial_policy(update, tsl, true)
    }

    fn merge_partial_policy(
        &self,
        update: &Self,
        tsl: &[TslProperty],
        retain_negative_voltage: bool,
    ) -> Self {
        let mut merged = self.raw.clone();
        let bool_codes = tsl
            .iter()
            .filter(|property| {
                property.data_type.eq_ignore_ascii_case("BOOL")
                    || property.data_type.eq_ignore_ascii_case("BOOLEAN")
            })
            .map(|property| property.code.as_str())
            .collect::<Vec<_>>();
        let tsl_codes = tsl
            .iter()
            .map(|property| property.code.as_str())
            .collect::<Vec<_>>();
        // cloud_api.py drops empty REST values before merging them into the
        // live state. MQTT values remain untouched: in particular, an empty
        // string from a TSL BOOL control is meaningful to the upstream
        // boolean conversion path.
        let mut update_raw = update.raw.clone();
        update_raw.retain(|code, _| !update.rest_value_is_empty(code));
        let mut accepted_updates = HashSet::new();
        merge_map(
            &mut merged,
            &update_raw,
            None,
            &bool_codes,
            &tsl_codes,
            retain_negative_voltage,
            &mut accepted_updates,
        );
        let mut result = Self::from_kv(&merged);
        for code in self.raw.keys() {
            if merged.get(code) == self.raw.get(code) {
                copy_rest_metadata_for_code(&mut result, self, code);
            }
        }
        for code in accepted_updates {
            remove_rest_metadata(&mut result, &code);
            copy_rest_metadata_for_code(&mut result, update, &code);
        }
        apply_rest_typed_metadata(&mut result);
        if retain_negative_voltage {
            preserve_cached_display_voltage(self, None, &merged, &mut result);
        }
        result
    }

    pub(crate) fn rest_bool_value(&self, code: &str) -> Option<bool> {
        self.sensors
            .get(&rest_bool_key(code))
            .and_then(Value::as_bool)
    }

    pub(crate) fn rest_value_is_empty(&self, code: &str) -> bool {
        self.sensors
            .get(&rest_empty_key(code))
            .and_then(Value::as_bool)
            .unwrap_or(false)
    }

    pub(crate) fn rest_value_is_nonnumeric(&self, code: &str) -> bool {
        self.sensors
            .get(&rest_nonnumeric_key(code))
            .and_then(Value::as_bool)
            .unwrap_or(false)
    }

    /// Source value read by the monitor before alert or rule dispatch.
    /// Display normalization uses broader paths and may preserve cached
    /// voltage when this packet actually contains zero or a negative value.
    pub(crate) fn monitor_host_voltage(&self) -> Option<Result<f64, ()>> {
        if self.rest_value_is_nonnumeric("host_packet_data_jdb") {
            return None;
        }
        let voltage = self
            .raw
            .get("host_packet_data_jdb")?
            .as_object()?
            .get("host_packet_voltage")?;
        if voltage.is_null() {
            return None;
        }
        Some(
            voltage
                .as_f64()
                .or_else(|| voltage.as_bool().map(|value| f64::from(u8::from(value))))
                .or_else(|| voltage.as_str().and_then(crate::model::parse_python_float))
                .filter(|voltage| voltage.is_finite())
                .ok_or(()),
        )
    }

    /// Raw values safe for numeric rule matching. A text-typed REST value is
    /// retained in `raw` for diagnostics but excluded from automation inputs.
    pub(crate) fn rule_input_raw(&self) -> Map<String, Value> {
        let mut values = self.raw.clone();
        for key in self.sensors.keys() {
            if let Some(code) = key.strip_prefix("rest_nonnumeric:") {
                values.remove(code);
            }
        }
        values
    }

    /// Seed a shared cross-source map without REST properties that upstream
    /// discards before merging. Keep normalization metadata for every value
    /// that remains in the map.
    pub(crate) fn without_ignored_rest_empty_values(&self) -> Self {
        let mut raw = self.raw.clone();
        raw.retain(|code, _| !self.rest_value_is_empty(code));
        let mut result = Self::from_kv(&raw);
        for code in raw.keys() {
            copy_rest_metadata_for_code(&mut result, self, code);
        }
        apply_rest_typed_metadata(&mut result);
        result
    }

    /// Fill missing top-level fields or immediate members of their objects.
    /// A present object-valued member is kept as a complete value.
    /// Existing zeroes and `false` values are meaningful and remain intact.
    pub fn fill_missing_from(&self, fallback: &Self) -> Self {
        self.fill_missing_from_codes(fallback, &[])
    }

    /// Fill missing values from a lower-priority transport while preserving an
    /// explicitly observed empty value for TSL-advertised BOOL properties.
    /// Upstream treats an empty MQTT BOOL as a real control update, so a stale
    /// cache value must not resurrect over it.
    pub fn fill_missing_from_with_tsl(&self, fallback: &Self, tsl: &[TslProperty]) -> Self {
        let bool_codes = tsl
            .iter()
            .filter(|property| {
                property.data_type.eq_ignore_ascii_case("BOOL")
                    || property.data_type.eq_ignore_ascii_case("BOOLEAN")
            })
            .map(|property| property.code.as_str())
            .collect::<Vec<_>>();
        self.fill_missing_from_codes(fallback, &bool_codes)
    }

    fn fill_missing_from_codes(&self, fallback: &Self, preserve_empty_codes: &[&str]) -> Self {
        let mut merged = self.raw.clone();
        merge_missing(&mut merged, &fallback.raw, preserve_empty_codes, true);
        let mut result = Self::from_kv(&merged);
        copy_rest_metadata(&mut result, self);
        for code in fallback.raw.keys() {
            let preserves_empty = preserve_empty_codes.contains(&code.as_str());
            let missing_here = self.raw.get(code).is_none_or(|value| {
                value.is_null() || (!preserves_empty && value.as_str().is_some_and(str::is_empty))
            });
            if missing_here && merged.get(code) == fallback.raw.get(code) {
                remove_rest_metadata(&mut result, code);
                copy_rest_metadata_for_code(&mut result, fallback, code);
            }
        }
        apply_rest_typed_metadata(&mut result);
        preserve_cached_display_voltage(self, Some(fallback), &merged, &mut result);
        result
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

fn sensor_integer(root: &Value, name: &str) -> Option<i64> {
    SENSOR_FIELD_MAPPINGS
        .iter()
        .find(|mapping| mapping.name == name)?
        .paths
        .iter()
        .find_map(|path| value_at_path(root, path).as_ref().and_then(integer_value))
}

pub(crate) fn integer_value(value: &Value) -> Option<i64> {
    match value {
        Value::Number(number) => number
            .as_i64()
            .or_else(|| number.as_u64().and_then(|value| i64::try_from(value).ok()))
            .or_else(|| number.as_f64().and_then(finite_i64)),
        Value::String(value) => crate::model::parse_python_int_string(value),
        _ => None,
    }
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

/// Keep display voltage from the higher-priority normalized cache when raw
/// host voltage is present but cannot produce a positive display reading.
/// The raw map remains untouched so managed alert policy can still inspect the
/// upstream source value (including finite negatives and non-finite strings).
fn preserve_cached_display_voltage(
    preferred: &DeviceTelemetry,
    fallback: Option<&DeviceTelemetry>,
    merged: &Map<String, Value>,
    result: &mut DeviceTelemetry,
) {
    if result.voltage.is_some() {
        return;
    }
    let merged_root = Value::Object(merged.clone());
    let has_unusable_host_voltage = value_at_path(
        &merged_root,
        &["host_packet_data_jdb", "host_packet_voltage"],
    )
    .is_some_and(|value| !number(&value).is_some_and(|value| value > 0.0));
    if !has_unusable_host_voltage {
        return;
    }
    let display_voltage = preferred
        .voltage
        .or_else(|| fallback.and_then(|telemetry| telemetry.voltage))
        .filter(|value| value.is_finite() && *value > 0.0);
    if let Some(display_voltage) = display_voltage {
        result.voltage = Some(display_voltage);
        result
            .sensors
            .insert("voltage".to_owned(), serde_json::json!(display_voltage));
    }
}

fn finite_i64(value: f64) -> Option<i64> {
    (value.is_finite() && value >= i64::MIN as f64 && value < -(i64::MIN as f64))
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
        Value::String(value) => crate::model::parse_bool(value),
        _ => None,
    }
}

fn rest_bool_key(code: &str) -> String {
    format!("rest_bool:{code}")
}

fn rest_empty_key(code: &str) -> String {
    format!("rest_empty:{code}")
}

fn rest_nonnumeric_key(code: &str) -> String {
    format!("rest_nonnumeric:{code}")
}

pub(crate) fn normalize_rest_struct_string(property: &RawProperty) -> Option<Value> {
    if !is_rest_struct_type(&property.data_type) {
        return None;
    }
    serde_json::from_str(property.value.as_str()?).ok()
}

fn rest_property_needs_numeric_suppression(
    property: &RawProperty,
    has_numeric_value: bool,
) -> bool {
    if property.value.as_str().is_none() {
        return false;
    }
    let data_type = &property.data_type;
    if is_rest_structured_sensor_code(&property.code) {
        // Preserve compatibility for older fixtures with no type. Explicit
        // STRING/TEXT or unsupported types must not be decoded as JSON objects.
        // A typed JSON string must also decode to the shape expected by this
        // resource. In particular, do not let a JSON string containing a
        // second JSON document be decoded again by nested-path consumers.
        if data_type.is_empty() {
            return false;
        }
        if !is_rest_struct_type(data_type) {
            return true;
        }
        if property.value.is_string() {
            return normalize_rest_struct_string(property)
                .is_none_or(|value| !rest_struct_value_has_expected_shape(&property.code, &value));
        }
        return false;
    }
    if !is_rest_integer_summary_code(&property.code) {
        return false;
    }
    if data_type.is_empty() {
        // Upstream defaults a missing REST dataType to STRING. Preserve its
        // legacy plain-integer path, but do not reinterpret decimal text.
        return property
            .value
            .as_str()
            .is_none_or(|value| value.trim().parse::<i32>().is_err());
    }
    !has_numeric_value
}

fn rest_struct_value_has_expected_shape(code: &str, value: &Value) -> bool {
    match code {
        "charging_pack_data_jdb" => value.is_array(),
        "ac_data_output_hm"
        | "dc_data_output_hm"
        | "ac_data_input_hm"
        | "dc_data_input_hm"
        | "host_packet_data_jdb" => value.is_object(),
        _ => true,
    }
}

fn is_rest_structured_sensor_code(code: &str) -> bool {
    matches!(
        code,
        "ac_data_output_hm"
            | "dc_data_output_hm"
            | "ac_data_input_hm"
            | "dc_data_input_hm"
            | "host_packet_data_jdb"
            | "charging_pack_data_jdb"
    )
}

fn is_rest_integer_summary_code(code: &str) -> bool {
    matches!(
        code,
        "battery_percentage"
            | "total_input_power"
            | "total_output_power"
            | "remain_time"
            | "remain_charging_time"
            | "ac_input_power"
            | "dc_input_power"
            | "ac_output_power"
            | "dc_output_power"
    )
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

const BUILTIN_BOOL_CONTROL_CODES: &[&str] = &[
    "ac_switch_hm",
    "dc_switch_hm",
    "ups_status_hm",
    "eco_quite_mode_as",
    "eco_onoff_us",
    "auto_light_flag_as",
    "device_touch_locking_as",
];

pub(crate) fn retain_managed_host_voltage(value: &Value) -> bool {
    !value.is_null() && !value.as_str().is_some_and(str::is_empty) && value.as_f64() != Some(0.0)
}

fn merge_map(
    target: &mut Map<String, Value>,
    update: &Map<String, Value>,
    parent: Option<&str>,
    tsl_bool_codes: &[&str],
    tsl_codes: &[&str],
    retain_negative_voltage: bool,
    accepted_updates: &mut HashSet<String>,
) {
    let top_level = parent.is_none();
    for (key, incoming) in update {
        let is_bool_control = if tsl_codes.contains(&key.as_str()) {
            tsl_bool_codes.contains(&key.as_str())
        } else {
            BUILTIN_BOOL_CONTROL_CODES.contains(&key.as_str())
        };
        let voltage_field = key == "voltage"
            || (parent == Some("host_packet_data_jdb") && key == "host_packet_voltage");
        let managed_nested_voltage = retain_negative_voltage
            && parent == Some("host_packet_data_jdb")
            && key == "host_packet_voltage";
        let valid_managed_raw_voltage =
            managed_nested_voltage && retain_managed_host_voltage(incoming);
        if voltage_field
            && !number(incoming)
                .is_some_and(|value| value > 0.0 || (managed_nested_voltage && value < 0.0))
            && !valid_managed_raw_voltage
        {
            continue;
        }

        if incoming.is_null() && target.contains_key(key) {
            continue;
        }
        if incoming.as_str().is_some_and(str::is_empty)
            && target.contains_key(key)
            && !(top_level && is_bool_control)
        {
            continue;
        }

        // Python stores a field's first value even when it is zero, empty, or
        // null. The placeholder guard applies only when a useful cached value
        // already exists.
        let Some(existing) = target.get_mut(key) else {
            target.insert(key.clone(), incoming.clone());
            if top_level {
                accepted_updates.insert(key.clone());
            }
            continue;
        };

        // Lists are complete snapshots in Pecron packets, including empty
        // arrays, and replace the earlier list wholesale.
        if incoming.is_array() {
            *existing = incoming.clone();
            if top_level {
                accepted_updates.insert(key.clone());
            }
            continue;
        }

        // Upstream merges immediate members of a top-level object. An
        // object-valued member inside it is a complete replacement.
        if top_level {
            if let (Some(existing_object), Some(incoming_object)) =
                (existing.as_object_mut(), incoming.as_object())
            {
                merge_map(
                    existing_object,
                    incoming_object,
                    Some(key),
                    tsl_bool_codes,
                    tsl_codes,
                    retain_negative_voltage,
                    accepted_updates,
                );
                accepted_updates.insert(key.clone());
                continue;
            }
        }

        if incoming.is_boolean() {
            *existing = incoming.clone();
            if top_level {
                accepted_updates.insert(key.clone());
            }
            continue;
        }

        if top_level && is_bool_control && !incoming.is_null() {
            *existing = incoming.clone();
            accepted_updates.insert(key.clone());
            continue;
        }

        if incoming.is_null()
            || incoming.as_str().is_some_and(str::is_empty)
            || incoming.as_f64().is_some_and(|value| value == 0.0)
        {
            continue;
        }

        *existing = incoming.clone();
        if top_level {
            accepted_updates.insert(key.clone());
        }
    }
}

fn copy_rest_metadata(target: &mut DeviceTelemetry, source: &DeviceTelemetry) {
    for code in source.raw.keys() {
        copy_rest_metadata_for_code(target, source, code);
    }
}

fn copy_rest_metadata_for_code(target: &mut DeviceTelemetry, source: &DeviceTelemetry, code: &str) {
    if target.raw.get(code) != source.raw.get(code) {
        return;
    }
    for key in [
        rest_bool_key(code),
        rest_empty_key(code),
        rest_nonnumeric_key(code),
    ] {
        if let Some(value) = source.sensors.get(&key) {
            target.sensors.insert(key, value.clone());
        }
    }
}

fn remove_rest_metadata(target: &mut DeviceTelemetry, code: &str) {
    target.sensors.remove(&rest_bool_key(code));
    target.sensors.remove(&rest_empty_key(code));
    target.sensors.remove(&rest_nonnumeric_key(code));
}

fn apply_rest_typed_metadata(target: &mut DeviceTelemetry) {
    let nonnumeric_codes = target
        .sensors
        .keys()
        .filter_map(|key| key.strip_prefix("rest_nonnumeric:"))
        .map(str::to_owned)
        .collect::<Vec<_>>();
    if !nonnumeric_codes.is_empty() {
        let original_raw = target.raw.clone();
        let rest_metadata = target
            .sensors
            .iter()
            .filter(|(key, _)| {
                key.starts_with("rest_bool:")
                    || key.starts_with("rest_empty:")
                    || key.starts_with("rest_nonnumeric:")
            })
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect::<Vec<_>>();
        let mut parse_values = original_raw.clone();
        for code in nonnumeric_codes {
            parse_values.remove(&code);
        }
        let mut reparsed = DeviceTelemetry::from_kv(&parse_values);
        reparsed.raw = original_raw;
        for (key, value) in rest_metadata {
            reparsed.sensors.insert(key, value);
        }
        *target = reparsed;
    }
    apply_rest_bool_metadata(target);
}

fn apply_rest_bool_metadata(target: &mut DeviceTelemetry) {
    let ac_switch = target.rest_bool_value("ac_switch_hm");
    let dc_switch = target.rest_bool_value("dc_switch_hm");
    let ups_mode = target.rest_bool_value("ups_status_hm");
    if ac_switch.is_some() {
        target.ac_switch = ac_switch;
    }
    if dc_switch.is_some() {
        target.dc_switch = dc_switch;
    }
    if ups_mode.is_some() {
        target.ups_mode = ups_mode;
    }
}

fn merge_missing(
    target: &mut Map<String, Value>,
    fallback: &Map<String, Value>,
    preserve_empty_codes: &[&str],
    top_level: bool,
) {
    for (key, incoming) in fallback {
        if incoming.is_null() || incoming.as_str().is_some_and(str::is_empty) {
            continue;
        }
        match (target.get_mut(key), incoming.as_object()) {
            (Some(Value::Object(existing)), Some(fallback)) if top_level => {
                merge_missing(existing, fallback, preserve_empty_codes, false)
            }
            (Some(current), _)
                if !current.is_null()
                    && (!current.as_str().is_some_and(str::is_empty)
                        || preserve_empty_codes.contains(&key.as_str())) => {}
            _ => {
                target.insert(key.clone(), incoming.clone());
            }
        }
    }
}

pub(crate) fn telemetry_map_delta(
    previous: &Map<String, Value>,
    current: &Map<String, Value>,
) -> Map<String, Value> {
    let mut changed = Map::new();
    for (key, value) in current {
        match (previous.get(key), value) {
            (Some(Value::Object(previous)), Value::Object(current)) => {
                let members = current
                    .iter()
                    .filter(|(key, value)| previous.get(*key) != Some(*value))
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect::<Map<_, _>>();
                if !members.is_empty() {
                    changed.insert(key.clone(), Value::Object(members));
                }
            }
            (Some(previous), value) if previous == value => {}
            _ => {
                changed.insert(key.clone(), value.clone());
            }
        }
    }
    changed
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
        assert_eq!(nested.sensor("ac_output_power"), Some(&json!(0)));
        assert_eq!(nested.sensor("dc_output_power"), Some(&json!(0)));
        assert_eq!(nested.sensor("ac_output_voltage"), Some(&json!(120)));

        let flat = from_value(e300);
        assert_eq!(flat.battery_percentage, Some(88));
        assert_eq!(flat.temperature, Some(22.0));
        assert_eq!(flat.ac_switch, Some(true));
        assert_eq!(flat.dc_switch, Some(false));
        assert_eq!(flat.total_output_power, Some(35));
    }

    #[test]
    fn flat_voltage_alias_precedes_nested_voltage_and_nonpositive_values_are_filtered() {
        // Upstream constants.py lists only the nested host-packet voltage
        // path. Rust also accepts a top-level `voltage` alias and gives it
        // precedence over the nested path, which is an intentional Rust-only
        // compatibility extension.
        let conflict = from_value(json!({
            "voltage": 49.6,
            "host_packet_data_jdb": {"host_packet_voltage": 53.2}
        }));
        assert_eq!(
            conflict.raw["host_packet_data_jdb"]["host_packet_voltage"],
            json!(53.2),
            "upstream's nested-only voltage path resolves 53.2 V"
        );
        assert_eq!(conflict.voltage, Some(49.6));

        // Upstream _get_kv returns a present nested zero as the raw field
        // value. Rust's shared telemetry view filters non-positive voltage
        // placeholders before they can replace a real reading.
        let nested_zero = from_value(json!({
            "host_packet_data_jdb": {"host_packet_voltage": 0}
        }));
        assert_eq!(nested_zero.voltage, None);
        assert_eq!(nested_zero.sensor("voltage"), None);

        // A zero top-level alias falls through to a positive nested value.
        let alias_placeholder = from_value(json!({
            "voltage": 0,
            "host_packet_data_jdb": {"host_packet_voltage": 52.4}
        }));
        assert_eq!(alias_placeholder.voltage, Some(52.4));
    }

    #[test]
    fn rest_tsl_and_unknown_model_specific_values_are_preserved() {
        let telemetry = DeviceTelemetry::from_api(&[
            json!({"resourceCode":"battery_percentage","resourceValce":"87.9","dataType":"INT"}),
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
    fn typed_rest_numbers_normalize_before_merging_and_text_types_stay_text() {
        let rest_zero = DeviceTelemetry::from_api(&[json!({
            "resourceCode":"total_input_power",
            "resourceValce":"0",
            "dataType":"INT"
        })]);
        assert_eq!(rest_zero.raw["total_input_power"], 0);
        assert_eq!(rest_zero.total_input_power, Some(0));

        let cached = DeviceTelemetry::from_json(&json!({"total_input_power":100})).unwrap();
        let merged = cached.merge_partial(&rest_zero);
        assert_eq!(merged.raw["total_input_power"], 100);
        assert_eq!(merged.total_input_power, Some(100));

        let string_value = DeviceTelemetry::from_api(&[json!({
            "resourceCode":"battery_percentage",
            "resourceValce":"91.5",
            "dataType":"STRING"
        })]);
        assert_eq!(string_value.battery_percentage, None);
        assert_eq!(string_value.sensor("battery_percent"), None);
        assert_eq!(string_value.raw["battery_percentage"], "91.5");

        let unknown_type = DeviceTelemetry::from_api(&[json!({
            "resourceCode":"battery_percentage",
            "resourceValce":"91.5",
            "dataType":"FUTURE_TYPE"
        })]);
        assert_eq!(unknown_type.battery_percentage, Some(91));
        assert_eq!(unknown_type.sensor("battery_percent"), Some(&json!(91.5)));

        let missing_type_decimal = DeviceTelemetry::from_api(&[json!({
            "resourceCode":"battery_percentage",
            "resourceValce":"91.5"
        })]);
        assert_eq!(missing_type_decimal.battery_percentage, None);
        assert_eq!(missing_type_decimal.raw["battery_percentage"], "91.5");

        let missing_type_integer = DeviceTelemetry::from_api(&[json!({
            "resourceCode":"battery_percentage",
            "resourceValce":"94"
        })]);
        assert_eq!(missing_type_integer.battery_percentage, Some(94));

        let float_value = DeviceTelemetry::from_api(&[json!({
            "resourceCode":"battery_percentage",
            "resourceValce":"91.5",
            "dataType":"FLOAT"
        })]);
        assert_eq!(float_value.battery_percentage, Some(91));
        assert_eq!(float_value.raw["battery_percentage"], 91.5);

        let repeated_code = DeviceTelemetry::from_api(&[
            json!({
                "resourceCode":"battery_percentage",
                "resourceValce":"91.5",
                "dataType":"STRING"
            }),
            json!({
                "resourceCode":"battery_percentage",
                "resourceValce":"88.9",
                "dataType":"INT"
            }),
        ]);
        assert_eq!(repeated_code.battery_percentage, Some(88));
        assert_eq!(repeated_code.raw["battery_percentage"], 88);

        let ignored_empty_duplicate = DeviceTelemetry::from_api(&[
            json!({
                "resourceCode":"battery_percentage",
                "resourceValce":"88.9",
                "dataType":"INT"
            }),
            json!({
                "resourceCode":"battery_percentage",
                "resourceValce":"",
                "dataType":"INT"
            }),
        ]);
        assert_eq!(ignored_empty_duplicate.battery_percentage, Some(88));
        assert_eq!(ignored_empty_duplicate.raw["battery_percentage"], 88);
        assert!(!ignored_empty_duplicate.rest_value_is_empty("battery_percentage"));

        let text_components = DeviceTelemetry::from_api(&[
            json!({
                "resourceCode":"ac_output_power",
                "resourceValce":"91.5",
                "dataType":"STRING"
            }),
            json!({
                "resourceCode":"dc_output_power",
                "resourceValce":"12.4",
                "dataType":"STRING"
            }),
        ]);
        assert_eq!(text_components.ac_output_power, None);
        assert_eq!(text_components.dc_output_power, None);
        assert_eq!(text_components.total_output_power, None);

        let float_overflow = DeviceTelemetry::from_api(&[json!({
            "resourceCode":"total_output_power",
            "resourceValce":"9.223372036854776e18",
            "dataType":"FLOAT"
        })]);
        assert_eq!(float_overflow.total_output_power, None);

        let exact_integer = DeviceTelemetry::from_json(&json!({
            "total_output_power":i64::MAX
        }))
        .unwrap();
        assert_eq!(exact_integer.total_output_power, Some(i64::MAX));

        let first_host_wire = r#"{"host_packet_voltage":52.3,"host_packet_temp":24}"#;
        let first_host_api = [json!({
            "resourceCode":"host_packet_data_jdb",
            "resourceValce":first_host_wire,
            "dataType":"STRUCT"
        })];
        let first_host_properties = crate::model::DeviceProperties::from_api(&first_host_api);
        assert_eq!(
            first_host_properties.get_by_code("host_packet_data_jdb"),
            Some(&json!(first_host_wire))
        );
        let first_host = DeviceTelemetry::from_raw_properties(&first_host_properties.raw);
        assert_eq!(
            first_host.raw["host_packet_data_jdb"],
            json!({"host_packet_voltage":52.3,"host_packet_temp":24})
        );

        let later_soc = DeviceTelemetry::from_api(&[json!({
            "resourceCode":"host_packet_data_jdb",
            "resourceValce":"{\"host_packet_electric_percentage\":40}",
            "dataType":"STRUCT"
        })]);
        let merged_structs = first_host.merge_partial(&later_soc);
        assert_eq!(merged_structs.voltage, Some(52.3));
        assert_eq!(merged_structs.temperature, Some(24.0));
        assert_eq!(merged_structs.battery_percentage, Some(40));
        assert_eq!(
            merged_structs.raw["host_packet_data_jdb"],
            json!({"host_packet_voltage":52.3,"host_packet_temp":24,"host_packet_electric_percentage":40})
        );

        let backfilled_structs = later_soc.fill_missing_from(&first_host);
        assert_eq!(backfilled_structs.voltage, Some(52.3));
        assert_eq!(backfilled_structs.temperature, Some(24.0));
        assert_eq!(backfilled_structs.battery_percentage, Some(40));

        let ac_output = DeviceTelemetry::from_api(&[json!({
            "resourceCode":"ac_data_output_hm",
            "resourceValce":"{\"ac_output_power\":91}",
            "dataType":"STRUCT"
        })]);
        let dc_output = DeviceTelemetry::from_api(&[json!({
            "resourceCode":"dc_data_output_hm",
            "resourceValce":"{\"dc_output_power\":12}",
            "dataType":"STRUCT"
        })]);
        let merged_output = ac_output.merge_partial(&dc_output);
        assert_eq!(merged_output.ac_output_power, Some(91));
        assert_eq!(merged_output.dc_output_power, Some(12));
        assert_eq!(merged_output.total_output_power, Some(103));

        let double_encoded_host_wire =
            serde_json::to_string(r#"{"host_packet_electric_percentage":20}"#).unwrap();
        let double_encoded_host_api = [json!({
            "resourceCode":"host_packet_data_jdb",
            "resourceValce":double_encoded_host_wire.clone(),
            "dataType":"STRUCT"
        })];
        let double_encoded_host_properties =
            crate::model::DeviceProperties::from_api(&double_encoded_host_api);
        assert_eq!(
            double_encoded_host_properties.get_by_code("host_packet_data_jdb"),
            Some(&json!(double_encoded_host_wire)),
            "the model raw view must preserve the exact API wire string"
        );
        let double_encoded_host =
            DeviceTelemetry::from_raw_properties(&double_encoded_host_properties.raw);
        assert_eq!(double_encoded_host.battery_percentage, None);
        assert!(double_encoded_host.rest_value_is_nonnumeric("host_packet_data_jdb"));
        assert_eq!(
            double_encoded_host.raw["host_packet_data_jdb"],
            json!(r#"{"host_packet_electric_percentage":20}"#)
        );
        assert!(
            !double_encoded_host
                .rule_input_raw()
                .contains_key("host_packet_data_jdb")
        );

        let double_encoded_power_wire = serde_json::to_string(r#"{"ac_output_power":91}"#).unwrap();
        let double_encoded_power = DeviceTelemetry::from_api(&[json!({
            "resourceCode":"ac_data_output_hm",
            "resourceValce":double_encoded_power_wire,
            "dataType":"STRUCT"
        })]);
        assert_eq!(double_encoded_power.ac_output_power, None);
        assert_eq!(double_encoded_power.total_output_power, None);
        assert!(double_encoded_power.rest_value_is_nonnumeric("ac_data_output_hm"));

        for (code, value) in [
            ("host_packet_data_jdb", json!("[]")),
            ("ac_data_output_hm", json!("[1,2]")),
            ("charging_pack_data_jdb", json!("{}")),
        ] {
            let invalid_shape = DeviceTelemetry::from_api(&[json!({
                "resourceCode":code,
                "resourceValce":value,
                "dataType":"JSON"
            })]);
            assert!(invalid_shape.rest_value_is_nonnumeric(code), "{code}");
            assert!(!invalid_shape.rule_input_raw().contains_key(code), "{code}");
        }
    }

    #[test]
    fn rest_boolean_aliases_normalize_without_losing_raw_values() {
        for (input, expected) in [
            ("TRUE", true),
            ("1", true),
            ("On", true),
            ("yes", true),
            ("ENABLED", true),
            ("FALSE", false),
            ("0", false),
            ("Off", false),
            ("no", false),
            ("DISABLED", false),
            ("2.0", true),
            ("0.9", false),
            ("0.0", false),
            ("1_0", true),
            ("١", true),
            ("١_٠", true),
        ] {
            let telemetry = DeviceTelemetry::from_api(&[json!({
                "resourceCode": "ac_switch_hm",
                "resourceValce": input,
                "dataType": "BOOL"
            })]);
            assert_eq!(telemetry.ac_switch, Some(expected), "input {input:?}");
            assert_eq!(telemetry.raw["ac_switch_hm"], json!(input));
        }

        for input in ["enabled-ish", "unknown", "NaN", "inf", "1__0"] {
            let telemetry = DeviceTelemetry::from_api(&[json!({
                "resourceCode": "ac_switch_hm",
                "resourceValce": input,
                "dataType": "BOOL"
            })]);
            assert_eq!(telemetry.ac_switch, None, "input {input:?}");
            assert_eq!(telemetry.raw["ac_switch_hm"], json!(input));
        }
    }

    #[test]
    fn rest_boolean_normalization_uses_data_type_and_tracks_empty_values() {
        let telemetry = DeviceTelemetry::from_api(&[
            json!({
                "resourceCode": "ac_switch_hm",
                "resourceValce": "0.9",
                "dataType": "BOOL"
            }),
            json!({
                "resourceCode": "eco_quite_mode_as",
                "resourceValce": "0.9",
                "dataType": "BOOL"
            }),
            json!({
                "resourceCode": "custom_string_switch",
                "resourceValce": "0.9",
                "dataType": "STRING"
            }),
            json!({
                "resourceCode": "empty_switch",
                "resourceValce": "",
                "dataType": "BOOL"
            }),
        ]);

        assert_eq!(telemetry.ac_switch, Some(false));
        assert_eq!(telemetry.rest_bool_value("ac_switch_hm"), Some(false));
        assert_eq!(telemetry.rest_bool_value("eco_quite_mode_as"), Some(false));
        assert_eq!(telemetry.rest_bool_value("custom_string_switch"), None);
        assert!(telemetry.rest_value_is_empty("empty_switch"));
        assert_eq!(telemetry.raw["ac_switch_hm"], "0.9");
        assert_eq!(telemetry.raw["custom_string_switch"], "0.9");
        assert_eq!(telemetry.raw["empty_switch"], "");

        let merged = telemetry.merge_partial(
            &DeviceTelemetry::from_json(&json!({
                "ac_switch_hm": "future-state"
            }))
            .unwrap(),
        );
        assert_eq!(merged.rest_bool_value("ac_switch_hm"), None);
        assert_eq!(merged.rest_bool_value("eco_quite_mode_as"), Some(false));
        assert!(merged.rest_value_is_empty("empty_switch"));

        let cached_switch = DeviceTelemetry::from_json(&json!({"ac_switch_hm": true})).unwrap();
        let empty_patch = DeviceTelemetry::from_api(&[json!({
            "resourceCode": "ac_switch_hm",
            "resourceValce": "",
            "dataType": "BOOL"
        })]);
        let kept = cached_switch.merge_partial(&empty_patch);
        assert_eq!(kept.raw["ac_switch_hm"], true);
        assert_eq!(kept.ac_switch, Some(true));
        assert!(!kept.rest_value_is_empty("ac_switch_hm"));

        let missing_switch =
            DeviceTelemetry::from_json(&json!({"battery_percentage": 40})).unwrap();
        let fallback = missing_switch.fill_missing_from(&telemetry);
        assert_eq!(fallback.rest_bool_value("ac_switch_hm"), Some(false));

        let false_rest_switch = DeviceTelemetry::from_api(&[json!({
            "resourceCode": "ac_switch_hm",
            "resourceValce": "0.9",
            "dataType": "BOOL"
        })]);
        let filled = missing_switch.fill_missing_from(&false_rest_switch);
        assert_eq!(filled.ac_switch, Some(false));
        assert_eq!(filled.rest_bool_value("ac_switch_hm"), Some(false));

        let unrelated_update =
            DeviceTelemetry::from_json(&json!({"battery_percentage": 41})).unwrap();
        let retained = false_rest_switch.merge_partial(&unrelated_update);
        assert_eq!(retained.ac_switch, Some(false));
        assert_eq!(retained.rest_bool_value("ac_switch_hm"), Some(false));

        let same_text_mqtt = DeviceTelemetry::from_json(&json!({"ac_switch_hm": "0.9"})).unwrap();
        let replaced_by_mqtt = false_rest_switch.merge_partial(&same_text_mqtt);
        assert_eq!(replaced_by_mqtt.raw["ac_switch_hm"], "0.9");
        assert_eq!(replaced_by_mqtt.ac_switch, None);
        assert_eq!(replaced_by_mqtt.rest_bool_value("ac_switch_hm"), None);

        let same_text_rest_string = DeviceTelemetry::from_api(&[json!({
            "resourceCode": "ac_switch_hm",
            "resourceValce": "0.9",
            "dataType": "STRING"
        })]);
        let replaced_by_rest_string = false_rest_switch.merge_partial(&same_text_rest_string);
        assert_eq!(replaced_by_rest_string.raw["ac_switch_hm"], "0.9");
        assert_eq!(replaced_by_rest_string.ac_switch, None);
        assert_eq!(
            replaced_by_rest_string.rest_bool_value("ac_switch_hm"),
            None
        );

        let nested_switch_update = DeviceTelemetry::from_json(&json!({
            "ac_switch_hm": "future-state",
            "host_packet_data_jdb": {"host_packet_ac_switch": false}
        }))
        .unwrap();
        let nested_alias_wins = false_rest_switch.merge_partial(&nested_switch_update);
        assert_eq!(nested_alias_wins.ac_switch, Some(false));
        assert_eq!(nested_alias_wins.rest_bool_value("ac_switch_hm"), None);

        // Upstream handles declared BOOL values before its placeholder guard,
        // so an empty MQTT string turns a cached switch off. The same empty
        // string from REST is dropped before the live-state merge.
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
        let mqtt_empty = DeviceTelemetry::from_json(&json!({"ac_switch_hm": ""})).unwrap();
        let switched_off = false_rest_switch.merge_partial_with_tsl(&mqtt_empty, &bool_tsl);
        assert_eq!(switched_off.raw["ac_switch_hm"], "");
        assert_eq!(switched_off.rest_bool_value("ac_switch_hm"), None);
        let older_mqtt_switch = DeviceTelemetry::from_json(&json!({"ac_switch_hm": 1})).unwrap();
        let empty_tsl_switch = mqtt_empty.fill_missing_from_with_tsl(&older_mqtt_switch, &bool_tsl);
        assert_eq!(empty_tsl_switch.raw["ac_switch_hm"], "");
        assert_eq!(empty_tsl_switch.ac_switch, None);
        let empty_non_tsl_switch = mqtt_empty.fill_missing_from(&older_mqtt_switch);
        assert_eq!(empty_non_tsl_switch.raw["ac_switch_hm"], 1);

        let rest_empty = DeviceTelemetry::from_api(&[json!({
            "resourceCode": "ac_switch_hm",
            "resourceValce": "",
            "dataType": "BOOL"
        })]);
        let retained_after_empty_rest = false_rest_switch.merge_partial(&rest_empty);
        assert_eq!(retained_after_empty_rest.raw["ac_switch_hm"], "0.9");
        assert_eq!(retained_after_empty_rest.ac_switch, Some(false));
        assert_eq!(
            retained_after_empty_rest.rest_bool_value("ac_switch_hm"),
            Some(false)
        );

        // If the TSL says the property is numeric, zero/null placeholders are
        // rejected and the cached REST normalization must stay attached to the
        // retained raw value.
        let int_tsl = [TslProperty {
            data_type: "INT".into(),
            ..bool_tsl[0].clone()
        }];
        for placeholder in [json!(0), Value::Null] {
            let patch = DeviceTelemetry::from_json(&json!({
                "ac_switch_hm": placeholder
            }))
            .unwrap();
            let preserved = false_rest_switch.merge_partial_with_tsl(&patch, &int_tsl);
            assert_eq!(preserved.raw["ac_switch_hm"], "0.9");
            assert_eq!(preserved.ac_switch, Some(false));
            assert_eq!(preserved.rest_bool_value("ac_switch_hm"), Some(false));
        }

        let native_zero_rest = DeviceTelemetry::from_api(&[json!({
            "resourceCode": "ac_switch_hm",
            "resourceValce": 0,
            "dataType": "BOOL"
        })]);
        assert_eq!(
            native_zero_rest.rest_bool_value("ac_switch_hm"),
            Some(false)
        );
        let rejected_identical_zero = native_zero_rest.merge_partial_with_tsl(
            &DeviceTelemetry::from_json(&json!({"ac_switch_hm": 0})).unwrap(),
            &int_tsl,
        );
        assert_eq!(rejected_identical_zero.raw["ac_switch_hm"], 0);
        assert_eq!(rejected_identical_zero.ac_switch, Some(false));
        assert_eq!(
            rejected_identical_zero.rest_bool_value("ac_switch_hm"),
            Some(false)
        );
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
    fn partial_merges_keep_numeric_zero_placeholders_flat_and_nested() {
        let cached = from_value(json!({
            "battery_voltage": 52.8,
            "battery_percentage": 80,
            "output_power": 100,
            "host_packet_data_jdb": {
                "host_packet_electric_percentage": 95,
                "host_packet_current": 4.2
            }
        }));
        let update = from_value(json!({
            "battery_voltage": 0,
            "battery_percentage": 0,
            "output_power": 0,
            "new_zero_field": 0,
            "host_packet_data_jdb": {
                "host_packet_electric_percentage": 0,
                "host_packet_current": 0,
                "new_nested_zero": 0
            }
        }));

        let merged = cached.merge_partial(&update);
        assert_eq!(merged.raw["battery_voltage"], 52.8);
        assert_eq!(merged.raw["battery_percentage"], 80);
        assert_eq!(merged.raw["output_power"], 100);
        assert_eq!(merged.raw["new_zero_field"], 0);
        assert_eq!(
            merged.raw["host_packet_data_jdb"]["host_packet_electric_percentage"],
            95
        );
        assert_eq!(
            merged.raw["host_packet_data_jdb"]["host_packet_current"],
            4.2
        );
        assert_eq!(merged.raw["host_packet_data_jdb"]["new_nested_zero"], 0);
    }

    #[test]
    fn partial_merges_keep_explicit_false_and_tsl_boolean_integer_zero() {
        let cached = from_value(json!({
            "ac_switch_hm": 1,
            "device_touch_locking_as": 1,
            "custom_relay": 1,
            "host_packet_data_jdb": {"host_packet_ac_switch": true}
        }));
        let update = from_value(json!({
            "ac_switch_hm": 0,
            "device_touch_locking_as": 0,
            "custom_relay": 0,
            "host_packet_data_jdb": {"host_packet_ac_switch": false}
        }));
        let tsl = [
            TslProperty {
                datapoint_id: None,
                code: "custom_relay".into(),
                name: "Custom relay".into(),
                data_type: "BOOL".into(),
                sub_type: "RW".into(),
                writable: true,
                specs: None,
                enum_values: Vec::new(),
                int_spec: None,
            },
            TslProperty {
                datapoint_id: None,
                code: "ac_switch_hm".into(),
                name: "AC switch".into(),
                data_type: "INT".into(),
                sub_type: "RW".into(),
                writable: true,
                specs: None,
                enum_values: Vec::new(),
                int_spec: None,
            },
        ];

        let merged = cached.merge_partial_with_tsl(&update, &tsl);
        assert_eq!(merged.raw["ac_switch_hm"], 1);
        assert_eq!(merged.raw["device_touch_locking_as"], 0);
        assert_eq!(merged.raw["custom_relay"], 0);
        assert_eq!(
            merged.raw["host_packet_data_jdb"]["host_packet_ac_switch"],
            false
        );

        let ordinary_numeric = cached.merge_partial(&update);
        assert_eq!(ordinary_numeric.raw["ac_switch_hm"], 0);
        assert_eq!(ordinary_numeric.raw["device_touch_locking_as"], 0);
        assert_eq!(ordinary_numeric.raw["custom_relay"], 1);
    }

    #[test]
    fn partial_merges_replace_arrays_and_accept_meaningful_updates() {
        let cached = from_value(json!({
            "charging_pack_data_jdb": [{"battery_percentage": 80}],
            "battery_percentage": 78
        }));
        let update = from_value(json!({
            "charging_pack_data_jdb": [],
            "battery_percentage": 79
        }));

        let merged = cached.merge_partial(&update);
        assert_eq!(merged.raw["charging_pack_data_jdb"], json!([]));
        assert_eq!(merged.battery_percentage, Some(79));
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
    fn telemetry_quality_uses_flat_soc_temperature_corroboration_without_changing_display_soc() {
        let nested_only = from_value(json!({
            "host_packet_data_jdb": {"host_packet_electric_percentage": 60},
            "battery_temp": 22,
        }));
        assert_eq!(nested_only.battery_percentage, Some(60));
        assert!(!nested_only.has_telemetry_fields());

        let decimal = from_value(json!({"battery_percentage":"60.5", "charging_plate_temp":18}));
        assert_eq!(decimal.battery_percentage, None);
        assert!(decimal.has_telemetry_fields());
        for percent in [
            json!(" -0.5 "),
            json!("6.05e1"),
            json!("٦٠.٥"),
            json!(false),
        ] {
            let telemetry = from_value(json!({"battery_percentage":percent,"inverter_temp":0}));
            assert!(telemetry.has_telemetry_fields(), "{percent}");
        }
        for percent in [
            json!("-1.1"),
            json!("NaN"),
            json!("inf"),
            json!("bad"),
            json!({}),
            Value::Null,
        ] {
            let telemetry = from_value(json!({"battery_percentage":percent,"inverter_temp":0}));
            assert!(!telemetry.has_telemetry_fields(), "{percent}");
        }
        let rest_text = DeviceTelemetry::from_api(&[
            json!({"resourceCode":"battery_percentage","resourceValce":"60.5","dataType":"STRING"}),
            json!({"resourceCode":"battery_temp","resourceValce":"22","dataType":"INT"}),
        ]);
        assert!(rest_text.rest_value_is_nonnumeric("battery_percentage"));
        assert!(!rest_text.has_telemetry_fields());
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
