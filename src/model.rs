//! Shared typed models used by cloud and local transports.

use std::{collections::HashMap, fmt};

use serde::{Deserialize, Serialize};
use serde_json::{Number, Value};
use zeroize::Zeroize;

/// Supported Pecron cloud regions.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Region {
    #[default]
    US,
    EU,
    CN,
}

/// Secret string whose `Debug` output is always redacted.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SecretString(String);

impl SecretString {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn expose_secret(&self) -> &str {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecretString([REDACTED])")
    }
}

impl Drop for SecretString {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

/// An account-bound device returned by the cloud device-list endpoint.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Device {
    #[serde(
        rename = "deviceName",
        default = "unknown_device_name",
        deserialize_with = "deserialize_device_name"
    )]
    pub device_name: String,
    #[serde(rename = "productKey", deserialize_with = "deserialize_string")]
    pub product_key: String,
    #[serde(rename = "deviceKey", deserialize_with = "deserialize_string")]
    pub device_key: String,
    #[serde(rename = "productName", deserialize_with = "deserialize_string")]
    pub product_name: String,
    #[serde(rename = "onlineStatus", deserialize_with = "deserialize_online")]
    pub online: bool,
    #[serde(deserialize_with = "deserialize_string")]
    pub protocol: String,
    #[serde(rename = "version", deserialize_with = "deserialize_optional_string")]
    pub firmware_version: Option<String>,
    #[serde(
        rename = "mcuVersion",
        deserialize_with = "deserialize_optional_string"
    )]
    pub mcu_version: Option<String>,
    #[serde(rename = "sn", deserialize_with = "deserialize_optional_string")]
    pub device_sn: Option<String>,
    #[serde(
        rename = "signalStrength",
        deserialize_with = "deserialize_optional_i32"
    )]
    pub signal_strength: Option<i32>,
    #[serde(
        rename = "lastConnTime",
        deserialize_with = "deserialize_optional_string"
    )]
    pub last_conn_time: Option<String>,
}

impl Device {
    pub(crate) fn fill_missing_account_label(&mut self, configured_name: &str) {
        if self.device_name.trim().is_empty() {
            self.device_name = [&self.product_name, configured_name, &self.device_key]
                .into_iter()
                .find(|name| !name.trim().is_empty())
                .unwrap_or_default()
                .to_owned();
        }
    }
}

fn unknown_device_name() -> String {
    "Unknown".to_owned()
}

fn deserialize_device_name<'de, D>(deserializer: D) -> std::result::Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Option::<Value>::deserialize(deserializer)?;
    Ok(value
        .and_then(|value| value_as_text(&value))
        .unwrap_or_else(unknown_device_name))
}

fn deserialize_string<'de, D>(deserializer: D) -> std::result::Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Option::<Value>::deserialize(deserializer)?;
    Ok(value
        .and_then(|value| value_as_text(&value))
        .unwrap_or_default())
}

fn deserialize_optional_string<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Option::<Value>::deserialize(deserializer)?;
    Ok(value.and_then(|value| value_as_text(&value)))
}

fn deserialize_optional_i32<'de, D>(deserializer: D) -> std::result::Result<Option<i32>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Option::<Value>::deserialize(deserializer)?;
    Ok(value.and_then(|value| match value {
        Value::Number(number) => number
            .as_i64()
            .and_then(|number| i32::try_from(number).ok()),
        Value::String(text) => text.parse().ok(),
        _ => None,
    }))
}

fn deserialize_online<'de, D>(deserializer: D) -> std::result::Result<bool, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Option::<Value>::deserialize(deserializer)?;
    Ok(match value {
        Some(Value::Bool(value)) => value,
        Some(Value::Number(value)) => value.as_i64() == Some(1),
        Some(Value::String(value)) => {
            value == "1"
                || value.eq_ignore_ascii_case("true")
                || value.eq_ignore_ascii_case("online")
        }
        _ => false,
    })
}

/// Raw cloud property preserved even when this crate does not know its code.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RawProperty {
    pub code: String,
    pub value: Value,
    /// API type label. An empty value denotes an omitted declaration or a
    /// legacy property without type provenance. Explicit null, empty and
    /// non-string declarations received from REST use `"unknown"`.
    #[serde(default)]
    pub data_type: String,
}

impl RawProperty {
    /// Parse a cloud property while accepting the API's historical `resourceValce` typo.
    pub fn from_api(value: &Value) -> Option<Self> {
        let object = value.as_object()?;
        let code = object
            .get("resourceCode")
            .or_else(|| object.get("code"))?
            .as_str()?
            .to_owned();
        let property_value = object
            .get("resourceValce")
            .or_else(|| object.get("resourceValue"))
            .or_else(|| object.get("value"))
            .cloned()
            .unwrap_or(Value::Null);
        let data_type = match object.get("dataType") {
            None => String::new(),
            Some(Value::String(label)) if !label.is_empty() => label.clone(),
            Some(_) => "unknown".to_owned(),
        };
        Some(Self {
            code,
            value: property_value,
            data_type,
        })
    }
}

/// A common normalized view of the best-known cloud properties.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DeviceProperties {
    pub battery_percentage: Option<i32>,
    pub total_input_power: Option<i32>,
    pub total_output_power: Option<i32>,
    pub ac_switch: Option<bool>,
    pub dc_switch: Option<bool>,
    pub ups_status: Option<bool>,
    pub eco_mode: Option<bool>,
    pub auto_dim: Option<bool>,
    pub led_status: Option<String>,
    pub screen_brightness: Option<String>,
    pub auto_off_time: Option<String>,
    pub remain_charging_time: Option<i32>,
    pub remain_discharging_time: Option<i32>,
    pub ac_charge_speed: Option<String>,
    pub device_status: Option<String>,
    pub ac_output: Option<HashMap<String, Value>>,
    pub dc_output: Option<HashMap<String, Value>>,
    pub ac_input: Option<HashMap<String, Value>>,
    pub dc_input: Option<HashMap<String, Value>>,
    pub battery_pack: Option<HashMap<String, Value>>,
    #[serde(default)]
    pub raw: Vec<RawProperty>,
}

impl DeviceProperties {
    pub fn from_api(properties: &[Value]) -> Self {
        let raw: Vec<_> = properties
            .iter()
            .filter_map(RawProperty::from_api)
            .collect();
        let mut result = Self {
            raw: raw.clone(),
            ..Self::default()
        };
        for property in raw {
            // The upstream REST converter drops empty values before building
            // its device map. In duplicate resource rows, an empty later row
            // must not erase an earlier usable value.
            if property.value.as_str() == Some("") {
                continue;
            }
            let text = match &property.value {
                Value::String(value) => value.clone(),
                Value::Null => String::new(),
                value => value.to_string(),
            };
            match property.code.as_str() {
                "battery_percentage" => {
                    result.battery_percentage = parse_rest_integer_summary(&property)
                }
                "total_input_power" => {
                    result.total_input_power = parse_rest_integer_summary(&property)
                }
                "total_output_power" => {
                    result.total_output_power = parse_rest_integer_summary(&property)
                }
                "ac_switch_hm" => result.ac_switch = parse_api_bool_value(&property),
                "dc_switch_hm" => result.dc_switch = parse_api_bool_value(&property),
                "ups_status_hm" => result.ups_status = parse_api_bool_value(&property),
                "eco_quite_mode_as" | "eco_onoff_us" => {
                    result.eco_mode = parse_api_bool_value(&property)
                }
                "auto_light_flag_as" => result.auto_dim = parse_api_bool_value(&property),
                "led_status_hm" => result.led_status = Some(text),
                "machine_screen_light_as" => result.screen_brightness = Some(text),
                "noastime_io" => result.auto_off_time = Some(text),
                "remain_charging_time" => {
                    result.remain_charging_time = parse_rest_integer_summary(&property)
                }
                "remain_time" => {
                    result.remain_discharging_time = parse_rest_integer_summary(&property)
                }
                "ac_charging_power_ios" => result.ac_charge_speed = Some(text),
                "device_status_hm" => result.device_status = Some(text),
                "ac_data_output_hm" => result.ac_output = parse_rest_struct_property(&property),
                "dc_data_output_hm" => result.dc_output = parse_rest_struct_property(&property),
                "ac_data_input_hm" => result.ac_input = parse_rest_struct_property(&property),
                "dc_data_input_hm" => result.dc_input = parse_rest_struct_property(&property),
                "host_packet_data_jdb" => {
                    result.battery_pack = parse_rest_struct_property(&property)
                }
                _ => {}
            }
        }
        result
    }

    pub fn get_by_code(&self, code: &str) -> Option<&Value> {
        self.raw
            .iter()
            .find(|property| property.code == code)
            .map(|p| &p.value)
    }
}

fn parse_rest_integer_summary(property: &RawProperty) -> Option<i32> {
    match &property.value {
        // The upstream REST converter leaves native JSON numbers untouched;
        // downstream integer summaries truncate them regardless of TSL text.
        Value::Number(number) => number.as_f64().and_then(truncate_i32_f64),
        // Keep compatibility with older responses that omitted dataType but
        // already supplied a plain integer token. Decimal strings require an
        // explicit numeric type so arbitrary text is never coerced.
        Value::String(value) if property.data_type.is_empty() => value.trim().parse::<i32>().ok(),
        Value::String(_) => normalize_rest_numeric_string(property)
            .and_then(|value| value.as_f64())
            .and_then(truncate_i32_f64),
        _ => None,
    }
}

pub(crate) fn is_rest_integer_type(data_type: &str) -> bool {
    matches!(
        data_type.trim().to_ascii_lowercase().as_str(),
        "int" | "integer" | "long" | "number" | "int32" | "int64" | "enum"
    )
}

pub(crate) fn is_rest_float_type(data_type: &str) -> bool {
    matches!(
        data_type.trim().to_ascii_lowercase().as_str(),
        "float" | "double" | "decimal"
    )
}

pub(crate) fn is_rest_struct_type(data_type: &str) -> bool {
    matches!(
        data_type.trim().to_ascii_lowercase().as_str(),
        "json" | "struct" | "object" | "map" | "array"
    )
}

/// Convert a typed REST numeric string into the native JSON value that the
/// upstream REST client passes into its shared device map.
pub(crate) fn normalize_rest_numeric_string(property: &RawProperty) -> Option<Value> {
    let text = property.value.as_str()?;
    if is_rest_integer_type(&property.data_type) {
        let integer = parse_python_float(text)?.trunc();
        // Keep the value representable in the signed integer domain used by
        // telemetry. Out-of-range source text remains raw and is not parsed as
        // an ordinary numeric string by the REST telemetry path.
        if !integer.is_finite() || integer < i64::MIN as f64 || integer >= -(i64::MIN as f64) {
            return None;
        }
        Some(Value::Number(Number::from(integer as i64)))
    } else if is_rest_float_type(&property.data_type) {
        Number::from_f64(parse_python_float(text)?).map(Value::Number)
    } else {
        normalize_rest_unknown_numeric_text(text, &property.data_type)
    }
}

fn normalize_rest_unknown_numeric_text(text: &str, data_type: &str) -> Option<Value> {
    if data_type.is_empty() {
        return None;
    }
    let data_type = data_type.trim().to_ascii_lowercase();
    if matches!(data_type.as_str(), "text" | "string" | "bool" | "boolean")
        || is_rest_struct_type(&data_type)
    {
        return None;
    }
    let text = normalize_python_float_text(text)?;
    // Keep the exact integer wherever JSON's signed or unsigned range fits.
    if let Ok(integer) = text.parse::<i64>() {
        return Some(Value::Number(integer.into()));
    }
    if let Ok(integer) = text.parse::<u64>() {
        return Some(Value::Number(integer.into()));
    }
    Number::from_f64(text.parse().ok()?).map(Value::Number)
}

fn truncate_i32_f64(value: f64) -> Option<i32> {
    let truncated = value.trunc();
    (value.is_finite() && truncated >= i32::MIN as f64 && truncated <= i32::MAX as f64)
        .then_some(truncated as i32)
}

pub(crate) fn parse_bool(value: &str) -> Option<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "on" | "yes" | "enabled" => Some(true),
        "false" | "0" | "off" | "no" | "disabled" => Some(false),
        _ => None,
    }
}

pub(crate) fn parse_api_bool_value(property: &RawProperty) -> Option<bool> {
    if property.data_type.eq_ignore_ascii_case("BOOL")
        || property.data_type.eq_ignore_ascii_case("BOOLEAN")
    {
        return match &property.value {
            Value::String(value) => parse_bool(value).or_else(|| {
                parse_python_float(value)
                    .filter(|number| number.is_finite())
                    // The upstream REST converter tries int(float(value))
                    // after its named aliases; magnitudes below one are false.
                    .map(|number| number.trunc() != 0.0)
            }),
            Value::Bool(value) => Some(*value),
            Value::Number(value) => value.as_f64().map(|number| number != 0.0),
            Value::Array(values) => Some(!values.is_empty()),
            Value::Object(values) => Some(!values.is_empty()),
            Value::Null => None,
        };
    }
    normalize_rest_numeric_string(property)
        .as_ref()
        .and_then(parse_bool_value)
        .or_else(|| parse_bool_value(&property.value))
}

pub(crate) fn parse_python_float(value: &str) -> Option<f64> {
    normalize_python_float_text(value)?.parse().ok()
}

pub(crate) fn normalize_python_float_text(value: &str) -> Option<std::borrow::Cow<'_, str>> {
    let text = value.trim();
    if text.is_ascii() && !text.contains('_') {
        return Some(std::borrow::Cow::Borrowed(text));
    }
    let characters = text.chars().collect::<Vec<_>>();
    let mut normalized = String::with_capacity(text.len());
    for (index, character) in characters.iter().copied().enumerate() {
        if character == '_' {
            if index == 0
                || index + 1 == characters.len()
                || decimal_digit(characters[index - 1]).is_none()
                || decimal_digit(characters[index + 1]).is_none()
            {
                return None;
            }
            continue;
        }
        if let Some(digit) = decimal_digit(character) {
            normalized.push(char::from(b'0' + digit));
        } else {
            normalized.push(character);
        }
    }
    Some(std::borrow::Cow::Owned(normalized))
}

/// Parse Python's base-10 `int(text)` grammar without accepting float text.
/// Python permits Unicode decimal digits and underscores between digits;
/// integer telemetry fields use this rather than Rust's ASCII-only parser.
pub(crate) fn parse_python_int_string(value: &str) -> Option<i64> {
    let mut characters = value.trim().chars().peekable();
    let negative = match characters.peek() {
        Some('+') => {
            characters.next();
            false
        }
        Some('-') => {
            characters.next();
            true
        }
        _ => false,
    };

    let mut magnitude = 0_i128;
    let mut saw_digit = false;
    let mut previous_was_digit = false;
    for character in characters {
        if character == '_' {
            if !previous_was_digit {
                return None;
            }
            previous_was_digit = false;
            continue;
        }
        let digit = decimal_digit(character)?;
        magnitude = magnitude.checked_mul(10)?.checked_add(i128::from(digit))?;
        saw_digit = true;
        previous_was_digit = true;
    }

    if !saw_digit || !previous_was_digit {
        return None;
    }
    let signed = if negative { -magnitude } else { magnitude };
    i64::try_from(signed).ok()
}

/// Apply Python's `int(float(value))` conversion to JSON values while keeping
/// the result inside Rust's signed integer range. This is used for upstream
/// pack summaries, whose source accepts decimal strings, separators, Unicode
/// decimal digits, and JSON booleans through Python's numeric coercion.
pub(crate) fn parse_python_integer(value: &Value) -> Option<i64> {
    match value {
        Value::Bool(value) => Some(i64::from(*value)),
        Value::Number(number) => number
            .as_i64()
            .or_else(|| number.as_u64().and_then(|value| i64::try_from(value).ok()))
            .or_else(|| number.as_f64().and_then(finite_float_to_i64)),
        Value::String(text) => text
            .trim()
            .parse::<i64>()
            .ok()
            .or_else(|| parse_python_float(text).and_then(finite_float_to_i64)),
        Value::Array(_) | Value::Object(_) | Value::Null => None,
    }
}

fn finite_float_to_i64(value: f64) -> Option<i64> {
    let lower_bound = i64::MIN as f64;
    let upper_bound_exclusive = -(i64::MIN as f64);
    (value.is_finite() && value >= lower_bound && value < upper_bound_exclusive)
        .then(|| value.trunc() as i64)
}

fn decimal_digit(character: char) -> Option<u8> {
    // Python's float() accepts Unicode decimal digits. Keep the ranges aligned
    // with Unicode 16.0 so REST BOOL strings follow the same int(float(text))
    // conversion for decimal numerals such as Arabic-Indic `١`.
    const ZERO_RANGES: &[(u32, u32)] = &[
        (0x0030, 0x0039),
        (0x0660, 0x0669),
        (0x06F0, 0x06F9),
        (0x07C0, 0x07C9),
        (0x0966, 0x096F),
        (0x09E6, 0x09EF),
        (0x0A66, 0x0A6F),
        (0x0AE6, 0x0AEF),
        (0x0B66, 0x0B6F),
        (0x0BE6, 0x0BEF),
        (0x0C66, 0x0C6F),
        (0x0CE6, 0x0CEF),
        (0x0D66, 0x0D6F),
        (0x0DE6, 0x0DEF),
        (0x0E50, 0x0E59),
        (0x0ED0, 0x0ED9),
        (0x0F20, 0x0F29),
        (0x1040, 0x1049),
        (0x1090, 0x1099),
        (0x17E0, 0x17E9),
        (0x1810, 0x1819),
        (0x1946, 0x194F),
        (0x19D0, 0x19D9),
        (0x1A80, 0x1A89),
        (0x1A90, 0x1A99),
        (0x1B50, 0x1B59),
        (0x1BB0, 0x1BB9),
        (0x1C40, 0x1C49),
        (0x1C50, 0x1C59),
        (0xA620, 0xA629),
        (0xA8D0, 0xA8D9),
        (0xA900, 0xA909),
        (0xA9D0, 0xA9D9),
        (0xA9F0, 0xA9F9),
        (0xAA50, 0xAA59),
        (0xABF0, 0xABF9),
        (0xFF10, 0xFF19),
        (0x104A0, 0x104A9),
        (0x10D30, 0x10D39),
        (0x10D40, 0x10D49),
        (0x11066, 0x1106F),
        (0x110F0, 0x110F9),
        (0x11136, 0x1113F),
        (0x111D0, 0x111D9),
        (0x112F0, 0x112F9),
        (0x11450, 0x11459),
        (0x114D0, 0x114D9),
        (0x11650, 0x11659),
        (0x116C0, 0x116C9),
        (0x116D0, 0x116D9),
        (0x116DA, 0x116E3),
        (0x11730, 0x11739),
        (0x118E0, 0x118E9),
        (0x11950, 0x11959),
        (0x11BF0, 0x11BF9),
        (0x11C50, 0x11C59),
        (0x11D50, 0x11D59),
        (0x11DA0, 0x11DA9),
        (0x11F50, 0x11F59),
        (0x16130, 0x16139),
        (0x16A60, 0x16A69),
        (0x16AC0, 0x16AC9),
        (0x16B50, 0x16B59),
        (0x16D70, 0x16D79),
        (0x1CCF0, 0x1CCF9),
        (0x1D7CE, 0x1D7D7),
        (0x1D7D8, 0x1D7E1),
        (0x1D7E2, 0x1D7EB),
        (0x1D7EC, 0x1D7F5),
        (0x1D7F6, 0x1D7FF),
        (0x1E140, 0x1E149),
        (0x1E2F0, 0x1E2F9),
        (0x1E4F0, 0x1E4F9),
        (0x1E5F1, 0x1E5FA),
        (0x1E950, 0x1E959),
        (0x1FBF0, 0x1FBF9),
    ];
    let code = character as u32;
    ZERO_RANGES.iter().find_map(|(start, end)| {
        if *start <= code && code <= *end {
            Some((code - start) as u8)
        } else {
            None
        }
    })
}

fn parse_bool_value(value: &Value) -> Option<bool> {
    match value {
        Value::Bool(value) => Some(*value),
        Value::Number(value) => value.as_f64().map(|number| number != 0.0),
        Value::String(value) => parse_bool(value),
        _ => None,
    }
}

fn parse_struct(value: &Value) -> Option<HashMap<String, Value>> {
    match value {
        Value::Object(object) => Some(object.iter().map(|(k, v)| (k.clone(), v.clone())).collect()),
        Value::String(text) => serde_json::from_str::<HashMap<String, Value>>(text).ok(),
        _ => None,
    }
}

fn parse_rest_struct_property(property: &RawProperty) -> Option<HashMap<String, Value>> {
    match &property.value {
        Value::Object(_) => parse_struct(&property.value),
        Value::String(_)
            if property.data_type.is_empty() || is_rest_struct_type(&property.data_type) =>
        {
            parse_struct(&property.value)
        }
        _ => None,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TslEnumValue {
    pub value: String,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TslProperty {
    /// Product-specific top-level TTLV datapoint ID, when supplied by the
    /// product TSL. Older cached definitions may omit this value.
    #[serde(
        default,
        rename = "id",
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_tsl_datapoint_id"
    )]
    pub datapoint_id: Option<u16>,
    pub code: String,
    pub name: String,
    #[serde(default = "default_tsl_data_type")]
    pub data_type: String,
    pub sub_type: String,
    pub writable: bool,
    #[serde(default)]
    pub specs: Option<Value>,
    #[serde(default)]
    pub enum_values: Vec<TslEnumValue>,
    #[serde(default)]
    pub int_spec: Option<TslIntSpec>,
}

fn default_tsl_data_type() -> String {
    // Upstream control dictionaries default an omitted `type` field to BOOL.
    "BOOL".to_owned()
}

fn tsl_data_type_label(value: &Value) -> &str {
    match value {
        Value::Object(inner) => inner
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default(),
        Value::String(label) => label,
        _ => "",
    }
}

fn deserialize_tsl_datapoint_id<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<u16>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let id = Option::<u16>::deserialize(deserializer)?;
    if id.is_some_and(|id| id > 0x1fff) {
        return Err(serde::de::Error::custom(
            "TSL control datapoint ID is out of range",
        ));
    }
    Ok(id)
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TslIntSpec {
    pub min: Option<String>,
    pub max: Option<String>,
    pub step: Option<String>,
    pub unit: Option<String>,
}

impl TslProperty {
    pub fn from_api(value: &Value) -> Option<Self> {
        let object = value.as_object()?;
        let code = object
            .get("code")
            .or_else(|| object.get("resourceCode"))?
            .as_str()?
            .to_owned();
        if code.trim().is_empty() {
            return None;
        }
        // Local TTLV tags use 13 bits for a top-level datapoint identity.
        // Reject malformed, fractional, negative, string, or out-of-range
        // metadata instead of allowing it to shadow a valid mapping.
        let datapoint_id = match object.get("id") {
            None | Some(Value::Null) => None,
            Some(Value::Number(number)) => {
                let id = number.as_u64().filter(|id| *id <= 0x1fff)?;
                Some(id as u16)
            }
            Some(_) => return None,
        };
        let data_type = object
            .get("dataType")
            .map(tsl_data_type_label)
            .unwrap_or_else(|| "BOOL")
            .to_owned();
        let sub_type = object
            .get("subType")
            .or_else(|| object.get("accessMode"))
            .and_then(Value::as_str)
            .unwrap_or("R")
            .to_owned();
        let specs = object
            .get("specs")
            .filter(|specs| !specs.is_null())
            .or_else(|| {
                object
                    .get("dataType")
                    .and_then(|data_type| data_type.get("specs"))
            })
            .cloned();
        let mut enum_values: Vec<_> = specs
            .as_ref()
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|entry| {
                let value = entry.get("value").unwrap_or(entry);
                if value.is_boolean() {
                    return None;
                }
                Some(TslEnumValue {
                    value: if data_type.eq_ignore_ascii_case("ENUM") {
                        let text = value_as_text(value)?;
                        let number = if value.is_string() {
                            parse_python_int_string(&text)
                        } else {
                            normalized_tsl_integer(&text)
                        };
                        match number {
                            Some(number) => number.to_string(),
                            None if entry.is_object() && value.is_string() => text,
                            None => return None,
                        }
                    } else {
                        value_as_text(value)?
                    },
                    name: entry
                        .get("name")
                        .and_then(value_as_text)
                        .unwrap_or_default(),
                })
            })
            .collect();
        if data_type.eq_ignore_ascii_case("ENUM") {
            if let Some(options) = specs
                .as_ref()
                .and_then(Value::as_object)
                .filter(|options| !options.contains_key("min") && !options.contains_key("max"))
            {
                enum_values.extend(options.iter().filter_map(|(value, label)| {
                    let value = parse_python_int_string(value)?.to_string();
                    let name = label
                        .get("name")
                        .and_then(value_as_text)
                        .or_else(|| label.as_str().map(str::to_owned))
                        .unwrap_or_default();
                    Some(TslEnumValue { value, name })
                }));
            }
        }
        let int_spec = specs
            .as_ref()
            .and_then(Value::as_object)
            .or_else(|| {
                let entries = specs.as_ref()?.as_array()?;
                if let [entry] = entries.as_slice() {
                    entry.as_object()
                } else {
                    None
                }
            })
            .map(|spec| TslIntSpec {
                min: spec.get("min").and_then(value_as_text),
                max: spec.get("max").and_then(value_as_text),
                step: spec.get("step").and_then(value_as_text),
                unit: spec.get("unit").and_then(value_as_text),
            })
            .filter(|spec| {
                spec.min.is_some()
                    || spec.max.is_some()
                    || spec.step.is_some()
                    || spec.unit.is_some()
            });
        Some(Self {
            datapoint_id,
            name: object
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or(&code)
                .to_owned(),
            code,
            data_type,
            // Upstream tests access case-insensitively and accepts any access
            // descriptor containing W (for example `rw` and `readwrite`).
            writable: sub_type.to_ascii_uppercase().contains('W'),
            sub_type,
            specs,
            enum_values,
            int_spec,
        })
    }

    /// Build a safe reverse map for top-level TTLV status decoding. Live TSL
    /// fetched during setup/monitoring takes precedence over a cached copy;
    /// callers pass whichever definition was selected by that policy. The
    /// first valid property wins when a malformed product repeats an ID or
    /// code, preventing arbitrary data from shadowing a valid field. Properties
    /// without IDs intentionally fall back to the static protocol table, and
    /// unknown wire IDs remain `field_<id>`. Command override maps are separate
    /// write routing configuration and do not alter this read-only map.
    pub fn datapoint_map(properties: &[Self]) -> std::collections::HashMap<u16, String> {
        let mut map = std::collections::HashMap::new();
        let mut codes = std::collections::HashSet::new();
        for property in properties {
            // Cached TSL is loaded through serde rather than `from_api`, so
            // reject malformed blank codes here as well before they can
            // shadow a static protocol name or reserve a duplicate ID.
            if property.code.trim().is_empty() {
                continue;
            }
            if let Some(id) = property.datapoint_id.filter(|id| *id <= 0x1fff) {
                if codes.contains(&property.code) || map.contains_key(&id) {
                    continue;
                }
                codes.insert(property.code.clone());
                map.insert(id, property.code.clone());
            }
        }
        map
    }
}

impl TslProperty {
    pub fn enum_map(&self) -> HashMap<&str, &str> {
        self.enum_values
            .iter()
            .map(|option| (option.value.as_str(), option.name.as_str()))
            .collect()
    }
}

pub(crate) fn normalized_tsl_integer(text: &str) -> Option<i64> {
    decimal_integer(&normalize_python_float_text(text)?, true)
}

pub(crate) fn decimal_integer(value: &str, require_exact: bool) -> Option<i64> {
    if let Ok(value) = value.parse::<i64>() {
        return Some(value);
    }
    // Use float parsing for syntax only. A float-to-int cast would saturate
    // or round some values near the signed limits before we could reject them.
    if !value.parse::<f64>().ok()?.is_finite() {
        return None;
    }
    let negative = value.starts_with('-');
    let value = value.strip_prefix(['+', '-']).unwrap_or(value);
    let (mantissa, exponent) =
        value
            .split_once(['e', 'E'])
            .map_or((value, 0), |(mantissa, exponent)| {
                let exponent = exponent.parse::<i64>().unwrap_or_else(|_| {
                    if exponent.starts_with('-') {
                        i64::MIN
                    } else {
                        i64::MAX
                    }
                });
                (mantissa, exponent)
            });
    let fraction_digits = mantissa
        .split_once('.')
        .map_or(0, |(_, fraction)| fraction.len());
    let digits: String = mantissa
        .chars()
        .filter(|character| *character != '.')
        .collect();
    let digits = digits.trim_start_matches('0');
    if digits.is_empty() {
        return Some(0);
    }
    let integer_digits = i64::try_from(digits.len())
        .ok()?
        .saturating_add(exponent.saturating_sub(i64::try_from(fraction_digits).ok()?));
    if integer_digits <= 0 {
        return (!require_exact).then_some(0);
    }
    let integer_digits = usize::try_from(integer_digits)
        .ok()
        .filter(|digits| *digits <= 19)?;
    if require_exact
        && digits
            .bytes()
            .skip(integer_digits)
            .any(|digit| digit != b'0')
    {
        return None;
    }
    let mut magnitude = 0_i128;
    for digit in digits
        .bytes()
        .chain(std::iter::repeat(b'0'))
        .take(integer_digits)
    {
        magnitude = magnitude * 10 + i128::from(digit - b'0');
    }
    i64::try_from(if negative { -magnitude } else { magnitude }).ok()
}

fn value_as_text(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => Some(text.clone()),
        Value::Number(number) => Some(number.to_string()),
        Value::Bool(boolean) => Some(boolean.to_string()),
        _ => None,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum PropertyValue {
    Bool(bool),
    Integer(i64),
    Float(String),
    Text(String),
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandResult {
    pub success: bool,
    pub ticket: Option<String>,
    pub error_message: Option<String>,
}

impl CommandResult {
    pub fn from_api(response: &Value, product_key: &str, device_key: &str) -> Self {
        for (key, success) in [("successList", true), ("failureList", false)] {
            if let Some(items) = response.get(key).and_then(Value::as_array) {
                for item in items {
                    let data = item.get("data").unwrap_or(&Value::Null);
                    if data.get("productKey").and_then(Value::as_str) != Some(product_key)
                        || data.get("deviceKey").and_then(Value::as_str) != Some(device_key)
                    {
                        continue;
                    }
                    return Self {
                        success,
                        ticket: item
                            .get("ticket")
                            .and_then(Value::as_str)
                            .map(str::to_owned),
                        error_message: item.get("msg").and_then(Value::as_str).map(str::to_owned),
                    };
                }
            }
        }
        Self {
            success: false,
            ticket: None,
            error_message: Some("Device not found in API response".to_owned()),
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{
        CommandResult, Device, DeviceProperties, RawProperty, SecretString, TslProperty,
        parse_python_int_string,
    };

    #[test]
    fn python_integer_string_parser_matches_decimal_unicode_and_separator_grammar() {
        for (input, expected) in [
            ("10", Some(10)),
            ("  -١_٠ \t", Some(-10)),
            ("+1_2_3", Some(123)),
            ("-9223372036854775808", Some(i64::MIN)),
            ("", None),
            ("1.0", None),
            ("_10", None),
            ("10_", None),
            ("1__0", None),
            ("²", None),
            ("9223372036854775808", None),
            ("ten", None),
        ] {
            assert_eq!(parse_python_int_string(input), expected, "{input:?}");
        }
    }

    #[test]
    fn device_parser_handles_online_int_and_missing_values() {
        let device: Device = serde_json::from_value(json!({
            "deviceName": "E300LFP_D469",
            "productKey": "p11u2Q",
            "deviceKey": "ACD9296AD469",
            "onlineStatus": 1
        }))
        .unwrap();
        assert!(device.online);
        assert_eq!(device.device_name, "E300LFP_D469");

        let empty: Device = serde_json::from_value(json!({})).unwrap();
        assert!(!empty.online);
        assert!(empty.product_key.is_empty());
        assert_eq!(empty.device_name, "Unknown");
    }

    #[test]
    fn raw_property_accepts_api_typo_and_preserves_unknown() {
        let value = json!({"resourceCode":"future_code","resourceValce":"abc","dataType":"STRING"});
        let raw = RawProperty::from_api(&value).unwrap();
        assert_eq!(raw.code, "future_code");
        assert_eq!(raw.value, "abc");
        let properties = DeviceProperties::from_api(&[value]);
        assert_eq!(properties.get_by_code("future_code"), Some(&json!("abc")));
    }

    #[test]
    fn device_properties_normalize_numeric_strings_by_advertised_tsl_type() {
        let properties = DeviceProperties::from_api(&[
            json!({"resourceCode":"battery_percentage","resourceValce":" 88.9 ","dataType":"INT"}),
            json!({"resourceCode":"total_input_power","resourceValce":"-12.9","dataType":"integer"}),
            json!({"resourceCode":"total_output_power","resourceValce":20.9,"dataType":"NUMBER"}),
            json!({"resourceCode":"remain_time","resourceValce":"3.8","dataType":"ENUM"}),
            json!({"resourceCode":"remain_charging_time","resourceValce":"bad","dataType":"INT64"}),
        ]);

        assert_eq!(properties.battery_percentage, Some(88));
        assert_eq!(properties.total_input_power, Some(-12));
        assert_eq!(properties.total_output_power, Some(20));
        assert_eq!(properties.remain_discharging_time, Some(3));
        assert_eq!(properties.remain_charging_time, None);
        assert_eq!(
            properties.get_by_code("battery_percentage"),
            Some(&json!(" 88.9 "))
        );

        for (data_type, expected) in [("STRING", None), ("FUTURE_TYPE", Some(91))] {
            let text_value = DeviceProperties::from_api(&[json!({
                "resourceCode":"battery_percentage",
                "resourceValce":"91.5",
                "dataType":data_type
            })]);
            assert_eq!(text_value.battery_percentage, expected, "type {data_type}");
            assert_eq!(
                text_value.get_by_code("battery_percentage"),
                Some(&json!("91.5")),
                "type {data_type}"
            );
        }

        let float_value = DeviceProperties::from_api(&[json!({
            "resourceCode":"battery_percentage",
            "resourceValce":"91.5",
            "dataType":"FLOAT"
        })]);
        assert_eq!(float_value.battery_percentage, Some(91));

        for (input, expected) in [("1_001.75", 1001), ("１２.８", 12)] {
            let parsed = DeviceProperties::from_api(&[json!({
                "resourceCode":"battery_percentage",
                "resourceValce":input,
                "dataType":"INT"
            })]);
            assert_eq!(parsed.battery_percentage, Some(expected), "{input}");
        }

        let out_of_range = DeviceProperties::from_api(&[json!({
            "resourceCode":"battery_percentage",
            "resourceValce":"2147483648.0",
            "dataType":"INT"
        })]);
        assert_eq!(out_of_range.battery_percentage, None);

        let zero_string = DeviceProperties::from_api(&[json!({
            "resourceCode":"battery_percentage",
            "resourceValce":"0",
            "dataType":"INT"
        })]);
        assert_eq!(zero_string.battery_percentage, Some(0));
        assert_eq!(
            zero_string.get_by_code("battery_percentage"),
            Some(&json!("0"))
        );

        let legacy_integer = DeviceProperties::from_api(&[json!({
            "resourceCode":"battery_percentage",
            "resourceValce":"94"
        })]);
        assert_eq!(legacy_integer.battery_percentage, Some(94));

        let untyped_decimal = DeviceProperties::from_api(&[json!({
            "resourceCode":"battery_percentage",
            "resourceValce":"91.5"
        })]);
        assert_eq!(untyped_decimal.battery_percentage, None);

        let empty_duplicate = DeviceProperties::from_api(&[
            json!({"resourceCode":"battery_percentage","resourceValce":"88.9","dataType":"INT"}),
            json!({"resourceCode":"battery_percentage","resourceValce":"","dataType":"INT"}),
        ]);
        assert_eq!(empty_duplicate.battery_percentage, Some(88));
        assert_eq!(empty_duplicate.raw.len(), 2);
        assert_eq!(empty_duplicate.raw[1].value, "");
    }

    #[test]
    fn device_properties_parse_struct_strings_and_switches() {
        let properties = DeviceProperties::from_api(&[
            json!({"resourceCode":"ac_switch_hm","resourceValce":"true","dataType":"BOOL"}),
            json!({"resourceCode":"ac_data_output_hm","resourceValce":"{\"ac_output_voltage\":\"124\"}","dataType":"STRUCT"}),
        ]);
        assert_eq!(properties.ac_switch, Some(true));
        assert_eq!(
            properties.ac_output.unwrap().get("ac_output_voltage"),
            Some(&json!("124"))
        );

        let string_typed_struct = DeviceProperties::from_api(&[json!({
            "resourceCode":"ac_data_output_hm",
            "resourceValce":"{\"ac_output_power\":91}",
            "dataType":"STRING"
        })]);
        assert_eq!(string_typed_struct.ac_output, None);
        assert_eq!(
            string_typed_struct.get_by_code("ac_data_output_hm"),
            Some(&json!("{\"ac_output_power\":91}"))
        );
    }

    #[test]
    fn rest_boolean_aliases_match_upstream_and_unknown_text_stays_unresolved() {
        for (input, expected) in [
            ("true", true),
            ("TRUE", true),
            ("1", true),
            ("On", true),
            (" yes ", true),
            ("Enabled", true),
            ("false", false),
            ("FALSE", false),
            ("0", false),
            ("Off", false),
            (" no ", false),
            ("Disabled", false),
            ("2.0", true),
            ("-1.0", true),
            ("0.9", false),
            ("0.0", false),
            ("1_0", true),
            ("١", true),
            ("١_٠", true),
        ] {
            let property = json!({
                "resourceCode": "ac_switch_hm",
                "resourceValce": input,
                "dataType": "BOOL"
            });
            let parsed = DeviceProperties::from_api(&[property]);
            assert_eq!(parsed.ac_switch, Some(expected), "input {input:?}");
            assert_eq!(parsed.get_by_code("ac_switch_hm"), Some(&json!(input)));
        }

        for input in ["enabled-ish", "unknown", "NaN", "inf", "1__0"] {
            let property = json!({
                "resourceCode": "ac_switch_hm",
                "resourceValce": input,
                "dataType": "BOOL"
            });
            let parsed = DeviceProperties::from_api(&[property]);
            assert_eq!(parsed.ac_switch, None, "input {input:?}");
            assert_eq!(parsed.get_by_code("ac_switch_hm"), Some(&json!(input)));
        }

        for (input, expected) in [
            (json!(true), true),
            (json!(false), false),
            (json!(0.9), true),
            (json!(0), false),
        ] {
            let parsed = DeviceProperties::from_api(&[json!({
                "resourceCode": "ac_switch_hm",
                "resourceValce": input.clone(),
                "dataType": "BOOL"
            })]);
            assert_eq!(parsed.ac_switch, Some(expected), "input {input:?}");
            assert_eq!(parsed.get_by_code("ac_switch_hm"), Some(&input));
        }

        let string_typed = DeviceProperties::from_api(&[json!({
            "resourceCode": "ac_switch_hm",
            "resourceValce": "0.9",
            "dataType": "STRING"
        })]);
        assert_eq!(string_typed.ac_switch, None);
        assert_eq!(
            string_typed.get_by_code("ac_switch_hm"),
            Some(&json!("0.9"))
        );
    }

    #[test]
    fn device_properties_cover_full_upstream_sensor_model() {
        let properties = DeviceProperties::from_api(&[
            json!({"resourceCode":"battery_percentage","resourceValce":"98"}),
            json!({"resourceCode":"total_input_power","resourceValce":"2"}),
            json!({"resourceCode":"total_output_power","resourceValce":"145"}),
            json!({"resourceCode":"ups_status_hm","resourceValce":"true"}),
            json!({"resourceCode":"eco_quite_mode_as","resourceValce":"false"}),
            json!({"resourceCode":"auto_light_flag_as","resourceValce":"true"}),
            json!({"resourceCode":"led_status_hm","resourceValce":"0"}),
            json!({"resourceCode":"machine_screen_light_as","resourceValce":"4"}),
            json!({"resourceCode":"noastime_io","resourceValce":"0"}),
            json!({"resourceCode":"host_packet_data_jdb","resourceValce":"{\"host_packet_temp\":\"28\"}"}),
        ]);
        assert_eq!(properties.battery_percentage, Some(98));
        assert_eq!(properties.total_input_power, Some(2));
        assert_eq!(properties.total_output_power, Some(145));
        assert_eq!(properties.ups_status, Some(true));
        assert_eq!(properties.eco_mode, Some(false));
        assert_eq!(properties.auto_dim, Some(true));
        assert_eq!(properties.led_status.as_deref(), Some("0"));
        assert_eq!(properties.screen_brightness.as_deref(), Some("4"));
        assert_eq!(properties.auto_off_time.as_deref(), Some("0"));
        assert_eq!(
            properties.battery_pack.unwrap().get("host_packet_temp"),
            Some(&json!("28"))
        );
    }

    #[test]
    fn tsl_property_handles_read_write_and_enum_specs() {
        let property = TslProperty::from_api(&json!({
            "code":"ac_charging_power_ios",
            "name":"AC charging power",
            "dataType":"ENUM",
            "subType":"RW",
            "specs":[{"value":"1","name":"25%"}]
        }))
        .unwrap();
        assert!(property.writable);
        assert_eq!(property.enum_map().get("1"), Some(&"25%"));
    }

    #[test]
    fn upstream_tsl_control_validation_preserves_enum_maps_and_wrapped_bounds() {
        let property = |kind, specs| {
            TslProperty::from_api(&json!({
                "code": "synthetic", "id": 50, "subType": "RW", "dataType": kind, "specs": specs,
            }))
            .unwrap()
        };
        let mapped = property(
            "ENUM",
            json!({"1": "Low", "3": {"name": "High"}, "ignored": 99}),
        );
        assert_eq!(mapped.enum_map().get("3"), Some(&"High"));
        assert_eq!(mapped.enum_values.len(), 2);
        let listed = property("ENUM", json!([1, {"value": " 03 ", "name": "High"}, true]));
        let textual = property("ENUM", json!([{"value": "3.0", "name": "Legacy token"}]));
        assert_eq!(textual.enum_map().get("3.0"), Some(&"Legacy token"));
        assert!(
            crate::validate_control_value(&textual, &crate::PropertyValue::Integer(3)).is_err()
        );
        let bounded = property("ENUM", json!({"min": 1, "max": 3}));
        let integer = property("INT", json!([{"min": 1, "max": 3}]));
        let wrapped = TslProperty::from_api(&json!({
            "code": "wrapped", "subType": "RW", "specs": null,
            "dataType": {"type": "LONG", "specs": {"min": " 1e0 ", "max": "3."}}
        }))
        .unwrap();
        for configured in [mapped, listed, bounded, integer, wrapped] {
            assert!(
                crate::validate_control_value(&configured, &crate::PropertyValue::Integer(3))
                    .is_ok()
            );
            assert!(
                crate::validate_control_value(&configured, &crate::PropertyValue::Integer(4))
                    .is_err()
            );
        }
        let float = property("FLOAT", json!([{"min": 0.5, "max": 1.5}]));
        assert!(
            crate::validate_control_value(&float, &crate::PropertyValue::Float("1.25".into()))
                .is_ok()
        );
        for value in ["2.0", "NaN"] {
            assert!(
                crate::validate_control_value(&float, &crate::PropertyValue::Float(value.into()))
                    .is_err()
            );
        }
        let inverted = property("INT", json!([{"min": 3, "max": 1}]));
        assert!(
            crate::validate_control_value(&inverted, &crate::PropertyValue::Integer(2)).is_err()
        );
        assert_eq!(super::normalized_tsl_integer("-0.1"), None);
        assert_eq!(
            super::normalized_tsl_integer("9223372036854775807.0"),
            Some(i64::MAX)
        );
    }

    #[test]
    fn tsl_property_defaults_only_an_omitted_data_type_to_upstream_bool() {
        let omitted = TslProperty::from_api(&json!({
            "code": "custom_switch",
            "id": 731,
            "subType": "RW"
        }))
        .unwrap();
        assert_eq!(omitted.data_type, "BOOL");

        let blank = TslProperty::from_api(&json!({
            "code": "live_blank_type",
            "id": 732,
            "dataType": "",
            "subType": "RW"
        }))
        .unwrap();
        assert_eq!(blank.data_type, "");

        let cached: TslProperty = serde_json::from_value(json!({
            "code": "legacy_custom_switch",
            "name": "Legacy custom switch",
            "sub_type": "RW",
            "writable": true
        }))
        .unwrap();
        assert_eq!(cached.data_type, "BOOL");
    }

    #[test]
    fn tsl_property_parses_numeric_specs_and_wrapped_data_types() {
        let property = TslProperty::from_api(&json!({
            "code":"ups_start_charge_value_as",
            "name":"UPS charge threshold",
            "dataType":{"type":"INT"},
            "subType":"RW",
            "specs":{"min":20,"max":100,"step":5,"unit":"%"}
        }))
        .unwrap();
        assert_eq!(property.data_type, "INT");
        assert!(property.writable);
        assert_eq!(
            property.int_spec.unwrap(),
            super::TslIntSpec {
                min: Some("20".into()),
                max: Some("100".into()),
                step: Some("5".into()),
                unit: Some("%".into()),
            }
        );
    }

    #[test]
    fn tsl_property_preserves_valid_datapoint_ids_and_rejects_malformed_metadata() {
        let property = TslProperty::from_api(&json!({
            "code": "custom_limit",
            "id": 999,
            "dataType": "INT",
            "subType": "R"
        }))
        .unwrap();
        assert_eq!(property.datapoint_id, Some(999));
        let encoded = serde_json::to_value(&property).unwrap();
        assert_eq!(encoded["id"], 999);

        for id in [
            json!(8192),
            json!(-1),
            json!(1.5),
            json!("999"),
            json!(true),
        ] {
            let mut value = json!({"code":"bad", "dataType":"INT"});
            value["id"] = id;
            assert!(TslProperty::from_api(&value).is_none());
        }
        assert!(TslProperty::from_api(&json!({"code":" ", "id":1})).is_none());
    }

    #[test]
    fn tsl_datapoint_map_keeps_first_duplicate_and_ignores_invalid_cached_ids() {
        let properties = vec![
            TslProperty {
                datapoint_id: Some(999),
                code: "  ".into(),
                name: "malformed blank code before valid row".into(),
                data_type: "INT".into(),
                sub_type: "R".into(),
                writable: false,
                specs: None,
                enum_values: vec![],
                int_spec: None,
            },
            TslProperty {
                datapoint_id: Some(999),
                code: "first".into(),
                name: "first".into(),
                data_type: "INT".into(),
                sub_type: "R".into(),
                writable: false,
                specs: None,
                enum_values: vec![],
                int_spec: None,
            },
            TslProperty {
                datapoint_id: Some(999),
                code: "shadow".into(),
                name: "shadow".into(),
                data_type: "INT".into(),
                sub_type: "R".into(),
                writable: false,
                specs: None,
                enum_values: vec![],
                int_spec: None,
            },
            TslProperty {
                datapoint_id: Some(9000),
                code: "invalid".into(),
                name: "invalid".into(),
                data_type: "INT".into(),
                sub_type: "R".into(),
                writable: false,
                specs: None,
                enum_values: vec![],
                int_spec: None,
            },
            TslProperty {
                datapoint_id: Some(1000),
                code: "first".into(),
                name: "duplicate code".into(),
                data_type: "INT".into(),
                sub_type: "R".into(),
                writable: false,
                specs: None,
                enum_values: vec![],
                int_spec: None,
            },
            TslProperty {
                datapoint_id: Some(999),
                code: "second".into(),
                name: "duplicate ID".into(),
                data_type: "INT".into(),
                sub_type: "R".into(),
                writable: false,
                specs: None,
                enum_values: vec![],
                int_spec: None,
            },
            TslProperty {
                datapoint_id: Some(1001),
                code: "second".into(),
                name: "second valid ID".into(),
                data_type: "INT".into(),
                sub_type: "R".into(),
                writable: false,
                specs: None,
                enum_values: vec![],
                int_spec: None,
            },
            TslProperty {
                datapoint_id: Some(1002),
                code: "\t".into(),
                name: "malformed blank code before later valid row".into(),
                data_type: "INT".into(),
                sub_type: "R".into(),
                writable: false,
                specs: None,
                enum_values: vec![],
                int_spec: None,
            },
            TslProperty {
                datapoint_id: Some(1002),
                code: "later_valid".into(),
                name: "later valid".into(),
                data_type: "INT".into(),
                sub_type: "R".into(),
                writable: false,
                specs: None,
                enum_values: vec![],
                int_spec: None,
            },
            TslProperty {
                datapoint_id: Some(1),
                code: "  ".into(),
                name: "malformed blank code at static battery ID".into(),
                data_type: "INT".into(),
                sub_type: "R".into(),
                writable: false,
                specs: None,
                enum_values: vec![],
                int_spec: None,
            },
        ];
        let map = TslProperty::datapoint_map(&properties);
        assert_eq!(map.get(&999).map(String::as_str), Some("first"));
        assert!(!map.contains_key(&9000));
        assert!(!map.contains_key(&1000));
        assert_eq!(map.get(&1001).map(String::as_str), Some("second"));
        assert_eq!(map.get(&1002).map(String::as_str), Some("later_valid"));
        assert!(!map.contains_key(&1));
    }

    #[test]
    fn secret_debug_output_is_redacted() {
        let secret = SecretString::new("synthetic-password");
        assert_eq!(secret.expose_secret(), "synthetic-password");
        assert!(!format!("{secret:?}").contains("synthetic-password"));
    }

    #[test]
    fn command_result_matches_device_and_success_or_failure() {
        let ok = CommandResult::from_api(
            &json!({"successList":[{"data":{"productKey":"pk","deviceKey":"dk"},"ticket":"t1"}]}),
            "pk",
            "dk",
        );
        assert!(ok.success);
        assert_eq!(ok.ticket.as_deref(), Some("t1"));
        let fail = CommandResult::from_api(
            &json!({"failureList":[{"data":{"productKey":"pk","deviceKey":"dk"},"msg":"offline"}]}),
            "pk",
            "dk",
        );
        assert!(!fail.success);
        assert_eq!(fail.error_message.as_deref(), Some("offline"));
    }
}
