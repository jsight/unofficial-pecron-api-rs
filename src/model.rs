//! Shared typed models used by cloud and local transports.

use std::{collections::HashMap, fmt};

use serde::{Deserialize, Serialize};
use serde_json::Value;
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
        let data_type = object
            .get("dataType")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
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
            let text = match &property.value {
                Value::String(value) => value.clone(),
                Value::Null => String::new(),
                value => value.to_string(),
            };
            match property.code.as_str() {
                "battery_percentage" => result.battery_percentage = text.parse().ok(),
                "total_input_power" => result.total_input_power = text.parse().ok(),
                "total_output_power" => result.total_output_power = text.parse().ok(),
                "ac_switch_hm" => result.ac_switch = parse_bool(&text),
                "dc_switch_hm" => result.dc_switch = parse_bool(&text),
                "ups_status_hm" => result.ups_status = parse_bool(&text),
                "eco_quite_mode_as" | "eco_onoff_us" => result.eco_mode = parse_bool(&text),
                "auto_light_flag_as" => result.auto_dim = parse_bool(&text),
                "led_status_hm" => result.led_status = Some(text),
                "machine_screen_light_as" => result.screen_brightness = Some(text),
                "noastime_io" => result.auto_off_time = Some(text),
                "remain_charging_time" => result.remain_charging_time = text.parse().ok(),
                "remain_time" => result.remain_discharging_time = text.parse().ok(),
                "ac_charging_power_ios" => result.ac_charge_speed = Some(text),
                "device_status_hm" => result.device_status = Some(text),
                "ac_data_output_hm" => result.ac_output = parse_struct(&property.value),
                "dc_data_output_hm" => result.dc_output = parse_struct(&property.value),
                "ac_data_input_hm" => result.ac_input = parse_struct(&property.value),
                "dc_data_input_hm" => result.dc_input = parse_struct(&property.value),
                "host_packet_data_jdb" => result.battery_pack = parse_struct(&property.value),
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

fn parse_bool(value: &str) -> Option<bool> {
    match value.to_ascii_lowercase().as_str() {
        "true" | "1" => Some(true),
        "false" | "0" => Some(false),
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TslEnumValue {
    pub value: String,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TslProperty {
    pub code: String,
    pub name: String,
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
        let data_type = object
            .get("dataType")
            .map(|value| match value {
                Value::Object(inner) => inner
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or_default(),
                Value::String(text) => text.as_str(),
                _ => "",
            })
            .unwrap_or_default()
            .to_owned();
        let sub_type = object
            .get("subType")
            .or_else(|| object.get("accessMode"))
            .and_then(Value::as_str)
            .unwrap_or("R")
            .to_owned();
        let specs = object.get("specs").cloned();
        let enum_values = specs
            .as_ref()
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|entry| {
                Some(TslEnumValue {
                    value: value_as_text(entry.get("value")?)?,
                    name: entry
                        .get("name")
                        .and_then(value_as_text)
                        .unwrap_or_default(),
                })
            })
            .collect();
        let int_spec = specs
            .as_ref()
            .and_then(Value::as_object)
            .map(|spec| TslIntSpec {
                min: spec.get("min").and_then(value_as_text),
                max: spec.get("max").and_then(value_as_text),
                step: spec.get("step").and_then(value_as_text),
                unit: spec.get("unit").and_then(value_as_text),
            });
        Some(Self {
            name: object
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or(&code)
                .to_owned(),
            code,
            data_type,
            writable: matches!(sub_type.as_str(), "RW" | "W"),
            sub_type,
            specs,
            enum_values,
            int_spec,
        })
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

    use super::{CommandResult, Device, DeviceProperties, RawProperty, SecretString, TslProperty};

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
