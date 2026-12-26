use std::{
    env,
    ffi::OsStr,
    fmt, fs,
    path::{Path, PathBuf},
};

use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{
    Deserialize, Deserializer,
    de::{self, IgnoredAny, MapAccess, SeqAccess, Visitor},
};
use serde_json::Value;

const DEFAULT_CONFIG_PATH: &str = "tests/hardware/devices.local.json";

#[derive(Debug)]
pub struct HardwareConfig {
    devices: Vec<HardwareDevice>,
}

pub struct HardwareDevice {
    enabled: bool,
    device_key: Option<String>,
    model: Option<String>,
    auth_key_base64: Option<String>,
    lan_ip: Option<String>,
    ble_address: Option<String>,
    product_key: Option<serde_json::Value>,
    controls: Option<serde_json::Value>,
}

enum HardwareConfigDocument {
    RustWrapper(HardwareConfig),
    UpstreamList(Vec<HardwareDevice>),
}

struct RustHardwareDevice(HardwareDevice);

struct UpstreamHardwareDevice(HardwareDevice);

impl fmt::Debug for HardwareDevice {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HardwareDevice")
            .field("enabled", &self.enabled)
            .field("device_key", &self.device_key)
            .field("model", &self.model)
            .field("auth_key_base64", &"[REDACTED]")
            .field("lan_ip", &self.lan_ip)
            .field("ble_address", &self.ble_address)
            .field(
                "product_key",
                &self.product_key.as_ref().map(|_| "[REDACTED]"),
            )
            .field("controls", &self.controls.as_ref().map(|_| "[OMITTED]"))
            .finish()
    }
}

impl<'de> Deserialize<'de> for HardwareConfigDocument {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct DocumentVisitor;

        impl<'de> Visitor<'de> for DocumentVisitor {
            type Value = HardwareConfigDocument;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a Rust hardware config object or an upstream device list")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut seen = std::collections::HashSet::new();
                let mut devices = None;
                while let Some(key) = map.next_key::<String>()? {
                    reject_duplicate_key::<A::Error>(&mut seen, &key)?;
                    if key != "devices" {
                        return Err(de::Error::unknown_field(&key, &["devices"]));
                    }
                    let parsed = map.next_value::<Vec<RustHardwareDevice>>()?;
                    devices = Some(parsed.into_iter().map(|device| device.0).collect());
                }
                let devices = devices.ok_or_else(|| de::Error::missing_field("devices"))?;
                Ok(HardwareConfigDocument::RustWrapper(HardwareConfig {
                    devices,
                }))
            }

            fn visit_seq<A>(self, mut sequence: A) -> Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let mut devices = Vec::new();
                while let Some(device) = sequence.next_element::<UpstreamHardwareDevice>()? {
                    devices.push(device.0);
                }
                Ok(HardwareConfigDocument::UpstreamList(devices))
            }
        }

        deserializer.deserialize_any(DocumentVisitor)
    }
}

impl<'de> Deserialize<'de> for RustHardwareDevice {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct RustDeviceVisitor;

        impl<'de> Visitor<'de> for RustDeviceVisitor {
            type Value = RustHardwareDevice;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("an object containing a Rust hardware device config")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                const FIELDS: &[&str] = &[
                    "enabled",
                    "device_key",
                    "model",
                    "auth_key_base64",
                    "lan_ip",
                    "ble_address",
                    "product_key",
                    "controls",
                ];
                let mut seen = std::collections::HashSet::new();
                let mut enabled = false;
                let mut device_key = None;
                let mut model = None;
                let mut auth_key_base64 = None;
                let mut lan_ip = None;
                let mut ble_address = None;
                let mut product_key = None;
                let mut controls = None;

                while let Some(key) = map.next_key::<String>()? {
                    reject_duplicate_key::<A::Error>(&mut seen, &key)?;
                    match key.as_str() {
                        "enabled" => enabled = map.next_value()?,
                        "device_key" => device_key = map.next_value()?,
                        "model" => model = map.next_value()?,
                        "auth_key_base64" => auth_key_base64 = map.next_value()?,
                        "lan_ip" => lan_ip = map.next_value()?,
                        "ble_address" => ble_address = map.next_value()?,
                        "product_key" => product_key = Some(map.next_value::<Value>()?),
                        "controls" => controls = Some(map.next_value::<Value>()?),
                        _ => return Err(de::Error::unknown_field(&key, FIELDS)),
                    }
                }

                Ok(RustHardwareDevice(HardwareDevice {
                    enabled,
                    device_key,
                    model,
                    auth_key_base64,
                    lan_ip,
                    ble_address,
                    product_key,
                    controls,
                }))
            }
        }

        deserializer.deserialize_map(RustDeviceVisitor)
    }
}

impl<'de> Deserialize<'de> for UpstreamHardwareDevice {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct UpstreamDeviceVisitor;

        impl<'de> Visitor<'de> for UpstreamDeviceVisitor {
            type Value = UpstreamHardwareDevice;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("an upstream hardware device object")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut seen = std::collections::HashSet::new();
                let mut device_key = None;
                let mut auth_key = None;
                let mut lan_ip = None;
                let mut model = None;
                let mut product_key = None;
                let mut controls = None;

                while let Some(key) = map.next_key::<String>()? {
                    reject_duplicate_key::<A::Error>(&mut seen, &key)?;
                    match key.as_str() {
                        "device_key" => device_key = Some(map.next_value::<String>()?),
                        "auth_key" => auth_key = Some(map.next_value::<String>()?),
                        "lan_ip" => lan_ip = Some(map.next_value::<String>()?),
                        "model" => model = map.next_value::<Option<String>>()?,
                        "product_key" => product_key = Some(map.next_value::<Value>()?),
                        "controls" => controls = Some(map.next_value::<Value>()?),
                        _ => {
                            let _ = map.next_value::<IgnoredAny>()?;
                        }
                    }
                }

                let device_key =
                    device_key.ok_or_else(|| de::Error::missing_field("device_key"))?;
                let auth_key = auth_key.ok_or_else(|| de::Error::missing_field("auth_key"))?;
                let lan_ip = lan_ip.ok_or_else(|| de::Error::missing_field("lan_ip"))?;
                Ok(UpstreamHardwareDevice(HardwareDevice {
                    enabled: true,
                    device_key: Some(device_key),
                    model,
                    auth_key_base64: Some(auth_key),
                    lan_ip: Some(lan_ip),
                    ble_address: None,
                    product_key,
                    controls,
                }))
            }
        }

        deserializer.deserialize_map(UpstreamDeviceVisitor)
    }
}

fn reject_duplicate_key<E>(seen: &mut std::collections::HashSet<String>, key: &str) -> Result<(), E>
where
    E: de::Error,
{
    if seen.insert(key.to_owned()) {
        Ok(())
    } else {
        Err(E::custom("duplicate hardware config field"))
    }
}

impl HardwareConfig {
    pub fn from_json(json: &str) -> Result<Self, &'static str> {
        let document = serde_json::from_str::<HardwareConfigDocument>(json)
            .map_err(|_| "invalid hardware test configuration")?;
        let mut config = match document {
            HardwareConfigDocument::RustWrapper(config) => config,
            HardwareConfigDocument::UpstreamList(devices) => Self { devices },
        };
        config.validate()?;
        Ok(config)
    }

    pub fn load() -> Result<Self, String> {
        let inline = env::var_os("PECRON_HARDWARE_JSON")
            .map(|value| {
                value
                    .into_string()
                    .map_err(|_| "PECRON_HARDWARE_JSON must be valid UTF-8".to_owned())
            })
            .transpose()?;
        let path = env::var_os("PECRON_HARDWARE_CONFIG");
        Self::load_from_sources(
            inline.as_deref(),
            path.as_deref(),
            Some(Path::new(DEFAULT_CONFIG_PATH)),
            home_directory().as_deref(),
        )
    }

    pub(super) fn load_from_sources(
        inline_json: Option<&str>,
        config_override: Option<&OsStr>,
        default_path: Option<&Path>,
        home_dir: Option<&Path>,
    ) -> Result<Self, String> {
        if let Some(json) = inline_json.filter(|json| !json.is_empty()) {
            return Self::from_json(json).map_err(str::to_owned);
        }

        let path = match config_override {
            Some(path) if path.is_empty() => {
                return Err("PECRON_HARDWARE_CONFIG must not be empty".to_owned());
            }
            Some(path) => expand_home(Path::new(path), home_dir),
            None => default_path
                .map(Path::to_path_buf)
                .ok_or_else(|| {
                    "hardware test configuration not provided; set PECRON_HARDWARE_CONFIG or PECRON_HARDWARE_JSON".to_owned()
                })?,
        };
        let contents = fs::read_to_string(&path).map_err(|_| {
            format!(
                "could not read hardware test config at {}; copy tests/hardware/hardware-devices.example.json to the local config path and fill it in",
                path.display()
            )
        })?;
        Self::from_json(&contents).map_err(str::to_owned)
    }

    pub fn enabled_devices(&self) -> impl Iterator<Item = &HardwareDevice> {
        self.devices.iter().filter(|device| device.enabled)
    }

    #[allow(dead_code)] // Used by the standalone validator binary, not by physical smoke targets.
    pub(super) fn configured_secret_strings(&self) -> Vec<String> {
        let mut secrets = Vec::new();
        for device in &self.devices {
            if let Some(auth_key) = device.auth_key_base64.as_deref() {
                push_secret_variants(auth_key, &mut secrets);
            }
            if let Some(product_key) = &device.product_key {
                collect_secret_string_values(product_key, &mut secrets);
            }
        }
        secrets.sort_by_key(|secret| std::cmp::Reverse(secret.len()));
        secrets.dedup();
        secrets
    }

    fn validate(&mut self) -> Result<(), &'static str> {
        let mut enabled_keys = std::collections::HashSet::new();
        let mut enabled_count = 0;
        for device in &mut self.devices {
            if !device.enabled {
                continue;
            }
            enabled_count += 1;
            trim_optional(&mut device.device_key);
            trim_optional(&mut device.model);
            trim_optional(&mut device.auth_key_base64);
            trim_optional(&mut device.lan_ip);
            trim_optional(&mut device.ble_address);
            let device_key = nonempty(device.device_key.as_deref())
                .ok_or("enabled device requires a non-empty device_key")?;
            if !enabled_keys.insert(device_key.to_ascii_lowercase()) {
                return Err("enabled device_key values must be unique");
            }
            nonempty(device.model.as_deref()).ok_or("enabled device requires a non-empty model")?;
            let auth_key = nonempty(device.auth_key_base64.as_deref())
                .ok_or("enabled device requires auth_key_base64")?;
            let decoded = STANDARD
                .decode(auth_key)
                .map_err(|_| "auth_key_base64 must be valid Base64")?;
            if decoded.len() != 16 {
                return Err("auth_key_base64 must decode to exactly 16 bytes");
            }

            if let Some(lan_ip) = nonempty(device.lan_ip.as_deref()) {
                let address = lan_ip
                    .parse::<std::net::IpAddr>()
                    .map_err(|_| "lan_ip must be an IP address")?;
                if !is_local_unicast_address(address) {
                    return Err("lan_ip must be a private or link-local unicast address");
                }
            }
            if let Some(ble_address) = nonempty(device.ble_address.as_deref()) {
                if !valid_ble_address(ble_address) {
                    return Err(
                        "ble_address must contain six hexadecimal bytes separated by colons",
                    );
                }
            }
            if nonempty(device.lan_ip.as_deref()).is_none()
                && nonempty(device.ble_address.as_deref()).is_none()
            {
                return Err("enabled device requires lan_ip or ble_address");
            }
        }
        if enabled_count == 0 {
            return Err("enable at least one configured hardware device before connecting");
        }
        Ok(())
    }
}

#[allow(dead_code)] // Used by the standalone validator binary, not by physical smoke targets.
fn push_secret_variants(value: &str, secrets: &mut Vec<String>) {
    if !value.is_empty() {
        secrets.push(value.to_owned());
    }
    let trimmed = value.trim();
    if !trimmed.is_empty() && trimmed != value {
        secrets.push(trimmed.to_owned());
    }
}

#[allow(dead_code)] // Used by the standalone validator binary, not by physical smoke targets.
fn collect_secret_string_values(value: &Value, secrets: &mut Vec<String>) {
    match value {
        Value::String(value) => push_secret_variants(value, secrets),
        Value::Array(values) => {
            for value in values {
                collect_secret_string_values(value, secrets);
            }
        }
        Value::Object(fields) => {
            for value in fields.values() {
                collect_secret_string_values(value, secrets);
            }
        }
        _ => {}
    }
}

impl HardwareDevice {
    pub fn model(&self) -> &str {
        self.model.as_deref().expect("validated hardware device")
    }

    pub fn auth_key_base64(&self) -> &str {
        self.auth_key_base64
            .as_deref()
            .expect("validated hardware device")
    }

    pub fn device_key(&self) -> &str {
        self.device_key
            .as_deref()
            .expect("validated hardware device")
    }

    pub fn lan_ip(&self) -> Option<&str> {
        self.lan_ip
            .as_deref()
            .filter(|value| !value.trim().is_empty())
    }

    pub fn ble_address(&self) -> Option<&str> {
        self.ble_address
            .as_deref()
            .filter(|value| !value.trim().is_empty())
    }

    #[allow(dead_code)] // Retained for upstream schema parity; not consumed by status smoke tests.
    pub fn product_key(&self) -> Option<&serde_json::Value> {
        self.product_key.as_ref()
    }

    #[allow(dead_code)] // Retained for upstream schema parity; not consumed by status smoke tests.
    pub fn controls(&self) -> Option<&serde_json::Value> {
        self.controls.as_ref()
    }
}

fn nonempty(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|value| !value.is_empty())
}

fn trim_optional(value: &mut Option<String>) {
    if let Some(value) = value {
        *value = value.trim().to_owned();
    }
}

fn home_directory() -> Option<PathBuf> {
    environment_home_directory().or_else(current_user_home_from_passwd)
}

#[cfg(unix)]
fn current_user_home_from_passwd() -> Option<PathBuf> {
    let uid = unsafe { libc::getuid() };
    let passwd = fs::read_to_string("/etc/passwd").ok()?;
    passwd.lines().find_map(|entry| {
        let fields = entry.split(':').collect::<Vec<_>>();
        (fields.get(2)?.parse::<libc::uid_t>().ok()? == uid)
            .then(|| {
                fields
                    .get(5)
                    .filter(|home| !home.is_empty())
                    .map(PathBuf::from)
            })
            .flatten()
    })
}

#[cfg(not(unix))]
fn current_user_home_from_passwd() -> Option<PathBuf> {
    let username = env::var("USER").or_else(|_| env::var("USERNAME")).ok()?;
    passwd_home_for_username(&username)
}

fn environment_home_directory() -> Option<PathBuf> {
    env::var_os("HOME")
        .filter(|path| !path.is_empty())
        .or_else(|| env::var_os("USERPROFILE"))
        .filter(|path| !path.is_empty())
        .map(PathBuf::from)
}

pub(super) fn expand_home(path: &Path, home_dir: Option<&Path>) -> PathBuf {
    let Some(path_text) = path.to_str() else {
        return path.to_path_buf();
    };
    let home = home_dir.map(Path::to_path_buf).or_else(home_directory);
    if path_text == "~" {
        return home.unwrap_or_else(|| path.to_path_buf());
    }
    if let Some(rest) = path_text
        .strip_prefix("~/")
        .or_else(|| path_text.strip_prefix("~\\"))
    {
        if let Some(home) = home {
            return home.join(rest.trim_start_matches(['/', '\\']));
        }
    }
    if let Some(user_path) = path_text.strip_prefix('~') {
        let split = user_path.find(['/', '\\']);
        let (username, suffix) = match split {
            Some(index) => (&user_path[..index], &user_path[index..]),
            None => (user_path, ""),
        };
        if let Some(user_home) = home_for_username(username) {
            return user_home.join(suffix.trim_start_matches(['/', '\\']));
        }
    }
    path.to_path_buf()
}

fn home_for_username(username: &str) -> Option<PathBuf> {
    if username.is_empty() {
        return None;
    }
    if env::var("USER").ok().as_deref() == Some(username)
        || env::var("USERNAME").ok().as_deref() == Some(username)
    {
        if let Some(home) = environment_home_directory() {
            return Some(home);
        }
    }
    passwd_home_for_username(username)
}

fn passwd_home_for_username(username: &str) -> Option<PathBuf> {
    #[cfg(unix)]
    {
        if username.is_empty() {
            return None;
        }
        let passwd = fs::read_to_string("/etc/passwd").ok()?;
        for entry in passwd.lines() {
            let mut fields = entry.split(':');
            if fields.next() == Some(username) {
                return fields
                    .nth(4)
                    .filter(|home| !home.is_empty())
                    .map(PathBuf::from);
            }
        }
    }
    #[cfg(not(unix))]
    let _ = username;
    None
}

fn is_local_unicast_address(address: std::net::IpAddr) -> bool {
    match address {
        std::net::IpAddr::V4(address) => {
            let octets = address.octets();
            !address.is_unspecified()
                && !address.is_loopback()
                && !address.is_multicast()
                && !address.is_broadcast()
                && (address.is_private() || (octets[0] == 169 && octets[1] == 254))
        }
        std::net::IpAddr::V6(address) => {
            let octets = address.octets();
            let unique_local = octets[0] & 0xfe == 0xfc;
            let link_local = octets[0] == 0xfe && octets[1] & 0xc0 == 0x80;
            !address.is_unspecified() && !address.is_loopback() && (unique_local || link_local)
        }
    }
}

fn valid_ble_address(value: &str) -> bool {
    let bytes = value.split(':').collect::<Vec<_>>();
    bytes.len() == 6
        && bytes
            .iter()
            .all(|byte| byte.len() == 2 && byte.bytes().all(|digit| digit.is_ascii_hexdigit()))
}
