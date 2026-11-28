//! Durable snapshots for opt-in AC/DC restoration after low-battery shutdown.
//!
//! The JSON format matches `pecron-monitor/output_state.py`. Snapshot writes
//! use a private same-directory temporary file, fsync, then atomic rename.

use std::{
    collections::BTreeMap,
    env, fs,
    io::Write,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{PecronError, Result};

const STATE_ENV: &str = "PECRON_STATE_PATH";
const STATE_FILE: &str = ".pecron-monitor-state.json";
static TEMP_ID: AtomicU64 = AtomicU64::new(0);

/// The AC/DC state and low-battery readings observed at an offline transition.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OutputSnapshot {
    pub ac_on: bool,
    pub dc_on: bool,
    pub soc_at_offline: Option<i64>,
    #[serde(default)]
    pub voltage_at_offline: Option<f64>,
    /// UTC timestamp using the upstream ISO-8601 JSON representation.
    pub snapshotted_at: String,
}

impl OutputSnapshot {
    pub fn now(
        ac_on: bool,
        dc_on: bool,
        soc_at_offline: Option<i64>,
        voltage_at_offline: Option<f64>,
    ) -> Self {
        Self::at(
            ac_on,
            dc_on,
            soc_at_offline,
            voltage_at_offline,
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs() as i64,
        )
    }

    pub fn at(
        ac_on: bool,
        dc_on: bool,
        soc_at_offline: Option<i64>,
        voltage_at_offline: Option<f64>,
        unix_seconds: i64,
    ) -> Self {
        Self {
            ac_on,
            dc_on,
            soc_at_offline,
            voltage_at_offline,
            snapshotted_at: utc_timestamp(unix_seconds.max(0) as u64),
        }
    }

    /// Age in seconds. Malformed timestamps return infinity; future timestamps
    /// return a negative age as Python's datetime subtraction does.
    pub fn age_seconds(&self, now_unix_seconds: i64) -> f64 {
        parse_utc_timestamp(&self.snapshotted_at)
            .map(|taken| (now_unix_seconds - taken) as f64)
            .unwrap_or(f64::INFINITY)
    }
}

/// Snapshot file manager with environment, explicit path, then home precedence.
#[derive(Debug, Clone)]
pub struct OutputStateStore {
    path: PathBuf,
}

impl OutputStateStore {
    pub fn new(configured_path: Option<&Path>) -> Result<Self> {
        let override_path = env::var_os(STATE_ENV)
            .filter(|value| !value.is_empty())
            .map(PathBuf::from);
        let selected = override_path
            .or_else(|| configured_path.map(Path::to_path_buf))
            .or_else(|| home_dir().map(|home| home.join(STATE_FILE)))
            .ok_or_else(|| {
                PecronError::InvalidInput("cannot locate a home directory for output state".into())
            })?;
        let path = expand_home(selected)?;
        if path.as_os_str().is_empty() {
            return Err(PecronError::InvalidInput(
                "output state path cannot be empty".into(),
            ));
        }
        Ok(Self { path })
    }

    pub fn at_path(path: impl Into<PathBuf>) -> Result<Self> {
        let path = path.into();
        if path.as_os_str().is_empty() {
            return Err(PecronError::InvalidInput(
                "output state path cannot be empty".into(),
            ));
        }
        Ok(Self { path })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Read all valid entries. Missing, corrupt, and malformed files are empty.
    pub fn load_all(&self) -> BTreeMap<String, OutputSnapshot> {
        let Ok(bytes) = fs::read(&self.path) else {
            return BTreeMap::new();
        };
        let Ok(payload) = serde_json::from_slice::<Value>(&bytes) else {
            return BTreeMap::new();
        };
        let Some(snapshots) = payload.get("snapshots").and_then(Value::as_object) else {
            return BTreeMap::new();
        };
        snapshots
            .iter()
            .filter_map(|(key, raw)| {
                let object = raw.as_object()?;
                if !object.get("ac_on").is_some_and(Value::is_boolean)
                    || !object.get("dc_on").is_some_and(Value::is_boolean)
                    || !object.get("snapshotted_at").is_some_and(Value::is_string)
                {
                    return None;
                }
                serde_json::from_value::<OutputSnapshot>(raw.clone())
                    .ok()
                    .map(|snapshot| (key.clone(), snapshot))
            })
            .collect()
    }

    pub fn get(&self, device_key: &str) -> Option<OutputSnapshot> {
        self.load_all().remove(device_key)
    }

    pub fn save(&self, device_key: &str, snapshot: OutputSnapshot) -> Result<()> {
        let mut snapshots = self.load_all();
        snapshots.insert(device_key.to_owned(), snapshot);
        self.save_all(&snapshots)
    }

    pub fn clear(&self, device_key: &str) -> Result<bool> {
        let mut snapshots = self.load_all();
        if snapshots.remove(device_key).is_none() {
            return Ok(false);
        }
        self.save_all(&snapshots)?;
        Ok(true)
    }

    fn save_all(&self, snapshots: &BTreeMap<String, OutputSnapshot>) -> Result<()> {
        let parent = self
            .path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        fs::create_dir_all(parent).map_err(|error| {
            PecronError::InvalidInput(format!("output-state directory cannot be created: {error}"))
        })?;
        let payload = json!({"snapshots": snapshots});
        let id = TEMP_ID.fetch_add(1, Ordering::Relaxed);
        let name = self.path.file_name().unwrap_or_default().to_string_lossy();
        let temporary =
            self.path
                .with_file_name(format!(".{name}.{}.{}.tmp", std::process::id(), id));
        let result = (|| {
            let mut options = fs::OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let mut file = options.open(&temporary).map_err(|error| {
                PecronError::InvalidInput(format!("output-state file cannot be created: {error}"))
            })?;
            file.write_all(&serde_json::to_vec_pretty(&payload)?)
                .map_err(|error| {
                    PecronError::InvalidInput(format!(
                        "output-state file cannot be written: {error}"
                    ))
                })?;
            file.sync_all().map_err(|error| {
                PecronError::InvalidInput(format!("output-state file cannot be synced: {error}"))
            })?;
            drop(file);
            fs::rename(&temporary, &self.path).map_err(|error| {
                PecronError::InvalidInput(format!("output-state file cannot be replaced: {error}"))
            })?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&self.path, fs::Permissions::from_mode(0o600)).map_err(
                    |error| {
                        PecronError::InvalidInput(format!(
                            "output-state permissions cannot be restricted: {error}"
                        ))
                    },
                )?;
            }
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(&temporary);
        }
        result
    }
}

/// Format UTC epoch seconds like Python's `datetime.isoformat()`.
pub(crate) fn utc_timestamp(unix_seconds: u64) -> String {
    let days = (unix_seconds / 86_400) as i64;
    let seconds = unix_seconds % 86_400;
    let (year, month, day) = civil_from_days(days);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}+00:00",
        seconds / 3600,
        (seconds % 3600) / 60,
        seconds % 60
    )
}

fn parse_utc_timestamp(value: &str) -> Option<i64> {
    if value.len() < 19 {
        return None;
    }
    let year: i64 = value.get(0..4)?.parse().ok()?;
    let month: u32 = value.get(5..7)?.parse().ok()?;
    let day: u32 = value.get(8..10)?.parse().ok()?;
    let hour: i64 = value.get(11..13)?.parse().ok()?;
    let minute: i64 = value.get(14..16)?.parse().ok()?;
    let second: i64 = value.get(17..19)?.parse().ok()?;
    if value.as_bytes().get(4) != Some(&b'-')
        || value.as_bytes().get(7) != Some(&b'-')
        || !matches!(value.as_bytes().get(10), Some(b'T' | b't' | b' '))
        || value.as_bytes().get(13) != Some(&b':')
        || value.as_bytes().get(16) != Some(&b':')
        || month == 0
        || month > 12
        || day == 0
        || day > days_in_month(year, month)
        || hour > 23
        || minute > 59
        || second > 60
    {
        return None;
    }
    let zone_start = value
        .char_indices()
        .find(|(index, ch)| *index >= 19 && matches!(ch, '+' | '-' | 'Z' | 'z'))
        .map(|(index, _)| index)?;
    let offset_seconds = match &value[zone_start..] {
        "Z" | "z" | "+00:00" | "-00:00" => 0,
        zone if zone.starts_with('+') || zone.starts_with('-') => {
            let sign = if zone.starts_with('-') { -1 } else { 1 };
            let hours: i64 = zone.get(1..3)?.parse().ok()?;
            let minutes: i64 = zone.get(4..6)?.parse().ok()?;
            if zone.as_bytes().get(3) != Some(&b':') || hours > 23 || minutes > 59 {
                return None;
            }
            sign * (hours * 3600 + minutes * 60)
        }
        _ => return None,
    };
    let days = days_from_civil(year, month, day);
    Some(days * 86_400 + hour * 3600 + minute * 60 + second - offset_seconds)
}

fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = year - i64::from(month <= 2);
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let year_of_era = y - era * 400;
    let month = month as i64;
    let day_of_year = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + day as i64 - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let day_of_era = z - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let mut year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_prime + 2) / 5 + 1;
    let month = month_prime + if month_prime < 10 { 3 } else { -9 };
    year += i64::from(month <= 2);
    (year, month as u32, day as u32)
}

fn home_dir() -> Option<PathBuf> {
    env::var_os("HOME")
        .or_else(|| env::var_os("USERPROFILE"))
        .map(PathBuf::from)
}
fn expand_home(path: PathBuf) -> Result<PathBuf> {
    let text = path.to_string_lossy();
    if text == "~" || text.starts_with("~/") || text.starts_with("~\\") {
        let home = home_dir().ok_or_else(|| {
            PecronError::InvalidInput("cannot expand home in output-state path".into())
        })?;
        return if text == "~" {
            Ok(home)
        } else {
            Ok(home.join(text[2..].replace('\\', std::path::MAIN_SEPARATOR_STR)))
        };
    }
    Ok(path)
}
