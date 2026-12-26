//! Durable snapshots for opt-in AC/DC restoration after low-battery shutdown.
//!
//! The JSON format matches `pecron-monitor/output_state.py`. Snapshot writes
//! use a private same-directory temporary file, fsync, then atomic rename.

use std::{
    collections::{BTreeMap, HashMap},
    env,
    ffi::OsString,
    fs,
    io::{ErrorKind, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, OnceLock, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{PecronError, Result};

const STATE_ENV: &str = "PECRON_STATE_PATH";
const STATE_FILE: &str = ".pecron-monitor-state.json";
static TEMP_ID: AtomicU64 = AtomicU64::new(0);
pub(crate) const MICROSECONDS_PER_SECOND: i128 = 1_000_000;
type SnapshotDirectoryLocks = Mutex<HashMap<PathBuf, Weak<Mutex<()>>>>;
static SNAPSHOT_DIRECTORY_LOCKS: OnceLock<SnapshotDirectoryLocks> = OnceLock::new();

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
        Self::at_time(
            ac_on,
            dc_on,
            soc_at_offline,
            voltage_at_offline,
            SystemTime::now(),
        )
    }

    pub fn at(
        ac_on: bool,
        dc_on: bool,
        soc_at_offline: Option<i64>,
        voltage_at_offline: Option<f64>,
        unix_seconds: i64,
    ) -> Self {
        Self::at_unix_microseconds(
            ac_on,
            dc_on,
            soc_at_offline,
            voltage_at_offline,
            i128::from(unix_seconds) * MICROSECONDS_PER_SECOND,
        )
    }

    /// Construct a snapshot with the upstream ISO-8601 microsecond precision.
    /// Times before the Unix epoch use the same epoch floor as [`Self::at`].
    pub fn at_time(
        ac_on: bool,
        dc_on: bool,
        soc_at_offline: Option<i64>,
        voltage_at_offline: Option<f64>,
        time: SystemTime,
    ) -> Self {
        Self::at_unix_microseconds(
            ac_on,
            dc_on,
            soc_at_offline,
            voltage_at_offline,
            unix_microseconds(time),
        )
    }

    pub(crate) fn at_unix_microseconds(
        ac_on: bool,
        dc_on: bool,
        soc_at_offline: Option<i64>,
        voltage_at_offline: Option<f64>,
        unix_microseconds: i128,
    ) -> Self {
        let timestamp = unix_microseconds.max(0);
        let seconds = u64::try_from(timestamp / MICROSECONDS_PER_SECOND).unwrap_or(u64::MAX);
        let fraction = timestamp % MICROSECONDS_PER_SECOND;
        Self {
            ac_on,
            dc_on,
            soc_at_offline,
            voltage_at_offline,
            snapshotted_at: format_utc_timestamp(seconds, fraction),
        }
    }

    /// Age in seconds. Malformed timestamps return infinity; future timestamps
    /// return a negative age as Python's datetime subtraction does.
    pub fn age_seconds(&self, now_unix_seconds: i64) -> f64 {
        self.age_microseconds(i128::from(now_unix_seconds) * MICROSECONDS_PER_SECOND)
            .map_or(f64::INFINITY, microseconds_as_seconds)
    }

    /// Fractional age relative to a wall-clock reading, with the same
    /// malformed and future timestamp semantics as [`Self::age_seconds`].
    pub fn age_seconds_at(&self, now: SystemTime) -> f64 {
        self.age_microseconds(unix_microseconds(now))
            .map_or(f64::INFINITY, microseconds_as_seconds)
    }

    pub(crate) fn age_microseconds(&self, now_unix_microseconds: i128) -> Option<i128> {
        let taken = i128::from(parse_utc_timestamp(&self.snapshotted_at)?);
        Some(now_unix_microseconds - taken)
    }
}

pub(crate) fn unix_microseconds(time: SystemTime) -> i128 {
    match time.duration_since(UNIX_EPOCH) {
        Ok(elapsed) => elapsed.as_micros() as i128,
        Err(before_epoch) => -(before_epoch.duration().as_micros() as i128),
    }
}

pub(crate) fn microseconds_as_seconds(microseconds: i128) -> f64 {
    microseconds as f64 / MICROSECONDS_PER_SECOND as f64
}

/// Snapshot file manager with environment, explicit path, then home precedence.
#[derive(Debug, Clone)]
pub struct OutputStateStore {
    path: PathBuf,
}

impl OutputStateStore {
    pub fn new(configured_path: Option<&Path>) -> Result<Self> {
        Self::at_path(resolve_state_path(
            env::var_os(STATE_ENV),
            configured_path,
            crate::rules::home_dir,
        )?)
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
        match self.read_all_checked() {
            Ok((snapshots, malformed)) => {
                warn_malformed_snapshots(malformed);
                snapshots
            }
            Err(error) => {
                crate::diagnostics::warn_state_read(
                    module_path!(),
                    format_args!("Output snapshots could not be loaded: {error}"),
                );
                BTreeMap::new()
            }
        }
    }

    fn read_all_checked(&self) -> Result<(BTreeMap<String, OutputSnapshot>, usize)> {
        let bytes = match fs::read(&self.path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == ErrorKind::NotFound => {
                // Reading a dangling symlink also returns NotFound. Preserve
                // an existing entry whose contents we could not read.
                match fs::symlink_metadata(&self.path) {
                    Err(metadata) if metadata.kind() == ErrorKind::NotFound => {
                        return Ok((BTreeMap::new(), 0));
                    }
                    _ => {
                        return Err(PecronError::InvalidInput(
                            "existing output state could not be read".into(),
                        ));
                    }
                }
            }
            Err(error) => {
                return Err(PecronError::InvalidInput(format!(
                    "output state could not be read ({:?})",
                    error.kind()
                )));
            }
        };
        let payload: Value = serde_json::from_slice(&bytes).map_err(|_| {
            PecronError::InvalidInput("existing output state contains invalid JSON".into())
        })?;
        let snapshots = payload
            .get("snapshots")
            .and_then(Value::as_object)
            .ok_or_else(|| {
                PecronError::InvalidInput(
                    "existing output state has no valid snapshots object".into(),
                )
            })?;
        let valid: BTreeMap<_, _> = snapshots
            .iter()
            .filter_map(|(key, raw)| {
                let object = raw.as_object()?;
                if !object.get("ac_on").is_some_and(Value::is_boolean)
                    || !object.get("dc_on").is_some_and(Value::is_boolean)
                    || !object.contains_key("soc_at_offline")
                    || !object.get("snapshotted_at").is_some_and(Value::is_string)
                {
                    return None;
                }
                serde_json::from_value::<OutputSnapshot>(raw.clone())
                    .ok()
                    .map(|snapshot| (key.clone(), snapshot))
            })
            .collect();
        let malformed = snapshots.len() - valid.len();
        Ok((valid, malformed))
    }

    pub fn get(&self, device_key: &str) -> Option<OutputSnapshot> {
        self.load_all().remove(device_key)
    }

    pub fn save(&self, device_key: &str, snapshot: OutputSnapshot) -> Result<()> {
        let parent = self.parent();
        fs::create_dir_all(parent).map_err(|error| {
            PecronError::InvalidInput(format!("output-state directory cannot be created: {error}"))
        })?;
        let lock = self.mutation_lock()?.ok_or_else(|| {
            PecronError::InvalidInput("output-state directory vanished before writing".into())
        })?;
        let transaction = lock.lock().map_err(|_| snapshot_lock_error())?;
        let (mut snapshots, malformed) = self.read_all_checked()?;
        snapshots.insert(device_key.to_owned(), snapshot);
        let result = self.save_all(&snapshots);
        drop(transaction);
        warn_malformed_snapshots(malformed);
        result
    }

    pub fn clear(&self, device_key: &str) -> Result<bool> {
        let Some(lock) = self.mutation_lock()? else {
            return Ok(false);
        };
        let transaction = lock.lock().map_err(|_| snapshot_lock_error())?;
        let (mut snapshots, malformed) = self.read_all_checked()?;
        let result = if snapshots.remove(device_key).is_some() {
            self.save_all(&snapshots).map(|()| true)
        } else {
            Ok(false)
        };
        drop(transaction);
        warn_malformed_snapshots(malformed);
        result
    }

    fn parent(&self) -> &Path {
        self.path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or(Path::new("."))
    }

    fn mutation_lock(&self) -> Result<Option<Arc<Mutex<()>>>> {
        // Lock the canonical directory so name aliases defined by the file
        // system (case, Unicode, or short names) also share a transaction lock.
        let key = match fs::canonicalize(self.parent()) {
            Ok(parent) => parent,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
            Err(error) => {
                return Err(PecronError::InvalidInput(format!(
                    "output-state directory cannot be resolved ({:?})",
                    error.kind()
                )));
            }
        };
        let mut locks = SNAPSHOT_DIRECTORY_LOCKS
            .get_or_init(|| Mutex::new(HashMap::new()))
            .lock()
            .map_err(|_| snapshot_lock_error())?;
        locks.retain(|_, lock| lock.strong_count() != 0);
        if let Some(lock) = locks.get(&key).and_then(Weak::upgrade) {
            return Ok(Some(lock));
        }
        let lock = Arc::new(Mutex::new(()));
        locks.insert(key, Arc::downgrade(&lock));
        Ok(Some(lock))
    }

    fn save_all(&self, snapshots: &BTreeMap<String, OutputSnapshot>) -> Result<()> {
        let payload = json!({"snapshots": snapshots});
        let id = TEMP_ID.fetch_add(1, Ordering::Relaxed);
        let name = self.path.file_name().unwrap_or_default().to_string_lossy();
        let temporary =
            self.path
                .with_file_name(format!(".{name}.{}.{}.tmp", std::process::id(), id));
        write_and_replace_snapshot(
            &self.path,
            &temporary,
            &serde_json::to_vec_pretty(&payload)?,
        )
    }
}

fn warn_malformed_snapshots(count: usize) {
    if count != 0 {
        crate::diagnostics::warn_state_read(
            module_path!(),
            format_args!("Skipped {count} malformed output snapshot entries"),
        );
    }
}

fn snapshot_lock_error() -> PecronError {
    PecronError::InvalidInput("output-state transaction lock is unavailable".into())
}

fn write_and_replace_snapshot(destination: &Path, temporary: &Path, payload: &[u8]) -> Result<()> {
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    // A failed exclusive open leaves the named path under its existing owner.
    let mut file = options.open(temporary).map_err(|error| {
        PecronError::InvalidInput(format!("output-state file cannot be created: {error}"))
    })?;
    let result = (move || {
        file.write_all(payload).map_err(|error| {
            PecronError::InvalidInput(format!("output-state file cannot be written: {error}"))
        })?;
        file.sync_all().map_err(|error| {
            PecronError::InvalidInput(format!("output-state file cannot be synced: {error}"))
        })?;
        drop(file);
        fs::rename(temporary, destination).map_err(|error| {
            PecronError::InvalidInput(format!("output-state file cannot be replaced: {error}"))
        })
    })();
    if result.is_err() {
        let _ = fs::remove_file(temporary);
    }
    result
}

/// Format UTC epoch seconds like Python's `datetime.isoformat()`.
pub(crate) fn utc_timestamp(unix_seconds: u64) -> String {
    format_utc_timestamp(unix_seconds, 0)
}

fn format_utc_timestamp(unix_seconds: u64, fraction: i128) -> String {
    let days = (unix_seconds / 86_400) as i64;
    let seconds = unix_seconds % 86_400;
    let (year, month, day) = civil_from_days(days);
    let fraction = if fraction == 0 {
        String::new()
    } else {
        format!(".{fraction:06}")
    };
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}{fraction}+00:00",
        seconds / 3600,
        (seconds % 3600) / 60,
        seconds % 60
    )
}

fn parse_utc_timestamp(value: &str) -> Option<i64> {
    for (date_length, date_days) in parse_iso_date_prefixes(value)? {
        if let Some(timestamp) = parse_iso_datetime_tail(value, date_length, date_days) {
            return Some(timestamp);
        }
    }
    None
}

fn parse_iso_datetime_tail(value: &str, date_length: usize, date_days: i64) -> Option<i64> {
    let rest = value.get(date_length..)?;
    let (hour, minute, second, fraction) = if rest.is_empty() {
        (0_i64, 0_i64, 0_i64, 0_u32)
    } else {
        // datetime.fromisoformat accepts any single Unicode date/time
        // separator, not only `T` and a space.
        let separator_length = rest.chars().next()?.len_utf8();
        let clock_and_offset = rest.get(separator_length..)?;
        if clock_and_offset.is_empty() {
            return None;
        }
        let offset_start = clock_and_offset
            .char_indices()
            .find(|(_, ch)| matches!(ch, '+' | '-' | 'Z' | 'z'))
            .map(|(index, _)| index);
        let (clock, offset) = match offset_start {
            Some(index) => (&clock_and_offset[..index], &clock_and_offset[index..]),
            None => (clock_and_offset, ""),
        };
        let (hour, minute, second, fraction) = parse_iso_time(clock)?;
        let offset_microseconds = parse_utc_offset(offset)?;
        let local_microseconds = (date_days * 86_400 + hour * 3600 + minute * 60 + second)
            .checked_mul(1_000_000)?
            + i64::from(fraction)
            - offset_microseconds;
        return Some(local_microseconds);
    };
    let local_microseconds = (date_days * 86_400 + hour * 3600 + minute * 60 + second)
        .checked_mul(1_000_000)?
        + i64::from(fraction);
    Some(local_microseconds)
}

fn parse_iso_date_prefixes(value: &str) -> Option<Vec<(usize, i64)>> {
    let bytes = value.as_bytes();
    if bytes.len() >= 10 && bytes.get(4) == Some(&b'-') && bytes.get(7) == Some(&b'-') {
        let year = parse_ascii_digits(value.get(0..4)?)?;
        let month = parse_ascii_digits(value.get(5..7)?)? as u32;
        let day = parse_ascii_digits(value.get(8..10)?)? as u32;
        return Some(vec![(10, calendar_date_days(year, month, day)?)]);
    }
    if bytes.len() >= 8 && bytes.get(4..6) == Some(b"-W") {
        let year = parse_ascii_digits(value.get(0..4)?)?;
        let week = parse_ascii_digits(value.get(6..8)?)? as u32;
        if bytes.get(8) == Some(&b'-') {
            let mut candidates = Vec::new();
            if let Some(weekday) = value
                .get(9..10)
                .and_then(parse_ascii_digits)
                .and_then(|weekday| iso_week_date_days(year, week, Some(weekday as u32)))
            {
                candidates.push((10, weekday));
            }
            if let Some(days) = iso_week_date_days(year, week, None) {
                candidates.push((8, days));
            }
            return (!candidates.is_empty()).then_some(candidates);
        }
        return Some(vec![(8, iso_week_date_days(year, week, None)?)]);
    }
    if bytes.len() >= 7 && bytes.get(4) == Some(&b'W') {
        let year = parse_ascii_digits(value.get(0..4)?)?;
        let week = parse_ascii_digits(value.get(5..7)?)? as u32;
        if bytes.get(7).is_some_and(u8::is_ascii_digit) {
            let mut candidates = Vec::new();
            if let Some(weekday) = value
                .get(7..8)
                .and_then(parse_ascii_digits)
                .and_then(|weekday| iso_week_date_days(year, week, Some(weekday as u32)))
            {
                candidates.push((8, weekday));
            }
            if let Some(days) = iso_week_date_days(year, week, None) {
                candidates.push((7, days));
            }
            return (!candidates.is_empty()).then_some(candidates);
        }
        return Some(vec![(7, iso_week_date_days(year, week, None)?)]);
    }
    if bytes.len() >= 8 && bytes[..8].iter().all(u8::is_ascii_digit) {
        let year = parse_ascii_digits(value.get(0..4)?)?;
        let month = parse_ascii_digits(value.get(4..6)?)? as u32;
        let day = parse_ascii_digits(value.get(6..8)?)? as u32;
        return Some(vec![(8, calendar_date_days(year, month, day)?)]);
    }
    None
}

fn parse_ascii_digits(value: &str) -> Option<i64> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    value.parse().ok()
}

fn calendar_date_days(year: i64, month: u32, day: u32) -> Option<i64> {
    if !(1..=9999).contains(&year)
        || month == 0
        || month > 12
        || day == 0
        || day > days_in_month(year, month)
    {
        return None;
    }
    Some(days_from_civil(year, month, day))
}

fn iso_week_date_days(year: i64, week: u32, weekday: Option<u32>) -> Option<i64> {
    if !(1..=9999).contains(&year) || week == 0 {
        return None;
    }
    let weekday = weekday.unwrap_or(1);
    if !(1..=7).contains(&weekday) {
        return None;
    }
    let first_week = iso_week_one_monday(year);
    let next_year_first_week = iso_week_one_monday(year + 1);
    let weeks_in_year = ((next_year_first_week - first_week) / 7) as u32;
    if week > weeks_in_year {
        return None;
    }
    let days = first_week + i64::from(week - 1) * 7 + i64::from(weekday - 1);
    let (calendar_year, _, _) = civil_from_days(days);
    (1..=9999).contains(&calendar_year).then_some(days)
}

fn iso_week_one_monday(year: i64) -> i64 {
    let january_fourth = days_from_civil(year, 1, 4);
    january_fourth - (january_fourth + 3).rem_euclid(7)
}

fn parse_iso_time(value: &str) -> Option<(i64, i64, i64, u32)> {
    if !value.is_ascii() {
        return None;
    }
    let (clock, fraction) = match value.find(['.', ',']) {
        Some(index) => {
            let clock = &value[..index];
            if clock.contains(':') {
                if clock.matches(':').count() != 2 {
                    return None;
                }
            } else if clock.len() != 6 {
                return None;
            }
            (clock, parse_fraction(&value[index + 1..])?)
        }
        None => (value, 0),
    };
    let (hour, minute, second) = if clock.contains(':') {
        let parts = clock.split(':').collect::<Vec<_>>();
        if !(2..=3).contains(&parts.len()) || parts.iter().any(|part| part.len() != 2) {
            return None;
        }
        (
            parse_ascii_digits(parts[0])?,
            parse_ascii_digits(parts[1])?,
            if parts.len() == 3 {
                parse_ascii_digits(parts[2])?
            } else {
                0
            },
        )
    } else {
        match clock.len() {
            2 => (parse_ascii_digits(clock)?, 0, 0),
            4 => (
                parse_ascii_digits(&clock[..2])?,
                parse_ascii_digits(&clock[2..4])?,
                0,
            ),
            6 => (
                parse_ascii_digits(&clock[..2])?,
                parse_ascii_digits(&clock[2..4])?,
                parse_ascii_digits(&clock[4..6])?,
            ),
            _ => return None,
        }
    };
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    Some((hour, minute, second, fraction))
}

fn parse_fraction(value: &str) -> Option<u32> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let digits = &value[..value.len().min(6)];
    let numerator: u32 = digits.parse().ok()?;
    Some(numerator * 10_u32.pow((6 - digits.len()) as u32))
}

fn parse_utc_offset(value: &str) -> Option<i64> {
    if !value.is_ascii() {
        return None;
    }
    if value.is_empty() || value == "Z" {
        return Some(0);
    }
    let sign = match value.as_bytes().first()? {
        b'+' => 1_i64,
        b'-' => -1_i64,
        _ => return None,
    };
    let offset = &value[1..];
    let (components, fractional_microseconds) = match offset.find(['.', ',']) {
        Some(index) => {
            let components = &offset[..index];
            if components.matches(':').count() != 2 && components.len() != 6 {
                return None;
            }
            (components, i64::from(parse_fraction(&offset[index + 1..])?))
        }
        None => (offset, 0),
    };
    let (hour, minute, second) = if components.contains(':') {
        let parts = components.split(':').collect::<Vec<_>>();
        if !(1..=3).contains(&parts.len()) || parts.iter().any(|part| part.len() != 2) {
            return None;
        }
        (
            parse_ascii_digits(parts[0])?,
            if parts.len() > 1 {
                parse_ascii_digits(parts[1])?
            } else {
                0
            },
            if parts.len() > 2 {
                parse_ascii_digits(parts[2])?
            } else {
                0
            },
        )
    } else {
        if !matches!(components.len(), 2 | 4 | 6) {
            return None;
        }
        (
            parse_ascii_digits(&components[..2])?,
            if components.len() >= 4 {
                parse_ascii_digits(&components[2..4])?
            } else {
                0
            },
            if components.len() == 6 {
                parse_ascii_digits(&components[4..6])?
            } else {
                0
            },
        )
    };
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    Some(sign * ((hour * 3600 + minute * 60 + second) * 1_000_000 + fractional_microseconds))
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

fn resolve_state_path(
    override_path: Option<OsString>,
    configured_path: Option<&Path>,
    home: impl FnOnce() -> Option<PathBuf>,
) -> Result<PathBuf> {
    if let Some(path) = override_path.filter(|path| !path.is_empty()) {
        // Python passes a nonempty PECRON_STATE_PATH directly to Path().
        return Ok(path.into());
    }
    let home = || {
        home().ok_or_else(|| {
            PecronError::InvalidInput("cannot locate a home directory for output state".into())
        })
    };
    let Some(path) = configured_path else {
        return Ok(home()?.join(STATE_FILE));
    };
    let text = path.to_string_lossy();
    if text == "~" {
        return home();
    }
    if let Some(relative) = text.strip_prefix("~/").or_else(|| text.strip_prefix("~\\")) {
        return Ok(home()?.join(relative.replace('\\', std::path::MAIN_SEPARATOR_STR)));
    }
    Ok(path.to_path_buf())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_path_prefers_literal_environment_and_uses_injected_home_on_demand() {
        let home = PathBuf::from("os-account-home");
        let config = Path::new("configured.json");
        assert_eq!(
            resolve_state_path(None, None, || Some(home.clone())).unwrap(),
            home.join(STATE_FILE)
        );
        assert_eq!(
            resolve_state_path(Some(OsString::new()), None, || Some(home.clone())).unwrap(),
            home.join(STATE_FILE)
        );
        assert_eq!(
            resolve_state_path(Some("~/literal.json".into()), Some(config), || panic!(
                "override does not need a home"
            ))
            .unwrap(),
            Path::new("~/literal.json")
        );
        assert_eq!(
            resolve_state_path(Some(OsString::new()), Some(config), || panic!(
                "explicit file does not need a home"
            ))
            .unwrap(),
            config
        );
        assert_eq!(
            resolve_state_path(None, Some(Path::new("~/configured.json")), || Some(
                home.clone()
            ))
            .unwrap(),
            home.join("configured.json")
        );
        assert!(
            resolve_state_path(None, None, || None)
                .unwrap_err()
                .to_string()
                .contains("cannot locate a home")
        );
    }

    #[test]
    fn snapshot_mutation_warns_after_releasing_directory_lock() {
        thread_local! {
            static DIRECTORY: std::cell::RefCell<Option<Arc<Mutex<()>>>> = const { std::cell::RefCell::new(None) };
            static WARNED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
        }

        struct LockCheckingLogger;
        impl log::Log for LockCheckingLogger {
            fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
                metadata.target().ends_with("::output_state")
            }

            fn log(&self, record: &log::Record<'_>) {
                if self.enabled(record.metadata()) {
                    DIRECTORY.with_borrow(|directory| {
                        if let Some(lock) = directory {
                            assert!(
                                lock.try_lock().is_ok(),
                                "host logger must run outside the transaction"
                            );
                            WARNED.set(true);
                        }
                    });
                }
            }

            fn flush(&self) {}
        }

        log::set_logger(&LockCheckingLogger).unwrap();
        log::set_max_level(log::LevelFilter::Warn);
        let root = env::temp_dir().join(format!(
            "pecron-output-lock-warning-{}",
            uuid::Uuid::new_v4()
        ));
        fs::create_dir(&root).unwrap();
        let path = root.join("snapshots.json");
        fs::write(&path, br#"{"snapshots":{"bad":{}}}"#).unwrap();
        let store = OutputStateStore::at_path(path).unwrap();
        DIRECTORY.set(store.mutation_lock().unwrap());
        store
            .save("good", OutputSnapshot::at(true, false, Some(1), None, 1))
            .unwrap();
        assert!(WARNED.get());
        assert!(store.get("good").is_some());
        DIRECTORY.set(None);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn snapshot_stores_share_a_lock_across_path_aliases() {
        let root = env::temp_dir().join(format!("pecron-output-identity-{}", uuid::Uuid::new_v4()));
        let nested = root.join("nested");
        fs::create_dir_all(&nested).unwrap();
        let primary = OutputStateStore::at_path(root.join("snapshots.json")).unwrap();
        let alias = OutputStateStore::at_path(nested.join("..").join("snapshots.json")).unwrap();
        let primary_lock = primary.mutation_lock().unwrap().unwrap();
        let active = primary_lock.lock().unwrap();
        let alias_lock = alias.mutation_lock().unwrap().unwrap();
        assert!(Arc::ptr_eq(&primary_lock, &alias_lock));
        assert!(matches!(
            alias_lock.try_lock(),
            Err(std::sync::TryLockError::WouldBlock)
        ));

        #[cfg(unix)]
        {
            let symlink = root.join("linked");
            std::os::unix::fs::symlink(&root, &symlink).unwrap();
            let linked = OutputStateStore::at_path(symlink.join("snapshots.json")).unwrap();
            let linked_lock = linked.mutation_lock().unwrap().unwrap();
            assert!(Arc::ptr_eq(&primary_lock, &linked_lock));
        }

        let sibling = OutputStateStore::at_path(root.join("Siblings.json")).unwrap();
        assert!(Arc::ptr_eq(
            &primary_lock,
            &sibling.mutation_lock().unwrap().unwrap()
        ));
        let other = OutputStateStore::at_path(nested.join("different.json")).unwrap();
        let other_lock = other.mutation_lock().unwrap().unwrap();
        assert!(other_lock.try_lock().is_ok());
        drop(active);
        assert!(alias_lock.try_lock().is_ok());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn failed_snapshot_replacement_cleans_owned_file() {
        let root = env::temp_dir().join(format!("pecron-output-rename-{}", uuid::Uuid::new_v4()));
        let destination = root.join("destination");
        fs::create_dir_all(&destination).unwrap();
        let original = destination.join("original");
        fs::write(&original, b"preserve this").unwrap();
        let temporary = root.join("owned.tmp");
        let error =
            write_and_replace_snapshot(&destination, &temporary, b"new snapshot").unwrap_err();
        assert!(error.to_string().contains("cannot be replaced"));
        assert!(!temporary.exists());
        assert_eq!(fs::read(original).unwrap(), b"preserve this");
        fs::remove_dir_all(root).unwrap();
    }
}
