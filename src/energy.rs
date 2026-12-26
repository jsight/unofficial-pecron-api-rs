//! Optional, persisted power-to-energy integration for Home Assistant.
//!
//! Energy is integrated only from observed AC input, AC output and DC output
//! power. Sampling is monotonic and process-local; cumulative kWh totals are
//! persisted atomically, while gaps across a process restart are not guessed.

use std::{
    collections::{BTreeMap, HashMap},
    env,
    fs::{self, OpenOptions},
    io::{ErrorKind, Write},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use serde_json::{Map, Value, json};

use crate::{PecronError, Result};

/// Input/output channels supported by the upstream energy integration.
pub const ENERGY_CHANNELS: [&str; 3] = ["ac_input", "ac_output", "dc_output"];

/// Default maximum interval between samples that will be integrated.
pub const DEFAULT_ENERGY_MAX_GAP: Duration = Duration::from_secs(1800);

const ENERGY_STATE_ENV: &str = "PECRON_ENERGY_STATE_PATH";
const ENERGY_STATE_FILE: &str = ".pecron-monitor-energy.json";
static TEMP_FILE_ID: AtomicU64 = AtomicU64::new(0);

/// Injectable monotonic clock used by the integrator and deterministic tests.
pub trait EnergyClock: Send + Sync {
    /// Elapsed monotonic duration from an arbitrary origin.
    fn now(&self) -> Duration;
}

struct SystemEnergyClock {
    start: Instant,
}

impl SystemEnergyClock {
    fn new() -> Self {
        Self {
            start: Instant::now(),
        }
    }
}

pub(crate) fn system_energy_clock() -> Arc<dyn EnergyClock> {
    Arc::new(SystemEnergyClock::new())
}

impl EnergyClock for SystemEnergyClock {
    fn now(&self) -> Duration {
        self.start.elapsed()
    }
}

#[derive(Debug, Clone, Copy)]
struct Sample {
    at_nanos: i128,
    watts: f64,
}

/// Integrates observed watts into persistent per-device kWh counters.
///
/// Missing channels preserve their previous sample because Pecron telemetry
/// arrives in partial packets. An explicitly null, negative, non-finite or
/// non-numeric value breaks continuity for only that channel. Only positive
/// energy increments trigger a state-file write.
pub struct EnergyIntegrator {
    path: PathBuf,
    max_gap: Duration,
    clock: Arc<dyn EnergyClock>,
    observation_clock_anchor: Option<(tokio::time::Instant, i128)>,
    last_observations: HashMap<String, (tokio::time::Instant, u64)>,
    pending_reports: HashMap<String, BTreeMap<String, f64>>,
    totals: BTreeMap<String, BTreeMap<String, f64>>,
    samples: HashMap<String, HashMap<String, Sample>>,
    dirty: bool,
}

impl EnergyIntegrator {
    /// Load counters from the configured path or the default user state path.
    ///
    /// `PECRON_ENERGY_STATE_PATH` overrides `configured_path`, matching the
    /// upstream test and deployment override. The integrator reads no state
    /// and writes no file when its owning Home Assistant bridge is disabled.
    pub fn new(configured_path: Option<PathBuf>, max_gap: Duration) -> Result<Self> {
        Self::with_clock(configured_path, max_gap, Arc::new(SystemEnergyClock::new()))
    }

    /// Construct an integrator with an injected monotonic clock.
    pub fn with_clock(
        configured_path: Option<PathBuf>,
        max_gap: Duration,
        clock: Arc<dyn EnergyClock>,
    ) -> Result<Self> {
        if max_gap.is_zero() {
            return Err(PecronError::InvalidInput(
                "energy_max_gap_seconds must be a positive finite number".into(),
            ));
        }
        let path = resolve_state_path(configured_path)?;
        if path.as_os_str().is_empty() {
            return Err(PecronError::InvalidInput(
                "energy_state_path cannot be empty when energy sensors are enabled".into(),
            ));
        }
        let totals = load_totals(&path);
        Ok(Self {
            path,
            max_gap,
            clock,
            observation_clock_anchor: None,
            last_observations: HashMap::new(),
            pending_reports: HashMap::new(),
            totals,
            samples: HashMap::new(),
            dirty: false,
        })
    }

    /// State file path selected for this integrator.
    pub fn state_path(&self) -> &Path {
        &self.path
    }

    /// Observe channel powers and return currently valid cumulative kWh values.
    ///
    /// Readings use the upstream channel names (`ac_input`, `ac_output`,
    /// `dc_output`) and may contain numbers or numeric strings. Other keys are
    /// ignored so unrelated Pecron telemetry cannot become an energy source.
    pub fn update(
        &mut self,
        device_key: &str,
        readings: &Map<String, Value>,
    ) -> Result<BTreeMap<String, f64>> {
        if readings.is_empty() {
            return Ok(BTreeMap::new());
        }
        self.update_at_nanos(device_key, readings, self.clock.now().as_nanos() as i128)
    }

    pub(crate) fn update_observation(
        &mut self,
        device_key: &str,
        readings: &Map<String, Value>,
        observed_at: tokio::time::Instant,
        arrival_id: u64,
    ) -> Result<BTreeMap<String, f64>> {
        let order = (observed_at, arrival_id);
        let previous = self.last_observations.get(device_key).copied();
        if previous.is_some_and(|previous| order < previous) {
            return Ok(BTreeMap::new());
        }
        if readings.is_empty() || previous == Some(order) {
            // A replay or a packet without power can retry publication after
            // a failed save, without adding or replacing any sample.
            return if self.pending_reports.contains_key(device_key) {
                self.finish_update(device_key, BTreeMap::new())
            } else {
                Ok(BTreeMap::new())
            };
        }
        let (source_clock, sampled_nanos) =
            *self.observation_clock_anchor.get_or_insert_with(|| {
                (
                    tokio::time::Instant::now(),
                    self.clock.now().as_nanos() as i128,
                )
            });
        let offset = if observed_at >= source_clock {
            observed_at.duration_since(source_clock).as_nanos() as i128
        } else {
            -(source_clock.duration_since(observed_at).as_nanos() as i128)
        };
        self.last_observations.insert(device_key.to_owned(), order);
        self.update_at_nanos(device_key, readings, sampled_nanos + offset)
    }

    pub(crate) fn forget_sampling_baseline(&mut self, device_key: &str) {
        self.samples.remove(device_key);
    }

    fn update_at_nanos(
        &mut self,
        device_key: &str,
        readings: &Map<String, Value>,
        observed_at_nanos: i128,
    ) -> Result<BTreeMap<String, f64>> {
        let totals = self.totals.entry(device_key.to_owned()).or_default();
        let samples = self.samples.entry(device_key.to_owned()).or_default();
        let mut available = BTreeMap::new();
        let mut changed = false;

        for channel in ENERGY_CHANNELS {
            let Some(raw) = readings.get(channel) else {
                continue;
            };
            let Some(watts) = nonnegative_finite_number(raw) else {
                samples.remove(channel);
                continue;
            };

            let total = totals.entry(channel.to_owned()).or_insert(0.0);
            let previous = samples.insert(
                channel.to_owned(),
                Sample {
                    at_nanos: observed_at_nanos,
                    watts,
                },
            );
            available.insert(channel.to_owned(), *total);

            let Some(previous) = previous else {
                continue;
            };
            let elapsed_nanos = observed_at_nanos - previous.at_nanos;
            if elapsed_nanos <= 0 || elapsed_nanos as u128 > self.max_gap.as_nanos() {
                continue;
            }

            let elapsed_seconds = elapsed_nanos as f64 / 1_000_000_000.0;
            let increment = ((previous.watts + watts) / 2.0) * elapsed_seconds / 3_600_000.0;
            let new_total = *total + increment;
            if increment.is_finite() && increment > 0.0 && new_total.is_finite() {
                *total = new_total;
                available.insert(channel.to_owned(), new_total);
                changed = true;
            }
        }

        if changed {
            self.dirty = true;
        }
        self.finish_update(device_key, available)
    }

    fn finish_update(
        &mut self,
        device_key: &str,
        mut available: BTreeMap<String, f64>,
    ) -> Result<BTreeMap<String, f64>> {
        if let Err(error) = self.flush_dirty() {
            self.pending_reports
                .entry(device_key.to_owned())
                .or_default()
                .append(&mut available);
            return Err(error);
        }
        if let Some(mut pending) = self.pending_reports.remove(device_key) {
            pending.append(&mut available);
            return Ok(pending);
        }
        Ok(available)
    }

    fn flush_dirty(&mut self) -> Result<()> {
        if self.dirty {
            self.save_totals()?;
            self.dirty = false;
        }
        Ok(())
    }

    fn save_totals(&self) -> Result<()> {
        let parent = self
            .path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        fs::create_dir_all(parent).map_err(|_| {
            PecronError::InvalidInput("energy counter state directory cannot be created".into())
        })?;
        self.save_totals_to_temporary(&temporary_path(&self.path))
    }

    fn save_totals_to_temporary(&self, temporary: &Path) -> Result<()> {
        let payload = serde_json::to_vec_pretty(&json!({"devices": self.totals}))?;
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }

        let mut file = options.open(temporary).map_err(|_| {
            PecronError::InvalidInput("energy counter state file cannot be created".into())
        })?;
        let result = (move || {
            file.write_all(&payload).map_err(|_| {
                PecronError::InvalidInput("energy counter state file cannot be written".into())
            })?;
            file.sync_all().map_err(|_| {
                PecronError::InvalidInput("energy counter state file cannot be synced".into())
            })?;
            drop(file);
            fs::rename(temporary, &self.path).map_err(|_| {
                PecronError::InvalidInput("energy counter state file cannot be replaced".into())
            })
        })();
        if result.is_err() {
            let _ = fs::remove_file(temporary);
        }
        result
    }
}

fn resolve_state_path(configured_path: Option<PathBuf>) -> Result<PathBuf> {
    let environment_path = env::var_os(ENERGY_STATE_ENV)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from);
    if let Some(path) = preferred_state_path(environment_path, configured_path) {
        return crate::rules::expand_user_home(path).map_err(|_| {
            PecronError::InvalidInput("cannot expand user home in energy state path".into())
        });
    }
    crate::rules::home_dir()
        .map(|home| home.join(ENERGY_STATE_FILE))
        .ok_or_else(|| {
            PecronError::InvalidInput("cannot locate a home directory for energy state".into())
        })
}

fn preferred_state_path(
    environment_path: Option<PathBuf>,
    configured_path: Option<PathBuf>,
) -> Option<PathBuf> {
    environment_path.or(configured_path)
}

fn load_totals(path: &Path) -> BTreeMap<String, BTreeMap<String, f64>> {
    load_totals_with_warning(path, |warning| {
        crate::diagnostics::warn_state_read(module_path!(), warning);
    })
}

fn load_totals_with_warning(
    path: &Path,
    mut warning: impl FnMut(std::fmt::Arguments<'_>),
) -> BTreeMap<String, BTreeMap<String, f64>> {
    let name = path.file_name().unwrap_or_default().to_string_lossy();
    let payload = match fs::read(path) {
        Ok(payload) => payload,
        Err(error)
            if error.kind() == ErrorKind::NotFound
                && fs::symlink_metadata(path)
                    .is_err_and(|metadata| metadata.kind() == ErrorKind::NotFound) =>
        {
            return BTreeMap::new();
        }
        Err(error) => {
            warning(format_args!(
                "Could not read energy state {name:?} ({:?}); treating counters as empty",
                error.kind()
            ));
            return BTreeMap::new();
        }
    };
    let Ok(payload) = serde_json::from_slice::<Value>(&payload) else {
        warning(format_args!(
            "Could not read energy state {name:?} (invalid JSON); treating counters as empty"
        ));
        return BTreeMap::new();
    };
    let Some(devices) = payload.get("devices").and_then(Value::as_object) else {
        return BTreeMap::new();
    };

    let mut totals = BTreeMap::new();
    for (device_key, raw_channels) in devices {
        let Some(raw_channels) = raw_channels.as_object() else {
            continue;
        };
        let mut channels = BTreeMap::new();
        for channel in ENERGY_CHANNELS {
            if let Some(value) = raw_channels
                .get(channel)
                .and_then(nonnegative_finite_number)
            {
                channels.insert(channel.to_owned(), value);
            }
        }
        if !channels.is_empty() {
            totals.insert(device_key.clone(), channels);
        }
    }
    totals
}

fn nonnegative_finite_number(raw: &Value) -> Option<f64> {
    let value = match raw {
        Value::Bool(value) => f64::from(u8::from(*value)),
        Value::Number(number) => number.as_f64()?,
        Value::String(text) => crate::model::parse_python_float(text)?,
        _ => return None,
    };
    (value.is_finite() && value >= 0.0).then_some(value)
}

fn temporary_path(path: &Path) -> PathBuf {
    let id = TEMP_FILE_ID.fetch_add(1, Ordering::Relaxed);
    let name = path.file_name().unwrap_or_default().to_string_lossy();
    path.with_file_name(format!(".{name}.{}.{}.tmp", std::process::id(), id))
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        fs,
        path::PathBuf,
        sync::{Arc, Mutex},
    };

    use serde_json::{Map, Value, json};

    use super::{DEFAULT_ENERGY_MAX_GAP, EnergyClock, EnergyIntegrator};

    #[test]
    fn energy_numeric_coercion() {
        for (input, expected) in [
            (json!(true), Some(1.0)),
            (json!(false), Some(0.0)),
            (json!(120), Some(120.0)),
            (json!(2.5), Some(2.5)),
            (json!(" +１_０００.２５ "), Some(1000.25)),
            (json!("１２"), Some(12.0)),
            (json!("\u{a0}2.5e2\u{a0}"), Some(250.0)),
            (json!("1__0"), None),
            (json!("1_.0"), None),
            (json!("1_"), None),
            (json!(-1), None),
            (json!("-0.01"), None),
            (json!("NaN"), None),
            (json!("Infinity"), None),
            (json!("1e999"), None),
            (json!([]), None),
            (json!({}), None),
            (Value::Null, None),
        ] {
            assert_eq!(
                super::nonnegative_finite_number(&input),
                expected,
                "{input}"
            );
        }

        let root =
            std::env::temp_dir().join(format!("pecron-energy-coercion-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&root).unwrap();
        let path = root.join("energy.json");
        fs::write(
            &path,
            r#"{"devices":{
            "valid":{"ac_input":"1_000","ac_output":"１２","dc_output":true},
            "mixed":{"ac_input":1e999,"ac_output":"5","dc_output":"-1"}
        }}"#,
        )
        .unwrap();
        let saved = super::load_totals(&path);
        assert_eq!(
            saved["valid"],
            BTreeMap::from([
                ("ac_input".into(), 1000.0),
                ("ac_output".into(), 12.0),
                ("dc_output".into(), 1.0)
            ])
        );
        assert_eq!(saved["mixed"], BTreeMap::from([("ac_output".into(), 5.0)]));

        let clock = Arc::new(FakeClock::default());
        let mut energy = integrator(&path, std::time::Duration::from_secs(3600), &clock);
        let established = readings(json!({"ac_input":"1_000","ac_output":"１２","dc_output":true}));
        assert_eq!(
            energy.update("valid", &established).unwrap(),
            saved["valid"]
        );
        clock.advance(3600);
        let second = readings(json!({"ac_input":"１_０００","ac_output":"1_2","dc_output":false}));
        let updated = energy.update("valid", &second).unwrap();
        assert_eq!(updated["ac_input"], 1001.0);
        assert!((updated["ac_output"] - 12.012).abs() < 1e-12);
        assert!((updated["dc_output"] - 1.0005).abs() < 1e-12);
        assert_eq!(super::load_totals(&path)["mixed"], saved["mixed"]);
        fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn resolve_energy_state_home() {
        const CHILD: &str = "PECRON_ENERGY_HOME_CHILD";
        if let Some(case) = std::env::var_os(CHILD) {
            assert!(std::env::var_os("HOME").is_none());
            let home = std::env::home_dir().expect("the current account has an OS home");
            let user = std::process::Command::new("id")
                .arg("-un")
                .output()
                .unwrap();
            assert!(user.status.success());
            let user = String::from_utf8(user.stdout).unwrap();
            let named = PathBuf::from(format!("~{}/configured-energy.json", user.trim_end()));
            if case == "override" {
                assert_eq!(
                    super::resolve_state_path(Some(named)).unwrap(),
                    home.join("overridden-energy.json")
                );
            } else {
                assert_eq!(
                    super::resolve_state_path(None).unwrap(),
                    home.join(super::ENERGY_STATE_FILE)
                );
                assert_eq!(
                    super::resolve_state_path(Some(named)).unwrap(),
                    home.join("configured-energy.json")
                );
                assert_eq!(
                    super::resolve_state_path(Some("~/bare-tilde-energy.json".into())).unwrap(),
                    home.join("bare-tilde-energy.json")
                );
            }
            return;
        }

        for (case, override_path) in [("empty", ""), ("override", "~/overridden-energy.json")] {
            let result = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "energy::tests::resolve_energy_state_home",
                    "--nocapture",
                ])
                .env_remove("HOME")
                .env_remove("USERPROFILE")
                .env(CHILD, case)
                .env(super::ENERGY_STATE_ENV, override_path)
                .output()
                .unwrap();
            assert!(
                result.status.success(),
                "{case}\n{}\n{}",
                String::from_utf8_lossy(&result.stdout),
                String::from_utf8_lossy(&result.stderr)
            );
        }
    }

    #[test]
    fn preserve_foreign_energy_temp() {
        let root =
            std::env::temp_dir().join(format!("pecron-energy-collision-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&root).unwrap();
        let path = root.join("energy.json");
        let original = br#"{"devices":{"DEVICE":{"ac_input":1.25}}}"#;
        fs::write(&path, original).unwrap();
        let clock = Arc::new(FakeClock::default());
        let mut energy = integrator(&path, DEFAULT_ENERGY_MAX_GAP, &clock);
        energy
            .totals
            .get_mut("DEVICE")
            .unwrap()
            .insert("ac_input".into(), 2.5);

        let foreign = root.join(".energy.json.foreign.tmp");
        fs::write(&foreign, b"other writer").unwrap();
        assert!(energy.save_totals_to_temporary(&foreign).is_err());
        assert_eq!(fs::read(&foreign).unwrap(), b"other writer");
        assert_eq!(fs::read(&path).unwrap(), original);

        let invalid_dest = root.join("occupied");
        fs::create_dir(&invalid_dest).unwrap();
        fs::write(invalid_dest.join("previous"), b"preserve this").unwrap();
        energy.path.clone_from(&invalid_dest);
        let owned = root.join(".energy.json.owned.tmp");
        let error = energy.save_totals_to_temporary(&owned).unwrap_err();
        assert!(error.to_string().contains("cannot be replaced"));
        assert!(!owned.exists());
        assert_eq!(
            fs::read(invalid_dest.join("previous")).unwrap(),
            b"preserve this"
        );

        energy.path.clone_from(&path);
        energy.save_totals().unwrap();
        assert_eq!(super::load_totals(&path)["DEVICE"]["ac_input"], 2.5);
        assert_eq!(fs::read(&foreign).unwrap(), b"other writer");
        assert_eq!(fs::read_dir(&root).unwrap().count(), 3);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(fs::metadata(&path).unwrap().permissions().mode() & 0o077, 0);
        }
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn diagnose_energy_state_load() {
        let root =
            std::env::temp_dir().join(format!("pecron-energy-warning-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&root).unwrap();
        let path = root.join("counters.json");
        let read = |path: &std::path::Path| {
            let mut warnings = Vec::new();
            let totals =
                super::load_totals_with_warning(path, |warning| warnings.push(warning.to_string()));
            (totals, warnings)
        };

        let (missing, notices) = read(&path);
        assert!(missing.is_empty() && notices.is_empty());

        let expected =
            BTreeMap::from([("device".into(), BTreeMap::from([("ac_input".into(), 1.25)]))]);
        fs::write(&path, br#"{"devices":{"device":{"ac_input":1.25}}}"#).unwrap();
        let (totals, notices) = read(&path);
        assert_eq!(totals, expected);
        assert!(notices.is_empty());

        fs::write(&path, b"{SENSITIVE_ENERGY_PAYLOAD").unwrap();
        let (malformed, notices) = read(&path);
        assert!(malformed.is_empty());
        assert_eq!(notices.len(), 1);
        assert!(notices[0].contains("counters.json") && notices[0].contains("invalid JSON"));
        assert!(!notices[0].contains("SENSITIVE_ENERGY_PAYLOAD"));

        fs::remove_file(&path).unwrap();
        fs::create_dir(&path).unwrap();
        let read_error = fs::read(&path).unwrap_err().kind();
        let (unreadable, notices) = read(&path);
        assert!(unreadable.is_empty());
        assert_eq!(notices.len(), 1);
        assert!(
            notices[0].contains("counters.json") && notices[0].contains(&format!("{read_error:?}"))
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[derive(Default)]
    struct FakeClock(Mutex<std::time::Duration>);

    impl FakeClock {
        fn advance(&self, seconds: i64) {
            let mut now = self.0.lock().unwrap();
            if seconds >= 0 {
                *now += std::time::Duration::from_secs(seconds as u64);
            } else {
                *now -= std::time::Duration::from_secs(seconds.unsigned_abs());
            }
        }
    }

    impl EnergyClock for FakeClock {
        fn now(&self) -> std::time::Duration {
            *self.0.lock().unwrap()
        }
    }

    fn readings(value: Value) -> Map<String, Value> {
        value.as_object().unwrap().clone()
    }

    fn integrator(
        path: &std::path::Path,
        max_gap: std::time::Duration,
        clock: &Arc<FakeClock>,
    ) -> EnergyIntegrator {
        EnergyIntegrator::with_clock(Some(path.to_path_buf()), max_gap, clock.clone()).unwrap()
    }

    #[test]
    fn integrates_each_channel_with_the_trapezoidal_rule() {
        let dir =
            std::env::temp_dir().join(format!("pecron-energy-integrator-{}", uuid::Uuid::new_v4()));
        let clock = Arc::new(FakeClock::default());
        let mut energy = integrator(
            &dir.join("energy.json"),
            std::time::Duration::from_secs(7200),
            &clock,
        );
        assert_eq!(
            energy
                .update(
                    "DEV1",
                    &readings(json!({"ac_input":1000,"ac_output":500,"dc_output":100}))
                )
                .unwrap(),
            BTreeMap::from([
                ("ac_input".into(), 0.0),
                ("ac_output".into(), 0.0),
                ("dc_output".into(), 0.0)
            ])
        );
        clock.advance(3600);
        let totals = energy
            .update(
                "DEV1",
                &readings(json!({"ac_input":1000,"ac_output":1000,"dc_output":300})),
            )
            .unwrap();
        assert!((totals["ac_input"] - 1.0).abs() < 1e-12);
        assert!((totals["ac_output"] - 0.75).abs() < 1e-12);
        assert!((totals["dc_output"] - 0.2).abs() < 1e-12);
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn persisted_totals_reload_but_sampling_continuity_does_not() {
        let dir =
            std::env::temp_dir().join(format!("pecron-energy-restart-{}", uuid::Uuid::new_v4()));
        let path = dir.join("energy.json");
        let clock = Arc::new(FakeClock::default());
        let mut first = integrator(&path, std::time::Duration::from_secs(300), &clock);
        first
            .update(
                "DEV1",
                &readings(json!({"ac_input":600,"ac_output":300,"dc_output":120})),
            )
            .unwrap();
        clock.advance(60);
        let before = first
            .update(
                "DEV1",
                &readings(json!({"ac_input":600,"ac_output":300,"dc_output":120})),
            )
            .unwrap();
        drop(first);
        let mut restarted = integrator(
            &path,
            std::time::Duration::from_secs(300),
            &Arc::new(FakeClock::default()),
        );
        let after = restarted
            .update(
                "DEV1",
                &readings(json!({"ac_input":600,"ac_output":300,"dc_output":120})),
            )
            .unwrap();
        assert_eq!(after, before);
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 1);
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn unavailable_channels_break_only_their_own_continuity() {
        let dir = std::env::temp_dir().join(format!("pecron-energy-gap-{}", uuid::Uuid::new_v4()));
        let path = dir.join("energy.json");
        let clock = Arc::new(FakeClock::default());
        let mut energy = integrator(&path, std::time::Duration::from_secs(300), &clock);
        energy
            .update(
                "DEV",
                &readings(json!({"ac_input":1000,"ac_output":500,"dc_output":100})),
            )
            .unwrap();
        clock.advance(60);
        assert!(
            energy
                .update("DEV", &readings(json!({"ac_input":null,"ac_output":"bad"})))
                .unwrap()
                .is_empty()
        );
        clock.advance(60);
        let resumed = energy
            .update(
                "DEV",
                &readings(json!({"ac_input":1000,"ac_output":500,"dc_output":100})),
            )
            .unwrap();
        assert_eq!(resumed["ac_input"], 0.0);
        assert_eq!(resumed["ac_output"], 0.0);
        assert!((resumed["dc_output"] - 100.0 * 120.0 / 3_600_000.0).abs() < 1e-12);
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn default_gap_accepts_twenty_minute_sampling_and_rejects_long_gaps() {
        assert_eq!(DEFAULT_ENERGY_MAX_GAP, std::time::Duration::from_secs(1800));
        let dir = std::env::temp_dir().join(format!(
            "pecron-energy-default-gap-{}",
            uuid::Uuid::new_v4()
        ));
        let clock = Arc::new(FakeClock::default());
        let mut energy = integrator(&dir.join("energy.json"), DEFAULT_ENERGY_MAX_GAP, &clock);
        energy
            .update("E3600", &readings(json!({"ac_input":1000})))
            .unwrap();
        clock.advance(20 * 60);
        let total = energy
            .update("E3600", &readings(json!({"ac_input":1000})))
            .unwrap()["ac_input"];
        assert!((total - (1.0 / 3.0)).abs() < 1e-12);
        clock.advance(1801);
        let after_gap = energy
            .update("E3600", &readings(json!({"ac_input":1000})))
            .unwrap()["ac_input"];
        assert_eq!(after_gap, total);
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn nonpositive_time_and_excessive_gaps_do_not_integrate() {
        let dir = std::env::temp_dir().join(format!("pecron-energy-time-{}", uuid::Uuid::new_v4()));
        let clock = Arc::new(FakeClock(Mutex::new(std::time::Duration::from_secs(100))));
        let mut energy = integrator(
            &dir.join("energy.json"),
            std::time::Duration::from_secs(60),
            &clock,
        );
        energy
            .update("DEV", &readings(json!({"ac_input":1000})))
            .unwrap();
        assert_eq!(
            energy
                .update("DEV", &readings(json!({"ac_input":2000})))
                .unwrap()["ac_input"],
            0.0
        );
        clock.advance(-10);
        assert_eq!(
            energy
                .update("DEV", &readings(json!({"ac_input":2000})))
                .unwrap()["ac_input"],
            0.0
        );
        clock.advance(71);
        assert_eq!(
            energy
                .update("DEV", &readings(json!({"ac_input":2000})))
                .unwrap()["ac_input"],
            0.0
        );
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn devices_and_supported_channels_are_isolated() {
        let dir =
            std::env::temp_dir().join(format!("pecron-energy-devices-{}", uuid::Uuid::new_v4()));
        let path = dir.join("energy.json");
        let clock = Arc::new(FakeClock::default());
        let mut energy = integrator(&path, std::time::Duration::from_secs(300), &clock);
        energy
            .update("A", &readings(json!({"ac_input":1000,"dc_input":900})))
            .unwrap();
        energy
            .update("B", &readings(json!({"ac_input":2000})))
            .unwrap();
        clock.advance(180);
        assert!(
            (energy
                .update("A", &readings(json!({"ac_input":1000})))
                .unwrap()["ac_input"]
                - 0.05)
                .abs()
                < 1e-12
        );
        assert!(
            (energy
                .update("B", &readings(json!({"ac_input":2000})))
                .unwrap()["ac_input"]
                - 0.1)
                .abs()
                < 1e-12
        );
        let persisted: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert!((persisted["devices"]["A"]["ac_input"].as_f64().unwrap() - 0.05).abs() < 1e-12);
        assert!(persisted["devices"]["A"].get("dc_input").is_none());
        assert!(persisted["devices"].get("B").is_some());
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn malformed_state_is_ignored_and_values_are_bounded_to_known_channels() {
        let dir =
            std::env::temp_dir().join(format!("pecron-energy-invalid-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("energy.json");
        fs::write(&path, "not-json").unwrap();
        let clock = Arc::new(FakeClock::default());
        let mut energy = integrator(&path, std::time::Duration::from_secs(60), &clock);
        energy
            .update("DEV", &readings(json!({"ac_input":1000,"unknown":777})))
            .unwrap();
        clock.advance(60);
        energy
            .update("DEV", &readings(json!({"ac_input":1000})))
            .unwrap();
        let saved: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert!(saved["devices"]["DEV"].get("unknown").is_none());
        assert!(!fs::metadata(&path).unwrap().permissions().readonly());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        assert!(
            EnergyIntegrator::with_clock(Some(path.clone()), std::time::Duration::ZERO, clock)
                .is_err()
        );
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn environment_path_override_precedes_the_configured_state_path() {
        let environment = PathBuf::from("/tmp/env-energy.json");
        let configured = PathBuf::from("/tmp/config-energy.json");
        assert_eq!(
            super::preferred_state_path(Some(environment.clone()), Some(configured.clone())),
            Some(environment)
        );
        assert_eq!(
            super::preferred_state_path(None, Some(configured.clone())),
            Some(configured)
        );
        assert_eq!(super::preferred_state_path(None, None), None);
    }

    #[test]
    fn loaded_totals_reject_unknown_negative_and_non_finite_values() {
        let dir =
            std::env::temp_dir().join(format!("pecron-energy-sanitize-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("energy.json");
        fs::write(
            &path,
            r#"{"devices":{"DEV":{"ac_input":1.25,"ac_output":-1,"dc_output":"NaN","other":123}}}"#,
        )
        .unwrap();
        let clock = Arc::new(FakeClock::default());
        let mut energy = integrator(&path, std::time::Duration::from_secs(60), &clock);
        let loaded = energy
            .update(
                "DEV",
                &readings(json!({"ac_input":100,"ac_output":500,"dc_output":100})),
            )
            .unwrap();
        assert_eq!(loaded["ac_input"], 1.25);
        assert_eq!(loaded["ac_output"], 0.0);
        assert_eq!(loaded["dc_output"], 0.0);
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn failed_persistence_is_retried_after_the_path_recovers() {
        let root =
            std::env::temp_dir().join(format!("pecron-energy-retry-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&root).unwrap();
        let blocking_file = root.join("state-path");
        fs::write(&blocking_file, "block").unwrap();
        let path = blocking_file.join("energy.json");
        let clock = Arc::new(FakeClock::default());
        let mut energy = integrator(&path, std::time::Duration::from_secs(300), &clock);
        energy
            .update("DEV", &readings(json!({"ac_input":1000})))
            .unwrap();
        clock.advance(60);
        assert!(
            energy
                .update("DEV", &readings(json!({"ac_input":1000})))
                .is_err()
        );

        fs::remove_file(&blocking_file).unwrap();
        fs::create_dir_all(&blocking_file).unwrap();
        energy
            .update("DEV", &readings(json!({"ac_input":1000})))
            .unwrap();
        let persisted: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert!(persisted["devices"]["DEV"]["ac_input"].as_f64().unwrap() > 0.0);
        let _ = fs::remove_dir_all(root);
    }
}
