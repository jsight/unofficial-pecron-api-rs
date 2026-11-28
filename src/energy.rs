//! Optional, persisted power-to-energy integration for Home Assistant.
//!
//! Energy is integrated only from observed AC input, AC output and DC output
//! power. Sampling is monotonic and process-local; cumulative kWh totals are
//! persisted atomically, while gaps across a process restart are not guessed.

use std::{
    collections::{BTreeMap, HashMap},
    env,
    fs::{self, OpenOptions},
    io::Write,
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

impl EnergyClock for SystemEnergyClock {
    fn now(&self) -> Duration {
        self.start.elapsed()
    }
}

#[derive(Debug, Clone, Copy)]
struct Sample {
    at: Duration,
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

        let observed_at = self.clock.now();
        let totals = self.totals.entry(device_key.to_owned()).or_default();
        let samples = self.samples.entry(device_key.to_owned()).or_default();
        let mut available = BTreeMap::new();
        let mut changed = false;

        for channel in ENERGY_CHANNELS {
            let Some(raw) = readings.get(channel) else {
                continue;
            };
            let Some(watts) = valid_power(raw) else {
                samples.remove(channel);
                continue;
            };

            let total = totals.entry(channel.to_owned()).or_insert(0.0);
            let previous = samples.insert(
                channel.to_owned(),
                Sample {
                    at: observed_at,
                    watts,
                },
            );
            available.insert(channel.to_owned(), *total);

            let Some(previous) = previous else {
                continue;
            };
            let Some(elapsed) = observed_at.checked_sub(previous.at) else {
                continue;
            };
            if elapsed.is_zero() || elapsed > self.max_gap {
                continue;
            }

            let elapsed_ms = elapsed.as_secs_f64();
            let increment = ((previous.watts + watts) / 2.0) * elapsed_ms / 3_600_000.0;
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
        if self.dirty {
            self.save_totals()?;
            self.dirty = false;
        }
        Ok(available)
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
        let payload = serde_json::to_vec_pretty(&json!({"devices": self.totals}))?;
        let temporary = temporary_path(&self.path);
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }

        let result = (|| {
            let mut file = options.open(&temporary).map_err(|_| {
                PecronError::InvalidInput("energy counter state file cannot be created".into())
            })?;
            file.write_all(&payload).map_err(|_| {
                PecronError::InvalidInput("energy counter state file cannot be written".into())
            })?;
            file.sync_all().map_err(|_| {
                PecronError::InvalidInput("energy counter state file cannot be synced".into())
            })?;
            drop(file);
            fs::rename(&temporary, &self.path).map_err(|_| {
                PecronError::InvalidInput("energy counter state file cannot be replaced".into())
            })?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&self.path, fs::Permissions::from_mode(0o600)).map_err(
                    |_| {
                        PecronError::InvalidInput(
                            "energy counter state permissions cannot be restricted".into(),
                        )
                    },
                )?;
            }
            Ok(())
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
    let path = match preferred_state_path(environment_path, configured_path) {
        Some(path) => path,
        None => default_state_path()?,
    };
    expand_home(path)
}

fn preferred_state_path(
    environment_path: Option<PathBuf>,
    configured_path: Option<PathBuf>,
) -> Option<PathBuf> {
    environment_path.or(configured_path)
}

fn default_state_path() -> Result<PathBuf> {
    let home = env::var_os("HOME")
        .or_else(|| env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .ok_or_else(|| {
            PecronError::InvalidInput("cannot locate a home directory for energy state".into())
        })?;
    Ok(home.join(ENERGY_STATE_FILE))
}

fn expand_home(path: PathBuf) -> Result<PathBuf> {
    let text = path.to_string_lossy();
    if text == "~" || text.starts_with("~/") || text.starts_with("~\\") {
        let home = env::var_os("HOME")
            .or_else(|| env::var_os("USERPROFILE"))
            .map(PathBuf::from)
            .ok_or_else(|| {
                PecronError::InvalidInput("cannot expand home in energy state path".into())
            })?;
        if text == "~" {
            return Ok(home);
        }
        let suffix = text[2..].replace('\\', std::path::MAIN_SEPARATOR_STR);
        return Ok(home.join(suffix));
    }
    Ok(path)
}

fn load_totals(path: &Path) -> BTreeMap<String, BTreeMap<String, f64>> {
    let Ok(payload) = fs::read(path) else {
        return BTreeMap::new();
    };
    let Ok(payload) = serde_json::from_slice::<Value>(&payload) else {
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
            if let Some(value) = raw_channels.get(channel).and_then(valid_energy) {
                channels.insert(channel.to_owned(), value);
            }
        }
        if !channels.is_empty() {
            totals.insert(device_key.clone(), channels);
        }
    }
    totals
}

fn valid_power(raw: &Value) -> Option<f64> {
    numeric_value(raw).filter(|value| value.is_finite() && *value >= 0.0)
}

fn valid_energy(raw: &Value) -> Option<f64> {
    numeric_value(raw).filter(|value| value.is_finite() && *value >= 0.0)
}

fn numeric_value(raw: &Value) -> Option<f64> {
    raw.as_f64()
        .or_else(|| raw.as_str()?.trim().parse::<f64>().ok())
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
