//! Explicit, persisted automation rules adapted from `pecron-monitor`.
//!
//! Constructing an [`AutomationEngine`] only reads state. Rules run only when
//! the host calls [`AutomationEngine::evaluate`], and control actions are sent
//! only through the supplied [`RuleActionExecutor`]. External commands use
//! argv without a shell and require an explicitly installed command executor.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    env, fs,
    io::Write,
    path::{Path, PathBuf},
    process::Stdio,
    sync::{Arc, RwLock},
    time::Duration,
};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    process::Command as TokioCommand,
    sync::{Mutex as AsyncMutex, OwnedMutexGuard},
    time::Instant,
};

use crate::{
    ControlAlias, ControlRouter, Device, PecronError, Result, TslProperty,
    config::{RuleConfig, RuleStateConfig},
    telemetry::DeviceTelemetry,
};

const RULE_STATE_ENV: &str = "PECRON_RULE_STATE_PATH";
const RULE_STATE_FILE: &str = ".pecron-monitor-rules.json";
const DEFAULT_STATE_VARIABLE: &str = "default";
const MAX_RULE_COMMAND_INPUT_BYTES: usize = 1024 * 1024;
const MAX_RULE_COMMAND_OUTPUT_BYTES: usize = 64 * 1024;
const MAX_RULE_COMMAND_REPORT_BYTES: usize = 4 * 1024;
const MAX_RULE_COMMAND_REDACTIONS: usize = 128;
const RULE_COMMAND_CLEANUP_GRACE: Duration = Duration::from_millis(200);
const TRIGGER_KEYS: [&str; 11] = [
    "init",
    "battery_below",
    "battery_above",
    "voltage_below",
    "voltage_above",
    "input_power_below",
    "input_power_above",
    "output_power_below",
    "output_power_above",
    "schedule",
    "schedule_between",
];
/// Persisted named state variables shared by automation rules.
#[derive(Debug, Clone)]
pub struct RuleStateStore {
    path: PathBuf,
    states: BTreeMap<String, String>,
}

impl RuleStateStore {
    /// Load persisted state, supporting both the upstream multi-state format
    /// and the earlier `{ "state": "..." }` file.
    pub fn new(config: &RuleStateConfig, legacy_path: Option<&Path>) -> Result<Self> {
        let path = resolve_rule_state_path(config.path.as_deref(), legacy_path)?;
        let initial = initial_states(&config.initial_state);
        let states = load_rule_states(&path)?.unwrap_or(initial);
        Ok(Self { path, states })
    }

    /// Current state values keyed by variable name.
    pub fn states(&self) -> &BTreeMap<String, String> {
        &self.states
    }

    /// Effective path used for persisted rule state.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Apply a legacy string or a map of named state updates and persist only
    /// when at least one value changes.
    pub fn set(&mut self, value: &Value) -> Result<bool> {
        let updates = state_updates(value)?;
        let mut candidate = self.states.clone();
        let mut changed = false;
        for (key, value) in updates {
            if candidate.get(&key) != Some(&value) {
                candidate.insert(key, value);
                changed = true;
            }
        }
        if changed {
            self.save(&candidate)?;
            self.states = candidate;
        }
        Ok(changed)
    }

    fn save(&self, states: &BTreeMap<String, String>) -> Result<()> {
        let payload = json!({
            "states": states,
            "updated_at": crate::output_state::utc_timestamp(SystemTimeNow::unix_seconds()),
        });
        atomic_private_json(&self.path, &payload, "rule-state")
    }
}

/// A rule is eligible to control only codes explicitly advertised for this
/// target. The executor performs a second TSL writability check before writes.
#[derive(Debug, Clone)]
pub struct RuleDevice {
    pub device_key: String,
    pub controls: BTreeSet<String>,
}

impl RuleDevice {
    pub fn new(device_key: impl Into<String>, controls: impl IntoIterator<Item = String>) -> Self {
        Self {
            device_key: device_key.into(),
            controls: controls.into_iter().collect(),
        }
    }
}

/// Process-local control metadata shared by the automatic cloud recovery
/// controller, managed rule eligibility, and routed writes. A per-device
/// lease keeps a control write and a recovery catalog handoff ordered without
/// temporarily hiding unrelated devices' catalogs.
#[derive(Default)]
struct ManagedControlCatalogState {
    properties_by_device: HashMap<String, Vec<TslProperty>>,
    versions_by_device: HashMap<String, u64>,
    route_floors_by_device: HashMap<String, u64>,
}

#[derive(Debug)]
struct ManagedRuleCatalogSnapshot {
    devices: Vec<RuleDevice>,
    unavailable_devices: Vec<String>,
    versions: HashMap<String, u64>,
}

impl ManagedRuleCatalogSnapshot {
    fn version_for(&self, device_key: &str) -> Option<u64> {
        self.versions.get(&device_key.to_ascii_lowercase()).copied()
    }
}

#[derive(Clone, Default)]
pub(crate) struct ManagedControlCatalog {
    state: Arc<RwLock<ManagedControlCatalogState>>,
    device_write_locks: Arc<AsyncMutex<HashMap<String, Arc<AsyncMutex<()>>>>>,
}

impl ManagedControlCatalog {
    pub(crate) fn new(properties_by_device: HashMap<String, Vec<TslProperty>>) -> Self {
        let versions_by_device = properties_by_device
            .keys()
            .map(|key| (key.to_ascii_lowercase(), 1))
            .collect();
        Self {
            state: Arc::new(RwLock::new(ManagedControlCatalogState {
                properties_by_device,
                versions_by_device,
                route_floors_by_device: HashMap::new(),
            })),
            device_write_locks: Arc::new(AsyncMutex::new(HashMap::new())),
        }
    }

    pub(crate) async fn lock_device(&self, device_key: &str) -> OwnedMutexGuard<()> {
        let lock = {
            let mut locks = self.device_write_locks.lock().await;
            locks
                .entry(device_key.to_ascii_lowercase())
                .or_insert_with(|| Arc::new(AsyncMutex::new(())))
                .clone()
        };
        lock.lock_owned().await
    }

    pub(crate) async fn remove_device(&self, device_key: &str) {
        let _lease = self.lock_device(device_key).await;
        let mut state = self
            .state
            .write()
            .expect("managed rule control catalog lock is not poisoned");
        state
            .properties_by_device
            .retain(|key, _| !key.eq_ignore_ascii_case(device_key));
        bump_catalog_version(&mut state.versions_by_device, device_key);
    }

    pub(crate) async fn replace_device(&self, device_key: &str, properties: Vec<TslProperty>) {
        self.replace_device_at(device_key, properties, None).await;
    }

    pub(crate) async fn replace_cloud_device(
        &self,
        device_key: &str,
        properties: Vec<TslProperty>,
        floor: u64,
    ) {
        self.replace_device_at(device_key, properties, Some(floor))
            .await;
    }

    async fn replace_device_at(
        &self,
        device_key: &str,
        properties: Vec<TslProperty>,
        floor: Option<u64>,
    ) {
        let _lease = self.lock_device(device_key).await;
        let mut state = self
            .state
            .write()
            .expect("managed rule control catalog lock is not poisoned");
        state
            .properties_by_device
            .retain(|key, _| !key.eq_ignore_ascii_case(device_key));
        state
            .properties_by_device
            .insert(device_key.to_owned(), properties);
        if let Some(floor) = floor {
            state
                .route_floors_by_device
                .insert(device_key.to_owned(), floor);
        }
        bump_catalog_version(&mut state.versions_by_device, device_key);
    }

    #[cfg(test)]
    pub(crate) fn replace_all(&self, properties_by_device: HashMap<String, Vec<TslProperty>>) {
        let mut state = self
            .state
            .write()
            .expect("managed rule control catalog lock is not poisoned");
        let keys = state
            .properties_by_device
            .keys()
            .chain(properties_by_device.keys())
            .cloned()
            .collect::<HashSet<_>>();
        state.properties_by_device = properties_by_device;
        for key in keys {
            bump_catalog_version(&mut state.versions_by_device, &key);
        }
    }

    pub(crate) fn properties_for(&self, device_key: &str) -> Option<Vec<TslProperty>> {
        self.state
            .read()
            .expect("managed rule control catalog lock is not poisoned")
            .properties_by_device
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(device_key))
            .map(|(_, properties)| properties.clone())
    }

    fn version_for(&self, device_key: &str) -> u64 {
        self.state
            .read()
            .expect("managed rule control catalog lock is not poisoned")
            .versions_by_device
            .get(&device_key.to_ascii_lowercase())
            .copied()
            .unwrap_or_default()
    }

    fn rule_snapshot(&self, configured: &[RuleDevice]) -> ManagedRuleCatalogSnapshot {
        let state = self
            .state
            .read()
            .expect("managed rule control catalog lock is not poisoned");
        let mut devices = Vec::with_capacity(configured.len());
        let mut unavailable_devices = Vec::new();
        let mut versions = HashMap::with_capacity(configured.len());
        for device in configured {
            let normalized_key = device.device_key.to_ascii_lowercase();
            versions.insert(
                normalized_key.clone(),
                state
                    .versions_by_device
                    .get(&normalized_key)
                    .copied()
                    .unwrap_or_default(),
            );
            let properties = state
                .properties_by_device
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(&device.device_key))
                .map(|(_, properties)| properties);
            if let Some(properties) = properties {
                devices.push(RuleDevice::new(
                    device.device_key.clone(),
                    properties
                        .iter()
                        .filter(|property| property.writable)
                        .map(|property| property.code.clone()),
                ));
            } else {
                unavailable_devices.push(device.device_key.clone());
                devices.push(RuleDevice::new(
                    device.device_key.clone(),
                    std::iter::empty::<String>(),
                ));
            }
        }
        ManagedRuleCatalogSnapshot {
            devices,
            unavailable_devices,
            versions,
        }
    }
}

fn bump_catalog_version(versions: &mut HashMap<String, u64>, device_key: &str) {
    let version = versions.entry(device_key.to_ascii_lowercase()).or_default();
    *version = version.saturating_add(1);
}

/// Input to one deterministic rule evaluation cycle.
pub struct RuleEvaluationContext<'a> {
    pub device_key: &'a str,
    pub telemetry: &'a Value,
    /// Battery percent resolved by the caller; use `-1` when unavailable.
    pub battery_percent: i64,
    /// Wall-clock epoch seconds used for cooldown comparisons.
    pub now_unix_seconds: f64,
    /// Local time in strict `HH:MM` format for schedule conditions.
    pub local_time: &'a str,
    pub init: bool,
}

#[derive(Debug, Clone, Copy)]
enum RuleClockValue {
    UnixSeconds(f64),
    UnixNanos(u64),
}

impl RuleClockValue {
    fn seconds(self) -> f64 {
        match self {
            Self::UnixSeconds(seconds) => seconds,
            Self::UnixNanos(nanos) => nanos as f64 / 1_000_000_000.0,
        }
    }

    fn cooldown_elapsed(self, previous: Self, cooldown_minutes: u64) -> bool {
        match (previous, self) {
            (Self::UnixNanos(previous), Self::UnixNanos(current)) => {
                let Some(elapsed) = current.checked_sub(previous) else {
                    return false;
                };
                let cooldown_nanos = u128::from(cooldown_minutes)
                    .saturating_mul(60)
                    .saturating_mul(1_000_000_000);
                u128::from(elapsed) >= cooldown_nanos
            }
            (previous, current) => {
                current.seconds() - previous.seconds() >= cooldown_minutes as f64 * 60.0
            }
        }
    }
}

/// Per-device data passed to the single startup-rule pass.
pub struct InitialDeviceSnapshot<'a> {
    pub device_key: &'a str,
    pub telemetry: &'a Value,
    pub battery_percent: i64,
}

/// An explicit request to invoke an external command.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuleCommandRequest {
    pub argv: Vec<String>,
    pub timeout: Duration,
    pub context: Value,
}

/// Result summary for a rule that passed its state, trigger, and cooldown gates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuleExecution {
    pub rule_name: String,
    pub target_device_key: String,
    pub actions_completed: Vec<String>,
    pub error: Option<String>,
}

impl RuleExecution {
    fn record_error(&mut self, message: String) {
        if let Some(error) = self.error.as_mut() {
            error.push('\n');
            error.push_str(&message);
        } else {
            self.error = Some(message);
        }
    }
}

/// Result of a routed rule switch. Declines allow later actions in the rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuleControlOutcome {
    Applied,
    Declined,
    ReadbackMismatch,
}

impl RuleControlOutcome {
    fn into_legacy_result(self) -> Result<()> {
        match self {
            Self::Applied | Self::ReadbackMismatch => Ok(()),
            Self::Declined => Err(crate::controls::no_control_transport()),
        }
    }
}

/// Host boundary for concrete output controls and optional command actions.
#[async_trait]
pub trait RuleActionExecutor: Send + Sync {
    async fn set_control(
        &self,
        device_key: &str,
        control: ControlAlias,
        enabled: bool,
    ) -> Result<()>;

    /// Perform a managed rule control only if the catalog version used for
    /// eligibility is still current. Ordinary executors can ignore the
    /// version; recovery-aware executors reject stale decisions.
    async fn set_control_if_catalog_version(
        &self,
        device_key: &str,
        control: ControlAlias,
        enabled: bool,
        _expected_version: Option<u64>,
    ) -> Result<()> {
        self.set_control(device_key, control, enabled).await
    }

    /// Attempt a switch and distinguish a definite decline from an error.
    /// Existing host executors can keep returning success or an error.
    async fn attempt_control_if_catalog_version(
        &self,
        device_key: &str,
        control: ControlAlias,
        enabled: bool,
        expected_version: Option<u64>,
    ) -> Result<RuleControlOutcome> {
        self.set_control_if_catalog_version(device_key, control, enabled, expected_version)
            .await?;
        Ok(RuleControlOutcome::Applied)
    }

    /// Validate catalog-backed negative eligibility decisions. Recovery-aware
    /// executors serialize this check with catalog replacement and reject a
    /// stale snapshot even when it would otherwise skip dispatching a write.
    async fn validate_catalog_version(
        &self,
        _device_key: &str,
        _expected_version: Option<u64>,
    ) -> Result<()> {
        Ok(())
    }

    async fn run_command(&self, _request: RuleCommandRequest) -> Result<()> {
        Err(PecronError::InvalidInput(
            "run_command requires an explicitly configured command executor".into(),
        ))
    }
}

/// Optional boundary for command execution. No process runs unless this is
/// explicitly supplied to [`RoutedRuleExecutor`].
#[async_trait]
pub trait RuleCommandExecutor: Send + Sync {
    async fn execute(&self, request: RuleCommandRequest) -> Result<()>;
}

/// Shell-free process executor with bounded runtime and captured output.
pub struct ProcessRuleCommandExecutor {
    pub maximum_timeout: Duration,
}

/// Bounded and sanitized text from a completed rule command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuleCommandOutput {
    pub stdout: Option<String>,
    pub stderr: Option<String>,
}

struct ReportingRuleCommandExecutor<F> {
    process: ProcessRuleCommandExecutor,
    report: F,
}

impl ProcessRuleCommandExecutor {
    /// Report nonempty completed output before returning success or an exit
    /// error. The callback runs synchronously and should return promptly.
    pub fn with_output_reporter<F>(self, report: F) -> impl RuleCommandExecutor
    where
        F: Fn(RuleCommandOutput) + Send + Sync,
    {
        ReportingRuleCommandExecutor {
            process: self,
            report,
        }
    }
}

impl Default for ProcessRuleCommandExecutor {
    fn default() -> Self {
        Self {
            maximum_timeout: Duration::from_secs(300),
        }
    }
}

#[async_trait]
impl RuleCommandExecutor for ProcessRuleCommandExecutor {
    async fn execute(&self, request: RuleCommandRequest) -> Result<()> {
        self.execute_command(&request, None).await
    }
}

#[async_trait]
impl<F: Fn(RuleCommandOutput) + Send + Sync> RuleCommandExecutor
    for ReportingRuleCommandExecutor<F>
{
    async fn execute(&self, request: RuleCommandRequest) -> Result<()> {
        self.process
            .execute_command(&request, Some(&self.report))
            .await
    }
}

impl ProcessRuleCommandExecutor {
    async fn execute_command(
        &self,
        request: &RuleCommandRequest,
        report: Option<&(dyn Fn(RuleCommandOutput) + Send + Sync)>,
    ) -> Result<()> {
        if request.argv.is_empty() || request.argv[0].is_empty() {
            return Err(PecronError::InvalidInput(
                "run_command cannot be empty".into(),
            ));
        }
        if request.timeout.is_zero() || request.timeout > self.maximum_timeout {
            return Err(PecronError::InvalidInput(format!(
                "run_command timeout must be between 1 and {} seconds",
                self.maximum_timeout.as_secs()
            )));
        }
        let executable = request.argv[0].clone();
        let deadline = Instant::now().checked_add(request.timeout).ok_or_else(|| {
            PecronError::InvalidInput(
                "run_command timeout exceeds the supported monotonic clock range".into(),
            )
        })?;
        let output = tokio::time::timeout_at(deadline, run_process(request, deadline))
            .await
            .map_err(|_| rule_command_timeout(&executable))??;
        if let Some(report) = report {
            let output = sanitize_rule_command_output(request, &output.stdout, &output.stderr);
            if output.stdout.is_some() || output.stderr.is_some() {
                report(output);
            }
        }
        if !output.status.success() {
            let status = output
                .status
                .code()
                .map_or_else(|| "signal".to_owned(), |code| code.to_string());
            return Err(PecronError::Command {
                message: format!("command exited with status {status}: {executable}"),
                code: output.status.code().map(i64::from),
            });
        }
        Ok(())
    }
}

fn sanitize_rule_command_output(
    request: &RuleCommandRequest,
    stdout: &[u8],
    stderr: &[u8],
) -> RuleCommandOutput {
    if stdout.is_empty() && stderr.is_empty() {
        return RuleCommandOutput {
            stdout: None,
            stderr: None,
        };
    }
    let input = request.context.to_string();
    let mut sensitive = request
        .argv
        .iter()
        .skip(1)
        .map(String::as_str)
        .collect::<Vec<_>>();
    collect_rule_command_secrets(&request.context, &mut sensitive, false);
    let environment = env::vars_os()
        .filter(|(key, _)| crate::diagnostics::sensitive_key(&key.to_string_lossy()))
        .filter_map(|(_, value)| value.into_string().ok().map(crate::SecretString::new))
        .take(MAX_RULE_COMMAND_REDACTIONS + 1)
        .collect::<Vec<_>>();
    sensitive.extend(environment.iter().map(crate::SecretString::expose_secret));
    let sanitize = |bytes: &[u8]| {
        let text = String::from_utf8_lossy(bytes);
        let text = strip_rule_output_controls(&text);
        let text = text.trim();
        if text.is_empty() {
            return None;
        }
        if sensitive.len() > MAX_RULE_COMMAND_REDACTIONS {
            return Some("[REDACTED command output]".to_owned());
        }
        if serde_json::from_str::<Value>(text).is_ok_and(|value| value == request.context) {
            return None;
        }
        if input.len() > text.len()
            && input.starts_with(text)
            && bytes.len() == MAX_RULE_COMMAND_OUTPUT_BYTES
        {
            return Some("[REDACTED command input]".to_owned());
        }
        let text = redact_rule_output_json(
            text,
            &request.context,
            bytes.len() == MAX_RULE_COMMAND_OUTPUT_BYTES,
        );
        let text = strip_rule_output_controls(&text);
        let text = redact_rule_output_text(&text, &input, &sensitive);
        let text = text
            .lines()
            .filter_map(sanitize_rule_command_line)
            .collect::<Vec<_>>()
            .join(" | ");
        if text.is_empty() {
            return None;
        }
        let truncated = text.len() > MAX_RULE_COMMAND_REPORT_BYTES
            || bytes.len() == MAX_RULE_COMMAND_OUTPUT_BYTES;
        if !truncated {
            return Some(text);
        }
        const SUFFIX: &str = " … [truncated]";
        let mut end = text.len().min(MAX_RULE_COMMAND_REPORT_BYTES - SUFFIX.len());
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        Some(format!("{}{SUFFIX}", &text[..end]))
    };
    RuleCommandOutput {
        stdout: sanitize(stdout),
        stderr: sanitize(stderr),
    }
}

fn collect_rule_command_secrets<'a>(value: &'a Value, secrets: &mut Vec<&'a str>, sensitive: bool) {
    if secrets.len() > MAX_RULE_COMMAND_REDACTIONS {
        return;
    }
    match value {
        Value::Object(fields) => {
            for (key, child) in fields {
                collect_rule_command_secrets(
                    child,
                    secrets,
                    sensitive || crate::diagnostics::sensitive_key(key),
                );
            }
        }
        Value::Array(values) => {
            for child in values {
                collect_rule_command_secrets(child, secrets, sensitive);
            }
        }
        Value::String(value) if sensitive => secrets.push(value),
        _ => {}
    }
}

fn sanitize_rule_command_line(line: &str) -> Option<String> {
    let line = line.trim();
    if line.is_empty() {
        return None;
    }
    if let Ok(value @ (Value::Object(_) | Value::Array(_))) = serde_json::from_str::<Value>(line) {
        let json = crate::diagnostics::redact_sensitive_value(&value).to_string();
        return Some(strip_rule_output_controls(&json));
    }
    if line.split_inclusive([':', '=']).any(|part| {
        let Some(key) = part.strip_suffix([':', '=']) else {
            return false;
        };
        key.rsplit(|c: char| !c.is_ascii_alphanumeric() && !matches!(c, '_' | '-'))
            .find(|word| !word.is_empty())
            .is_some_and(crate::diagnostics::sensitive_key)
    }) {
        return Some("[REDACTED credential output]".to_owned());
    }
    Some(line.to_owned())
}

fn strip_rule_output_controls(text: &str) -> String {
    text.chars()
        .filter(|c| {
            *c == '\n'
                || (!c.is_control()
                    && !matches!(c, '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}'))
        })
        .collect()
}

fn redact_rule_output_json(mut text: &str, context: &Value, capture_limit_reached: bool) -> String {
    let mut output = String::with_capacity(text.len());
    let mut attempts = 0;
    while let Some(start) = text.find(['{', '[']) {
        attempts += 1;
        if attempts > MAX_RULE_COMMAND_REDACTIONS {
            return "[REDACTED command output]".to_owned();
        }
        output.push_str(&text[..start]);
        text = &text[start..];
        let mut values = serde_json::Deserializer::from_str(text).into_iter::<Value>();
        match values.next() {
            Some(Ok(value)) => {
                let end = values.byte_offset();
                if value == *context {
                    output.push_str("[REDACTED command input]");
                } else {
                    let redacted = crate::diagnostics::redact_sensitive_value(&value);
                    output.push_str(&redacted.to_string());
                }
                text = &text[end..];
            }
            Some(Err(error)) if capture_limit_reached && error.is_eof() => {
                output.push_str("[REDACTED incomplete JSON]");
                return output;
            }
            _ => {
                output.push_str(&text[..1]);
                text = &text[1..];
            }
        }
    }
    output.push_str(text);
    output
}

#[cfg(test)]
mod rule_command_output_tests {
    use super::*;

    #[test]
    fn rule_command_success_preserves_bounded_output_reports_without_credentials() {
        let request = RuleCommandRequest {
            argv: vec!["test".into(), "argument-secret".into()],
            timeout: Duration::from_secs(1),
            context: json!({"rule":"test", "data":{"api_key":"context-credential", "password":"abcdef"}}),
        };
        let stdout = format!(
            "ready\nreceived context:\n{}\nauth result context-credential and argument-secret and abc\0def\napi_token=unlabeled-value\n\x1b[31mtext",
            serde_json::to_string_pretty(&request.context).unwrap()
        );
        let reports = sanitize_rule_command_output(
            &request,
            stdout.as_bytes(),
            br#"{"password":"output-password","message":"hello\u202e\u009b"}"#,
        );
        let stdout = reports.stdout.unwrap();
        assert!(stdout.starts_with("ready | "));
        assert!(stdout.contains("[REDACTED]"));
        assert!(!stdout.contains('\x1b'));
        for secret in [
            "context-credential",
            "argument-secret",
            "abcdef",
            "unlabeled-value",
            "\"rule\"",
        ] {
            assert!(!stdout.contains(secret));
        }
        let stderr = reports.stderr.unwrap();
        assert!(stderr.contains("hello"));
        assert!(!stderr.contains("output-password"));
        assert!(!stderr.contains(['\u{202e}', '\u{009b}']));
        let pretty_input = serde_json::to_string_pretty(&request.context).unwrap();
        assert!(
            sanitize_rule_command_output(&request, pretty_input.as_bytes(), b"")
                .stdout
                .is_none()
        );
    }

    #[test]
    fn rule_command_success_preserves_bounded_output_reports_redacts_encoded_values() {
        let secret = "abc\"xyz\\quoted\ncontinuation";
        let request = RuleCommandRequest {
            argv: vec!["test".into(), secret.into()],
            timeout: Duration::from_secs(1),
            context: json!({}),
        };
        let json_output = json!({"message": secret}).to_string();
        let incomplete = format!(
            r#"ready {{"output":"{}"#,
            "a".repeat(MAX_RULE_COMMAND_OUTPUT_BYTES)
        );
        let out = sanitize_rule_command_output(
            &request,
            &incomplete.as_bytes()[..MAX_RULE_COMMAND_OUTPUT_BYTES],
            json_output.as_bytes(),
        );
        let stderr: Value = serde_json::from_str(out.stderr.as_deref().unwrap()).unwrap();
        assert_eq!(stderr["message"], "[REDACTED]");
        assert_eq!(
            out.stdout.as_deref(),
            Some("ready [REDACTED incomplete JSON] … [truncated]")
        );
    }
}

fn redact_rule_output_text(text: &str, input: &str, sensitive: &[&str]) -> String {
    let mut masked = vec![false; text.len()];
    let mut mark = |needle: &str| {
        // Match only the original bytes. Inserted redaction markers must
        // never become input to another replacement.
        if needle.is_empty() {
            return;
        }
        for (start, _) in text.match_indices(needle) {
            masked[start..start + needle.len()].fill(true);
        }
    };
    if input.len() > 2 {
        mark(input);
    }
    for &secret in sensitive {
        let plain = strip_rule_output_controls(secret);
        mark(&plain);
        for value in [secret, plain.as_str()] {
            let encoded = serde_json::to_string(value).expect("serializing a string cannot fail");
            let escaped = &encoded[1..encoded.len() - 1];
            if escaped != plain {
                mark(escaped);
            }
        }
    }
    let mut result = String::with_capacity(text.len());
    let mut hidden = false;
    for (index, c) in text.char_indices() {
        if masked[index] {
            if !hidden {
                result.push_str("[REDACTED]");
            }
            hidden = true;
        } else {
            result.push(c);
            hidden = false;
        }
    }
    result
}

async fn run_process(
    request: &RuleCommandRequest,
    deadline: Instant,
) -> Result<std::process::Output> {
    let executable = request.argv[0].clone();
    if Instant::now() >= deadline {
        return Err(rule_command_timeout(&executable));
    }
    let payload = serde_json::to_vec(&request.context)?;
    if payload.len() > MAX_RULE_COMMAND_INPUT_BYTES {
        return Err(PecronError::InvalidInput(
            "rule command context exceeds 1 MiB".into(),
        ));
    }
    if Instant::now() >= deadline {
        return Err(rule_command_timeout(&executable));
    }
    #[cfg(windows)]
    let windows_job = WindowsJob::create().map_err(|error| PecronError::Command {
        message: format!("could not create rule command process job: {error}"),
        code: None,
    })?;
    let mut command = TokioCommand::new(&executable);
    command
        .args(&request.argv[1..])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    configure_process_tree(&mut command);
    let mut child = command.spawn().map_err(|error| PecronError::Command {
        message: format!("could not start rule command {executable}: {error}"),
        code: None,
    })?;
    let Some(child_pid) = child.id() else {
        return Err(PecronError::Command {
            message: "could not identify rule command process".into(),
            code: None,
        });
    };
    #[cfg(windows)]
    if let Err(error) = windows_job.assign(&child) {
        let _ = child.start_kill();
        let _ = tokio::time::timeout(RULE_COMMAND_CLEANUP_GRACE, child.wait()).await;
        return Err(PecronError::Command {
            message: format!("could not isolate rule command process tree: {error}"),
            code: None,
        });
    }
    #[cfg(windows)]
    match WindowsJob::resume_suspended_process(child_pid, deadline) {
        Ok(true) => {}
        Ok(false) => {
            // The process has remained suspended while it was assigned to the
            // job. Expiry before ResumeThread means user code never ran.
            windows_job.terminate();
            let _ = child.start_kill();
            let _ = tokio::time::timeout(RULE_COMMAND_CLEANUP_GRACE, child.wait()).await;
            return Err(rule_command_timeout(&executable));
        }
        Err(error) => {
            windows_job.terminate();
            let _ = child.start_kill();
            let _ = tokio::time::timeout(RULE_COMMAND_CLEANUP_GRACE, child.wait()).await;
            return Err(PecronError::Command {
                message: format!("could not start isolated rule command process: {error}"),
                code: None,
            });
        }
    }
    #[cfg(unix)]
    let mut process_tree = ProcessTreeGuard::new(child_pid);
    #[cfg(windows)]
    let mut process_tree = ProcessTreeGuard::new(windows_job);
    if Instant::now() >= deadline {
        terminate_process_tree(&mut child, &mut process_tree).await;
        return Err(rule_command_timeout(&executable));
    }

    let stdin = child.stdin.take();
    let stdout = child.stdout.take().expect("piped stdout configured");
    let stderr = child.stderr.take().expect("piped stderr configured");
    let completed = tokio::time::timeout_at(deadline, async {
        // Drain/finish stdio before reaping the root process. A descendant
        // that escaped the Unix process group can keep these pipes open after
        // the root exits; retaining the Child keeps its PID/PGID from being
        // recycled before timeout cleanup signals the original group.
        let (input_result, stdout_result, stderr_result) = tokio::join!(
            write_rule_command_input(stdin, payload),
            read_capped(stdout),
            read_capped(stderr),
        );
        let status = child.wait().await;
        // On Unix, wait may reap the process-group leader. Disarm before this
        // future can return, so later deadline/error handling cannot signal a
        // process group whose numeric ID may already have been reused.
        #[cfg(unix)]
        process_tree.disarm();
        (status, input_result, stdout_result, stderr_result)
    })
    .await;
    let (status, input_result, stdout_result, stderr_result) = match completed {
        Ok(completed) if completion_is_before_deadline(deadline, Instant::now()) => completed,
        Err(_) => {
            // timeout_at drops the wait and I/O futures before this cleanup.
            // That closes our pipe handles even if a descendant escaped the
            // Unix process group and still owns inherited copies.
            terminate_process_tree(&mut child, &mut process_tree).await;
            return Err(rule_command_timeout(&executable));
        }
        Ok(_) => {
            terminate_process_tree(&mut child, &mut process_tree).await;
            return Err(rule_command_timeout(&executable));
        }
    };
    let status = status.map_err(|error| PecronError::Command {
        message: format!("could not wait for rule command: {error}"),
        code: None,
    })?;
    if status.success() {
        input_result.map_err(|error| PecronError::Command {
            message: format!("could not write rule command input: {error}"),
            code: None,
        })?;
    }
    let stdout = stdout_result.map_err(|error| PecronError::Command {
        message: format!("could not read rule command stdout: {error}"),
        code: None,
    })?;
    let stderr = stderr_result.map_err(|error| PecronError::Command {
        message: format!("could not read rule command stderr: {error}"),
        code: None,
    })?;
    process_tree.disarm();
    Ok(std::process::Output {
        status,
        stdout,
        stderr,
    })
}

async fn write_rule_command_input<W: tokio::io::AsyncWrite + Unpin>(
    stdin: Option<W>,
    payload: Vec<u8>,
) -> std::io::Result<()> {
    if let Some(mut stdin) = stdin {
        stdin.write_all(&payload).await?;
        // Tokio's Windows ChildStdin buffers writes in a blocking worker.
        // Flush waits for the worker to finish, so the outer process deadline
        // still owns any final write that a child or descendant cannot drain.
        stdin.flush().await?;
    }
    Ok(())
}

fn rule_command_timeout(executable: &str) -> PecronError {
    PecronError::Command {
        message: format!("rule command timed out: {executable}"),
        code: None,
    }
}

fn completion_is_before_deadline(deadline: Instant, completed_at: Instant) -> bool {
    completed_at < deadline
}

#[cfg(unix)]
unsafe extern "C" {
    fn setpgid(pid: std::ffi::c_int, pgid: std::ffi::c_int) -> std::ffi::c_int;
    fn kill(pid: std::ffi::c_int, signal: std::ffi::c_int) -> std::ffi::c_int;
}

fn configure_process_tree(command: &mut TokioCommand) {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        let command = command.as_std_mut();
        // SAFETY: `setpgid` is async-signal-safe and affects only the child
        // process before `Command` executes the requested argv.
        unsafe {
            command.pre_exec(|| {
                // SAFETY: This closure runs in the child after fork and before
                // exec; (0, 0) creates a process group led by that child.
                if setpgid(0, 0) == 0 {
                    Ok(())
                } else {
                    Err(std::io::Error::last_os_error())
                }
            });
        }
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_SUSPENDED: u32 = 0x0000_0004;
        const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
        command
            .as_std_mut()
            .creation_flags(CREATE_SUSPENDED | CREATE_NEW_PROCESS_GROUP);
    }
}

struct ProcessTreeGuard {
    #[cfg(unix)]
    process_group_id: std::ffi::c_int,
    #[cfg(windows)]
    job: WindowsJob,
    armed: bool,
}

#[cfg(unix)]
impl ProcessTreeGuard {
    fn new(child_pid: u32) -> Self {
        Self {
            process_group_id: child_pid as std::ffi::c_int,
            armed: true,
        }
    }
}

#[cfg(windows)]
impl ProcessTreeGuard {
    fn new(job: WindowsJob) -> Self {
        Self { job, armed: true }
    }
}

impl ProcessTreeGuard {
    fn terminate(&self) {
        #[cfg(unix)]
        {
            const SIGKILL: std::ffi::c_int = 9;
            // SAFETY: a negative pid targets the process group created for
            // this child by `configure_process_tree`.
            unsafe {
                let _ = kill(-self.process_group_id, SIGKILL);
            }
        }
        #[cfg(windows)]
        self.job.terminate();
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for ProcessTreeGuard {
    fn drop(&mut self) {
        if self.armed {
            self.terminate();
        }
    }
}

async fn terminate_process_tree(
    child: &mut tokio::process::Child,
    process_tree: &mut ProcessTreeGuard,
) {
    // The first Unix group signal must happen while the direct child is still
    // unreaped. Disarm synchronously before awaiting wait: cleanup may be
    // cancelled, and dropping an armed guard after wait could signal a reused
    // PGID. A Windows Job Object is handle-addressed rather than PID-addressed,
    // but it follows the same one-shot cleanup order.
    if process_tree.armed {
        process_tree.terminate();
        process_tree.disarm();
    }
    let _ = child.start_kill();
    let _ = tokio::time::timeout(RULE_COMMAND_CLEANUP_GRACE, child.wait()).await;
}

#[cfg(windows)]
struct WindowsJob {
    handle: *mut std::ffi::c_void,
}

#[cfg(windows)]
// SAFETY: kernel job handles are usable from any thread; the guard uniquely
// owns the handle and synchronizes access by only sharing `&self` methods.
unsafe impl Send for WindowsJob {}

#[cfg(windows)]
#[link(name = "kernel32")]
unsafe extern "system" {
    fn CreateJobObjectW(
        security_attributes: *const std::ffi::c_void,
        name: *const u16,
    ) -> *mut std::ffi::c_void;
    fn AssignProcessToJobObject(job: *mut std::ffi::c_void, process: *mut std::ffi::c_void) -> i32;
    fn TerminateJobObject(job: *mut std::ffi::c_void, exit_code: u32) -> i32;
    fn CloseHandle(handle: *mut std::ffi::c_void) -> i32;
    fn CreateToolhelp32Snapshot(flags: u32, process_id: u32) -> *mut std::ffi::c_void;
    fn Thread32First(snapshot: *mut std::ffi::c_void, entry: *mut ThreadEntry32) -> i32;
    fn Thread32Next(snapshot: *mut std::ffi::c_void, entry: *mut ThreadEntry32) -> i32;
    fn OpenThread(access: u32, inherit: i32, thread_id: u32) -> *mut std::ffi::c_void;
    fn ResumeThread(thread: *mut std::ffi::c_void) -> u32;
}

#[cfg(windows)]
#[repr(C)]
struct ThreadEntry32 {
    size: u32,
    usage_count: u32,
    thread_id: u32,
    owner_process_id: u32,
    base_priority: i32,
    delta_priority: i32,
    flags: u32,
}

#[cfg(windows)]
impl WindowsJob {
    fn create() -> std::io::Result<Self> {
        // SAFETY: null security attributes and name request a new unnamed job
        // using the current process's default security descriptor.
        let handle = unsafe { CreateJobObjectW(std::ptr::null(), std::ptr::null()) };
        if handle.is_null() {
            return Err(std::io::Error::last_os_error());
        }
        Ok(Self { handle })
    }

    fn assign(&self, child: &tokio::process::Child) -> std::io::Result<()> {
        let process = child.raw_handle().ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "rule command exited before process isolation",
            )
        })?;
        // SAFETY: both handles are valid while child and job guard live.
        if unsafe { AssignProcessToJobObject(self.handle, process.cast()) } != 0 {
            Ok(())
        } else {
            Err(std::io::Error::last_os_error())
        }
    }

    fn resume_suspended_process(process_id: u32, deadline: Instant) -> std::io::Result<bool> {
        const SNAP_THREAD: u32 = 0x0000_0004;
        const THREAD_SUSPEND_RESUME: u32 = 0x0002;
        let snapshot = unsafe { CreateToolhelp32Snapshot(SNAP_THREAD, 0) };
        if snapshot as isize == -1 {
            return Err(std::io::Error::last_os_error());
        }
        let mut entry = ThreadEntry32 {
            size: std::mem::size_of::<ThreadEntry32>() as u32,
            usage_count: 0,
            thread_id: 0,
            owner_process_id: 0,
            base_priority: 0,
            delta_priority: 0,
            flags: 0,
        };
        // SAFETY: snapshot is a valid Toolhelp snapshot and entry points to a
        // correctly sized THREADENTRY32 structure.
        let mut found = unsafe { Thread32First(snapshot, &mut entry) } != 0;
        let mut primary_thread = None;
        while found {
            if entry.owner_process_id == process_id {
                let thread = unsafe { OpenThread(THREAD_SUSPEND_RESUME, 0, entry.thread_id) };
                if !thread.is_null() {
                    primary_thread = Some(thread);
                    break;
                }
            }
            found = unsafe { Thread32Next(snapshot, &mut entry) } != 0;
        }
        let _ = unsafe { CloseHandle(snapshot) };
        if Instant::now() >= deadline {
            if let Some(thread) = primary_thread {
                let _ = unsafe { CloseHandle(thread) };
            }
            return Ok(false);
        }
        let Some(thread) = primary_thread else {
            return Err(std::io::Error::last_os_error());
        };
        // Thread enumeration and handle discovery occur after CreateProcess
        // and job assignment. Recheck at the last point before executing user
        // code so setup time counts against the same absolute deadline.
        if Instant::now() >= deadline {
            let _ = unsafe { CloseHandle(thread) };
            return Ok(false);
        }
        // SAFETY: thread is an open handle with THREAD_SUSPEND_RESUME rights.
        let previous_count = unsafe { ResumeThread(thread) };
        let _ = unsafe { CloseHandle(thread) };
        if previous_count == u32::MAX {
            Err(std::io::Error::last_os_error())
        } else {
            Ok(true)
        }
    }

    fn terminate(&self) {
        // SAFETY: the job handle is owned by this guard and still open.
        unsafe {
            let _ = TerminateJobObject(self.handle, 1);
        }
    }
}

#[cfg(windows)]
impl Drop for WindowsJob {
    fn drop(&mut self) {
        // SAFETY: this guard uniquely owns the job handle.
        unsafe {
            let _ = CloseHandle(self.handle);
        }
    }
}

async fn read_capped(mut input: impl AsyncRead + Unpin) -> std::io::Result<Vec<u8>> {
    let mut captured = Vec::new();
    let mut buffer = [0_u8; 4096];
    loop {
        match input.read(&mut buffer).await {
            Ok(0) => return Ok(captured),
            Ok(read) => {
                let remaining = MAX_RULE_COMMAND_OUTPUT_BYTES.saturating_sub(captured.len());
                captured.extend_from_slice(&buffer[..read.min(remaining)]);
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
}

struct RoutedTarget {
    device: Device,
    properties: Vec<TslProperty>,
    router: Option<Arc<ControlRouter>>,
}

/// Adapter that routes rule writes through the same TSL-gated router as the
/// library's direct control API.
pub struct RoutedRuleExecutor {
    router: Option<Arc<ControlRouter>>,
    targets: HashMap<String, RoutedTarget>,
    command_executor: Option<Arc<dyn RuleCommandExecutor>>,
    control_catalog: Option<ManagedControlCatalog>,
}

impl RoutedRuleExecutor {
    pub fn new(router: Arc<ControlRouter>) -> Self {
        Self {
            router: Some(router),
            targets: HashMap::new(),
            command_executor: None,
            control_catalog: None,
        }
    }

    /// Create an executor whose targets each have their own control router.
    /// Managed multi-device runtimes use this to keep every write bound to the
    /// device-specific TSL and transport set.
    pub fn new_for_devices() -> Self {
        Self {
            router: None,
            targets: HashMap::new(),
            command_executor: None,
            control_catalog: None,
        }
    }

    /// Attach the replaceable catalog used by a managed runtime. Library
    /// callers retain the static registration behavior unless they opt in.
    pub(crate) fn with_control_catalog(mut self, catalog: ManagedControlCatalog) -> Self {
        self.control_catalog = Some(catalog);
        self
    }

    pub fn with_command_executor(mut self, executor: Arc<dyn RuleCommandExecutor>) -> Self {
        self.command_executor = Some(executor);
        self
    }

    pub fn register_device(&mut self, device: Device, properties: Vec<TslProperty>) {
        self.targets.insert(
            device.device_key.clone(),
            RoutedTarget {
                device,
                properties,
                router: None,
            },
        );
    }

    /// Register a target with its own explicit router.
    pub fn register_device_with_router(
        &mut self,
        device: Device,
        properties: Vec<TslProperty>,
        router: Arc<ControlRouter>,
    ) {
        self.targets.insert(
            device.device_key.clone(),
            RoutedTarget {
                device,
                properties,
                router: Some(router),
            },
        );
    }

    #[cfg(feature = "cli")]
    pub(crate) fn attach_missing_local_backend(
        &self,
        device_key: &str,
        backend: Arc<dyn crate::ControlBackend>,
    ) {
        if let Some(router) = self
            .targets
            .get(device_key)
            .and_then(|target| target.router.as_ref())
        {
            router.attach_missing_local_backend(backend);
        }
    }

    #[cfg(feature = "cli")]
    pub(crate) fn has_home_assistant_route(&self, device_key: &str) -> bool {
        self.targets
            .get(device_key)
            .is_some_and(|target| target.router.is_some())
    }

    #[cfg(feature = "cli")]
    pub(crate) async fn set_home_assistant_property(
        &self,
        device_key: &str,
        property_code: &str,
        value: crate::PropertyValue,
        stop: &tokio::sync::watch::Receiver<bool>,
    ) -> Result<Option<crate::ControlResult>> {
        let target = self
            .targets
            .get(device_key)
            .ok_or_else(|| PecronError::DeviceNotFound(device_key.to_owned()))?;
        let catalog = self.control_catalog.as_ref().ok_or_else(|| {
            PecronError::InvalidInput("Home Assistant requires a managed control catalog".into())
        })?;
        let mut stopped = stop.clone();
        let _lease = tokio::select! {
            biased;
            _ = stopped.wait_for(|stop| *stop) => return Ok(None),
            lease = catalog.lock_device(device_key) => lease,
        };
        if *stop.borrow() {
            return Ok(None);
        }
        let properties = catalog.properties_for(device_key).unwrap_or_default();
        let property = properties
            .iter()
            .find(|property| property.code == property_code)
            .ok_or_else(|| {
                PecronError::InvalidInput("Home Assistant property is unavailable".into())
            })?;
        let router = target.router.as_ref().ok_or_else(|| {
            PecronError::InvalidInput("Home Assistant control route is unavailable".into())
        })?;
        router
            .set(&target.device, property, value, true)
            .await
            .map(Some)
    }

    pub(crate) async fn read_outputs(
        &self,
        device_key: &str,
    ) -> Result<(Option<bool>, Option<bool>)> {
        let Some(target) = self.targets.get(device_key) else {
            return Err(PecronError::DeviceNotFound(device_key.to_owned()));
        };
        let router = target
            .router
            .as_ref()
            .or(self.router.as_ref())
            .ok_or_else(|| {
                PecronError::InvalidInput(format!(
                    "control router is not registered for device {device_key}"
                ))
            })?;
        let properties = if let Some(catalog) = self.control_catalog.as_ref() {
            catalog.properties_for(device_key).unwrap_or_default()
        } else {
            target.properties.clone()
        };
        let mut state = [None, None];
        for (index, alias) in [(0, ControlAlias::Ac), (1, ControlAlias::Dc)] {
            let Some(property) = properties
                .iter()
                .find(|property| property.code == alias.code())
            else {
                continue;
            };
            let Ok(Some(raw)) = router.read_value(&target.device, property).await else {
                continue;
            };
            state[index] = switch_value(&raw);
        }
        Ok((state[0], state[1]))
    }

    async fn set_control_with_catalog_version(
        &self,
        device_key: &str,
        control: ControlAlias,
        enabled: bool,
        expected_version: Option<u64>,
    ) -> Result<RuleControlOutcome> {
        let target = self
            .targets
            .get(device_key)
            .ok_or_else(|| PecronError::DeviceNotFound(device_key.to_owned()))?;
        let _catalog_write_lease = if let Some(catalog) = self.control_catalog.as_ref() {
            Some(catalog.lock_device(device_key).await)
        } else {
            None
        };
        if let (Some(catalog), Some(expected_version)) =
            (self.control_catalog.as_ref(), expected_version)
        {
            if catalog.version_for(device_key) != expected_version {
                return Err(PecronError::RuleControlCatalogChanged(
                    device_key.to_owned(),
                ));
            }
        }
        let properties = if let Some(catalog) = self.control_catalog.as_ref() {
            catalog.properties_for(device_key).unwrap_or_default()
        } else {
            target.properties.clone()
        };
        let property = properties
            .iter()
            .find(|property| property.code == control.code())
            .ok_or_else(|| {
                PecronError::InvalidInput(format!(
                    "TSL does not advertise writable {}",
                    control.code()
                ))
            })?;
        if !property.writable {
            return Err(PecronError::InvalidInput(format!(
                "TSL marks {} read-only",
                property.code
            )));
        }
        let write = target
            .router
            .as_ref()
            .or(self.router.as_ref())
            .ok_or_else(|| {
                PecronError::InvalidInput(format!(
                    "control router is not registered for device {device_key}"
                ))
            })?
            .set_rule_switch(&target.device, property, enabled, true)
            .await?;
        Ok(match write {
            None => RuleControlOutcome::Declined,
            Some(result) if result.verification == crate::ControlVerification::Mismatch => {
                RuleControlOutcome::ReadbackMismatch
            }
            Some(_) => RuleControlOutcome::Applied,
        })
    }

    async fn validate_catalog_version(
        &self,
        device_key: &str,
        expected_version: Option<u64>,
    ) -> Result<()> {
        let (Some(catalog), Some(expected_version)) =
            (self.control_catalog.as_ref(), expected_version)
        else {
            return Ok(());
        };
        let _catalog_write_lease = catalog.lock_device(device_key).await;
        if catalog.version_for(device_key) != expected_version {
            return Err(PecronError::RuleControlCatalogChanged(
                device_key.to_owned(),
            ));
        }
        Ok(())
    }
}

#[async_trait]
impl RuleActionExecutor for RoutedRuleExecutor {
    async fn set_control(
        &self,
        device_key: &str,
        control: ControlAlias,
        enabled: bool,
    ) -> Result<()> {
        self.set_control_with_catalog_version(device_key, control, enabled, None)
            .await?
            .into_legacy_result()
    }

    async fn set_control_if_catalog_version(
        &self,
        device_key: &str,
        control: ControlAlias,
        enabled: bool,
        expected_version: Option<u64>,
    ) -> Result<()> {
        self.set_control_with_catalog_version(device_key, control, enabled, expected_version)
            .await?
            .into_legacy_result()
    }

    async fn attempt_control_if_catalog_version(
        &self,
        device_key: &str,
        control: ControlAlias,
        enabled: bool,
        expected_version: Option<u64>,
    ) -> Result<RuleControlOutcome> {
        self.set_control_with_catalog_version(device_key, control, enabled, expected_version)
            .await
    }

    async fn validate_catalog_version(
        &self,
        device_key: &str,
        expected_version: Option<u64>,
    ) -> Result<()> {
        RoutedRuleExecutor::validate_catalog_version(self, device_key, expected_version).await
    }

    async fn run_command(&self, request: RuleCommandRequest) -> Result<()> {
        self.command_executor
            .as_ref()
            .ok_or_else(|| {
                PecronError::InvalidInput(
                    "run_command requires an explicitly configured command executor".into(),
                )
            })?
            .execute(request)
            .await
    }
}

/// Managed automation runner used by the CLI and Home Assistant add-on.
/// Library hosts can continue to schedule [`AutomationEngine`] themselves.
pub struct ManagedRuleRuntime {
    engine: AutomationEngine,
    executor: Arc<dyn RuleActionExecutor>,
    devices: Vec<RuleDevice>,
    control_catalog: Option<ManagedControlCatalog>,
    mqtt_field_provenance: HashMap<String, MqttRuleFieldProvenance>,
    processed_mqtt_sequences: HashMap<String, u64>,
    rule_accumulated_data: HashMap<String, DeviceTelemetry>,
    mqtt_accumulated_data: HashMap<String, DeviceTelemetry>,
    local_rest_since_mqtt: HashMap<String, HashSet<Vec<String>>>,
    device_tsl: HashMap<String, Vec<TslProperty>>,
    ordered_mqtt: Option<crate::transport::selection::MqttOrderedSubscription>,
    cloud_route_floors: HashMap<String, u64>,
    observation_deadline: Option<tokio::time::Instant>,
}

/// Rule inputs normally follow the upstream accumulated MQTT snapshot. Once
/// MQTT ingress loses events, however, the accumulated snapshot can contain
/// SOC or expansion-pack values from events the managed consumer never saw.
/// Keep those fields gated independently until a fresh packet supplies them.
#[derive(Debug, Default)]
struct MqttRuleFieldProvenance {
    ingress_generation: Option<u64>,
    gap_generation: Option<u64>,
    resync_sequence: Option<u64>,
    after_gap: bool,
    soc_stale: bool,
    soc: Option<TrustedRuleSoc>,
    packs_stale: bool,
    packs: Option<Value>,
    add_battery_status_stale: bool,
    add_battery_status: Option<Value>,
}

#[derive(Debug, Clone)]
struct TrustedRuleSoc {
    percent: i64,
    host_packet_raw: Option<Value>,
    top_level_raw: Option<Value>,
}

#[derive(Debug, Clone)]
struct ManagedRuleGap {
    device_key: String,
    arrival_id: u64,
    resync: Option<crate::transport::selection::MqttStatusResync>,
    ingress_resync: Option<crate::transport::selection::MqttIngressResync>,
    gap_generation: Option<u64>,
    after_arrival: bool,
}

enum ManagedRuleEvent<'a> {
    Gap(&'a ManagedRuleGap),
    Observation {
        order: usize,
        status: &'a crate::DeviceStatus,
        observation: &'a crate::transport::selection::FreshTelemetryObservation,
    },
}

impl ManagedRuleEvent<'_> {
    fn sort_key(&self) -> (u64, u8, usize) {
        match self {
            Self::Gap(gap) => (gap.arrival_id, if gap.after_arrival { 2 } else { 0 }, 0),
            Self::Observation {
                order, observation, ..
            } => (
                if observation.arrival_id == 0 {
                    u64::MAX
                } else {
                    observation.arrival_id
                },
                1,
                *order,
            ),
        }
    }
}

impl MqttRuleFieldProvenance {
    fn observe_gap(&mut self, status: &crate::DeviceStatus, last_mqtt_sequence: Option<u64>) {
        self.observe_gap_marker(
            status.mqtt_ingress_resync,
            status.mqtt_resync,
            status.mqtt_gap_generation,
            last_mqtt_sequence,
        );
    }

    fn observe_gap_marker(
        &mut self,
        ingress_resync: Option<crate::transport::selection::MqttIngressResync>,
        resync: Option<crate::transport::selection::MqttStatusResync>,
        gap_generation: Option<u64>,
        last_mqtt_sequence: Option<u64>,
    ) {
        let explicit_gap_marker = ingress_resync.is_some() || resync.is_some();
        let mut new_gap = false;
        if let Some(gap) = ingress_resync {
            if self.ingress_generation != Some(gap.generation) {
                self.ingress_generation = Some(gap.generation);
                new_gap = true;
            }
        }
        if let Some(resync) = resync {
            match resync.sequence {
                Some(sequence) => {
                    if last_mqtt_sequence.is_some_and(|last| last >= sequence) {
                        self.resync_sequence =
                            Some(self.resync_sequence.unwrap_or_default().max(sequence));
                    } else if self.resync_sequence != Some(sequence) {
                        self.resync_sequence = Some(sequence);
                        new_gap = true;
                    }
                }
                None => new_gap = true,
            }
        }
        if let Some(generation) = gap_generation {
            if self.gap_generation != Some(generation) {
                self.gap_generation = Some(generation);
                if !explicit_gap_marker {
                    new_gap = true;
                }
            }
        }

        // Independent startup and monitor cursors may report the same gap
        // with different coordinator-local epochs. Stable ingress/queue
        // markers above decide whether it is new; the epoch is retained for
        // later snapshots after the one-shot marker disappears.
        if new_gap {
            self.invalidate_accumulated_fields();
        }
    }

    fn invalidate_accumulated_fields(&mut self) {
        self.after_gap = true;
        self.soc_stale = true;
        self.soc = None;
        self.packs_stale = true;
        self.packs = None;
        self.add_battery_status_stale = true;
        self.add_battery_status = None;
    }

    fn observe_packet(
        &mut self,
        telemetry: &DeviceTelemetry,
        accumulated: Option<&DeviceTelemetry>,
    ) {
        if !self.after_gap {
            return;
        }

        if let Some(soc) = trusted_rule_soc(telemetry, accumulated) {
            self.soc = Some(soc);
            self.soc_stale = false;
        }
        if let Some(packs) = observed_pack_array(telemetry) {
            self.packs = Some(packs);
            self.packs_stale = false;
        }
        if let Some(status) = telemetry
            .raw
            .get("add_bat_status_hm")
            .filter(|value| !value.is_null())
        {
            self.add_battery_status = Some(status.clone());
            self.add_battery_status_stale = false;
        }
    }

    fn mqtt_rule_input(&self, accumulated: &DeviceTelemetry) -> (Value, i64) {
        let mut raw = accumulated.rule_input_raw();
        if self.soc_stale {
            remove_rule_soc(&mut raw);
        } else if let Some(soc) = &self.soc {
            remove_rule_soc(&mut raw);
            if let Some(host_soc) = &soc.host_packet_raw {
                set_rule_host_soc(&mut raw, host_soc.clone());
            }
            if let Some(top_level_soc) = &soc.top_level_raw {
                raw.insert("battery_percentage".to_owned(), top_level_soc.clone());
            }
        }

        if self.packs_stale {
            raw.remove("charging_pack_data_jdb");
        } else if let Some(packs) = &self.packs {
            raw.insert("charging_pack_data_jdb".to_owned(), packs.clone());
        }
        if self.add_battery_status_stale {
            raw.remove("add_bat_status_hm");
        } else if let Some(status) = &self.add_battery_status {
            raw.insert("add_bat_status_hm".to_owned(), status.clone());
        }

        let battery = if self.soc_stale {
            -1
        } else if let Some(soc) = &self.soc {
            soc.percent
        } else {
            accumulated.battery_percentage.map(i64::from).unwrap_or(-1)
        };
        (Value::Object(raw), battery)
    }
}

fn trusted_rule_soc(
    telemetry: &DeviceTelemetry,
    accumulated: Option<&DeviceTelemetry>,
) -> Option<TrustedRuleSoc> {
    let host_raw = telemetry
        .raw
        .get("host_packet_data_jdb")
        .filter(|_| !telemetry.rest_value_is_nonnumeric("host_packet_data_jdb"))
        .and_then(host_packet_object)
        .and_then(|host| host.get("host_packet_electric_percentage").cloned())
        .filter(|raw| {
            rule_soc_percent(raw).is_some() && !discarded_numeric_zero_soc(raw, accumulated, true)
        });
    let top_raw = telemetry
        .raw
        .get("battery_percentage")
        .filter(|raw| {
            !telemetry.rest_value_is_nonnumeric("battery_percentage")
                && rule_soc_percent(raw).is_some()
                && !discarded_numeric_zero_soc(raw, accumulated, false)
        })
        .cloned();
    let percent = host_raw
        .as_ref()
        .and_then(rule_soc_percent)
        .or_else(|| top_raw.as_ref().and_then(rule_soc_percent))?;
    Some(TrustedRuleSoc {
        percent,
        host_packet_raw: host_raw,
        top_level_raw: top_raw,
    })
}

fn discarded_numeric_zero_soc(
    raw: &Value,
    accumulated: Option<&DeviceTelemetry>,
    host_packet: bool,
) -> bool {
    if !raw.as_f64().is_some_and(|value| value == 0.0) {
        return false;
    }
    let Some(accumulated) = accumulated else {
        return false;
    };
    let accumulated_value = if host_packet {
        accumulated
            .raw
            .get("host_packet_data_jdb")
            .and_then(host_packet_object)
            .and_then(|host| host.get("host_packet_electric_percentage").cloned())
    } else {
        accumulated.raw.get("battery_percentage").cloned()
    };
    accumulated_value
        .as_ref()
        .and_then(value_f64)
        .is_some_and(|value| value != 0.0)
}

fn rule_soc_percent(raw: &Value) -> Option<i64> {
    let value = raw
        .as_f64()
        .or_else(|| raw.as_str()?.trim().parse::<f64>().ok())?;
    (value.is_finite() && value >= 0.0 && value <= i32::MAX as f64).then(|| value.trunc() as i64)
}

fn observed_pack_array(telemetry: &DeviceTelemetry) -> Option<Value> {
    if telemetry.rest_value_is_nonnumeric("charging_pack_data_jdb") {
        return None;
    }
    let raw = telemetry.raw.get("charging_pack_data_jdb")?;
    if raw.is_null() {
        return None;
    }
    match raw {
        Value::Array(_) => Some(raw.clone()),
        Value::String(text) => serde_json::from_str::<Value>(text)
            .ok()
            .filter(Value::is_array)
            .map(|_| raw.clone()),
        _ => None,
    }
}

fn remove_rule_soc(raw: &mut Map<String, Value>) {
    raw.remove("battery_percentage");
    let Some(existing) = raw.get("host_packet_data_jdb").cloned() else {
        return;
    };
    let Some(mut host) = host_packet_object(&existing) else {
        // If the payload shape is malformed, fail closed instead of passing a
        // string that may contain a stale SOC value through a command context.
        raw.remove("host_packet_data_jdb");
        return;
    };
    host.remove("host_packet_electric_percentage");
    let value = if matches!(existing, Value::String(_)) {
        Value::String(Value::Object(host).to_string())
    } else {
        Value::Object(host)
    };
    raw.insert("host_packet_data_jdb".to_owned(), value);
}

fn host_packet_object(value: &Value) -> Option<Map<String, Value>> {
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

fn set_rule_host_soc(raw: &mut Map<String, Value>, soc: Value) {
    let existing = raw.remove("host_packet_data_jdb");
    let mut host = existing
        .as_ref()
        .and_then(host_packet_object)
        .unwrap_or_default();
    host.insert("host_packet_electric_percentage".to_owned(), soc);
    let value = if existing.is_some_and(|value| matches!(value, Value::String(_))) {
        Value::String(Value::Object(host).to_string())
    } else {
        Value::Object(host)
    };
    raw.insert("host_packet_data_jdb".to_owned(), value);
}

impl ManagedRuleRuntime {
    /// Construct a runtime only when configuration contains rules. No state
    /// file is read or written for configurations without rules.
    pub fn from_config(
        config: &crate::AppConfig,
        executor: Arc<dyn RuleActionExecutor>,
        devices: Vec<RuleDevice>,
    ) -> Result<Option<Self>> {
        if config.rules.is_empty() {
            return Ok(None);
        }
        Ok(Some(Self {
            engine: AutomationEngine::from_config(config)?,
            executor,
            devices,
            control_catalog: None,
            mqtt_field_provenance: HashMap::new(),
            processed_mqtt_sequences: HashMap::new(),
            rule_accumulated_data: HashMap::new(),
            cloud_route_floors: HashMap::new(),
            mqtt_accumulated_data: HashMap::new(),
            local_rest_since_mqtt: HashMap::new(),
            device_tsl: HashMap::new(),
            ordered_mqtt: None,
            observation_deadline: None,
        }))
    }

    /// Share runtime control metadata with automatic recovery so action
    /// eligibility and the executor's TSL gate move together after reauth.
    pub(crate) fn with_control_catalog(mut self, catalog: ManagedControlCatalog) -> Self {
        self.control_catalog = Some(catalog);
        self
    }

    fn current_rule_devices(&self) -> Vec<RuleDevice> {
        let Some(catalog) = self.control_catalog.as_ref() else {
            return self.devices.clone();
        };
        catalog.rule_snapshot(&self.devices).devices
    }

    /// Attach the managed-rule-only MQTT cursor.  Monitor and Home Assistant
    /// readers retain their own subscriptions and are never consumed here.
    pub fn with_ordered_mqtt_cursor(
        mut self,
        cursor: crate::transport::selection::MqttOrderedSubscription,
    ) -> Self {
        self.ordered_mqtt = Some(cursor);
        self
    }

    /// Update a managed host's control routes and packet reader after
    /// reauthentication while preserving its rule engine and observed state.
    pub fn replace_routing(
        &mut self,
        executor: Arc<dyn RuleActionExecutor>,
        devices: Vec<RuleDevice>,
        device_tsl: HashMap<String, Vec<TslProperty>>,
        ordered_mqtt: Option<crate::transport::selection::MqttOrderedSubscription>,
    ) {
        self.replace_control_routing(executor, devices, device_tsl);
        self.ordered_mqtt = ordered_mqtt;
    }

    /// Update routes and TSL when the current MQTT event reader remains valid.
    pub fn replace_control_routing(
        &mut self,
        executor: Arc<dyn RuleActionExecutor>,
        devices: Vec<RuleDevice>,
        device_tsl: HashMap<String, Vec<TslProperty>>,
    ) {
        self.executor = executor;
        self.devices = devices;
        self.device_tsl = device_tsl;
    }

    /// Discard accumulated rule inputs for a replaced binding. Keep rule
    /// state and cooldowns while ignoring already-stamped cloud observations.
    pub fn invalidate_cloud_route(&mut self, device_key: &str, floor: u64) {
        self.cloud_route_floors.insert(device_key.to_owned(), floor);
        self.rule_accumulated_data.remove(device_key);
        self.mqtt_accumulated_data.remove(device_key);
        self.mqtt_field_provenance.remove(device_key);
        self.local_rest_since_mqtt.remove(device_key);
    }

    fn sync_cloud_route_floors(&mut self) {
        let Some(catalog) = self.control_catalog.as_ref() else {
            return;
        };
        let updated = {
            let state = catalog
                .state
                .read()
                .expect("managed rule control catalog lock is not poisoned");
            state
                .route_floors_by_device
                .iter()
                .filter(|(key, floor)| self.cloud_route_floors.get(*key) != Some(*floor))
                .map(|(key, floor)| {
                    (
                        key.clone(),
                        *floor,
                        state
                            .properties_by_device
                            .get(key)
                            .cloned()
                            .unwrap_or_default(),
                    )
                })
                .collect::<Vec<_>>()
        };
        for (key, floor, properties) in updated {
            self.invalidate_cloud_route(&key, floor);
            self.device_tsl.insert(key, properties);
        }
    }

    /// Bound one-shot rule input to events observed before the collector's
    /// absolute deadline. This is process-local monotonic event time, so a
    /// delayed cache read cannot make post-deadline MQTT look eligible.
    pub(crate) fn set_observation_deadline(&mut self, deadline: Option<tokio::time::Instant>) {
        self.observation_deadline = deadline;
    }

    /// Provide the product TSL used to merge source events into the managed
    /// rule state. In particular, zero is a real value for TSL BOOL fields,
    /// while zero numeric sensor readings are packet placeholders.
    pub fn with_device_tsl(
        mut self,
        device_key: impl Into<String>,
        properties: Vec<TslProperty>,
    ) -> Self {
        self.device_tsl.insert(device_key.into(), properties);
        self
    }

    fn merge_rule_observation(
        rule_accumulated_data: &mut HashMap<String, DeviceTelemetry>,
        device_tsl: &HashMap<String, Vec<TslProperty>>,
        device_key: &str,
        update: &DeviceTelemetry,
    ) -> DeviceTelemetry {
        let tsl = device_tsl.get(device_key).map_or(&[][..], Vec::as_slice);
        rule_accumulated_data
            .entry(device_key.to_owned())
            .and_modify(|current| *current = current.merge_partial_with_tsl(update, tsl))
            .or_insert_with(|| update.without_ignored_rest_empty_values())
            .clone()
    }

    /// Drain one atomic, callback-arrival-ordered MQTT cut for managed rules.
    /// The returned map contains each device's latest accumulated state for
    /// startup init evaluation. Event-triggered rules use every packet's own
    /// ingress wall-clock time and local HH:MM.
    #[cfg(any(feature = "cli", feature = "ha-addon"))]
    pub async fn drain_ordered_mqtt(
        &mut self,
    ) -> (HashMap<String, DeviceTelemetry>, Vec<RuleExecution>) {
        let Some(cursor) = self.ordered_mqtt.as_ref() else {
            return (HashMap::new(), Vec::new());
        };
        let read = cursor.read().await;
        let telemetry_by_device = read
            .latest_by_device
            .iter()
            .map(|(device_key, observation)| {
                (
                    device_key.clone(),
                    observation
                        .normalized_telemetry
                        .as_ref()
                        .filter(|telemetry| telemetry.raw == observation.values)
                        .cloned()
                        .unwrap_or_else(|| DeviceTelemetry::from_kv(&observation.values)),
                )
            })
            .collect();
        let mut outcomes = Vec::new();
        enum StartupEvent {
            HistoryGap(crate::transport::selection::MqttOrderedHistoryGap),
            IngressGap(crate::transport::selection::MqttOrderedIngressGap),
            Packet(Box<crate::transport::selection::MqttOrderedPacket>),
            ProcessingGap(u64),
        }
        let mut events = Vec::new();
        events.extend(
            read.history_gaps
                .iter()
                .copied()
                .map(StartupEvent::HistoryGap),
        );
        events.extend(
            read.ingress_gaps
                .iter()
                .copied()
                .map(StartupEvent::IngressGap),
        );
        events.extend(
            read.packets
                .into_iter()
                .map(Box::new)
                .map(StartupEvent::Packet),
        );
        events.extend(read.processing_gap.map(StartupEvent::ProcessingGap));
        events.sort_by_key(|event| match event {
            StartupEvent::HistoryGap(gap) => (gap.arrival_id, 0_u8, 0_u64),
            StartupEvent::IngressGap(gap) => (gap.arrival_id, 1_u8, gap.resync.generation),
            StartupEvent::Packet(packet) => (packet.arrival_id, 2_u8, packet.ordered_sequence),
            StartupEvent::ProcessingGap(arrival_id) => (*arrival_id, 3_u8, 0_u64),
        });
        for event in events {
            match event {
                StartupEvent::HistoryGap(gap) => {
                    for device in &self.devices {
                        let last_sequence = self
                            .processed_mqtt_sequences
                            .get(&device.device_key)
                            .copied();
                        self.mqtt_field_provenance
                            .entry(device.device_key.clone())
                            .or_default()
                            .observe_gap_marker(None, Some(gap.resync), None, last_sequence);
                    }
                }
                StartupEvent::IngressGap(gap) => {
                    for device in &self.devices {
                        let last_sequence = self
                            .processed_mqtt_sequences
                            .get(&device.device_key)
                            .copied();
                        self.mqtt_field_provenance
                            .entry(device.device_key.clone())
                            .or_default()
                            .observe_gap_marker(Some(gap.resync), None, None, last_sequence);
                    }
                }
                StartupEvent::ProcessingGap(arrival_id) => {
                    for device in &self.devices {
                        let last_sequence = self
                            .processed_mqtt_sequences
                            .get(&device.device_key)
                            .copied();
                        self.mqtt_field_provenance
                            .entry(device.device_key.clone())
                            .or_default()
                            .observe_gap_marker(
                                None,
                                Some(crate::transport::selection::MqttStatusResync {
                                    skipped_packets: 0,
                                    sequence: None,
                                }),
                                None,
                                last_sequence,
                            );
                    }
                    let _ = arrival_id;
                }
                StartupEvent::Packet(packet) => {
                    let (observed_at, local_time_owned) = if packet.observed_at_unix_nanos == 0 {
                        managed_rule_clock()
                    } else {
                        (
                            packet.observed_at_unix_nanos as f64 / 1_000_000_000.0,
                            packet.local_time.clone(),
                        )
                    };
                    let read = crate::transport::selection::MqttStatusRead {
                        observation: Some(packet.accumulated.clone()),
                        packets: vec![packet.observation],
                        accumulated_packets: vec![packet.accumulated],
                        packet_sequences: vec![packet.sequence],
                        resync: None,
                        ingress_resync: None,
                        ingress_resync_arrival_id: None,
                        ingress_resync_observed_at: None,
                        ingress_skipped_events_total: None,
                    };
                    outcomes.extend(
                        self.observe_mqtt_read(
                            &packet.device_key,
                            read,
                            observed_at,
                            &local_time_owned,
                        )
                        .await,
                    );
                }
            }
        }
        (telemetry_by_device, outcomes)
    }

    /// Evaluate configured init triggers once after managed runtime setup and
    /// before its first monitor poll.
    pub async fn initialize(
        &mut self,
        now_unix_seconds: f64,
        local_time: &str,
    ) -> Vec<RuleExecution> {
        self.initialize_with_telemetry(&HashMap::new(), now_unix_seconds, local_time)
            .await
    }

    /// Evaluate init rules against any telemetry already cached before the
    /// managed monitor starts polling. The upstream monitor uses its existing
    /// per-device `latest_data` for this startup pass, which can include MQTT
    /// packets received while the cloud session was being established.
    pub async fn initialize_with_telemetry(
        &mut self,
        telemetry_by_device: &HashMap<String, DeviceTelemetry>,
        now_unix_seconds: f64,
        local_time: &str,
    ) -> Vec<RuleExecution> {
        for (device_key, telemetry) in telemetry_by_device {
            self.rule_accumulated_data
                .entry(device_key.clone())
                .or_insert_with(|| telemetry.clone());
            self.mqtt_accumulated_data
                .entry(device_key.clone())
                .or_insert_with(|| telemetry.clone());
        }
        let empty = Value::Object(Map::new());
        let snapshots = self
            .devices
            .iter()
            .map(|device| {
                let (telemetry, battery_percent) = if let Some(telemetry) =
                    telemetry_by_device.get(&device.device_key)
                {
                    if let Some(provenance) = self.mqtt_field_provenance.get(&device.device_key) {
                        let (raw, battery) = provenance.mqtt_rule_input(telemetry);
                        (raw, battery)
                    } else {
                        (
                            Value::Object(telemetry.rule_input_raw()),
                            telemetry.battery_percentage.map(i64::from).unwrap_or(-1),
                        )
                    }
                } else {
                    (empty.clone(), -1)
                };
                (device.device_key.as_str(), telemetry, battery_percent)
            })
            .collect::<Vec<_>>();
        let snapshots = snapshots
            .iter()
            .map(
                |(device_key, telemetry, battery_percent)| InitialDeviceSnapshot {
                    device_key,
                    telemetry,
                    battery_percent: *battery_percent,
                },
            )
            .collect::<Vec<_>>();
        let rule_devices = self.current_rule_devices();
        self.engine
            .evaluate_init(
                &snapshots,
                now_unix_seconds,
                local_time,
                &rule_devices,
                self.executor.as_ref(),
            )
            .await
    }

    /// Catch up each managed MQTT rule cursor before the init pass. The
    /// coordinator owns separate subscriptions, so the monitor still receives
    /// the same fresh packets for Home Assistant and output even after rules
    /// have consumed their copy. Packets from all devices are applied in
    /// receive-time order because rule state is shared across devices.
    /// Production CLI/add-on paths use [`Self::drain_ordered_mqtt`] instead;
    /// this compatibility helper remains for older embedding/test callers
    /// that explicitly provide per-device subscriptions.
    #[cfg(any(feature = "cli", feature = "ha-addon"))]
    pub async fn catch_up_startup_mqtt(
        &mut self,
        subscriptions: &HashMap<String, Arc<dyn crate::transport::selection::StatusSource>>,
    ) -> (HashMap<String, DeviceTelemetry>, Vec<RuleExecution>) {
        struct PendingPacket {
            device_key: String,
            packet: crate::transport::selection::SourceObservation,
            accumulated: crate::transport::selection::SourceObservation,
            sequence: Option<u64>,
        }

        let mut telemetry_by_device = HashMap::new();
        let mut outcomes = Vec::new();
        // A continuously publishing device must not starve the one-time init
        // pass. Each round drains only packets that were already cached.
        for _ in 0..8 {
            let mut observed_new_data = false;
            let mut pending_packets = Vec::new();
            for (device_key, source) in subscriptions {
                let Ok(Some(read)) = source.read_status_with_packets(device_key).await else {
                    continue;
                };
                if let Some(observation) = read.observation.as_ref() {
                    let telemetry = observation
                        .normalized_telemetry
                        .as_ref()
                        .filter(|telemetry| telemetry.raw == observation.values)
                        .cloned()
                        .unwrap_or_else(|| DeviceTelemetry::from_kv(&observation.values));
                    telemetry_by_device.insert(device_key.clone(), telemetry);
                }
                if read.resync.is_some() || read.ingress_resync.is_some() {
                    observed_new_data = true;
                    let marker_read = crate::transport::selection::MqttStatusRead {
                        observation: read.observation.clone(),
                        packets: Vec::new(),
                        accumulated_packets: Vec::new(),
                        packet_sequences: Vec::new(),
                        resync: read.resync,
                        ingress_resync: read.ingress_resync,
                        ingress_resync_arrival_id: read.ingress_resync_arrival_id,
                        ingress_resync_observed_at: read.ingress_resync_observed_at,
                        ingress_skipped_events_total: read.ingress_skipped_events_total,
                    };
                    let (now, local_time) = managed_rule_clock();
                    outcomes.extend(
                        self.observe_mqtt_read(device_key, marker_read, now, &local_time)
                            .await,
                    );
                }
                if read.resync.is_some() {
                    continue;
                }
                for (index, packet) in read.packets.iter().enumerate() {
                    observed_new_data = true;
                    pending_packets.push(PendingPacket {
                        device_key: device_key.clone(),
                        packet: packet.clone(),
                        accumulated: read
                            .accumulated_packets
                            .get(index)
                            .cloned()
                            .unwrap_or_else(|| packet.clone()),
                        sequence: read.packet_sequences.get(index).copied(),
                    });
                }
            }
            pending_packets.sort_by_key(|pending| {
                (
                    pending.packet.observed_at,
                    pending.device_key.clone(),
                    pending.sequence.unwrap_or_default(),
                )
            });
            for pending in pending_packets {
                let read = crate::transport::selection::MqttStatusRead {
                    observation: Some(pending.accumulated.clone()),
                    packets: vec![pending.packet.clone()],
                    accumulated_packets: vec![pending.accumulated],
                    packet_sequences: pending.sequence.into_iter().collect(),
                    resync: None,
                    ingress_resync: None,
                    ingress_resync_arrival_id: None,
                    ingress_resync_observed_at: None,
                    ingress_skipped_events_total: None,
                };
                let (now, local_time) = if pending.packet.observed_at_unix_nanos == 0 {
                    managed_rule_clock()
                } else {
                    (
                        pending.packet.observed_at_unix_nanos as f64 / 1_000_000_000.0,
                        pending.packet.local_time.clone(),
                    )
                };
                outcomes.extend(
                    self.observe_mqtt_read(&pending.device_key, read, now, &local_time)
                        .await,
                );
            }
            if !observed_new_data {
                break;
            }
        }
        (telemetry_by_device, outcomes)
    }

    /// Evaluate unread MQTT deltas accumulated before the managed monitor's
    /// init pass. The upstream MQTT callback processes each event as it
    /// arrives, before `_run_init_rules`; draining this already-created
    /// subscription preserves that ordering without polling local or REST
    /// transports early.
    pub async fn observe_mqtt_read(
        &mut self,
        device_key: &str,
        read: crate::transport::selection::MqttStatusRead,
        now_unix_seconds: f64,
        local_time: &str,
    ) -> Vec<RuleExecution> {
        use crate::transport::selection::FreshTelemetryObservation;

        let telemetry_from_observation =
            |observation: &crate::transport::selection::SourceObservation| {
                observation
                    .normalized_telemetry
                    .as_ref()
                    .filter(|telemetry| telemetry.raw == observation.values)
                    .cloned()
                    .unwrap_or_else(|| DeviceTelemetry::from_kv(&observation.values))
            };
        let telemetry = read.observation.as_ref().map(&telemetry_from_observation);
        // A cache resync is a recovery snapshot, not proof that the current
        // accumulated fields arrived together as one fresh packet. The gap
        // marker still invalidates stale field provenance below.
        let fresh_observations = if read.resync.is_some() {
            Vec::new()
        } else {
            read.packets
                .iter()
                .enumerate()
                .map(|(index, packet)| FreshTelemetryObservation {
                    source: crate::TransportKind::CloudMqtt,
                    telemetry: telemetry_from_observation(packet),
                    accumulated_telemetry: read
                        .accumulated_packets
                        .get(index)
                        .map(&telemetry_from_observation),
                    mqtt_field_versions: read
                        .accumulated_packets
                        .get(index)
                        .map(|observation| observation.mqtt_field_versions.clone()),
                    mqtt_sequence: read.packet_sequences.get(index).copied(),
                    observed_at: packet.observed_at,
                    observed_at_unix_nanos: packet.observed_at_unix_nanos,
                    local_time: packet.local_time.clone(),
                    arrival_id: packet.arrival_id,
                    alert_only: false,
                })
                .collect()
        };
        let snapshot = crate::MonitorSnapshot {
            collected_at_unix_ms: 0,
            arrival_id_cutoff: None,
            devices: vec![crate::DeviceStatus {
                device_key: device_key.to_owned(),
                device_name: String::new(),
                product_name: String::new(),
                model: String::new(),
                source: Some(crate::TransportKind::CloudMqtt),
                cloud_availability: None,
                quality: if telemetry.is_some() {
                    crate::MonitorQuality::Partial
                } else {
                    crate::MonitorQuality::Offline
                },
                observed_age_seconds: None,
                telemetry,
                fresh_observations: Some(fresh_observations),
                mqtt_resync: read.resync,
                mqtt_ingress_resync: read.ingress_resync,
                mqtt_gap_generation: None,
                source_outcomes: Vec::new(),
                battery_capacity_wh: None,
                net_battery_power_w: None,
                discharge_time_minutes: None,
                discharge_time_unreliable_from_local: false,
                charge_time_minutes: None,
                estimated_empty_minutes: None,
                estimated_full_minutes: None,
                charging_packs: Vec::new(),
            }],
        };
        self.observe_snapshot_inner(&snapshot, now_unix_seconds, local_time)
            .await
    }

    /// Evaluate only devices with a new, usable source observation. The
    /// coordinator's fresh-packet provenance prevents repeated cached
    /// snapshots from re-running telemetry-triggered rules.
    pub async fn observe_snapshot(
        &mut self,
        snapshot: &crate::MonitorSnapshot,
        now_unix_seconds: f64,
        local_time: &str,
    ) -> Vec<RuleExecution> {
        #[cfg(any(feature = "cli", feature = "ha-addon"))]
        if self.ordered_mqtt.is_some() && snapshot.collected_at_unix_ms != 0 {
            return self
                .observe_snapshot_with_ordered_mqtt(snapshot, now_unix_seconds, local_time)
                .await;
        }
        self.observe_snapshot_inner(snapshot, now_unix_seconds, local_time)
            .await
    }

    /// Evaluate one monitor snapshot together with one atomic managed MQTT
    /// cursor cut. Fresh local/REST and MQTT events are merged by their common
    /// callback-arrival identity before any rule action can mutate shared
    /// state, so a local event cannot be overtaken by a newer MQTT event merely
    /// because the monitor polled devices in configured order.
    #[cfg(any(feature = "cli", feature = "ha-addon"))]
    pub async fn observe_snapshot_with_ordered_mqtt(
        &mut self,
        snapshot: &crate::MonitorSnapshot,
        now_unix_seconds: f64,
        local_time: &str,
    ) -> Vec<RuleExecution> {
        let Some(cursor) = self.ordered_mqtt.as_ref() else {
            return self
                .observe_snapshot_inner(snapshot, now_unix_seconds, local_time)
                .await;
        };
        let Some(cutoff) = snapshot.arrival_id_cutoff else {
            // A terminal snapshot assembled from independent MQTT caches has
            // no single global cursor boundary. Process only the observations
            // present in that snapshot; never replace its missing cut with a
            // fresh live cache read.
            let mut bounded_snapshot = snapshot.clone();
            bounded_snapshot.collected_at_unix_ms = 0;
            return self
                .observe_snapshot_inner(&bounded_snapshot, now_unix_seconds, local_time)
                .await;
        };
        let read = cursor.read_through(cutoff).await;
        let timed_out_mqtt_devices = snapshot
            .devices
            .iter()
            .filter(|status| {
                status.source_outcomes.iter().any(|outcome| {
                    outcome.source == crate::TransportKind::CloudMqtt
                        && outcome.timed_out
                        && !outcome.attempted
                        && outcome.attempts == 0
                })
            })
            .map(|status| status.device_key.to_ascii_lowercase())
            .collect::<HashSet<_>>();
        let mut gaps = Vec::new();
        if read.history_gaps.is_empty() {
            if let Some(resync) = read.resync.filter(|_| {
                self.observation_deadline.is_none_or(|deadline| {
                    read.resync_observed_at
                        .is_some_and(|observed_at| observed_at <= deadline)
                })
            }) {
                let arrival_id = read.resync_arrival_id.unwrap_or_default();
                gaps.extend(self.devices.iter().map(|device| ManagedRuleGap {
                    device_key: device.device_key.clone(),
                    arrival_id,
                    resync: Some(resync),
                    ingress_resync: None,
                    gap_generation: None,
                    after_arrival: false,
                }));
            }
        } else {
            for history_gap in read.history_gaps.iter().filter(|gap| {
                self.observation_deadline
                    .is_none_or(|deadline| gap.observed_at <= deadline)
            }) {
                gaps.extend(self.devices.iter().map(|device| ManagedRuleGap {
                    device_key: device.device_key.clone(),
                    arrival_id: history_gap.arrival_id,
                    resync: Some(history_gap.resync),
                    ingress_resync: None,
                    gap_generation: None,
                    after_arrival: false,
                }));
            }
        }
        if read.ingress_gaps.is_empty() {
            if let Some(ingress_resync) = read.ingress_resync.filter(|_| {
                self.observation_deadline.is_none_or(|deadline| {
                    read.ingress_resync_observed_at
                        .is_some_and(|observed_at| observed_at <= deadline)
                })
            }) {
                let arrival_id = read.ingress_resync_arrival_id.unwrap_or_default();
                gaps.extend(self.devices.iter().map(|device| ManagedRuleGap {
                    device_key: device.device_key.clone(),
                    arrival_id,
                    resync: None,
                    ingress_resync: Some(ingress_resync),
                    gap_generation: None,
                    after_arrival: false,
                }));
            }
        } else {
            for ingress_gap in read.ingress_gaps.iter().filter(|gap| {
                self.observation_deadline
                    .is_none_or(|deadline| gap.observed_at <= deadline)
            }) {
                gaps.extend(self.devices.iter().map(|device| ManagedRuleGap {
                    device_key: device.device_key.clone(),
                    arrival_id: ingress_gap.arrival_id,
                    resync: None,
                    ingress_resync: Some(ingress_gap.resync),
                    gap_generation: None,
                    after_arrival: false,
                }));
            }
        }
        if let Some(arrival_id) = read.processing_gap {
            gaps.extend(self.devices.iter().map(|device| ManagedRuleGap {
                device_key: device.device_key.clone(),
                arrival_id,
                resync: Some(crate::transport::selection::MqttStatusResync {
                    skipped_packets: 0,
                    sequence: None,
                }),
                ingress_resync: None,
                gap_generation: None,
                after_arrival: true,
            }));
        }

        let mut merged = snapshot.clone();
        // The synthetic MQTT statuses below use the non-draining path. Remove
        // the monitor cursor's MQTT copies so changing the snapshot marker to
        // zero cannot replay them.
        for status in &mut merged.devices {
            status.mqtt_resync = None;
            status.mqtt_ingress_resync = None;
            status.mqtt_gap_generation = None;
            if let Some(observations) = status.fresh_observations.as_mut() {
                observations
                    .retain(|observation| observation.source != crate::TransportKind::CloudMqtt);
            }
        }
        merged.collected_at_unix_ms = 0;
        merged.arrival_id_cutoff = None;
        for packet in read.packets {
            if timed_out_mqtt_devices.contains(&packet.device_key.to_ascii_lowercase()) {
                continue;
            }
            if self
                .observation_deadline
                .is_some_and(|deadline| packet.observation.observed_at > deadline)
            {
                continue;
            }
            let telemetry = packet.accumulated.telemetry();
            let fresh = crate::transport::selection::FreshTelemetryObservation {
                source: crate::TransportKind::CloudMqtt,
                telemetry: packet.observation.telemetry(),
                accumulated_telemetry: Some(telemetry.clone()),
                mqtt_field_versions: Some(packet.accumulated.mqtt_field_versions.clone()),
                mqtt_sequence: Some(packet.sequence),
                observed_at: packet.observation.observed_at,
                observed_at_unix_nanos: packet.observed_at_unix_nanos,
                local_time: packet.local_time.clone(),
                arrival_id: packet.arrival_id,
                alert_only: false,
            };
            merged.devices.push(crate::DeviceStatus {
                device_key: packet.device_key,
                device_name: String::new(),
                product_name: String::new(),
                model: String::new(),
                source: Some(crate::TransportKind::CloudMqtt),
                cloud_availability: None,
                quality: crate::MonitorQuality::Partial,
                observed_age_seconds: None,
                telemetry: Some(telemetry),
                fresh_observations: Some(vec![fresh]),
                mqtt_resync: None,
                mqtt_ingress_resync: None,
                mqtt_gap_generation: None,
                source_outcomes: Vec::new(),
                battery_capacity_wh: None,
                net_battery_power_w: None,
                discharge_time_minutes: None,
                discharge_time_unreliable_from_local: false,
                charge_time_minutes: None,
                estimated_empty_minutes: None,
                estimated_full_minutes: None,
                charging_packs: Vec::new(),
            });
        }
        self.observe_snapshot_inner_with_gaps(&merged, now_unix_seconds, local_time, &gaps)
            .await
    }

    async fn observe_snapshot_inner(
        &mut self,
        snapshot: &crate::MonitorSnapshot,
        now_unix_seconds: f64,
        local_time: &str,
    ) -> Vec<RuleExecution> {
        self.observe_snapshot_inner_with_gaps(snapshot, now_unix_seconds, local_time, &[])
            .await
    }

    async fn observe_snapshot_inner_with_gaps(
        &mut self,
        snapshot: &crate::MonitorSnapshot,
        now_unix_seconds: f64,
        local_time: &str,
        gaps: &[ManagedRuleGap],
    ) -> Vec<RuleExecution> {
        self.sync_cloud_route_floors();
        let mut outcomes = Vec::new();
        // Every source packet carries its callback-arrival identity. Evaluate
        // one mixed-source stream instead of letting configured device order
        // decide which device's state transition wins.
        let mut pending = Vec::new();
        let mut pending_order = 0usize;
        for status in &snapshot.devices {
            let ordered_mqtt = self.ordered_mqtt.is_some() && snapshot.collected_at_unix_ms != 0;
            let last_mqtt_sequence = self
                .processed_mqtt_sequences
                .get(&status.device_key)
                .copied();
            // When a managed cursor is attached, every cloud MQTT packet and
            // ingress marker is consumed through that cursor.  Snapshot MQTT
            // fields belong to monitor/HA's independent reader and must not
            // reintroduce dequeue-time ordering or duplicate gap handling.
            if !ordered_mqtt {
                self.mqtt_field_provenance
                    .entry(status.device_key.clone())
                    .or_default()
                    .observe_gap(status, last_mqtt_sequence);
            }
            let Some(observations) = status.fresh_observations.as_ref() else {
                continue;
            };
            for observation in observations {
                if observation.alert_only {
                    continue;
                }
                if matches!(
                    observation.source,
                    crate::TransportKind::CloudMqtt | crate::TransportKind::CloudRest
                ) && self
                    .cloud_route_floors
                    .get(&status.device_key)
                    .is_some_and(|floor| observation.arrival_id <= *floor)
                {
                    continue;
                }
                if ordered_mqtt && observation.source == crate::TransportKind::CloudMqtt {
                    continue;
                }
                pending.push(ManagedRuleEvent::Observation {
                    order: pending_order,
                    status,
                    observation,
                });
                pending_order = pending_order.saturating_add(1);
            }
        }
        pending.extend(gaps.iter().map(ManagedRuleEvent::Gap));
        pending.sort_by_key(ManagedRuleEvent::sort_key);
        for event in pending {
            let (status, observation) = match event {
                ManagedRuleEvent::Gap(gap) => {
                    let provenance = self
                        .mqtt_field_provenance
                        .entry(gap.device_key.clone())
                        .or_default();
                    let last_sequence = self.processed_mqtt_sequences.get(&gap.device_key).copied();
                    provenance.observe_gap_marker(
                        gap.ingress_resync,
                        gap.resync,
                        gap.gap_generation,
                        last_sequence,
                    );
                    continue;
                }
                ManagedRuleEvent::Observation {
                    status,
                    observation,
                    ..
                } => (status, observation),
            };
            let provenance = self
                .mqtt_field_provenance
                .entry(status.device_key.clone())
                .or_default();
            if observation.source == crate::TransportKind::CloudMqtt {
                if let Some(sequence) = observation.mqtt_sequence {
                    let last_sequence = self
                        .processed_mqtt_sequences
                        .entry(status.device_key.clone())
                        .or_default();
                    if sequence <= *last_sequence {
                        continue;
                    }
                    // Commit identity before awaiting actions. A cancellation
                    // cannot replay a startup packet when the monitor later
                    // reports it through its independent subscription.
                    *last_sequence = sequence;
                }
            }
            // Local shutdown zero frames are not packets containing
            // trustworthy device fields. Filter them before field
            // provenance is updated, while allowing valid incomplete
            // packets (such as SOC-only or pack-only reports) to restore
            // their own field provenance even if they cannot fire a rule.
            if crate::is_local_shutdown_zero_frame(Some(observation.source), &observation.telemetry)
            {
                continue;
            }
            let accumulated = (observation.source == crate::TransportKind::CloudMqtt)
                .then_some(observation.accumulated_telemetry.as_ref())
                .flatten();
            let previous_mqtt_accumulated = accumulated.map(|current| {
                self.mqtt_accumulated_data
                    .insert(status.device_key.clone(), current.clone())
            });
            let cross_source_before = self.rule_accumulated_data.get(&status.device_key).cloned();
            // Placeholder SOC is judged against the same shared latest-data
            // map that upstream merges, not the MQTT-only cache. A cache zero
            // must not erase a newer Wi-Fi/REST SOC value.
            provenance.observe_packet(
                &observation.telemetry,
                cross_source_before.as_ref().or(accumulated),
            );
            let local_rest_update_paths = if observation.source != crate::TransportKind::CloudMqtt {
                let tsl = self
                    .device_tsl
                    .get(&status.device_key)
                    .map_or(&[][..], Vec::as_slice);
                Some(accepted_update_paths(
                    cross_source_before.as_ref(),
                    &observation.telemetry,
                    tsl,
                ))
            } else {
                None
            };
            // Upstream's per-device `latest_data` receives every accepted
            // local, REST, and MQTT delta before each callback is processed.
            // Keep the Rust rule state in that same event order. Local/REST
            // rules still consume their raw packet below; MQTT rules consume
            // this merged state after applying the gap provenance mask.
            let mut rule_accumulated = Self::merge_rule_observation(
                &mut self.rule_accumulated_data,
                &self.device_tsl,
                &status.device_key,
                &observation.telemetry,
            );
            if let Some(paths) = local_rest_update_paths {
                self.local_rest_since_mqtt
                    .entry(status.device_key.clone())
                    .or_default()
                    .extend(paths);
            }
            if observation.source == crate::TransportKind::CloudMqtt {
                if let Some(mqtt_accumulated) = accumulated {
                    let tsl = self
                        .device_tsl
                        .get(&status.device_key)
                        .map_or(&[][..], Vec::as_slice);
                    if provenance.after_gap {
                        if let Some(previous) = previous_mqtt_accumulated.flatten() {
                            // Recover only MQTT fields that changed since this
                            // runtime last saw the cache. This keeps a stale,
                            // unchanged MQTT value from overwriting newer
                            // local/REST state while preserving independent
                            // nested fields that changed during the gap.
                            let mut changed = crate::telemetry::telemetry_map_delta(
                                &previous.raw,
                                &mqtt_accumulated.raw,
                            );
                            if let Some(authoritative_paths) =
                                self.local_rest_since_mqtt.remove(&status.device_key)
                            {
                                remove_mqtt_cache_paths(&mut changed, &authoritative_paths);
                            }
                            if !changed.is_empty() {
                                let recovery = DeviceTelemetry::from_kv(&changed);
                                rule_accumulated = Self::merge_rule_observation(
                                    &mut self.rule_accumulated_data,
                                    &self.device_tsl,
                                    &status.device_key,
                                    &recovery,
                                );
                            }
                        } else if cross_source_before.is_some() {
                            // With no observed MQTT baseline, only hydrate
                            // fields absent from the shared map.
                            self.local_rest_since_mqtt.remove(&status.device_key);
                            rule_accumulated =
                                rule_accumulated.fill_missing_from_with_tsl(mqtt_accumulated, tsl);
                            self.rule_accumulated_data
                                .insert(status.device_key.clone(), rule_accumulated.clone());
                        } else {
                            // An empty runtime can seed its first complete
                            // state from the cache; gap provenance below still
                            // removes untrusted SOC and pack values.
                            self.local_rest_since_mqtt.remove(&status.device_key);
                            rule_accumulated = Self::merge_rule_observation(
                                &mut self.rule_accumulated_data,
                                &self.device_tsl,
                                &status.device_key,
                                mqtt_accumulated,
                            );
                        }
                    } else {
                        // Hydrate fields absent from this runtime's event
                        // history without replacing later local/REST values or
                        // an explicitly empty TSL BOOL observation.
                        self.local_rest_since_mqtt.remove(&status.device_key);
                        rule_accumulated =
                            rule_accumulated.fill_missing_from_with_tsl(mqtt_accumulated, tsl);
                        self.rule_accumulated_data
                            .insert(status.device_key.clone(), rule_accumulated.clone());
                    }
                }
            }
            let telemetry = if observation.source == crate::TransportKind::CloudMqtt {
                &rule_accumulated
            } else {
                &observation.telemetry
            };
            let observed_power_without_soc = provenance.after_gap
                && provenance.soc_stale
                && observation.source == crate::TransportKind::CloudMqtt
                && has_explicit_power_field(&observation.telemetry);
            let (telemetry_json, battery_percent) =
                if provenance.after_gap && observation.source == crate::TransportKind::CloudMqtt {
                    provenance.mqtt_rule_input(telemetry)
                } else {
                    (
                        Value::Object(telemetry.rule_input_raw()),
                        telemetry.battery_percentage.unwrap_or(-1).into(),
                    )
                };
            let has_host_voltage = match telemetry.monitor_host_voltage() {
                Some(Ok(voltage)) => voltage != 0.0,
                Some(Err(())) => continue,
                None => false,
            };
            let usable_observation =
                has_usable_rule_observation(telemetry, battery_percent, has_host_voltage);
            if !usable_observation && !observed_power_without_soc {
                continue;
            }
            let power_only_after_gap = observed_power_without_soc
                && (!has_host_voltage || telemetry.voltage.unwrap_or_default() == 0.0);
            let precise_event_time = (observation.observed_at_unix_nanos != 0)
                .then_some(observation.observed_at_unix_nanos);
            let event_now_unix_seconds = precise_event_time
                .map(|nanos| nanos as f64 / 1_000_000_000.0)
                .unwrap_or(now_unix_seconds);
            let event_local_time = if observation.local_time.is_empty() {
                local_time
            } else {
                observation.local_time.as_str()
            };
            outcomes.extend(
                self.engine
                    .evaluate_managed(
                        RuleEvaluationContext {
                            device_key: &status.device_key,
                            telemetry: &telemetry_json,
                            battery_percent,
                            now_unix_seconds: event_now_unix_seconds,
                            local_time: event_local_time,
                            init: false,
                        },
                        &self.devices,
                        self.executor.as_ref(),
                        power_only_after_gap,
                        precise_event_time,
                        self.control_catalog.as_ref(),
                    )
                    .await,
            );
        }
        outcomes
    }
}

fn has_usable_rule_observation(
    telemetry: &DeviceTelemetry,
    battery_percent: i64,
    has_host_voltage: bool,
) -> bool {
    has_host_voltage
        || (battery_percent < 0
            && (telemetry.total_input_power.is_some_and(|power| power != 0)
                || telemetry.total_output_power.is_some_and(|power| power != 0)))
}

fn has_explicit_power_field(telemetry: &DeviceTelemetry) -> bool {
    telemetry.total_input_power.is_some() || telemetry.total_output_power.is_some()
}

fn accepted_update_paths(
    previous: Option<&DeviceTelemetry>,
    update: &DeviceTelemetry,
    tsl: &[TslProperty],
) -> std::collections::HashSet<Vec<String>> {
    let mut accepted = std::collections::HashSet::new();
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
    for (key, value) in &update.raw {
        if update.rest_value_is_empty(key) {
            continue;
        }
        collect_accepted_field_paths(
            previous.and_then(|previous| previous.raw.get(key)),
            value,
            None,
            key,
            &mut vec![key.clone()],
            (&bool_codes, &tsl_codes),
            &mut accepted,
        );
    }
    accepted
}

fn collect_accepted_field_paths(
    previous: Option<&Value>,
    incoming: &Value,
    parent: Option<&str>,
    key: &str,
    path: &mut Vec<String>,
    (bool_codes, tsl_codes): (&[&str], &[&str]),
    accepted: &mut std::collections::HashSet<Vec<String>>,
) {
    let top_level = parent.is_none();
    let voltage_field = key == "voltage"
        || (parent == Some("host_packet_data_jdb") && key == "host_packet_voltage");
    let managed_raw_voltage = parent == Some("host_packet_data_jdb")
        && key == "host_packet_voltage"
        && crate::telemetry::retain_managed_host_voltage(incoming);
    if voltage_field
        && !managed_raw_voltage
        && !value_f64(incoming).is_some_and(|value| value.is_finite() && value > 0.0)
    {
        return;
    }
    let is_bool_control = if tsl_codes.contains(&key) {
        bool_codes.contains(&key)
    } else {
        [
            "ac_switch_hm",
            "dc_switch_hm",
            "ups_status_hm",
            "eco_quite_mode_as",
            "eco_onoff_us",
            "auto_light_flag_as",
            "device_touch_locking_as",
        ]
        .contains(&key)
    };
    if !top_level && incoming.is_object() {
        accepted.insert(path.clone());
        return;
    }
    match (previous, incoming.as_object()) {
        (Some(previous_value), Some(incoming_object)) => {
            if let Some(previous_object) = previous_value.as_object() {
                for (nested_key, nested_value) in incoming_object {
                    path.push(nested_key.clone());
                    collect_accepted_field_paths(
                        previous_object.get(nested_key),
                        nested_value,
                        Some(key),
                        nested_key,
                        path,
                        (bool_codes, tsl_codes),
                        accepted,
                    );
                    path.pop();
                }
            } else {
                // A scalar/array-to-object shape change is an authoritative
                // whole-field write, even when the replacement is empty.
                accepted.insert(path.clone());
            }
            return;
        }
        (None, Some(incoming_object)) => {
            // A newly seeded object may contain MQTT placeholders. Protect its
            // meaningful leaf writes, but let recovered nonzero cache values
            // replace ordinary zero/empty first values.
            for (nested_key, nested_value) in incoming_object {
                path.push(nested_key.clone());
                collect_accepted_field_paths(
                    None,
                    nested_value,
                    Some(key),
                    nested_key,
                    path,
                    (bool_codes, tsl_codes),
                    accepted,
                );
                path.pop();
            }
            return;
        }
        _ => {}
    }

    if incoming.is_array()
        || incoming.is_boolean()
        || (top_level && is_bool_control && !incoming.is_null())
    {
        accepted.insert(path.clone());
        return;
    }
    if incoming.is_null()
        || incoming.as_str().is_some_and(str::is_empty)
        || incoming.as_f64().is_some_and(|value| value == 0.0)
    {
        return;
    }
    accepted.insert(path.clone());
}

fn remove_mqtt_cache_paths(
    current: &mut Map<String, Value>,
    protected_paths: &std::collections::HashSet<Vec<String>>,
) {
    for path in protected_paths {
        remove_mqtt_cache_path(current, path);
    }
}

fn remove_mqtt_cache_path(current: &mut Map<String, Value>, path: &[String]) {
    let Some((key, remaining)) = path.split_first() else {
        return;
    };
    if remaining.is_empty() {
        current.remove(key);
    } else {
        match current.get_mut(key) {
            Some(Value::Object(object)) => remove_mqtt_cache_path(object, remaining),
            Some(_) => {
                // The recovered MQTT value replaced an object with a scalar
                // or array. Preserve the locally authoritative nested field
                // by rejecting that whole incompatible parent value.
                current.remove(key);
            }
            None => {}
        }
    }
}

/// Current wall clock values used by managed rule scheduling. Rule tests and
/// library hosts can pass their own deterministic clock to `ManagedRuleRuntime`.
#[cfg(any(feature = "cli", feature = "ha-addon"))]
pub fn managed_rule_clock() -> (f64, String) {
    let stamp = crate::transport::selection::capture_ingress_stamp();
    (stamp.unix_nanos as f64 / 1_000_000_000.0, stamp.local_time)
}

/// Stateful evaluator implementing upstream trigger, state-gate, and cooldown
/// behavior. Failed actions consume cooldown, except when recovery invalidates
/// a managed catalog decision before any action can be attempted.
pub struct AutomationEngine {
    rules: Vec<RuleConfig>,
    state: RuleStateStore,
    last_fired: HashMap<(String, String), RuleClockValue>,
    init_rules_ran: bool,
}

impl AutomationEngine {
    pub fn new(
        rules: Vec<RuleConfig>,
        state: RuleStateConfig,
        legacy_path: Option<&Path>,
    ) -> Result<Self> {
        for rule in &rules {
            validate_rule_config(rule)?;
        }
        Ok(Self {
            rules,
            state: RuleStateStore::new(&state, legacy_path)?,
            last_fired: HashMap::new(),
            init_rules_ran: false,
        })
    }

    pub fn from_config(config: &crate::AppConfig) -> Result<Self> {
        Self::new(
            config.rules.clone(),
            config.rule_state.clone(),
            config.rule_state_path.as_deref(),
        )
    }

    pub fn states(&self) -> &BTreeMap<String, String> {
        self.state.states()
    }

    pub fn state_path(&self) -> &Path {
        self.state.path()
    }

    /// Evaluate each configured rule once against one device snapshot.
    pub async fn evaluate(
        &mut self,
        input: RuleEvaluationContext<'_>,
        devices: &[RuleDevice],
        executor: &dyn RuleActionExecutor,
    ) -> Vec<RuleExecution> {
        self.evaluate_inner(input, devices, executor, false, None, None)
            .await
    }

    /// Managed rules may receive a fresh power delta while SOC is deliberately
    /// unavailable after an MQTT ingress gap. Preserve evaluation of those
    /// independent power rules without weakening the public direct-evaluation
    /// safety behavior.
    async fn evaluate_managed(
        &mut self,
        input: RuleEvaluationContext<'_>,
        devices: &[RuleDevice],
        executor: &dyn RuleActionExecutor,
        allow_power_without_soc: bool,
        precise_now_unix_nanos: Option<u64>,
        control_catalog: Option<&ManagedControlCatalog>,
    ) -> Vec<RuleExecution> {
        self.evaluate_inner(
            input,
            devices,
            executor,
            allow_power_without_soc,
            precise_now_unix_nanos,
            control_catalog,
        )
        .await
    }

    async fn evaluate_inner(
        &mut self,
        input: RuleEvaluationContext<'_>,
        devices: &[RuleDevice],
        executor: &dyn RuleActionExecutor,
        allow_power_without_soc: bool,
        precise_now_unix_nanos: Option<u64>,
        control_catalog: Option<&ManagedControlCatalog>,
    ) -> Vec<RuleExecution> {
        if !input.now_unix_seconds.is_finite() {
            return Vec::new();
        }
        let telemetry = DeviceTelemetry::from_json(input.telemetry).unwrap_or_default();
        if !input.init
            && input.battery_percent <= 0
            && telemetry.voltage.unwrap_or_default() == 0.0
            && !allow_power_without_soc
        {
            return Vec::new();
        }
        let mut outcomes = Vec::new();
        let rules = self.rules.clone();
        for rule in &rules {
            if rule
                .device_key
                .as_deref()
                .is_some_and(|key| key != input.device_key)
            {
                continue;
            }
            let Some(condition) = rule.condition.as_object() else {
                continue;
            };
            if allow_power_without_soc
                && ![
                    "input_power_below",
                    "input_power_above",
                    "output_power_below",
                    "output_power_above",
                ]
                .iter()
                .any(|key| condition.contains_key(*key))
            {
                continue;
            }
            if !state_matches(condition, self.state.states())
                || !condition_matches(
                    condition,
                    &telemetry,
                    input.battery_percent,
                    input.init,
                    input.local_time,
                )
            {
                continue;
            }
            let rule_name = if rule.name.is_empty() {
                "unnamed"
            } else {
                &rule.name
            }
            .to_owned();
            let cooldown_key = (rule_name.clone(), input.device_key.to_owned());
            // A managed catalog snapshot is atomic per rule and refreshed
            // after each rule's awaited actions. Recovery may change TSL while
            // an earlier rule is publishing its control.
            let catalog_snapshot = control_catalog.map(|catalog| catalog.rule_snapshot(devices));
            let rule_devices = catalog_snapshot
                .as_ref()
                .map_or_else(|| devices.to_vec(), |snapshot| snapshot.devices.clone());
            let unavailable_control_devices = catalog_snapshot
                .as_ref()
                .map_or(&[][..], |snapshot| snapshot.unavailable_devices.as_slice());
            let action = rule.action.as_object();
            if let Some(action) = action {
                let target_key = action
                    .get("device_key")
                    .and_then(Value::as_str)
                    .unwrap_or(input.device_key);
                let has_switch_action = ["set_ac", "set_dc", "set_ups"]
                    .iter()
                    .any(|key| action.contains_key(*key));
                if has_switch_action
                    && unavailable_control_devices
                        .iter()
                        .any(|key| key.eq_ignore_ascii_case(target_key))
                {
                    // Cloud recovery temporarily removes the target's managed
                    // TSL catalog while replacing routes. Do not consume the
                    // rule cooldown for an action that cannot be attempted in
                    // this handoff window.
                    continue;
                }
            }
            let now = precise_now_unix_nanos
                .map(RuleClockValue::UnixNanos)
                .unwrap_or(RuleClockValue::UnixSeconds(input.now_unix_seconds));
            let cooldown = rule.cooldown_minutes.unwrap_or(5);
            if self
                .last_fired
                .get(&cooldown_key)
                .is_some_and(|last| !now.cooldown_elapsed(*last, cooldown))
            {
                continue;
            }
            let previous_last_fired = self.last_fired.insert(cooldown_key.clone(), now);
            let Some(action) = action else {
                continue;
            };
            let target_key = action
                .get("device_key")
                .and_then(Value::as_str)
                .unwrap_or(input.device_key)
                .to_owned();
            let mut outcome = RuleExecution {
                rule_name: rule_name.clone(),
                target_device_key: target_key.clone(),
                actions_completed: Vec::new(),
                error: None,
            };
            let Some(target) = rule_devices
                .iter()
                .find(|device| device.device_key == target_key)
            else {
                outcome.error = Some(format!("target device {target_key} is not registered"));
                outcomes.push(outcome);
                continue;
            };
            let action_result = self
                .execute_actions(
                    rule,
                    &input,
                    &telemetry,
                    (
                        target,
                        catalog_snapshot
                            .as_ref()
                            .and_then(|snapshot| snapshot.version_for(&target_key)),
                    ),
                    executor,
                    &mut outcome,
                )
                .await;
            match action_result {
                Err(PecronError::RuleControlCatalogChanged(_))
                    if outcome.actions_completed.is_empty() && outcome.error.is_none() =>
                {
                    // The catalog changed after this rule's eligibility
                    // snapshot, before any action could be attempted. Restore
                    // prior history (if any) so this provisional timestamp
                    // neither consumes cooldown nor erases an earlier firing.
                    if let Some(previous) = previous_last_fired {
                        self.last_fired.insert(cooldown_key.clone(), previous);
                    } else {
                        self.last_fired.remove(&cooldown_key);
                    }
                }
                Err(error) => outcome.record_error(error.to_string()),
                Ok(()) => {}
            }
            outcomes.push(outcome);
        }
        outcomes
    }

    /// Run startup-trigger rules once across all configured device snapshots;
    /// subsequent calls return no actions.
    pub async fn evaluate_init(
        &mut self,
        snapshots: &[InitialDeviceSnapshot<'_>],
        now_unix_seconds: f64,
        local_time: &str,
        devices: &[RuleDevice],
        executor: &dyn RuleActionExecutor,
    ) -> Vec<RuleExecution> {
        if self.init_rules_ran {
            return Vec::new();
        }
        // Mark the pass before awaiting action execution. If the host cancels
        // initialization after a side effect, retrying the same runtime must
        // not replay the actions already attempted.
        self.init_rules_ran = true;
        let mut outcomes = Vec::new();
        for snapshot in snapshots {
            outcomes.extend(
                self.evaluate(
                    RuleEvaluationContext {
                        device_key: snapshot.device_key,
                        telemetry: snapshot.telemetry,
                        battery_percent: snapshot.battery_percent,
                        now_unix_seconds,
                        local_time,
                        init: true,
                    },
                    devices,
                    executor,
                )
                .await,
            );
        }
        outcomes
    }

    async fn execute_actions(
        &mut self,
        rule: &RuleConfig,
        input: &RuleEvaluationContext<'_>,
        telemetry: &DeviceTelemetry,
        (target, expected_catalog_version): (&RuleDevice, Option<u64>),
        executor: &dyn RuleActionExecutor,
        outcome: &mut RuleExecution,
    ) -> Result<()> {
        let action = rule.action.as_object().ok_or_else(|| {
            PecronError::InvalidInput(format!("rule '{}' action must be an object", rule.name))
        })?;
        for (key, alias) in [
            ("set_ac", ControlAlias::Ac),
            ("set_dc", ControlAlias::Dc),
            ("set_ups", ControlAlias::Ups),
        ] {
            let Some(raw) = action.get(key) else {
                continue;
            };
            let enabled = raw.as_bool().ok_or_else(|| {
                PecronError::InvalidInput(format!("rule action {key} must be boolean"))
            })?;
            if !target.controls.contains(alias.code()) {
                // A stale snapshot can say a control is unavailable even
                // though recovery has just made it writable. Validate that
                // negative eligibility decision under the per-device lease
                // also used by recovery before leaving cooldown consumed.
                executor
                    .validate_catalog_version(&target.device_key, expected_catalog_version)
                    .await?;
                continue;
            }
            match executor
                .attempt_control_if_catalog_version(
                    &target.device_key,
                    alias,
                    enabled,
                    expected_catalog_version,
                )
                .await?
            {
                RuleControlOutcome::Applied => outcome.actions_completed.push(key.to_owned()),
                RuleControlOutcome::Declined => {
                    outcome.record_error(format!("{key} declined by all control transports"));
                }
                RuleControlOutcome::ReadbackMismatch => {
                    outcome.record_error(format!("{key} value was not confirmed by read-back"));
                }
            }
        }
        if let Some(state) = action.get("set_state") {
            self.state.set(state)?;
            outcome.actions_completed.push("set_state".into());
        }
        if let Some(command) = action.get("run_command") {
            let argv = parse_rule_command_argv(command)?;
            let seconds = action
                .get("timeout_seconds")
                .and_then(value_f64)
                .unwrap_or(30.0);
            if !seconds.is_finite() || seconds < 1.0 || seconds > 300.0 {
                return Err(PecronError::InvalidInput(
                    "rule command timeout must be between 1 and 300 seconds".into(),
                ));
            }
            let payload = json!({
                "rule": rule.name,
                "state": self.state.states().get(DEFAULT_STATE_VARIABLE),
                "states": self.state.states(),
                "device_key": input.device_key,
                "target_device_key": target.device_key,
                "battery_percent": input.battery_percent,
                "voltage": telemetry.voltage,
                "data": input.telemetry,
            });
            executor
                .run_command(RuleCommandRequest {
                    argv,
                    timeout: Duration::from_secs_f64(seconds),
                    context: payload,
                })
                .await?;
            outcome.actions_completed.push("run_command".into());
        }
        Ok(())
    }
}

pub(crate) fn validate_rule_config(rule: &RuleConfig) -> Result<()> {
    if rule.name.trim().is_empty() {
        return Err(PecronError::InvalidInput(
            "rules require a nonempty name".into(),
        ));
    }
    let condition = rule.condition.as_object().ok_or_else(|| {
        PecronError::InvalidInput(format!("rule '{}' condition must be an object", rule.name))
    })?;
    let action = rule.action.as_object().ok_or_else(|| {
        PecronError::InvalidInput(format!("rule '{}' action must be an object", rule.name))
    })?;
    if rule
        .device_key
        .as_deref()
        .is_some_and(|key| key.trim().is_empty())
    {
        return Err(PecronError::InvalidInput(format!(
            "rule '{}' device_key cannot be empty",
            rule.name
        )));
    }
    for key in condition.keys() {
        if !TRIGGER_KEYS.contains(&key.as_str()) && !matches!(key.as_str(), "state" | "states") {
            return Err(PecronError::InvalidInput(format!(
                "rule '{}' has unsupported condition '{key}'",
                rule.name
            )));
        }
    }
    // `state` takes precedence over `states` in upstream
    // `_rule_state_matches`; its value is compared through Python `str()`,
    // including lists, null, and values inside a named-state map. Only
    // validate `states` when it can actually be evaluated. A null `states`
    // means no guard; iterable forms stringify their members. Upstream would
    // raise for non-iterable members of a named allowlist, so reject those
    // early with the library's typed configuration error.
    if !condition.contains_key("state") {
        if let Some(states) = condition.get("states") {
            let valid = match states {
                Value::Null | Value::String(_) | Value::Array(_) => true,
                Value::Object(values) => values.values().all(|value| {
                    matches!(value, Value::String(_) | Value::Array(_) | Value::Object(_))
                }),
                _ => false,
            };
            if !valid {
                return Err(PecronError::InvalidInput(format!(
                    "rule '{}' states gate must use string or iterable allowlists",
                    rule.name
                )));
            }
        }
    }
    for key in [
        "battery_below",
        "battery_above",
        "voltage_below",
        "voltage_above",
        "input_power_below",
        "input_power_above",
        "output_power_below",
        "output_power_above",
    ] {
        if condition.contains_key(key) && number_at(condition, key).is_none() {
            return Err(PecronError::InvalidInput(format!(
                "rule '{}' condition {key} must be a finite number",
                rule.name
            )));
        }
    }
    if condition
        .get("init")
        .is_some_and(|value| !value.is_boolean())
    {
        return Err(PecronError::InvalidInput(format!(
            "rule '{}' condition init must be boolean",
            rule.name
        )));
    }
    if condition
        .get("schedule")
        .is_some_and(|value| !value.as_str().is_some_and(is_exact_schedule_time))
    {
        return Err(PecronError::InvalidInput(format!(
            "rule '{}' schedule must use HH:MM",
            rule.name
        )));
    }
    if let Some(window) = condition.get("schedule_between") {
        let valid = window.as_array().is_some_and(|window| {
            window.len() == 2
                && window
                    .iter()
                    .all(|value| value.as_str().is_some_and(|time| minutes(time).is_some()))
        });
        if !valid {
            return Err(PecronError::InvalidInput(format!(
                "rule '{}' schedule_between must be [start, end] with valid hour:minute times",
                rule.name
            )));
        }
    }
    for key in ["set_ac", "set_dc", "set_ups"] {
        if action.get(key).is_some_and(|value| !value.is_boolean()) {
            return Err(PecronError::InvalidInput(format!(
                "rule '{}' action {key} must be boolean",
                rule.name
            )));
        }
    }
    if action
        .get("device_key")
        .is_some_and(|value| value.as_str().is_none_or(|key| key.trim().is_empty()))
    {
        return Err(PecronError::InvalidInput(format!(
            "rule '{}' target device_key must be nonempty text",
            rule.name
        )));
    }
    if let Some(command) = action.get("run_command") {
        parse_rule_command_argv(command)?;
    }
    if let Some(timeout) = action.get("timeout_seconds") {
        let seconds = value_f64(timeout)
            .filter(|seconds| seconds.is_finite() && (1.0..=300.0).contains(seconds));
        if seconds.is_none() {
            return Err(PecronError::InvalidInput(format!(
                "rule '{}' timeout_seconds must be between 1 and 300",
                rule.name
            )));
        }
    }
    for key in action.keys() {
        if !matches!(
            key.as_str(),
            "set_ac"
                | "set_dc"
                | "set_ups"
                | "set_state"
                | "run_command"
                | "timeout_seconds"
                | "device_key"
        ) {
            return Err(PecronError::InvalidInput(format!(
                "rule '{}' has unsupported action '{key}'",
                rule.name
            )));
        }
    }
    Ok(())
}

fn condition_matches(
    condition: &Map<String, Value>,
    telemetry: &DeviceTelemetry,
    battery: i64,
    init: bool,
    local_time: &str,
) -> bool {
    let present: Vec<_> = TRIGGER_KEYS
        .iter()
        .filter(|key| condition.contains_key(**key))
        .collect();
    if present.is_empty() {
        return false;
    }
    present.into_iter().all(|key| match *key {
        "init" => init && condition.get("init").and_then(Value::as_bool) == Some(true),
        "battery_below" => {
            battery >= 0 && number_at(condition, key).is_some_and(|limit| battery as f64 <= limit)
        }
        "battery_above" => {
            battery >= 0 && number_at(condition, key).is_some_and(|limit| battery as f64 >= limit)
        }
        "voltage_below" => telemetry
            .voltage
            .zip(number_at(condition, key))
            .is_some_and(|(v, n)| v <= n),
        "voltage_above" => telemetry
            .voltage
            .zip(number_at(condition, key))
            .is_some_and(|(v, n)| v >= n),
        "input_power_below" => telemetry
            .total_input_power
            .zip(number_at(condition, key))
            .is_some_and(|(v, n)| (v as f64) <= n),
        "input_power_above" => telemetry
            .total_input_power
            .zip(number_at(condition, key))
            .is_some_and(|(v, n)| (v as f64) >= n),
        "output_power_below" => telemetry
            .total_output_power
            .zip(number_at(condition, key))
            .is_some_and(|(v, n)| (v as f64) <= n),
        "output_power_above" => telemetry
            .total_output_power
            .zip(number_at(condition, key))
            .is_some_and(|(v, n)| (v as f64) >= n),
        "schedule" => condition
            .get(*key)
            .and_then(Value::as_str)
            .is_some_and(|scheduled| scheduled == local_time && is_exact_schedule_time(scheduled)),
        "schedule_between" => condition
            .get(*key)
            .and_then(Value::as_array)
            .is_some_and(|window| {
                window.len() == 2
                    && window[0]
                        .as_str()
                        .zip(window[1].as_str())
                        .is_some_and(|(start, end)| {
                            rule_time_window_matches(local_time, start, end)
                        })
            }),
        _ => false,
    })
}

fn state_matches(condition: &Map<String, Value>, states: &BTreeMap<String, String>) -> bool {
    if let Some(spec) = condition.get("state") {
        return match spec {
            Value::Object(map) => map
                .iter()
                .all(|(key, value)| states.get(key) == Some(&upstream_state_text(value))),
            value => states.get(DEFAULT_STATE_VARIABLE) == Some(&upstream_state_text(value)),
        };
    }
    let Some(spec) = condition.get("states") else {
        return true;
    };
    match spec {
        Value::Null => true,
        Value::Object(map) => map.iter().all(|(key, allowed)| {
            allowed_values(allowed)
                .is_some_and(|set| states.get(key).is_some_and(|value| set.contains(value)))
        }),
        Value::String(value) => states.get(DEFAULT_STATE_VARIABLE) == Some(value),
        Value::Array(values) => allowed_values(&Value::Array(values.clone())).is_some_and(|set| {
            states
                .get(DEFAULT_STATE_VARIABLE)
                .is_some_and(|value| set.contains(value))
        }),
        _ => false,
    }
}

fn upstream_truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(value) => *value,
        Value::Number(value) => match python_integer_text(value) {
            Some(integer) => integer != "0",
            None => python_float_value(value).is_some_and(|number| number != 0.0),
        },
        Value::String(value) => !value.is_empty(),
        Value::Array(values) => !values.is_empty(),
        Value::Object(values) => !values.is_empty(),
    }
}

/// Python's `str(value)` representation used by upstream rule state.
fn upstream_state_text(value: &Value) -> String {
    match value {
        Value::Null => "None".into(),
        Value::Bool(true) => "True".into(),
        Value::Bool(false) => "False".into(),
        Value::Number(value) => {
            python_integer_text(value).unwrap_or_else(|| python_float_repr(value))
        }
        Value::String(value) => value.clone(),
        Value::Array(values) => format!(
            "[{}]",
            values
                .iter()
                .map(upstream_state_repr)
                .collect::<Vec<_>>()
                .join(", ")
        ),
        Value::Object(values) => format!(
            "{{{}}}",
            values
                .iter()
                .map(|(key, value)| format!(
                    "{}: {}",
                    python_string_repr(key),
                    upstream_state_repr(value)
                ))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

fn python_integer_text(value: &serde_json::Number) -> Option<String> {
    let rendered = value.to_string();
    let (negative, digits) = rendered
        .strip_prefix('-')
        .map_or((false, rendered.as_str()), |digits| (true, digits));
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let significant = digits.trim_start_matches('0');
    if significant.is_empty() {
        return Some("0".into());
    }
    Some(if negative {
        format!("-{significant}")
    } else {
        significant.to_owned()
    })
}

/// Render a JSON number like Python's `str()` after `json.loads`. This is
/// shared with JWT identity parsing, where upstream interpolates scalar claims
/// into the cloud MQTT client identifier.
pub(crate) fn python_number_text(value: &serde_json::Number) -> String {
    python_integer_text(value).unwrap_or_else(|| python_float_repr(value))
}

fn python_float_repr(value: &serde_json::Number) -> String {
    let Some(numeric) = python_float_value(value) else {
        return value.to_string();
    };
    if numeric.is_infinite() {
        return if numeric.is_sign_negative() {
            "-inf".into()
        } else {
            "inf".into()
        };
    }
    if numeric == 0.0 {
        return if numeric.is_sign_negative() {
            "-0.0".into()
        } else {
            "0.0".into()
        };
    }
    // With serde_json's arbitrary_precision feature, parsed float tokens retain
    // their original spelling. Recreate the shortest binary64 rendering that
    // Python str() uses before applying Python's exponent cutoffs.
    let rendered = serde_json::Number::from_f64(numeric)
        .map(|number| number.to_string())
        .unwrap_or_else(|| value.to_string());

    let (mantissa, explicit_exponent) = rendered
        .split_once(['e', 'E'])
        .map(|(mantissa, exponent)| (mantissa, exponent.parse::<i32>().ok()))
        .unwrap_or((&rendered, Some(0)));
    let Some(explicit_exponent) = explicit_exponent else {
        return rendered;
    };
    let (negative, mantissa) = mantissa
        .strip_prefix('-')
        .map_or((false, mantissa), |mantissa| (true, mantissa));
    let decimal_position = mantissa.find('.').unwrap_or(mantissa.len());
    let mut digits = mantissa.chars().filter(|ch| *ch != '.').collect::<String>();
    let leading_zeroes = digits.chars().take_while(|ch| *ch == '0').count();
    let mut exponent = decimal_position as i32 - leading_zeroes as i32 - 1 + explicit_exponent;
    digits.drain(..leading_zeroes);
    while digits.ends_with('0') && digits.len() > 1 {
        digits.pop();
    }
    let sign = if negative { "-" } else { "" };

    if !(-4..16).contains(&exponent) {
        let significand = if digits.len() == 1 {
            digits
        } else {
            format!("{}.{}", &digits[..1], &digits[1..])
        };
        let exponent_sign = if exponent >= 0 { '+' } else { '-' };
        return format!(
            "{sign}{significand}e{exponent_sign}{:02}",
            exponent.unsigned_abs()
        );
    }

    exponent += 1;
    let fixed = if exponent <= 0 {
        format!(
            "0.{}{}",
            "0".repeat(exponent.unsigned_abs() as usize),
            digits
        )
    } else if exponent as usize >= digits.len() {
        format!(
            "{}{}.0",
            digits,
            "0".repeat(exponent as usize - digits.len())
        )
    } else {
        let position = exponent as usize;
        format!("{}.{}", &digits[..position], &digits[position..])
    };
    format!("{sign}{fixed}")
}

fn python_float_value(value: &serde_json::Number) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.to_string().parse::<f64>().ok())
}

fn upstream_state_repr(value: &Value) -> String {
    match value {
        Value::String(value) => python_string_repr(value),
        value => upstream_state_text(value),
    }
}

fn python_string_repr(value: &str) -> String {
    let quote = if value.contains('\'') && !value.contains('"') {
        '"'
    } else {
        '\''
    };
    let mut result = String::with_capacity(value.len() + 2);
    result.push(quote);
    for ch in value.chars() {
        match ch {
            '\\' => result.push_str("\\\\"),
            '\n' => result.push_str("\\n"),
            '\r' => result.push_str("\\r"),
            '\t' => result.push_str("\\t"),
            ch if ch == quote => {
                result.push('\\');
                result.push(ch);
            }
            ch if !python_string_char_is_printable(ch) => {
                let scalar = ch as u32;
                if scalar <= 0xff {
                    result.push_str(&format!("\\x{scalar:02x}"));
                } else if scalar <= 0xffff {
                    result.push_str(&format!("\\u{scalar:04x}"));
                } else {
                    result.push_str(&format!("\\U{scalar:08x}"));
                }
            }
            ch => result.push(ch),
        }
    }
    result.push(quote);
    result
}

fn python_string_char_is_printable(ch: char) -> bool {
    use unicode_general_category::{GeneralCategory, get_general_category};

    if ch == ' ' {
        return true;
    }
    !matches!(
        get_general_category(ch),
        GeneralCategory::Control
            | GeneralCategory::Format
            | GeneralCategory::Surrogate
            | GeneralCategory::PrivateUse
            | GeneralCategory::Unassigned
            | GeneralCategory::LineSeparator
            | GeneralCategory::ParagraphSeparator
            | GeneralCategory::SpaceSeparator
    )
}

fn allowed_values(value: &Value) -> Option<BTreeSet<String>> {
    match value {
        Value::String(value) => Some(BTreeSet::from([value.clone()])),
        Value::Array(values) => Some(values.iter().map(upstream_state_text).collect()),
        // Python iterates mapping keys when a named state's allowlist is a
        // dict, so preserve that source behavior and ignore the dict values.
        Value::Object(values) => Some(values.keys().cloned().collect()),
        _ => None,
    }
}

/// Test an upstream `[start, end)` schedule window, including midnight
/// wrapping. Hours and minutes may each have one or two digits.
/// Invalid times and zero-width windows never match.
pub fn rule_time_window_matches(now: &str, start: &str, end: &str) -> bool {
    let (Some(now), Some(start), Some(end)) = (minutes(now), minutes(start), minutes(end)) else {
        return false;
    };
    if start == end {
        return false;
    }
    if start < end {
        now >= start && now < end
    } else {
        now >= start || now < end
    }
}

fn minutes(value: &str) -> Option<u16> {
    let (hour, minute) = value.split_once(':')?;
    if ![hour, minute]
        .iter()
        .all(|part| (1..=2).contains(&part.len()) && part.bytes().all(|byte| byte.is_ascii_digit()))
    {
        return None;
    }
    let hour: u16 = hour.parse().ok()?;
    let minute: u16 = minute.parse().ok()?;
    (hour < 24 && minute < 60).then_some(hour * 60 + minute)
}

fn is_exact_schedule_time(value: &str) -> bool {
    value.len() == 5 && minutes(value).is_some()
}

/// Parse a `run_command` string or argv array without shell expansion.
pub fn parse_rule_command_argv(value: &Value) -> Result<Vec<String>> {
    let argv = match value {
        Value::Array(parts) => parts
            .iter()
            .map(|part| {
                part.as_str().map(str::to_owned).ok_or_else(|| {
                    PecronError::InvalidInput("run_command argv entries must be strings".into())
                })
            })
            .collect::<Result<Vec<_>>>()?,
        Value::String(command) => split_quoted_words(command)?,
        _ => {
            return Err(PecronError::InvalidInput(
                "run_command must be a string or string array".into(),
            ));
        }
    };
    if argv.is_empty() || argv[0].trim().is_empty() {
        return Err(PecronError::InvalidInput(
            "run_command cannot be empty".into(),
        ));
    }
    Ok(argv)
}

fn split_quoted_words(input: &str) -> Result<Vec<String>> {
    let mut words = Vec::new();
    let mut word = String::new();
    let mut quote = None;
    let mut escaped = false;
    let mut active = false;
    for ch in input.chars() {
        if escaped {
            // Python shlex with POSIX quoting only consumes a double-quoted
            // backslash before another backslash or the enclosing quote.
            if quote == Some('"') && !matches!(ch, '\\' | '"') {
                word.push('\\');
            }
            word.push(ch);
            escaped = false;
            active = true;
            continue;
        }
        if ch == '\\' && quote != Some('\'') {
            escaped = true;
            active = true;
            continue;
        }
        if let Some(current) = quote {
            if ch == current {
                quote = None;
            } else {
                word.push(ch);
            }
            active = true;
            continue;
        }
        if ch == '\'' || ch == '"' {
            quote = Some(ch);
            active = true;
        } else if matches!(ch, ' ' | '\t' | '\r' | '\n') {
            if active {
                words.push(std::mem::take(&mut word));
                active = false;
            }
        } else {
            word.push(ch);
            active = true;
        }
    }
    if escaped || quote.is_some() {
        return Err(PecronError::InvalidInput(
            "run_command has an unterminated quote or escape".into(),
        ));
    }
    if active {
        words.push(word);
    }
    Ok(words)
}

fn initial_states(initial: &Value) -> BTreeMap<String, String> {
    match initial {
        Value::Object(map) => map
            .iter()
            .map(|(key, value)| (key.clone(), upstream_state_text(value)))
            .collect(),
        Value::Null => BTreeMap::from([(DEFAULT_STATE_VARIABLE.to_owned(), "default".into())]),
        value => BTreeMap::from([(
            DEFAULT_STATE_VARIABLE.to_owned(),
            upstream_state_text(value),
        )]),
    }
}

fn state_updates(value: &Value) -> Result<Vec<(String, String)>> {
    match value {
        Value::Object(map) => Ok(map
            .iter()
            .map(|(key, value)| (key.clone(), upstream_state_text(value)))
            .collect()),
        value => Ok(vec![(
            DEFAULT_STATE_VARIABLE.into(),
            upstream_state_text(value),
        )]),
    }
}

fn load_rule_states(path: &Path) -> Result<Option<BTreeMap<String, String>>> {
    load_rule_states_with_warning(path, |message| log::warn!("{message}"))
}

fn load_rule_states_with_warning(
    path: &Path,
    mut warning: impl FnMut(&str),
) -> Result<Option<BTreeMap<String, String>>> {
    // Upstream checks Path.exists() before entering the warning-producing
    // read/decode block. This keeps paths below a non-directory parent quiet
    // (metadata returns ENOTDIR), just like a missing path.
    if fs::metadata(path).is_err() {
        return Ok(None);
    }
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) => {
            warning(&format!(
                "Could not load rule state from {}: {error}",
                path.display()
            ));
            return Ok(None);
        }
    };
    // The Rust persistence format uses strict UTF-8. Upstream opens this file
    // in text mode without an explicit encoding, so its decoder follows the
    // runtime's default encoding. When upstream uses UTF-8, a decode failure
    // raises UnicodeDecodeError outside the OSError/JSONDecodeError handler;
    // preserve that boundary instead of treating invalid UTF-8 as corrupt JSON
    // and silently falling back. A non-UTF-8 upstream runtime may decode bytes
    // that Rust intentionally rejects.
    let text = std::str::from_utf8(&bytes).map_err(|error| {
        PecronError::InvalidInput(format!("rule-state file is not valid UTF-8: {error}"))
    })?;
    let payload = match serde_json::from_str::<Value>(text) {
        Ok(payload) => payload,
        Err(error) => {
            warning(&format!(
                "Could not load rule state from {}: {error}",
                path.display()
            ));
            return Ok(None);
        }
    };
    let Some(object) = payload.as_object() else {
        return Ok(None);
    };
    if let Some(Value::Object(states)) = object.get("states") {
        if !states.is_empty() {
            return Ok(Some(
                states
                    .iter()
                    .map(|(key, value)| (key.clone(), upstream_state_text(value)))
                    .collect(),
            ));
        }
    }
    Ok(object
        .get("state")
        .filter(|value| upstream_truthy(value))
        .map(|value| BTreeMap::from([(DEFAULT_STATE_VARIABLE.into(), upstream_state_text(value))])))
}

fn resolve_rule_state_path(configured: Option<&Path>, legacy: Option<&Path>) -> Result<PathBuf> {
    resolve_rule_state_path_from(env::var_os(RULE_STATE_ENV), configured, legacy, home_dir)
}

fn resolve_rule_state_path_from(
    environment_override: Option<std::ffi::OsString>,
    configured: Option<&Path>,
    legacy: Option<&Path>,
    home: impl FnOnce() -> Option<PathBuf>,
) -> Result<PathBuf> {
    resolve_rule_state_path_from_with(
        environment_override,
        configured,
        legacy,
        home,
        named_user_home_dir,
    )
}

fn resolve_rule_state_path_from_with(
    environment_override: Option<std::ffi::OsString>,
    configured: Option<&Path>,
    legacy: Option<&Path>,
    home: impl FnOnce() -> Option<PathBuf>,
    mut named_home: impl FnMut(&std::ffi::OsStr) -> Option<PathBuf>,
) -> Result<PathBuf> {
    if let Some(path) = environment_override.filter(|value| !value.is_empty()) {
        // Upstream constructs Path(override) directly. `expanduser()` is only
        // applied to the nested/legacy config path, not this environment value.
        return Ok(PathBuf::from(path));
    }
    let configured = [configured, legacy]
        .into_iter()
        .flatten()
        .find(|configured| !configured.as_os_str().is_empty());
    if let Some(configured) = configured {
        let current_home = configured_path_uses_current_home(configured)
            .then(home)
            .flatten();
        return expand_home_with(
            configured.to_path_buf(),
            current_home.as_deref(),
            &mut named_home,
        );
    }
    home()
        .map(|home| home.join(RULE_STATE_FILE))
        .ok_or_else(|| {
            PecronError::InvalidInput("cannot locate a home directory for rule state".into())
        })
}

fn configured_path_uses_current_home(path: &Path) -> bool {
    use std::path::Component;

    let mut components = path.components().peekable();
    while matches!(components.peek(), Some(Component::CurDir)) {
        components.next();
    }
    matches!(components.next(), Some(Component::Normal(first)) if native_tilde_suffix(first).is_some_and(|suffix| suffix.is_empty()))
}

pub(crate) fn expand_user_home(path: PathBuf) -> Result<PathBuf> {
    let current_home = configured_path_uses_current_home(&path)
        .then(home_dir)
        .flatten();
    expand_home_with(path, current_home.as_deref(), named_user_home_dir)
}

fn expand_home_with(
    path: PathBuf,
    home: Option<&Path>,
    mut named_home: impl FnMut(&std::ffi::OsStr) -> Option<PathBuf>,
) -> Result<PathBuf> {
    use std::path::Component;

    let mut components = path.components().peekable();
    while matches!(components.peek(), Some(Component::CurDir)) {
        components.next();
    }
    let Some(Component::Normal(first)) = components.next() else {
        return Ok(path);
    };

    let Some(tilde_suffix) = native_tilde_suffix(first) else {
        return Ok(path);
    };
    let mut expanded_home = if tilde_suffix.is_empty() {
        home.map(Path::to_path_buf).ok_or_else(|| {
            PecronError::InvalidInput("cannot expand home in rule-state path".into())
        })?
    } else {
        named_home(&tilde_suffix).ok_or_else(|| {
            PecronError::InvalidInput("cannot determine the named home in rule-state path".into())
        })?
    };
    if native_tilde_suffix(expanded_home.as_os_str()).is_some() {
        return Err(PecronError::InvalidInput(
            "cannot determine the home in rule-state path".into(),
        ));
    }
    #[cfg(windows)]
    {
        let suffix = components
            .filter_map(|component| match component {
                Component::Normal(value) => Some(value.to_os_string()),
                Component::ParentDir => Some(std::ffi::OsString::from("..")),
                Component::Prefix(_) | Component::RootDir | Component::CurDir => None,
            })
            .collect();
        expanded_home = windows_rebuild_path(&expanded_home, suffix);
    }
    #[cfg(not(windows))]
    for component in components {
        expanded_home.push(component.as_os_str());
    }
    Ok(expanded_home)
}

#[cfg(unix)]
fn native_tilde_suffix(first: &std::ffi::OsStr) -> Option<std::ffi::OsString> {
    use std::os::unix::ffi::{OsStrExt, OsStringExt};

    first
        .as_bytes()
        .strip_prefix(b"~")
        .map(|suffix| std::ffi::OsString::from_vec(suffix.to_vec()))
}

#[cfg(windows)]
fn native_tilde_suffix(first: &std::ffi::OsStr) -> Option<std::ffi::OsString> {
    use std::os::windows::ffi::{OsStrExt, OsStringExt};

    first
        .encode_wide()
        .collect::<Vec<_>>()
        .strip_prefix(&[b'~' as u16])
        .map(std::ffi::OsString::from_wide)
}

#[cfg(not(any(unix, windows)))]
fn native_tilde_suffix(first: &std::ffi::OsStr) -> Option<std::ffi::OsString> {
    first
        .to_string_lossy()
        .strip_prefix('~')
        .map(std::ffi::OsString::from)
}

#[cfg(unix)]
fn named_user_home_dir(username: &std::ffi::OsStr) -> Option<PathBuf> {
    use std::{ffi::CStr, os::unix::ffi::OsStrExt, ptr};

    let username = std::ffi::CString::new(username.as_bytes()).ok()?;
    let mut buffer = vec![0_u8; 16 * 1024];
    loop {
        let mut entry = std::mem::MaybeUninit::<libc::passwd>::zeroed();
        let mut result = ptr::null_mut();
        // SAFETY: output pointers and scratch storage remain valid for this call.
        let status = unsafe {
            libc::getpwnam_r(
                username.as_ptr(),
                entry.as_mut_ptr(),
                buffer.as_mut_ptr().cast(),
                buffer.len(),
                &mut result,
            )
        };
        if status == 0 {
            if result.is_null() {
                return None;
            }
            // SAFETY: non-null result means the passwd structure was initialized.
            let entry = unsafe { entry.assume_init() };
            if entry.pw_dir.is_null() {
                return None;
            }
            // SAFETY: pw_dir is a NUL-terminated field in the initialized entry.
            let bytes = unsafe { CStr::from_ptr(entry.pw_dir) }.to_bytes();
            return Some(if bytes.is_empty() {
                PathBuf::from("/")
            } else {
                PathBuf::from(std::ffi::OsStr::from_bytes(bytes))
            });
        }
        if status != libc::ERANGE || buffer.len() >= 1024 * 1024 {
            return None;
        }
        buffer.resize((buffer.len() * 2).min(1024 * 1024), 0);
    }
}

#[cfg(windows)]
fn named_user_home_dir(username: &std::ffi::OsStr) -> Option<PathBuf> {
    let current_user = env::var_os("USERNAME")?;
    let profile = windows_user_home_raw()?;
    windows_named_home_from(username, &current_user, &profile)
}

#[cfg(windows)]
fn windows_user_home_raw() -> Option<std::ffi::OsString> {
    if let Some(profile) = env::var_os("USERPROFILE") {
        return Some(profile);
    }
    let home_path = env::var_os("HOMEPATH")?;
    let home_drive = env::var_os("HOMEDRIVE").unwrap_or_default();
    Some(windows_join_path(&home_drive, &home_path))
}

#[cfg(any(windows, test))]
fn windows_named_home_from(
    username: &std::ffi::OsStr,
    current_user: &std::ffi::OsStr,
    profile: &std::ffi::OsStr,
) -> Option<PathBuf> {
    fn to_wide(value: &std::ffi::OsStr) -> Vec<u16> {
        #[cfg(windows)]
        {
            use std::os::windows::ffi::OsStrExt;
            value.encode_wide().collect()
        }
        #[cfg(all(test, not(windows)))]
        {
            value.to_string_lossy().encode_utf16().collect()
        }
    }

    fn from_wide(value: &[u16]) -> std::ffi::OsString {
        #[cfg(windows)]
        {
            use std::os::windows::ffi::OsStringExt;
            std::ffi::OsString::from_wide(value)
        }
        #[cfg(all(test, not(windows)))]
        {
            String::from_utf16_lossy(value).into()
        }
    }

    let profile_wide = to_wide(profile);
    let current_user_wide = to_wide(current_user);
    if username == current_user {
        return Some(PathBuf::from(profile));
    }
    let (drive, root, tail) = windows_splitroot_units(&profile_wide);
    let mut basename_start = tail.len();
    while basename_start > 0
        && tail[basename_start - 1] != b'\\' as u16
        && tail[basename_start - 1] != b'/' as u16
    {
        basename_start -= 1;
    }
    if tail[basename_start..] != current_user_wide {
        return None;
    }
    let mut head_end = basename_start;
    while head_end > 0 && (tail[head_end - 1] == b'\\' as u16 || tail[head_end - 1] == b'/' as u16)
    {
        head_end -= 1;
    }
    let mut parent = drive;
    parent.extend(root);
    parent.extend(&tail[..head_end]);
    let username = to_wide(username);
    Some(PathBuf::from(from_wide(&windows_join_path_units(
        &parent, &username,
    ))))
}

#[cfg(windows)]
fn windows_rebuild_path(home: &Path, suffix: Vec<std::ffi::OsString>) -> PathBuf {
    use std::path::Component;

    let mut prefix = None;
    let mut rooted = false;
    let mut tail = Vec::new();
    for component in home.components() {
        match component {
            Component::Prefix(value) => prefix = Some(value.as_os_str().to_os_string()),
            Component::RootDir => rooted = true,
            Component::CurDir => {}
            Component::ParentDir => tail.push(std::ffi::OsString::from("..")),
            Component::Normal(value) => tail.push(value.to_os_string()),
        }
    }
    tail.extend(suffix);
    windows_build_path(prefix, rooted, tail)
}

#[cfg(any(windows, test))]
fn windows_build_path(
    prefix: Option<std::ffi::OsString>,
    rooted: bool,
    tail: Vec<std::ffi::OsString>,
) -> PathBuf {
    fn ends_with_separator(path: &std::ffi::OsStr) -> bool {
        #[cfg(windows)]
        {
            use std::os::windows::ffi::OsStrExt;
            return path
                .encode_wide()
                .last()
                .is_some_and(|unit| unit == b'\\' as u16 || unit == b'/' as u16);
        }
        #[cfg(all(test, not(windows)))]
        {
            path.to_string_lossy().ends_with(['\\', '/'])
        }
    }

    fn ends_with_drive_colon(path: &std::ffi::OsStr) -> bool {
        #[cfg(windows)]
        {
            use std::os::windows::ffi::OsStrExt;
            return path.encode_wide().last() == Some(b':' as u16);
        }
        #[cfg(all(test, not(windows)))]
        {
            path.to_string_lossy().ends_with(':')
        }
    }

    let mut path = std::ffi::OsString::new();
    let has_prefix = prefix.is_some();
    if let Some(prefix) = prefix {
        path.push(prefix);
    }
    if rooted && !ends_with_separator(&path) {
        path.push("\\");
    }
    let mut has_tail = false;
    for component in tail {
        let needs_separator = has_tail
            || (!rooted
                && if has_prefix {
                    !ends_with_drive_colon(&path)
                } else {
                    !path.is_empty()
                });
        if needs_separator && !ends_with_separator(&path) {
            path.push("\\");
        }
        path.push(component);
        has_tail = true;
    }
    if path.is_empty() {
        path.push(".");
    }
    PathBuf::from(path)
}

#[cfg(not(any(unix, windows)))]
fn named_user_home_dir(_username: &std::ffi::OsStr) -> Option<PathBuf> {
    None
}

pub(crate) fn home_dir() -> Option<PathBuf> {
    #[cfg(unix)]
    {
        let home = posix_home_dir_from(env::var_os("HOME"), os_home_dir)?;
        (!posix_path_home_is_unresolved(&home)).then_some(home)
    }
    #[cfg(windows)]
    {
        let home = windows_home_dir_from(
            env::var_os("USERPROFILE"),
            env::var_os("HOMEDRIVE"),
            env::var_os("HOMEPATH"),
        )?;
        return (!windows_path_home_is_unresolved(&home)).then_some(home);
    }
    #[cfg(not(any(unix, windows)))]
    {
        env::var_os("HOME").map(PathBuf::from).or_else(os_home_dir)
    }
}

#[cfg(unix)]
fn posix_path_home_is_unresolved(path: &Path) -> bool {
    use std::os::unix::ffi::OsStrExt;

    let mut bytes = path.as_os_str().as_bytes();
    while bytes.last() == Some(&b'/') {
        bytes = &bytes[..bytes.len() - 1];
    }
    bytes == b"~"
}

#[cfg(any(windows, test))]
fn windows_path_home_is_unresolved(path: &Path) -> bool {
    path.as_os_str() == "~"
}

#[cfg(any(unix, test))]
fn posix_home_dir_from(
    home: Option<std::ffi::OsString>,
    os_home: impl FnOnce() -> Option<PathBuf>,
) -> Option<PathBuf> {
    if let Some(home) = home {
        return Some(if home.is_empty() {
            PathBuf::from("/")
        } else {
            PathBuf::from(home)
        });
    }
    os_home().map(|home| {
        if home.as_os_str().is_empty() {
            PathBuf::from("/")
        } else {
            home
        }
    })
}

#[cfg(any(windows, test))]
fn windows_home_dir_from(
    user_profile: Option<std::ffi::OsString>,
    home_drive: Option<std::ffi::OsString>,
    home_path: Option<std::ffi::OsString>,
) -> Option<PathBuf> {
    if let Some(user_profile) = user_profile {
        return Some(if user_profile.is_empty() {
            PathBuf::from(".")
        } else {
            PathBuf::from(user_profile)
        });
    }
    let home_path = home_path?;
    let drive = home_drive.unwrap_or_default();
    let joined = windows_join_path(&drive, &home_path);
    Some(if joined.is_empty() {
        PathBuf::from(".")
    } else {
        PathBuf::from(joined)
    })
}

#[cfg(windows)]
fn windows_join_path(drive: &std::ffi::OsStr, path: &std::ffi::OsStr) -> std::ffi::OsString {
    use std::os::windows::ffi::{OsStrExt, OsStringExt};

    std::ffi::OsString::from_wide(&windows_join_path_units(
        &drive.encode_wide().collect::<Vec<_>>(),
        &path.encode_wide().collect::<Vec<_>>(),
    ))
}

#[cfg(all(test, not(windows)))]
fn windows_join_path(drive: &std::ffi::OsStr, path: &std::ffi::OsStr) -> std::ffi::OsString {
    let drive: Vec<_> = drive.to_string_lossy().encode_utf16().collect();
    let path: Vec<_> = path.to_string_lossy().encode_utf16().collect();
    String::from_utf16_lossy(&windows_join_path_units(&drive, &path)).into()
}

#[cfg(any(windows, test))]
fn windows_unicode_eq_ignore_case(left: &[u16], right: &[u16]) -> bool {
    fn lower_units(units: &[u16]) -> Vec<u32> {
        std::char::decode_utf16(units.iter().copied())
            .flat_map(|decoded| match decoded {
                Ok(character) => character.to_lowercase().map(u32::from).collect::<Vec<_>>(),
                Err(error) => vec![0x11_0000 + u32::from(error.unpaired_surrogate())],
            })
            .collect()
    }

    lower_units(left) == lower_units(right)
}

#[cfg(any(windows, test))]
fn windows_splitroot_units(path: &[u16]) -> (Vec<u16>, Vec<u16>, Vec<u16>) {
    const SEP: u16 = b'\\' as u16;
    const ALT: u16 = b'/' as u16;
    const COLON: u16 = b':' as u16;
    let normalized: Vec<_> = path
        .iter()
        .map(|unit| if *unit == ALT { SEP } else { *unit })
        .collect();
    if normalized.first() == Some(&SEP) {
        if normalized.get(1) == Some(&SEP) {
            let unc_prefix: Vec<u16> = "\\\\?\\UNC\\".encode_utf16().collect();
            let start = if normalized.len() >= unc_prefix.len()
                && windows_unicode_eq_ignore_case(&normalized[..unc_prefix.len()], &unc_prefix)
            {
                8
            } else {
                2
            };
            let Some(index) = normalized
                .iter()
                .enumerate()
                .skip(start)
                .find_map(|(i, unit)| (*unit == SEP).then_some(i))
            else {
                return (path.to_vec(), Vec::new(), Vec::new());
            };
            let Some(index2) = normalized
                .iter()
                .enumerate()
                .skip(index + 1)
                .find_map(|(i, unit)| (*unit == SEP).then_some(i))
            else {
                return (path.to_vec(), Vec::new(), Vec::new());
            };
            return (
                path[..index2].to_vec(),
                path[index2..index2 + 1].to_vec(),
                path[index2 + 1..].to_vec(),
            );
        }
        return (Vec::new(), path[..1].to_vec(), path[1..].to_vec());
    }
    if normalized.get(1) == Some(&COLON) {
        if normalized.get(2) == Some(&SEP) {
            return (path[..2].to_vec(), path[2..3].to_vec(), path[3..].to_vec());
        }
        return (path[..2].to_vec(), Vec::new(), path[2..].to_vec());
    }
    (Vec::new(), Vec::new(), path.to_vec())
}

#[cfg(any(windows, test))]
fn windows_join_path_units(drive: &[u16], path: &[u16]) -> Vec<u16> {
    fn splitroot(path: &[u16]) -> (Vec<u16>, Vec<u16>, Vec<u16>) {
        windows_splitroot_units(path)
    }

    const SEP: u16 = b'\\' as u16;
    const COLON: u16 = b':' as u16;
    let seps = [SEP, b'/' as u16];
    let colon_seps = [COLON, SEP, b'/' as u16];
    let (mut result_drive, mut result_root, mut result_path) = splitroot(drive);
    let (path_drive, path_root, path_path) = splitroot(path);
    if !path_root.is_empty() {
        if !path_drive.is_empty() || result_drive.is_empty() {
            result_drive = path_drive;
        }
        result_root = path_root;
        result_path = path_path;
    } else {
        if !path_drive.is_empty() && !windows_unicode_eq_ignore_case(&path_drive, &result_drive) {
            result_drive = path_drive;
            result_root = path_root;
            result_path = path_path;
        } else {
            if !path_drive.is_empty() {
                result_drive = path_drive;
            }
            if !path_path.is_empty() {
                if result_path.last().is_some_and(|unit| !seps.contains(unit)) {
                    result_path.push(SEP);
                }
                result_path.extend(path_path);
            }
        }
    }
    if !result_path.is_empty()
        && result_root.is_empty()
        && !result_drive.is_empty()
        && result_drive
            .last()
            .is_some_and(|unit| !colon_seps.contains(unit))
    {
        result_drive.push(SEP);
    }
    result_drive.extend(result_root);
    result_drive.extend(result_path);
    result_drive
}

#[cfg(unix)]
fn os_home_dir() -> Option<PathBuf> {
    use std::{ffi::CStr, os::unix::ffi::OsStrExt, ptr};

    // Python's pathlib.Path.home falls back to the current UID's passwd entry
    // when HOME is unset. getpwuid_r keeps this lookup safe across threads.
    let uid = unsafe { libc::getuid() };
    let mut buffer = vec![0_u8; 16 * 1024];
    loop {
        let mut entry = std::mem::MaybeUninit::<libc::passwd>::zeroed();
        let mut result = ptr::null_mut();
        // SAFETY: the passwd output, scratch buffer, and result pointer are
        // valid for the duration of getpwuid_r; the buffer is writable.
        let status = unsafe {
            libc::getpwuid_r(
                uid,
                entry.as_mut_ptr(),
                buffer.as_mut_ptr().cast(),
                buffer.len(),
                &mut result,
            )
        };
        if status == 0 {
            if result.is_null() {
                return None;
            }
            // SAFETY: a non-null result means getpwuid_r initialized entry.
            let entry = unsafe { entry.assume_init() };
            if entry.pw_dir.is_null() {
                return None;
            }
            // SAFETY: pw_dir is a NUL-terminated field owned by the initialized
            // passwd entry and remains valid while the scratch buffer lives.
            let bytes = unsafe { CStr::from_ptr(entry.pw_dir) }.to_bytes();
            return Some(if bytes.is_empty() {
                PathBuf::from("/")
            } else {
                PathBuf::from(std::ffi::OsStr::from_bytes(bytes))
            });
        }
        if status != libc::ERANGE || buffer.len() >= 1024 * 1024 {
            return None;
        }
        buffer.resize((buffer.len() * 2).min(1024 * 1024), 0);
    }
}

#[cfg(windows)]
fn os_home_dir() -> Option<PathBuf> {
    None
}

#[cfg(not(any(unix, windows)))]
fn os_home_dir() -> Option<PathBuf> {
    None
}

#[cfg(test)]
mod rule_state_path_tests {
    use super::{
        atomic_private_json_at_temp, expand_home_with, load_rule_states_with_warning,
        resolve_rule_state_path_from, resolve_rule_state_path_from_with,
    };
    use crate::PecronError;
    use std::{cell::Cell, ffi::OsString, path::PathBuf};

    #[test]
    fn rule_state_path_environment_override_wins_over_both_config_paths() {
        let home_calls = Cell::new(0);
        let path = resolve_rule_state_path_from(
            Some(OsString::from("/environment/rules.json")),
            Some(std::path::Path::new("/configured/nested.json")),
            Some(std::path::Path::new("/configured/legacy.json")),
            || {
                home_calls.set(home_calls.get() + 1);
                Some(PathBuf::from("/home/test"))
            },
        )
        .unwrap();
        assert_eq!(path, PathBuf::from("/environment/rules.json"));
        assert_eq!(
            home_calls.get(),
            0,
            "environment override short-circuits home lookup"
        );
    }

    #[test]
    fn rule_state_path_uses_nested_then_legacy_then_home_and_skips_empty_values() {
        let home = || Some(PathBuf::from("/home/test"));
        let empty = std::path::Path::new("");
        assert_eq!(
            resolve_rule_state_path_from(
                Some(OsString::new()),
                Some(std::path::Path::new("/nested.json")),
                Some(std::path::Path::new("/legacy.json")),
                home,
            )
            .unwrap(),
            PathBuf::from("/nested.json")
        );
        assert_eq!(
            resolve_rule_state_path_from(
                None,
                Some(empty),
                Some(std::path::Path::new("/legacy.json")),
                || Some(PathBuf::from("/home/test"))
            )
            .unwrap(),
            PathBuf::from("/legacy.json")
        );
        assert_eq!(
            resolve_rule_state_path_from(None, Some(empty), Some(empty), || Some(PathBuf::from(
                "/home/test"
            )),)
            .unwrap(),
            PathBuf::from("/home/test/.pecron-monitor-rules.json")
        );
    }

    #[test]
    fn rule_state_path_expands_configured_home_but_not_environment_override() {
        assert_eq!(
            resolve_rule_state_path_from(
                None,
                Some(std::path::Path::new("~/nested.json")),
                None,
                || Some(PathBuf::from("/home/test")),
            )
            .unwrap(),
            PathBuf::from("/home/test/nested.json")
        );
        assert_eq!(
            resolve_rule_state_path_from(
                Some(OsString::from("~/environment.json")),
                None,
                None,
                || Some(PathBuf::from("/home/test")),
            )
            .unwrap(),
            PathBuf::from("~/environment.json")
        );
    }

    #[test]
    fn rule_state_path_resolves_home_only_for_current_user_tilde_or_default() {
        let home_calls = Cell::new(0);
        assert_eq!(
            resolve_rule_state_path_from(
                None,
                Some(std::path::Path::new("/absolute/rules.json")),
                None,
                || {
                    home_calls.set(home_calls.get() + 1);
                    Some(PathBuf::from("/home/test"))
                },
            )
            .unwrap(),
            PathBuf::from("/absolute/rules.json")
        );
        assert_eq!(home_calls.get(), 0);

        assert_eq!(
            resolve_rule_state_path_from_with(
                None,
                Some(std::path::Path::new("~alice/rules.json")),
                None,
                || {
                    home_calls.set(home_calls.get() + 1);
                    Some(PathBuf::from("/home/test"))
                },
                |username| {
                    (username == std::ffi::OsStr::new("alice"))
                        .then(|| PathBuf::from("/home/alice"))
                },
            )
            .unwrap(),
            PathBuf::from("/home/alice/rules.json")
        );
        assert_eq!(
            home_calls.get(),
            0,
            "named-user lookup does not need current home"
        );

        assert_eq!(
            resolve_rule_state_path_from(
                None,
                Some(std::path::Path::new("~/rules.json")),
                None,
                || {
                    home_calls.set(home_calls.get() + 1);
                    Some(PathBuf::from("/home/test"))
                },
            )
            .unwrap(),
            PathBuf::from("/home/test/rules.json")
        );
        assert_eq!(home_calls.get(), 1);
        assert_eq!(
            resolve_rule_state_path_from(None, None, None, || {
                home_calls.set(home_calls.get() + 1);
                Some(PathBuf::from("/home/test"))
            })
            .unwrap(),
            PathBuf::from("/home/test/.pecron-monitor-rules.json")
        );
        assert_eq!(home_calls.get(), 2);
    }

    #[test]
    fn rule_state_path_expansion_uses_native_components_and_named_user_lookup() {
        let home = PathBuf::from("/home/test");
        for configured in ["~//rules.json", "./~/rules.json"] {
            assert_eq!(
                expand_home_with(PathBuf::from(configured), Some(&home), |_| None).unwrap(),
                PathBuf::from("/home/test/rules.json"),
                "pathlib normalizes separators and leading dot components: {configured}"
            );
        }
        assert_eq!(
            expand_home_with(PathBuf::from("~/rules\\archive.json"), Some(&home), |_| {
                None
            },)
            .unwrap(),
            PathBuf::from("/home/test/rules\\archive.json")
        );
        #[cfg(unix)]
        assert!(expand_home_with(PathBuf::from("~\\rules.json"), Some(&home), |_| None).is_err());
        #[cfg(windows)]
        assert_eq!(
            expand_home_with(PathBuf::from("~\\rules.json"), Some(&home), |_| None).unwrap(),
            PathBuf::from("/home/test/rules.json")
        );
        assert_eq!(
            expand_home_with(PathBuf::from("~alice/rules.json"), None, |username| {
                (username == std::ffi::OsStr::new("alice")).then(|| PathBuf::from("/home/alice"))
            })
            .unwrap(),
            PathBuf::from("/home/alice/rules.json")
        );
        assert!(expand_home_with(PathBuf::from("~unknown/rules.json"), None, |_| None).is_err());
        assert!(
            expand_home_with(
                PathBuf::from("~/rules.json"),
                Some(std::path::Path::new("~unresolved")),
                |_| None,
            )
            .is_err()
        );
    }

    #[test]
    fn rule_state_path_requires_home_only_when_no_override_or_configured_path_exists() {
        assert!(resolve_rule_state_path_from(None, None, None, || None).is_err());
        assert_eq!(
            resolve_rule_state_path_from(
                Some(OsString::from("/environment/rules.json")),
                None,
                None,
                || None,
            )
            .unwrap(),
            PathBuf::from("/environment/rules.json")
        );
    }

    #[test]
    fn empty_rule_state_paths_are_missing_values_not_config_errors() {
        let mut config = crate::config::AppConfig::default();
        config.rule_state.path = Some(PathBuf::new());
        config.rule_state_path = Some(PathBuf::from("/legacy/rules.json"));
        assert!(config.validate().is_ok());
    }

    #[test]
    fn rule_state_temp_collision_does_not_remove_a_file_the_store_did_not_create() {
        let directory = std::env::temp_dir().join(format!(
            "pecron-rule-state-collision-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&directory).unwrap();
        let destination = directory.join("state.json");
        let temporary = directory.join(".state.collision.tmp");
        std::fs::write(&temporary, b"pre-existing file owned by another writer").unwrap();

        assert!(
            atomic_private_json_at_temp(
                &destination,
                &serde_json::json!({"states":{"mode":"new"}}),
                "rule-state-test",
                &temporary,
            )
            .is_err()
        );
        assert_eq!(
            std::fs::read(&temporary).unwrap(),
            b"pre-existing file owned by another writer"
        );
        assert!(!destination.exists());
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn rule_state_corrupt_load_warning_matches_upstream_error_boundaries() {
        let directory = std::env::temp_dir().join(format!(
            "pecron-rule-state-warning-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&directory).unwrap();
        let missing = directory.join("missing.json");
        let mut warnings = Vec::new();
        assert_eq!(
            load_rule_states_with_warning(&missing, |message| warnings.push(message.to_owned()))
                .unwrap(),
            None
        );
        assert!(warnings.is_empty(), "missing files are quiet");

        let file_parent = directory.join("ordinary-file");
        std::fs::write(&file_parent, b"not a directory").unwrap();
        assert_eq!(
            load_rule_states_with_warning(&file_parent.join("state.json"), |message| {
                warnings.push(message.to_owned())
            })
            .unwrap(),
            None
        );
        assert!(warnings.is_empty(), "ENOTDIR during exists check is quiet");

        assert_eq!(
            load_rule_states_with_warning(&directory, |message| warnings.push(message.to_owned()))
                .unwrap(),
            None
        );
        assert_eq!(warnings.len(), 1, "non-NotFound read errors warn");
        assert!(warnings[0].contains("Could not load rule state"));
        assert!(warnings[0].contains(&directory.display().to_string()));
        warnings.clear();

        let corrupt = directory.join("corrupt.json");
        std::fs::write(&corrupt, b"private-payload {not-json").unwrap();
        assert_eq!(
            load_rule_states_with_warning(&corrupt, |message| warnings.push(message.to_owned()))
                .unwrap(),
            None
        );
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].contains("Could not load rule state"));
        assert!(warnings[0].contains(&corrupt.display().to_string()));
        assert!(!warnings[0].contains("private-payload"));

        warnings.clear();
        let invalid_utf8 = directory.join("invalid-utf8.json");
        std::fs::write(&invalid_utf8, [b'{', b'"', b'x', b'"', b':', 0xff, b'}']).unwrap();
        assert!(matches!(
            load_rule_states_with_warning(&invalid_utf8, |message| {
                warnings.push(message.to_owned())
            }),
            Err(PecronError::InvalidInput(message)) if message.contains("UTF-8")
        ));
        assert!(
            warnings.is_empty(),
            "invalid UTF-8 propagates without a warning"
        );

        warnings.clear();
        let wrong_shape = directory.join("wrong-shape.json");
        std::fs::write(&wrong_shape, br#"["valid", "json"]"#).unwrap();
        assert_eq!(
            load_rule_states_with_warning(&wrong_shape, |message| {
                warnings.push(message.to_owned())
            })
            .unwrap(),
            None
        );
        assert!(warnings.is_empty(), "valid non-object JSON is quiet");
        std::fs::remove_dir_all(directory).unwrap();
    }
}

#[cfg(test)]
mod rule_state_home_fallback_tests {
    #[cfg(unix)]
    use super::posix_path_home_is_unresolved;
    use super::{
        posix_home_dir_from, windows_build_path, windows_home_dir_from, windows_join_path_units,
        windows_named_home_from, windows_path_home_is_unresolved,
    };
    use std::{ffi::OsString, path::PathBuf};

    fn value(value: &str) -> Option<OsString> {
        Some(OsString::from(value))
    }

    #[test]
    fn rule_state_home_fallback_uses_posix_home_before_passwd_entry() {
        let mut fallback_called = false;
        assert_eq!(
            posix_home_dir_from(value("/explicit/home"), || {
                fallback_called = true;
                Some(PathBuf::from("/passwd/home"))
            }),
            Some(PathBuf::from("/explicit/home"))
        );
        assert!(!fallback_called, "HOME must avoid the passwd lookup");
        assert_eq!(
            posix_home_dir_from(None, || Some(PathBuf::from("/passwd/home"))),
            Some(PathBuf::from("/passwd/home"))
        );
        assert_eq!(posix_home_dir_from(None, || None), None);
    }

    #[test]
    fn rule_state_home_fallback_normalizes_empty_posix_home_and_passwd_values_to_root() {
        assert_eq!(
            posix_home_dir_from(value(""), || Some(PathBuf::from("/passwd/home"))),
            Some(PathBuf::from("/"))
        );
        assert_eq!(
            posix_home_dir_from(None, || Some(PathBuf::new())),
            Some(PathBuf::from("/"))
        );
    }

    #[cfg(unix)]
    #[test]
    fn rule_state_path_home_matches_pathlib_unresolved_tilde_check() {
        for home in ["~", "~/", "~//"] {
            assert!(posix_path_home_is_unresolved(std::path::Path::new(home)));
        }
        assert!(!posix_path_home_is_unresolved(std::path::Path::new(
            "~other"
        )));
        assert!(windows_path_home_is_unresolved(std::path::Path::new("~")));
        assert!(!windows_path_home_is_unresolved(std::path::Path::new(
            "~other"
        )));
        assert!(!windows_path_home_is_unresolved(std::path::Path::new("~/")));
    }

    #[test]
    fn rule_state_home_fallback_prefers_windows_profile_even_when_empty() {
        assert_eq!(
            windows_home_dir_from(
                value("C:\\Profiles\\Pecron"),
                value("D:"),
                value("\\Users\\Other"),
            ),
            Some(PathBuf::from("C:\\Profiles\\Pecron"))
        );
        assert_eq!(
            windows_home_dir_from(value(""), value("C:"), value("\\Users\\Pecron")),
            Some(PathBuf::from("."))
        );
    }

    #[test]
    fn rule_state_home_fallback_joins_windows_homepath_with_an_optional_drive() {
        assert_eq!(
            windows_home_dir_from(None, value("C:"), value("\\Users\\Pecron")),
            Some(PathBuf::from("C:\\Users\\Pecron"))
        );
        assert_eq!(
            windows_home_dir_from(None, None, value("\\Users\\Pecron")),
            Some(PathBuf::from("\\Users\\Pecron"))
        );
        assert_eq!(
            windows_home_dir_from(None, value("C:"), value("D:\\Users\\Pecron")),
            Some(PathBuf::from("D:\\Users\\Pecron"))
        );
        assert_eq!(
            windows_home_dir_from(None, value("C:"), value("\\\\server\\share\\home")),
            Some(PathBuf::from("\\\\server\\share\\home"))
        );
        assert_eq!(
            windows_home_dir_from(None, value("C:"), value("Users\\Pecron")),
            Some(PathBuf::from("C:Users\\Pecron"))
        );
        assert_eq!(
            windows_home_dir_from(None, value("C:"), value("")),
            Some(PathBuf::from("C:"))
        );
        assert_eq!(
            windows_home_dir_from(None, value("C:\\base"), value("\\Users")),
            Some(PathBuf::from("C:\\Users"))
        );
        assert_eq!(
            windows_home_dir_from(None, value("\\\\server\\share"), value("\\Users")),
            Some(PathBuf::from("\\\\server\\share\\Users"))
        );
        assert_eq!(
            windows_home_dir_from(None, value("C:\\base"), value("C:Users")),
            Some(PathBuf::from("C:\\base\\Users"))
        );
        assert_eq!(
            windows_home_dir_from(None, None, value("")),
            Some(PathBuf::from("."))
        );
        assert_eq!(windows_home_dir_from(None, value("C:"), None), None);
    }

    #[cfg(not(windows))]
    #[test]
    fn rule_state_home_fallback_uses_windows_path_rules_injected_on_non_windows_hosts() {
        assert_eq!(
            windows_home_dir_from(None, value("C:"), value("\\Users\\Pecron")),
            Some(PathBuf::from("C:\\Users\\Pecron"))
        );
        assert_eq!(
            windows_home_dir_from(None, value("C:\\base"), value("\\Users")),
            Some(PathBuf::from("C:\\Users"))
        );
        assert_eq!(
            windows_home_dir_from(None, value("\\\\server\\share"), value("\\Users")),
            Some(PathBuf::from("\\\\server\\share\\Users"))
        );
        assert_eq!(
            windows_home_dir_from(None, value("C:\\base"), value("C:Users")),
            Some(PathBuf::from("C:\\base\\Users"))
        );
        assert_eq!(
            windows_home_dir_from(None, value("C:"), value("")),
            Some(PathBuf::from("C:"))
        );
    }

    #[test]
    fn rule_state_named_windows_home_matches_current_and_sibling_profiles() {
        let current = OsString::from("Pecron");
        let profile = OsString::from(r"C:\Users\Pecron");
        assert_eq!(
            windows_named_home_from(&current, &current, &profile),
            Some(PathBuf::from(r"C:\Users\Pecron"))
        );
        assert_eq!(
            windows_named_home_from(&OsString::from("alice"), &current, &profile),
            Some(PathBuf::from(r"C:\Users\alice"))
        );
        assert_eq!(
            windows_named_home_from(
                &OsString::from("alice"),
                &current,
                &OsString::from("C:Pecron"),
            ),
            Some(PathBuf::from("C:alice"))
        );
        assert_eq!(
            windows_named_home_from(
                &OsString::from("alice"),
                &current,
                &OsString::from(r"\\server\Pecron"),
            ),
            None
        );
        assert_eq!(
            windows_named_home_from(
                &OsString::from("alice"),
                &current,
                &OsString::from(r"\\server\share\Pecron"),
            ),
            Some(PathBuf::from(r"\\server\share\alice"))
        );
        for unusable in [r"C:\Users\Pecron\", r"C:\Users\Pecron\."] {
            assert_eq!(
                windows_named_home_from(
                    &OsString::from("alice"),
                    &current,
                    &OsString::from(unusable)
                ),
                None,
                "Python declines sibling guessing for profile {unusable:?}"
            );
        }
        assert_eq!(
            windows_named_home_from(
                &OsString::from("alice"),
                &current,
                &OsString::from(r"D:\Profiles\someone-else"),
            ),
            None
        );
    }

    #[test]
    fn rule_state_windows_path_helpers_match_parsed_pathlib_parts() {
        let part = |value: &str| OsString::from(value);
        assert_eq!(
            windows_build_path(Some(part("C:")), false, vec![part("rules.json")]),
            PathBuf::from("C:rules.json")
        );
        assert_eq!(
            windows_build_path(None, false, vec![part(".."), part("rules.json")]),
            PathBuf::from(r"..\rules.json")
        );
        assert_eq!(
            windows_build_path(
                Some(part(r"C:\Users\Pecron")),
                true,
                vec![part("D:rules.json")],
            ),
            PathBuf::from(r"C:\Users\Pecron\D:rules.json")
        );
    }

    #[test]
    fn rule_state_windows_home_join_uses_the_production_utf16_algorithm() {
        let drive: Vec<_> = "Ä:\\base".encode_utf16().collect();
        let path: Vec<_> = "ä:Users".encode_utf16().collect();
        let joined = String::from_utf16(&windows_join_path_units(&drive, &path)).unwrap();
        assert_eq!(joined, "ä:\\base\\Users");
        assert_eq!(windows_join_path_units(&[0xD800], &[]), vec![0xD800]);
    }

    #[cfg(windows)]
    #[test]
    fn rule_state_configured_tilde_suffix_is_appended_without_reparsing_drive_like_names() {
        let home = PathBuf::from(r"C:\Users\Pecron");
        assert_eq!(
            super::expand_home_with(PathBuf::from(r"~\D:rules.json"), Some(&home), |_| None)
                .unwrap(),
            PathBuf::from(r"C:\Users\Pecron\D:rules.json")
        );
        assert_eq!(
            super::expand_home_with(
                PathBuf::from(r"~\rules.json"),
                Some(std::path::Path::new("C:")),
                |_| None,
            )
            .unwrap(),
            PathBuf::from("C:rules.json")
        );
        assert_eq!(
            super::expand_home_with(
                PathBuf::from(r"~\..\rules.json"),
                Some(std::path::Path::new(".")),
                |_| None,
            )
            .unwrap(),
            PathBuf::from(r"..\rules.json")
        );
    }
}

fn atomic_private_json(path: &Path, value: &Value, purpose: &str) -> Result<()> {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(parent).map_err(|error| {
        PecronError::InvalidInput(format!(
            "{purpose} state directory cannot be created: {error}"
        ))
    })?;
    for _ in 0..16 {
        let temporary = path.with_file_name(format!(".pecron-rules-{}.tmp", uuid::Uuid::new_v4()));
        match open_private_temp(&temporary) {
            Ok(file) => {
                return atomic_private_json_with_temp(path, value, purpose, &temporary, file);
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => {
                return Err(PecronError::InvalidInput(format!(
                    "{purpose} state file cannot be created: {error}"
                )));
            }
        }
    }
    Err(PecronError::InvalidInput(format!(
        "{purpose} state temporary file could not be allocated"
    )))
}

#[cfg(test)]
fn atomic_private_json_at_temp(
    path: &Path,
    value: &Value,
    purpose: &str,
    temporary: &Path,
) -> Result<()> {
    let file = open_private_temp(temporary).map_err(|error| {
        PecronError::InvalidInput(format!("{purpose} state file cannot be created: {error}"))
    })?;
    atomic_private_json_with_temp(path, value, purpose, temporary, file)
}

fn open_private_temp(path: &Path) -> std::io::Result<fs::File> {
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

fn atomic_private_json_with_temp(
    path: &Path,
    value: &Value,
    purpose: &str,
    temporary: &Path,
    mut file: fs::File,
) -> Result<()> {
    let result = (|| {
        file.write_all(&serde_json::to_vec_pretty(value)?)
            .map_err(|error| {
                PecronError::InvalidInput(format!(
                    "{purpose} state file cannot be written: {error}"
                ))
            })?;
        file.sync_all().map_err(|error| {
            PecronError::InvalidInput(format!("{purpose} state file cannot be synced: {error}"))
        })?;
        drop(file);
        fs::rename(temporary, path).map_err(|error| {
            PecronError::InvalidInput(format!("{purpose} state file cannot be replaced: {error}"))
        })?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(temporary);
    }
    result
}

fn number_at(object: &Map<String, Value>, key: &str) -> Option<f64> {
    object
        .get(key)
        .and_then(value_f64)
        .filter(|value| value.is_finite())
}
fn value_f64(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_str()?.trim().parse::<f64>().ok())
}
fn switch_value(value: &Value) -> Option<bool> {
    match value {
        Value::Bool(value) => Some(*value),
        Value::Number(value) if value.as_i64() == Some(0) => Some(false),
        Value::Number(value) if value.as_i64() == Some(1) => Some(true),
        Value::String(value)
            if ["on", "true", "1", "open"]
                .contains(&value.trim().to_ascii_lowercase().as_str()) =>
        {
            Some(true)
        }
        Value::String(value)
            if ["off", "false", "0", "closed"]
                .contains(&value.trim().to_ascii_lowercase().as_str()) =>
        {
            Some(false)
        }
        _ => None,
    }
}

struct SystemTimeNow;
impl SystemTimeNow {
    fn unix_seconds() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs()
    }
}

#[cfg(test)]
mod mqtt_rule_field_provenance_tests {
    use serde_json::json;

    use super::{DeviceTelemetry, trusted_rule_soc};

    #[test]
    fn mqtt_nested_object_replacement_drops_stale_fields_in_rule_gap_recovery() {
        let telemetry = |value: serde_json::Value| DeviceTelemetry::from_json(&value).unwrap();
        let previous = telemetry(json!({"vendor":{"group":{"old":1,"keep":2},"power":42}}));
        let recovered = telemetry(json!({"vendor":{"group":{"keep":2},"power":42}}));
        let mut delta = crate::telemetry::telemetry_map_delta(&previous.raw, &recovered.raw);
        assert_eq!(delta["vendor"], json!({"group":{"keep":2}}));
        let merged = previous.merge_partial(&DeviceTelemetry::from_kv(&delta));
        assert_eq!(merged.raw, recovered.raw);
        assert_eq!(merged.fill_missing_from(&previous).raw, recovered.raw);

        let local = telemetry(json!({"vendor":{"group":{"keep":0,"other":3}}}));
        let paths = super::accepted_update_paths(Some(&previous), &local, &[]);
        assert_eq!(
            paths,
            std::collections::HashSet::from([vec!["vendor".to_owned(), "group".to_owned()]])
        );
        super::remove_mqtt_cache_paths(&mut delta, &paths);
        let shared = previous.merge_partial(&local);
        let resumed = shared.merge_partial(&DeviceTelemetry::from_kv(&delta));
        assert_eq!(
            resumed.raw["vendor"],
            json!({"group":{"keep":0,"other":3},"power":42})
        );
    }

    #[test]
    fn numeric_zero_soc_only_recovers_when_the_accumulator_kept_it() {
        let top_zero = DeviceTelemetry::from_json(&json!({"battery_percentage": 0})).unwrap();
        assert_eq!(
            trusted_rule_soc(&top_zero, None).unwrap().percent,
            0,
            "without an accumulated MQTT view, zero is valid evidence"
        );
        let prior_top = DeviceTelemetry::from_json(&json!({"battery_percentage": 80})).unwrap();
        assert!(
            trusted_rule_soc(&top_zero, Some(&prior_top)).is_none(),
            "a numeric zero omitted by the accumulator is a placeholder"
        );
        assert_eq!(
            trusted_rule_soc(&top_zero, Some(&top_zero))
                .unwrap()
                .percent,
            0,
            "a matching accumulated zero remains valid"
        );
        let string_zero = DeviceTelemetry::from_json(&json!({"battery_percentage": "0"})).unwrap();
        assert_eq!(
            trusted_rule_soc(&string_zero, Some(&prior_top))
                .unwrap()
                .percent,
            0,
            "upstream does not discard string zero placeholders"
        );

        let host_zero = DeviceTelemetry::from_json(&json!({
            "host_packet_data_jdb": {"host_packet_electric_percentage": 0}
        }))
        .unwrap();
        let prior_host = DeviceTelemetry::from_json(&json!({
            "host_packet_data_jdb": {"host_packet_electric_percentage": 80}
        }))
        .unwrap();
        assert!(trusted_rule_soc(&host_zero, Some(&prior_host)).is_none());
        assert_eq!(
            trusted_rule_soc(&host_zero, Some(&host_zero))
                .unwrap()
                .percent,
            0
        );

        let fresh_host_with_dropped_top = DeviceTelemetry::from_json(&json!({
            "battery_percentage": 0,
            "host_packet_data_jdb": {"host_packet_electric_percentage": 12}
        }))
        .unwrap();
        let accumulated_with_host = DeviceTelemetry::from_json(&json!({
            "battery_percentage": 80,
            "host_packet_data_jdb": {"host_packet_electric_percentage": 12}
        }))
        .unwrap();
        assert_eq!(
            trusted_rule_soc(&fresh_host_with_dropped_top, Some(&accumulated_with_host))
                .unwrap()
                .percent,
            12,
            "one discarded alias must not block another fresh alias"
        );
    }
}

#[cfg(test)]
mod process_deadline_tests {
    use super::{
        ProcessRuleCommandExecutor, ProcessTreeGuard, RuleCommandExecutor, RuleCommandRequest,
        Stdio, TokioCommand, completion_is_before_deadline, configure_process_tree,
        terminate_process_tree,
    };
    use std::{
        io,
        pin::Pin,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        task::{Context, Poll},
        time::Duration,
    };
    use tokio::io::AsyncWrite;
    use tokio::time::Instant;

    struct FlushBlockedWriter {
        flush_started: Arc<AtomicBool>,
    }

    impl AsyncWrite for FlushBlockedWriter {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            self.flush_started.store(true, Ordering::SeqCst);
            Poll::Pending
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[test]
    fn command_completion_at_or_after_deadline_is_rejected() {
        let deadline = Instant::now() + Duration::from_secs(1);
        assert!(completion_is_before_deadline(
            deadline,
            deadline - Duration::from_nanos(1)
        ));
        assert!(!completion_is_before_deadline(deadline, deadline));
        assert!(!completion_is_before_deadline(
            deadline,
            deadline + Duration::from_nanos(1)
        ));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn process_group_cleanup_disarms_guard_before_wait_finishes() {
        let mut command = TokioCommand::new("/bin/sleep");
        command
            .arg("5")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        configure_process_tree(&mut command);
        let mut child = command.spawn().expect("sleep process starts");
        let mut guard = ProcessTreeGuard::new(child.id().expect("child has a PID"));

        terminate_process_tree(&mut child, &mut guard).await;

        assert!(
            !guard.armed,
            "cleanup must disarm before awaiting child.wait so Drop cannot re-signal a reaped PGID"
        );
    }

    #[tokio::test]
    async fn stdin_write_waits_for_async_flush_to_complete() {
        let flush_started = Arc::new(AtomicBool::new(false));
        let writer = FlushBlockedWriter {
            flush_started: Arc::clone(&flush_started),
        };

        let result = tokio::time::timeout(
            Duration::from_millis(20),
            super::write_rule_command_input(Some(writer), vec![b'x']),
        )
        .await;

        assert!(
            result.is_err(),
            "pending flush must remain inside its timeout"
        );
        assert!(flush_started.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn maximum_timeout_overflow_returns_invalid_input_without_spawning() {
        let executor = ProcessRuleCommandExecutor {
            maximum_timeout: Duration::MAX,
        };
        let result = executor
            .execute(RuleCommandRequest {
                argv: vec!["this-command-must-not-be-spawned".into()],
                timeout: Duration::MAX,
                context: serde_json::json!({}),
            })
            .await;

        assert!(matches!(
            result,
            Err(super::PecronError::InvalidInput(message))
                if message.contains("monotonic clock range")
        ));
    }
}

#[cfg(all(test, feature = "cli", feature = "cloud-mqtt"))]
mod managed_mqtt_timeout_tests {
    use super::*;
    use crate::{
        AppConfig, MonitorQuality, MonitorSnapshot,
        transport::selection::{FreshTelemetryObservation, IngressStamp, MqttStatusCache},
    };
    use serde_json::json;
    use std::{
        collections::VecDeque,
        path::PathBuf,
        sync::{Arc, Mutex as StdMutex, atomic::AtomicU64},
    };

    #[derive(Default)]
    struct RecordingExecutor(StdMutex<Vec<Vec<String>>>);

    #[async_trait]
    impl RuleActionExecutor for RecordingExecutor {
        async fn set_control(
            &self,
            _device_key: &str,
            _control: ControlAlias,
            _enabled: bool,
        ) -> Result<()> {
            Err(PecronError::InvalidInput(
                "unexpected control action in managed MQTT timeout test".into(),
            ))
        }

        async fn run_command(&self, request: RuleCommandRequest) -> Result<()> {
            self.0.lock().unwrap().push(request.argv);
            Ok(())
        }
    }

    fn local_status(stamp: &IngressStamp, power: i64) -> crate::DeviceStatus {
        let telemetry = DeviceTelemetry::from_json(&json!({
            "battery_percentage": 50,
            "host_packet_data_jdb": {"host_packet_voltage": 52.0},
            "total_output_power": power,
        }))
        .unwrap();
        crate::DeviceStatus {
            device_key: "D".into(),
            device_name: "D".into(),
            product_name: "synthetic".into(),
            model: "synthetic".into(),
            source: Some(crate::TransportKind::Wifi),
            cloud_availability: None,
            quality: MonitorQuality::Telemetry,
            observed_age_seconds: Some(0),
            telemetry: Some(telemetry.clone()),
            fresh_observations: Some(vec![FreshTelemetryObservation {
                source: crate::TransportKind::Wifi,
                telemetry,
                accumulated_telemetry: None,
                mqtt_field_versions: None,
                mqtt_sequence: None,
                observed_at: Instant::now(),
                observed_at_unix_nanos: stamp.unix_nanos,
                local_time: stamp.local_time.clone(),
                arrival_id: stamp.arrival_id,
                alert_only: false,
            }]),
            mqtt_resync: None,
            mqtt_ingress_resync: None,
            mqtt_gap_generation: None,
            source_outcomes: Vec::new(),
            battery_capacity_wh: None,
            net_battery_power_w: None,
            discharge_time_minutes: None,
            discharge_time_unreliable_from_local: false,
            charge_time_minutes: None,
            estimated_empty_minutes: None,
            estimated_full_minutes: None,
            charging_packs: Vec::new(),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn ordered_mqtt_rule_cursor_drops_packets_after_one_shot_deadline() {
        let cache = MqttStatusCache::default();
        let event = crate::cloud::mqtt::CloudMqttEvent::Telemetry {
            device_key: "D".into(),
            delta: json!({
                "battery_percentage": 10,
                "host_packet_data_jdb": {"host_packet_voltage": 52},
                "battery_temp": 22,
            })
            .as_object()
            .unwrap()
            .clone(),
            accumulated: json!({
                "battery_percentage": 10,
                "host_packet_data_jdb": {"host_packet_voltage": 52},
                "battery_temp": 22,
            })
            .as_object()
            .unwrap()
            .clone(),
        };
        assert!(cache.record_event(&event).await);

        let executor = Arc::new(RecordingExecutor::default());
        let state_path: PathBuf = std::env::temp_dir().join(format!(
            "pecron-managed-mqtt-deadline-{}.json",
            uuid::Uuid::new_v4()
        ));
        let mut config = AppConfig::default();
        config.rule_state.path = Some(state_path.clone());
        config.rules.push(RuleConfig {
            name: "late mqtt event must not fire".into(),
            device_key: Some("D".into()),
            condition: json!({"battery_below": 30}),
            action: json!({"run_command": ["capture", "late"]}),
            cooldown_minutes: Some(0),
        });
        let mut runtime = ManagedRuleRuntime::from_config(
            &config,
            executor.clone(),
            vec![RuleDevice::new("D", std::iter::empty::<String>())],
        )
        .unwrap()
        .unwrap()
        .with_ordered_mqtt_cursor(cache.subscribe_ordered());
        runtime
            .set_observation_deadline(Some(tokio::time::Instant::now() - Duration::from_secs(1)));

        let snapshot = MonitorSnapshot {
            collected_at_unix_ms: 1,
            arrival_id_cutoff: Some(u64::MAX),
            devices: Vec::new(),
        };
        runtime
            .observe_snapshot_with_ordered_mqtt(&snapshot, 1_700_000_000.0, "12:00")
            .await;

        assert!(executor.0.lock().unwrap().is_empty());
        let _ = std::fs::remove_file(state_path);
    }

    #[tokio::test(start_paused = true)]
    async fn unprocessed_mqtt_cut_does_not_defer_local_wifi_rule_observations() {
        let cache = MqttStatusCache::default();
        let pending_callback = crate::transport::selection::capture_ingress_stamp();
        cache.attach_published_arrival(
            Arc::new(AtomicU64::new(pending_callback.arrival_id)),
            Arc::new(StdMutex::new(VecDeque::from([pending_callback.arrival_id]))),
            Arc::new(AtomicU64::new(0)),
        );
        let executor = Arc::new(RecordingExecutor::default());
        let state_path: PathBuf = std::env::temp_dir().join(format!(
            "pecron-managed-mqtt-timeout-{}.json",
            uuid::Uuid::new_v4()
        ));
        let mut config = AppConfig::default();
        config.rule_state.path = Some(state_path.clone());
        config.rules.push(RuleConfig {
            name: "local wifi remains live".into(),
            device_key: Some("D".into()),
            condition: json!({"output_power_above": 1}),
            action: json!({"run_command": ["capture", "wifi"]}),
            cooldown_minutes: Some(0),
        });
        let runtime = ManagedRuleRuntime::from_config(
            &config,
            executor.clone(),
            vec![RuleDevice::new("D", std::iter::empty::<String>())],
        )
        .unwrap()
        .unwrap()
        .with_ordered_mqtt_cursor(cache.subscribe_ordered());
        let mut runtime = runtime;

        for power in [10, 20, 30] {
            let stamp = crate::transport::selection::capture_ingress_stamp();
            let snapshot = MonitorSnapshot {
                collected_at_unix_ms: stamp.unix_nanos / 1_000_000,
                arrival_id_cutoff: Some(stamp.arrival_id),
                devices: vec![local_status(&stamp, power)],
            };
            runtime
                .observe_snapshot_with_ordered_mqtt(
                    &snapshot,
                    stamp.unix_nanos as f64 / 1_000_000_000.0,
                    &stamp.local_time,
                )
                .await;
        }

        assert_eq!(
            executor.0.lock().unwrap().as_slice(),
            [
                vec!["capture".to_owned(), "wifi".to_owned()],
                vec!["capture".to_owned(), "wifi".to_owned()],
                vec!["capture".to_owned(), "wifi".to_owned()],
            ]
        );
        let _ = std::fs::remove_file(state_path);
    }
}

#[cfg(test)]
mod managed_control_catalog_tests {
    use super::*;
    use crate::{BackendWrite, ControlVerification, PropertyValue, TransportKind};
    use std::{future::Future, sync::Mutex, task::Poll};
    use tokio::sync::{Notify, oneshot};

    #[derive(Default)]
    struct RecordingControlActions(Mutex<Vec<(String, ControlAlias, bool)>>);

    #[async_trait]
    impl RuleActionExecutor for RecordingControlActions {
        async fn set_control(
            &self,
            device_key: &str,
            control: ControlAlias,
            enabled: bool,
        ) -> Result<()> {
            self.0
                .lock()
                .unwrap()
                .push((device_key.to_owned(), control, enabled));
            Ok(())
        }

        async fn run_command(&self, _request: RuleCommandRequest) -> Result<()> {
            unreachable!("this test configures only control actions")
        }
    }

    struct BlockingControlActions {
        started: Mutex<Option<oneshot::Sender<()>>>,
        release: Notify,
        calls: Mutex<Vec<(String, ControlAlias, bool)>>,
    }

    #[async_trait]
    impl RuleActionExecutor for BlockingControlActions {
        async fn set_control(
            &self,
            device_key: &str,
            control: ControlAlias,
            enabled: bool,
        ) -> Result<()> {
            if device_key == "E" {
                if let Some(started) = self.started.lock().unwrap().take() {
                    let _ = started.send(());
                }
                self.release.notified().await;
            }
            self.calls
                .lock()
                .unwrap()
                .push((device_key.to_owned(), control, enabled));
            Ok(())
        }
    }

    struct CatalogChangedOnceActions {
        changed: Mutex<bool>,
        calls: Mutex<Vec<(String, ControlAlias, bool)>>,
    }

    #[async_trait]
    impl RuleActionExecutor for CatalogChangedOnceActions {
        async fn set_control(
            &self,
            device_key: &str,
            control: ControlAlias,
            enabled: bool,
        ) -> Result<()> {
            self.calls
                .lock()
                .unwrap()
                .push((device_key.to_owned(), control, enabled));
            Ok(())
        }

        async fn set_control_if_catalog_version(
            &self,
            device_key: &str,
            control: ControlAlias,
            enabled: bool,
            _expected_version: Option<u64>,
        ) -> Result<()> {
            let changed = {
                let mut changed = self.changed.lock().unwrap();
                if *changed {
                    false
                } else {
                    *changed = true;
                    true
                }
            };
            if changed {
                Err(PecronError::RuleControlCatalogChanged(
                    device_key.to_owned(),
                ))
            } else {
                self.set_control(device_key, control, enabled).await
            }
        }
    }

    struct RecoverCatalogDuringNegativeEligibilityCheck {
        catalog: ManagedControlCatalog,
        recovered: Mutex<bool>,
        calls: Mutex<Vec<(String, ControlAlias, bool)>>,
    }

    #[async_trait]
    impl RuleActionExecutor for RecoverCatalogDuringNegativeEligibilityCheck {
        async fn set_control(
            &self,
            device_key: &str,
            control: ControlAlias,
            enabled: bool,
        ) -> Result<()> {
            self.calls
                .lock()
                .unwrap()
                .push((device_key.to_owned(), control, enabled));
            Ok(())
        }

        async fn validate_catalog_version(
            &self,
            device_key: &str,
            expected_version: Option<u64>,
        ) -> Result<()> {
            let recover = {
                let mut recovered = self.recovered.lock().unwrap();
                if *recovered {
                    false
                } else {
                    *recovered = true;
                    true
                }
            };
            if recover {
                self.catalog
                    .replace_device(device_key, vec![switch_property(49, true)])
                    .await;
            }
            if expected_version != Some(self.catalog.version_for(device_key)) {
                return Err(PecronError::RuleControlCatalogChanged(
                    device_key.to_owned(),
                ));
            }
            Ok(())
        }
    }

    #[derive(Default)]
    struct RecordingBackend(Mutex<Vec<(Option<u16>, PropertyValue)>>);

    #[async_trait]
    impl crate::ControlBackend for RecordingBackend {
        fn kind(&self) -> TransportKind {
            TransportKind::CloudRest
        }

        fn supports(
            &self,
            _device: &Device,
            _property: &TslProperty,
            _value: &PropertyValue,
        ) -> bool {
            true
        }

        async fn write(
            &self,
            _device: &Device,
            property: &TslProperty,
            value: &PropertyValue,
            _verify: bool,
        ) -> Result<BackendWrite> {
            self.0
                .lock()
                .unwrap()
                .push((property.datapoint_id, value.clone()));
            Ok(BackendWrite::Applied {
                verification: ControlVerification::AcceptedOnly,
                ticket: None,
            })
        }
    }

    #[derive(Default)]
    struct BlockingBackend {
        started: Notify,
        release: Notify,
        writes: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl crate::ControlBackend for BlockingBackend {
        fn kind(&self) -> TransportKind {
            TransportKind::CloudRest
        }

        fn supports(
            &self,
            _device: &Device,
            _property: &TslProperty,
            _value: &PropertyValue,
        ) -> bool {
            true
        }

        async fn write(
            &self,
            device: &Device,
            _property: &TslProperty,
            _value: &PropertyValue,
            _verify: bool,
        ) -> Result<BackendWrite> {
            self.started.notify_one();
            self.release.notified().await;
            self.writes.lock().unwrap().push(device.device_key.clone());
            Ok(BackendWrite::Applied {
                verification: ControlVerification::AcceptedOnly,
                ticket: None,
            })
        }
    }

    fn switch_property(datapoint_id: u16, writable: bool) -> TslProperty {
        TslProperty {
            datapoint_id: Some(datapoint_id),
            code: ControlAlias::Ac.code().to_owned(),
            name: "AC switch".to_owned(),
            data_type: "BOOL".to_owned(),
            sub_type: if writable { "RW" } else { "R" }.to_owned(),
            writable,
            specs: None,
            enum_values: Vec::new(),
            int_spec: None,
        }
    }

    #[tokio::test]
    async fn managed_rule_control_catalog_refresh_updates_eligibility_and_routed_writes() {
        let catalog = ManagedControlCatalog::new(HashMap::from([
            ("D".to_owned(), Vec::new()),
            ("E".to_owned(), vec![switch_property(80, true)]),
        ]));
        let actions = Arc::new(RecordingControlActions::default());
        let state_path = std::env::temp_dir().join(format!(
            "pecron-managed-control-catalog-{}.json",
            uuid::Uuid::new_v4()
        ));
        let mut config = crate::AppConfig::default();
        config.rule_state.path = Some(state_path.clone());
        config.rules.push(RuleConfig {
            name: "set AC when battery is low".to_owned(),
            device_key: Some("D".to_owned()),
            condition: json!({"battery_below": 70}),
            action: json!({"set_ac": true}),
            cooldown_minutes: Some(0),
        });
        let mut runtime = ManagedRuleRuntime::from_config(
            &config,
            actions.clone(),
            vec![
                RuleDevice::new("D", [ControlAlias::Ac.code().to_owned()]),
                RuleDevice::new("E", [ControlAlias::Ac.code().to_owned()]),
            ],
        )
        .unwrap()
        .unwrap()
        .with_control_catalog(catalog.clone());
        let telemetry = json!({"battery_percentage": 40, "voltage": 52.0});

        let eligible = runtime.current_rule_devices();
        runtime
            .engine
            .evaluate(
                RuleEvaluationContext {
                    device_key: "D",
                    telemetry: &telemetry,
                    battery_percent: 40,
                    now_unix_seconds: 1.0,
                    local_time: "12:00",
                    init: false,
                },
                &eligible,
                runtime.executor.as_ref(),
            )
            .await;
        assert!(actions.0.lock().unwrap().is_empty());

        catalog.replace_all(HashMap::from([
            ("D".to_owned(), vec![switch_property(47, true)]),
            ("E".to_owned(), vec![switch_property(80, true)]),
        ]));
        let eligible = runtime.current_rule_devices();
        assert!(
            eligible
                .iter()
                .find(|device| device.device_key == "D")
                .unwrap()
                .controls
                .contains(ControlAlias::Ac.code())
        );
        runtime
            .engine
            .evaluate(
                RuleEvaluationContext {
                    device_key: "D",
                    telemetry: &telemetry,
                    battery_percent: 40,
                    now_unix_seconds: 2.0,
                    local_time: "12:00",
                    init: false,
                },
                &eligible,
                runtime.executor.as_ref(),
            )
            .await;
        assert_eq!(
            actions.0.lock().unwrap().as_slice(),
            [("D".to_owned(), ControlAlias::Ac, true)]
        );

        catalog.replace_all(HashMap::from([
            ("D".to_owned(), vec![switch_property(48, false)]),
            ("E".to_owned(), vec![switch_property(80, true)]),
        ]));
        let eligible = runtime.current_rule_devices();
        assert!(
            !eligible
                .iter()
                .find(|device| device.device_key == "D")
                .unwrap()
                .controls
                .contains(ControlAlias::Ac.code())
        );
        assert!(
            eligible
                .iter()
                .find(|device| device.device_key == "E")
                .unwrap()
                .controls
                .contains(ControlAlias::Ac.code())
        );
        runtime
            .engine
            .evaluate(
                RuleEvaluationContext {
                    device_key: "D",
                    telemetry: &telemetry,
                    battery_percent: 40,
                    now_unix_seconds: 3.0,
                    local_time: "12:00",
                    init: false,
                },
                &eligible,
                runtime.executor.as_ref(),
            )
            .await;
        assert_eq!(actions.0.lock().unwrap().len(), 1);

        let device = Device {
            product_key: "pk".to_owned(),
            device_key: "D".to_owned(),
            ..Device::default()
        };
        let backend = Arc::new(RecordingBackend::default());
        let router = Arc::new(ControlRouter::new(vec![backend.clone()]));
        let mut routed =
            RoutedRuleExecutor::new_for_devices().with_control_catalog(catalog.clone());
        routed.register_device_with_router(
            device.clone(),
            vec![switch_property(40, true)],
            router.clone(),
        );
        assert!(
            routed
                .set_control("D", ControlAlias::Ac, true)
                .await
                .is_err()
        );
        assert!(backend.0.lock().unwrap().is_empty());

        let mut stale_rule_config = crate::AppConfig::default();
        stale_rule_config.rules.push(RuleConfig {
            name: "stale AC rule".to_owned(),
            device_key: Some("D".to_owned()),
            condition: json!({"battery_below": 70}),
            action: json!({"set_ac": true}),
            cooldown_minutes: Some(0),
        });
        let routed = Arc::new(routed);
        let stale_executor: Arc<dyn RuleActionExecutor> = routed.clone();
        let mut stale_runtime = ManagedRuleRuntime::from_config(
            &stale_rule_config,
            stale_executor,
            vec![RuleDevice::new("D", [ControlAlias::Ac.code().to_owned()])],
        )
        .unwrap()
        .unwrap()
        .with_control_catalog(catalog.clone());
        let stale_eligible = vec![RuleDevice::new("D", [ControlAlias::Ac.code().to_owned()])];
        stale_runtime
            .engine
            .evaluate(
                RuleEvaluationContext {
                    device_key: "D",
                    telemetry: &telemetry,
                    battery_percent: 40,
                    now_unix_seconds: 4.0,
                    local_time: "12:00",
                    init: false,
                },
                &stale_eligible,
                stale_runtime.executor.as_ref(),
            )
            .await;
        assert!(backend.0.lock().unwrap().is_empty());

        catalog.replace_all(HashMap::from([
            ("D".to_owned(), vec![switch_property(49, true)]),
            ("E".to_owned(), vec![switch_property(80, true)]),
        ]));
        routed
            .set_control("D", ControlAlias::Ac, true)
            .await
            .unwrap();
        assert_eq!(
            backend.0.lock().unwrap().as_slice(),
            [(Some(49), PropertyValue::Bool(true))]
        );
        let _ = std::fs::remove_file(state_path);
    }

    #[tokio::test]
    async fn recovery_catalog_handoff_does_not_consume_rule_cooldown() {
        let catalog = ManagedControlCatalog::new(HashMap::from([
            ("D".to_owned(), vec![switch_property(47, true)]),
            ("E".to_owned(), vec![switch_property(80, true)]),
        ]));
        let actions = Arc::new(RecordingControlActions::default());
        let state_path = std::env::temp_dir().join(format!(
            "pecron-managed-control-handoff-{}.json",
            uuid::Uuid::new_v4()
        ));
        let mut config = crate::AppConfig::default();
        config.rule_state.path = Some(state_path.clone());
        for device_key in ["D", "E"] {
            config.rules.push(RuleConfig {
                name: format!("set AC for {device_key}"),
                device_key: Some(device_key.to_owned()),
                condition: json!({"battery_below": 70}),
                action: json!({"set_ac": true}),
                cooldown_minutes: Some(5),
            });
        }
        let mut runtime = ManagedRuleRuntime::from_config(
            &config,
            actions.clone(),
            vec![
                RuleDevice::new("D", [ControlAlias::Ac.code().to_owned()]),
                RuleDevice::new("E", [ControlAlias::Ac.code().to_owned()]),
            ],
        )
        .unwrap()
        .unwrap()
        .with_control_catalog(catalog.clone());
        let telemetry = json!({"battery_percentage": 40, "voltage": 52.0});

        catalog.remove_device("D").await;
        let during_handoff = runtime
            .engine
            .evaluate_managed(
                RuleEvaluationContext {
                    device_key: "D",
                    telemetry: &telemetry,
                    battery_percent: 40,
                    now_unix_seconds: 1.0,
                    local_time: "12:00",
                    init: false,
                },
                &runtime.devices,
                runtime.executor.as_ref(),
                false,
                None,
                Some(&catalog),
            )
            .await;
        assert!(during_handoff.is_empty());

        // An unrelated device remains live while D's cloud routes are being
        // replaced, and its independent rule can still execute.
        let unrelated = runtime
            .engine
            .evaluate_managed(
                RuleEvaluationContext {
                    device_key: "E",
                    telemetry: &telemetry,
                    battery_percent: 40,
                    now_unix_seconds: 1.0,
                    local_time: "12:00",
                    init: false,
                },
                &runtime.devices,
                runtime.executor.as_ref(),
                false,
                None,
                Some(&catalog),
            )
            .await;
        assert_eq!(unrelated.len(), 1);

        catalog
            .replace_device("D", vec![switch_property(49, true)])
            .await;
        let after_recovery = runtime
            .engine
            .evaluate_managed(
                RuleEvaluationContext {
                    device_key: "D",
                    telemetry: &telemetry,
                    battery_percent: 40,
                    now_unix_seconds: 2.0,
                    local_time: "12:00",
                    init: false,
                },
                &runtime.devices,
                runtime.executor.as_ref(),
                false,
                None,
                Some(&catalog),
            )
            .await;
        assert_eq!(after_recovery.len(), 1);
        assert_eq!(
            actions.0.lock().unwrap().as_slice(),
            [
                ("E".to_owned(), ControlAlias::Ac, true),
                ("D".to_owned(), ControlAlias::Ac, true)
            ]
        );
        let _ = std::fs::remove_file(state_path);
    }

    #[tokio::test]
    async fn managed_rules_refresh_catalog_between_rules_after_prior_io() {
        let catalog = ManagedControlCatalog::new(HashMap::from([
            ("D".to_owned(), vec![switch_property(47, true)]),
            ("E".to_owned(), vec![switch_property(80, true)]),
        ]));
        let (started_tx, started_rx) = oneshot::channel();
        let actions = Arc::new(BlockingControlActions {
            started: Mutex::new(Some(started_tx)),
            release: Notify::new(),
            calls: Mutex::new(Vec::new()),
        });
        let state_path = std::env::temp_dir().join(format!(
            "pecron-managed-control-per-rule-{}.json",
            uuid::Uuid::new_v4()
        ));
        let mut config = crate::AppConfig::default();
        config.rule_state.path = Some(state_path.clone());
        config.rules.push(RuleConfig {
            name: "write E before D handoff".to_owned(),
            device_key: Some("D".to_owned()),
            condition: json!({"battery_below": 70}),
            action: json!({"device_key": "E", "set_ac": true}),
            cooldown_minutes: Some(5),
        });
        config.rules.push(RuleConfig {
            name: "write D after E".to_owned(),
            device_key: Some("D".to_owned()),
            condition: json!({"battery_below": 70}),
            action: json!({"set_ac": true}),
            cooldown_minutes: Some(5),
        });
        let runtime = ManagedRuleRuntime::from_config(
            &config,
            actions.clone(),
            vec![
                RuleDevice::new("D", [ControlAlias::Ac.code().to_owned()]),
                RuleDevice::new("E", [ControlAlias::Ac.code().to_owned()]),
            ],
        )
        .unwrap()
        .unwrap()
        .with_control_catalog(catalog.clone());
        let devices = runtime.devices;
        let executor = runtime.executor;
        let mut engine = runtime.engine;
        let telemetry = json!({"battery_percentage": 40, "voltage": 52.0});
        let first_catalog = catalog.clone();
        let first_eval = tokio::spawn(async move {
            let outcomes = engine
                .evaluate_managed(
                    RuleEvaluationContext {
                        device_key: "D",
                        telemetry: &telemetry,
                        battery_percent: 40,
                        now_unix_seconds: 1.0,
                        local_time: "12:00",
                        init: false,
                    },
                    &devices,
                    executor.as_ref(),
                    false,
                    None,
                    Some(&first_catalog),
                )
                .await;
            (engine, devices, executor, outcomes)
        });

        started_rx.await.unwrap();
        catalog.remove_device("D").await;
        actions.release.notify_one();
        let (mut engine, devices, executor, first_outcomes) = first_eval.await.unwrap();
        assert_eq!(first_outcomes.len(), 1);
        assert_eq!(
            actions.calls.lock().unwrap().as_slice(),
            [("E".to_owned(), ControlAlias::Ac, true)]
        );

        // The second rule ran after the first rule's awaited write and saw
        // D's now-absent catalog; it did not cache pre-recovery eligibility or
        // consume its cooldown.
        catalog
            .replace_device("D", vec![switch_property(49, true)])
            .await;
        let telemetry = json!({"battery_percentage": 40, "voltage": 52.0});
        let after_recovery = engine
            .evaluate_managed(
                RuleEvaluationContext {
                    device_key: "D",
                    telemetry: &telemetry,
                    battery_percent: 40,
                    now_unix_seconds: 2.0,
                    local_time: "12:00",
                    init: false,
                },
                &devices,
                executor.as_ref(),
                false,
                None,
                Some(&catalog),
            )
            .await;
        assert_eq!(after_recovery.len(), 1);
        assert_eq!(after_recovery[0].rule_name, "write D after E");
        assert_eq!(
            actions.calls.lock().unwrap().as_slice(),
            [
                ("E".to_owned(), ControlAlias::Ac, true),
                ("D".to_owned(), ControlAlias::Ac, true)
            ]
        );
        let _ = std::fs::remove_file(state_path);
    }

    #[tokio::test]
    async fn stale_catalog_version_rejects_write_and_does_not_consume_rule_cooldown() {
        let catalog = ManagedControlCatalog::new(HashMap::from([(
            "D".to_owned(),
            vec![switch_property(47, true)],
        )]));
        let configured_devices = vec![RuleDevice::new("D", [ControlAlias::Ac.code().to_owned()])];
        let stale_version = catalog
            .rule_snapshot(&configured_devices)
            .version_for("D")
            .unwrap();
        let backend = Arc::new(RecordingBackend::default());
        let device = Device {
            product_key: "pk".to_owned(),
            device_key: "D".to_owned(),
            ..Device::default()
        };
        let mut routed =
            RoutedRuleExecutor::new_for_devices().with_control_catalog(catalog.clone());
        routed.register_device_with_router(
            device,
            vec![switch_property(40, true)],
            Arc::new(ControlRouter::new(vec![backend.clone()])),
        );
        catalog.remove_device("D").await;
        catalog
            .replace_device("D", vec![switch_property(49, true)])
            .await;
        let error = routed
            .set_control_if_catalog_version("D", ControlAlias::Ac, true, Some(stale_version))
            .await
            .unwrap_err();
        assert!(matches!(error, PecronError::RuleControlCatalogChanged(key) if key == "D"));
        assert!(backend.0.lock().unwrap().is_empty());

        let actions = Arc::new(CatalogChangedOnceActions {
            changed: Mutex::new(false),
            calls: Mutex::new(Vec::new()),
        });
        let state_path = std::env::temp_dir().join(format!(
            "pecron-managed-control-version-{}.json",
            uuid::Uuid::new_v4()
        ));
        let mut config = crate::AppConfig::default();
        config.rule_state.path = Some(state_path.clone());
        config.rules.push(RuleConfig {
            name: "retry after catalog swap".to_owned(),
            device_key: Some("D".to_owned()),
            condition: json!({"battery_below": 70}),
            action: json!({"set_ac": true}),
            cooldown_minutes: Some(5),
        });
        let mut runtime =
            ManagedRuleRuntime::from_config(&config, actions.clone(), configured_devices)
                .unwrap()
                .unwrap()
                .with_control_catalog(catalog.clone());
        let telemetry = json!({"battery_percentage": 40, "voltage": 52.0});
        let stale = runtime
            .engine
            .evaluate_managed(
                RuleEvaluationContext {
                    device_key: "D",
                    telemetry: &telemetry,
                    battery_percent: 40,
                    now_unix_seconds: 1.0,
                    local_time: "12:00",
                    init: false,
                },
                &runtime.devices,
                runtime.executor.as_ref(),
                false,
                None,
                Some(&catalog),
            )
            .await;
        assert_eq!(stale.len(), 1);
        assert!(stale[0].actions_completed.is_empty());
        assert!(stale[0].error.is_none());

        let recovered = runtime
            .engine
            .evaluate_managed(
                RuleEvaluationContext {
                    device_key: "D",
                    telemetry: &telemetry,
                    battery_percent: 40,
                    now_unix_seconds: 2.0,
                    local_time: "12:00",
                    init: false,
                },
                &runtime.devices,
                runtime.executor.as_ref(),
                false,
                None,
                Some(&catalog),
            )
            .await;
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].actions_completed, ["set_ac"]);
        assert_eq!(
            actions.calls.lock().unwrap().as_slice(),
            [("D".to_owned(), ControlAlias::Ac, true)]
        );
        let _ = std::fs::remove_file(state_path);
    }

    #[tokio::test]
    async fn stale_missing_control_decision_does_not_consume_rule_cooldown() {
        let catalog = ManagedControlCatalog::new(HashMap::from([("D".to_owned(), Vec::new())]));
        let actions = Arc::new(RecoverCatalogDuringNegativeEligibilityCheck {
            catalog: catalog.clone(),
            recovered: Mutex::new(false),
            calls: Mutex::new(Vec::new()),
        });
        let state_path = std::env::temp_dir().join(format!(
            "pecron-managed-control-negative-version-{}.json",
            uuid::Uuid::new_v4()
        ));
        let mut config = crate::AppConfig::default();
        config.rule_state.path = Some(state_path.clone());
        config.rules.push(RuleConfig {
            name: "retry newly writable AC".to_owned(),
            device_key: Some("D".to_owned()),
            condition: json!({"battery_below": 70}),
            action: json!({"set_ac": true}),
            cooldown_minutes: Some(5),
        });
        let mut runtime = ManagedRuleRuntime::from_config(
            &config,
            actions.clone(),
            vec![RuleDevice::new("D", std::iter::empty::<String>())],
        )
        .unwrap()
        .unwrap()
        .with_control_catalog(catalog.clone());
        let telemetry = json!({"battery_percentage": 40, "voltage": 52.0});

        // The rule snapshots the old catalog with no AC control. Recovery
        // publishes writable AC at the negative-eligibility check, which must
        // invalidate this evaluation and roll back its provisional cooldown.
        let stale = runtime
            .engine
            .evaluate_managed(
                RuleEvaluationContext {
                    device_key: "D",
                    telemetry: &telemetry,
                    battery_percent: 40,
                    now_unix_seconds: 1.0,
                    local_time: "12:00",
                    init: false,
                },
                &runtime.devices,
                runtime.executor.as_ref(),
                false,
                None,
                Some(&catalog),
            )
            .await;
        assert_eq!(stale.len(), 1);
        assert!(stale[0].actions_completed.is_empty());
        assert!(stale[0].error.is_none());

        let recovered = runtime
            .engine
            .evaluate_managed(
                RuleEvaluationContext {
                    device_key: "D",
                    telemetry: &telemetry,
                    battery_percent: 40,
                    now_unix_seconds: 2.0,
                    local_time: "12:00",
                    init: false,
                },
                &runtime.devices,
                runtime.executor.as_ref(),
                false,
                None,
                Some(&catalog),
            )
            .await;
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].actions_completed, ["set_ac"]);
        assert_eq!(
            actions.calls.lock().unwrap().as_slice(),
            [("D".to_owned(), ControlAlias::Ac, true)]
        );
        let _ = std::fs::remove_file(state_path);
    }

    #[tokio::test]
    async fn stale_missing_control_rollback_preserves_previous_cooldown_timestamp() {
        let catalog = ManagedControlCatalog::new(HashMap::from([(
            "D".to_owned(),
            vec![switch_property(47, true)],
        )]));
        let actions = Arc::new(RecoverCatalogDuringNegativeEligibilityCheck {
            catalog: catalog.clone(),
            recovered: Mutex::new(false),
            calls: Mutex::new(Vec::new()),
        });
        let state_path = std::env::temp_dir().join(format!(
            "pecron-managed-control-prior-cooldown-{}.json",
            uuid::Uuid::new_v4()
        ));
        let mut config = crate::AppConfig::default();
        config.rule_state.path = Some(state_path.clone());
        config.rules.push(RuleConfig {
            name: "keep prior AC cooldown".to_owned(),
            device_key: Some("D".to_owned()),
            condition: json!({"battery_below": 70}),
            action: json!({"set_ac": true}),
            cooldown_minutes: Some(5),
        });
        let mut runtime = ManagedRuleRuntime::from_config(
            &config,
            actions.clone(),
            vec![RuleDevice::new("D", [ControlAlias::Ac.code().to_owned()])],
        )
        .unwrap()
        .unwrap()
        .with_control_catalog(catalog.clone());
        let telemetry = json!({"battery_percentage": 40, "voltage": 52.0});

        let first = runtime
            .engine
            .evaluate_managed(
                RuleEvaluationContext {
                    device_key: "D",
                    telemetry: &telemetry,
                    battery_percent: 40,
                    now_unix_seconds: 100.0,
                    local_time: "12:00",
                    init: false,
                },
                &runtime.devices,
                runtime.executor.as_ref(),
                false,
                None,
                Some(&catalog),
            )
            .await;
        assert_eq!(first[0].actions_completed, ["set_ac"]);

        // At the five-minute boundary the provisional firing is eligible,
        // but recovery changes the catalog at its negative eligibility check.
        catalog.replace_device("D", Vec::new()).await;
        let stale = runtime
            .engine
            .evaluate_managed(
                RuleEvaluationContext {
                    device_key: "D",
                    telemetry: &telemetry,
                    battery_percent: 40,
                    now_unix_seconds: 400.0,
                    local_time: "12:00",
                    init: false,
                },
                &runtime.devices,
                runtime.executor.as_ref(),
                false,
                None,
                Some(&catalog),
            )
            .await;
        assert!(stale[0].actions_completed.is_empty());

        // The stale evaluation must restore t=100, not delete cooldown history:
        // a delayed t=200 event remains suppressed, while t=500 can fire.
        let backdated = runtime
            .engine
            .evaluate_managed(
                RuleEvaluationContext {
                    device_key: "D",
                    telemetry: &telemetry,
                    battery_percent: 40,
                    now_unix_seconds: 200.0,
                    local_time: "12:00",
                    init: false,
                },
                &runtime.devices,
                runtime.executor.as_ref(),
                false,
                None,
                Some(&catalog),
            )
            .await;
        assert!(backdated.is_empty());

        let after_cooldown = runtime
            .engine
            .evaluate_managed(
                RuleEvaluationContext {
                    device_key: "D",
                    telemetry: &telemetry,
                    battery_percent: 40,
                    now_unix_seconds: 500.0,
                    local_time: "12:00",
                    init: false,
                },
                &runtime.devices,
                runtime.executor.as_ref(),
                false,
                None,
                Some(&catalog),
            )
            .await;
        assert_eq!(after_cooldown[0].actions_completed, ["set_ac"]);
        assert_eq!(
            actions.calls.lock().unwrap().as_slice(),
            [
                ("D".to_owned(), ControlAlias::Ac, true),
                ("D".to_owned(), ControlAlias::Ac, true)
            ]
        );
        let _ = std::fs::remove_file(state_path);
    }

    #[tokio::test]
    async fn managed_rule_control_catalog_refresh_preserves_numeric_alias_encoding() {
        for data_type in ["INT", "ENUM"] {
            let mut numeric_switch = switch_property(47, true);
            numeric_switch.data_type = data_type.to_owned();
            if data_type == "ENUM" {
                numeric_switch.enum_values = vec![crate::TslEnumValue {
                    value: "1".to_owned(),
                    name: "On".to_owned(),
                }];
            }
            let catalog =
                ManagedControlCatalog::new(HashMap::from([("D".to_owned(), vec![numeric_switch])]));
            let device = Device {
                product_key: "pk".to_owned(),
                device_key: "D".to_owned(),
                ..Device::default()
            };
            let backend = Arc::new(RecordingBackend::default());
            let mut executor =
                RoutedRuleExecutor::new_for_devices().with_control_catalog(catalog.clone());
            executor.register_device_with_router(
                device,
                vec![switch_property(40, true)],
                Arc::new(ControlRouter::new(vec![backend.clone()])),
            );

            executor
                .set_control("D", ControlAlias::Ac, true)
                .await
                .unwrap();
            assert_eq!(
                backend.0.lock().unwrap().as_slice(),
                [(Some(47), PropertyValue::Integer(1))],
                "recovered {data_type} alias must use numeric value 1 and current datapoint"
            );
        }
    }

    #[tokio::test]
    async fn recovery_catalog_removal_waits_for_in_flight_rule_write_per_device() {
        let catalog = ManagedControlCatalog::new(HashMap::from([
            ("D".to_owned(), vec![switch_property(47, true)]),
            ("E".to_owned(), vec![switch_property(80, true)]),
        ]));
        let backend = Arc::new(BlockingBackend::default());
        let router = Arc::new(ControlRouter::new(vec![backend.clone()]));
        let mut executor =
            RoutedRuleExecutor::new_for_devices().with_control_catalog(catalog.clone());
        executor.register_device_with_router(
            Device {
                product_key: "pk".to_owned(),
                device_key: "D".to_owned(),
                ..Device::default()
            },
            vec![switch_property(40, true)],
            router,
        );
        let executor = Arc::new(executor);

        let write = {
            let executor = executor.clone();
            tokio::spawn(async move { executor.set_control("D", ControlAlias::Ac, true).await })
        };
        backend.started.notified().await;

        let mut removal = Box::pin(catalog.remove_device("D"));
        let first_poll =
            std::future::poll_fn(|context| Poll::Ready(removal.as_mut().poll(context))).await;
        assert!(
            first_poll.is_pending(),
            "catalog invalidation must wait for the lease held through the routed write"
        );

        backend.release.notify_one();
        write.await.unwrap().unwrap();
        removal.await;

        assert_eq!(backend.writes.lock().unwrap().as_slice(), ["D"]);
        assert!(catalog.properties_for("d").is_none());
        assert!(catalog.properties_for("E").is_some());
        assert!(
            executor
                .set_control("D", ControlAlias::Ac, true)
                .await
                .is_err()
        );
        assert_eq!(backend.writes.lock().unwrap().as_slice(), ["D"]);
    }
}
