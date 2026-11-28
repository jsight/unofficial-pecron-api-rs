//! Explicit, persisted automation rules adapted from `pecron-monitor`.
//!
//! Constructing an [`AutomationEngine`] only reads state. Rules run only when
//! the host calls [`AutomationEngine::evaluate`], and control actions are sent
//! only through the supplied [`RuleActionExecutor`]. External commands use
//! argv without a shell and require an explicitly installed command executor.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    env, fs,
    io::Write,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    thread,
    time::Duration,
    time::Instant,
};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use tokio::task::spawn_blocking;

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
static TEMP_FILE_ID: AtomicU64 = AtomicU64::new(0);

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
        let states = load_rule_states(&path).unwrap_or(initial);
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
        let mut changed = false;
        for (key, value) in updates {
            if self.states.get(&key) != Some(&value) {
                self.states.insert(key, value);
                changed = true;
            }
        }
        if changed {
            self.save()?;
        }
        Ok(changed)
    }

    fn save(&self) -> Result<()> {
        let payload = json!({
            "states": self.states,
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

/// Host boundary for concrete output controls and optional command actions.
#[async_trait]
pub trait RuleActionExecutor: Send + Sync {
    async fn set_control(
        &self,
        device_key: &str,
        control: ControlAlias,
        enabled: bool,
    ) -> Result<()>;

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
        let output = spawn_blocking(move || run_process(request))
            .await
            .map_err(|error| PecronError::Command {
                message: format!("rule command worker failed: {error}"),
                code: None,
            })??;
        if !output.status.success() {
            let status = output
                .status
                .code()
                .map_or_else(|| "signal".to_owned(), |code| code.to_string());
            return Err(PecronError::Command {
                message: format!(
                    "command exited with status {status}: {executable}; stdout={}; stderr={}",
                    String::from_utf8_lossy(&output.stdout).trim(),
                    String::from_utf8_lossy(&output.stderr).trim()
                ),
                code: output.status.code().map(i64::from),
            });
        }
        Ok(())
    }
}

fn run_process(request: RuleCommandRequest) -> Result<std::process::Output> {
    let executable = request.argv[0].clone();
    let payload = serde_json::to_vec(&request.context)?;
    if payload.len() > MAX_RULE_COMMAND_INPUT_BYTES {
        return Err(PecronError::InvalidInput(
            "rule command context exceeds 1 MiB".into(),
        ));
    }
    let mut child = Command::new(&executable)
        .args(&request.argv[1..])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| PecronError::Command {
            message: format!("could not start rule command {executable}: {error}"),
            code: None,
        })?;
    let mut stdin = child.stdin.take();
    let writer = thread::spawn(move || {
        if let Some(mut stdin) = stdin.take() {
            stdin.write_all(&payload)
        } else {
            Ok(())
        }
    });
    let stdout = child.stdout.take().expect("piped stdout configured");
    let stderr = child.stderr.take().expect("piped stderr configured");
    let stdout_reader = thread::spawn(move || read_capped(stdout));
    let stderr_reader = thread::spawn(move || read_capped(stderr));
    let started = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().map_err(|error| PecronError::Command {
            message: format!("could not wait for rule command: {error}"),
            code: None,
        })? {
            break status;
        }
        if started.elapsed() >= request.timeout {
            let _ = child.kill();
            let _ = child.wait();
            let _ = writer.join();
            let _ = stdout_reader.join();
            let _ = stderr_reader.join();
            return Err(PecronError::Command {
                message: format!("rule command timed out: {executable}"),
                code: None,
            });
        }
        thread::sleep(Duration::from_millis(10));
    };
    let input_result = writer.join().map_err(|_| PecronError::Command {
        message: "rule command input worker panicked".into(),
        code: None,
    })?;
    if status.success() {
        input_result.map_err(|error| PecronError::Command {
            message: format!("could not write rule command input: {error}"),
            code: None,
        })?;
    }
    let (stdout_result, stdout) = stdout_reader.join().map_err(|_| PecronError::Command {
        message: "rule command stdout worker panicked".into(),
        code: None,
    })?;
    let (stderr_result, stderr) = stderr_reader.join().map_err(|_| PecronError::Command {
        message: "rule command stderr worker panicked".into(),
        code: None,
    })?;
    stdout_result.map_err(|error| PecronError::Command {
        message: format!("could not read rule command stdout: {error}"),
        code: None,
    })?;
    stderr_result.map_err(|error| PecronError::Command {
        message: format!("could not read rule command stderr: {error}"),
        code: None,
    })?;
    Ok(std::process::Output {
        status,
        stdout,
        stderr,
    })
}

fn read_capped(mut input: impl std::io::Read) -> (std::io::Result<()>, Vec<u8>) {
    let mut captured = Vec::new();
    let mut buffer = [0_u8; 4096];
    loop {
        match input.read(&mut buffer) {
            Ok(0) => return (Ok(()), captured),
            Ok(read) => {
                let remaining = MAX_RULE_COMMAND_OUTPUT_BYTES.saturating_sub(captured.len());
                captured.extend_from_slice(&buffer[..read.min(remaining)]);
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return (Err(error), captured),
        }
    }
}

struct RoutedTarget {
    device: Device,
    properties: Vec<TslProperty>,
}

/// Adapter that routes rule writes through the same TSL-gated router as the
/// library's direct control API.
pub struct RoutedRuleExecutor {
    router: Arc<ControlRouter>,
    targets: HashMap<String, RoutedTarget>,
    command_executor: Option<Arc<dyn RuleCommandExecutor>>,
}

impl RoutedRuleExecutor {
    pub fn new(router: Arc<ControlRouter>) -> Self {
        Self {
            router,
            targets: HashMap::new(),
            command_executor: None,
        }
    }

    pub fn with_command_executor(mut self, executor: Arc<dyn RuleCommandExecutor>) -> Self {
        self.command_executor = Some(executor);
        self
    }

    pub fn register_device(&mut self, device: Device, properties: Vec<TslProperty>) {
        self.targets.insert(
            device.device_key.clone(),
            RoutedTarget { device, properties },
        );
    }

    pub(crate) async fn read_outputs(
        &self,
        device_key: &str,
    ) -> Result<(Option<bool>, Option<bool>)> {
        let Some(target) = self.targets.get(device_key) else {
            return Err(PecronError::DeviceNotFound(device_key.to_owned()));
        };
        let mut state = [None, None];
        for (index, alias) in [(0, ControlAlias::Ac), (1, ControlAlias::Dc)] {
            let Some(property) = target
                .properties
                .iter()
                .find(|property| property.code == alias.code())
            else {
                continue;
            };
            let Some(raw) = self.router.read_value(&target.device, property).await? else {
                continue;
            };
            state[index] = switch_value(&raw);
        }
        Ok((state[0], state[1]))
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
        let target = self
            .targets
            .get(device_key)
            .ok_or_else(|| PecronError::DeviceNotFound(device_key.to_owned()))?;
        self.router
            .set_alias(&target.device, &target.properties, control, enabled, true)
            .await?;
        Ok(())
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

/// Stateful evaluator implementing upstream trigger, state-gate, and cooldown
/// behavior. Failed actions consume the cooldown, matching upstream semantics.
pub struct AutomationEngine {
    rules: Vec<RuleConfig>,
    state: RuleStateStore,
    last_fired: HashMap<String, f64>,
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
        if !input.now_unix_seconds.is_finite() {
            return Vec::new();
        }
        let telemetry = DeviceTelemetry::from_json(input.telemetry).unwrap_or_default();
        if !input.init && input.battery_percent <= 0 && telemetry.voltage.unwrap_or_default() == 0.0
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
            let cooldown = rule.cooldown_minutes.unwrap_or(5) as f64 * 60.0;
            if self
                .last_fired
                .get(&rule_name)
                .is_some_and(|last| input.now_unix_seconds - last < cooldown)
            {
                continue;
            }
            self.last_fired
                .insert(rule_name.clone(), input.now_unix_seconds);
            let Some(action) = rule.action.as_object() else {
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
            let Some(target) = devices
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
                    target,
                    executor,
                    &mut outcome.actions_completed,
                )
                .await;
            if let Err(error) = action_result {
                outcome.error = Some(error.to_string());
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
        self.init_rules_ran = true;
        outcomes
    }

    async fn execute_actions(
        &mut self,
        rule: &RuleConfig,
        input: &RuleEvaluationContext<'_>,
        telemetry: &DeviceTelemetry,
        target: &RuleDevice,
        executor: &dyn RuleActionExecutor,
        completed: &mut Vec<String>,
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
                continue;
            }
            executor
                .set_control(&target.device_key, alias, enabled)
                .await?;
            completed.push(key.to_owned());
        }
        if let Some(state) = action.get("set_state") {
            self.state.set(state)?;
            completed.push("set_state".into());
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
            completed.push("run_command".into());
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
    if let Some(state) = condition.get("state") {
        let valid = match state {
            Value::Object(values) => values.values().all(is_state_scalar),
            value => is_state_scalar(value),
        };
        if !valid {
            return Err(PecronError::InvalidInput(format!(
                "rule '{}' state gate must contain scalar values",
                rule.name
            )));
        }
    }
    if let Some(states) = condition.get("states") {
        let valid = match states {
            Value::Object(values) => values.values().all(|value| match value {
                Value::Array(items) => items.iter().all(is_state_scalar),
                other => is_state_scalar(other),
            }),
            Value::Array(items) => items.iter().all(is_state_scalar),
            value => is_state_scalar(value),
        };
        if !valid {
            return Err(PecronError::InvalidInput(format!(
                "rule '{}' states gate must contain scalar values",
                rule.name
            )));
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
        .is_some_and(|value| value.as_str().is_none_or(|time| minutes(time).is_none()))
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
                "rule '{}' schedule_between must be [start, end] HH:MM",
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
    if let Some(state) = action.get("set_state") {
        if matches!(state, Value::Null | Value::Array(_)) {
            return Err(PecronError::InvalidInput(format!(
                "rule '{}' set_state must be a scalar or object",
                rule.name
            )));
        }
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
            .is_some_and(|scheduled| {
                minutes(scheduled).is_some()
                    && scheduled == local_time
                    && minutes(local_time).is_some()
            }),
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
                .all(|(key, value)| states.get(key) == Some(&scalar_text(value))),
            value => states.get(DEFAULT_STATE_VARIABLE) == Some(&scalar_text(value)),
        };
    }
    let Some(spec) = condition.get("states") else {
        return true;
    };
    match spec {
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

fn allowed_values(value: &Value) -> Option<BTreeSet<String>> {
    match value {
        Value::String(value) => Some(BTreeSet::from([value.clone()])),
        Value::Array(values) => Some(values.iter().map(scalar_text).collect()),
        _ => None,
    }
}

/// Test an upstream `[start, end)` HH:MM schedule window, including midnight
/// wrapping. Invalid times and zero-width windows never match.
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
    if hour.len() != 2 || minute.len() != 2 {
        return None;
    }
    let hour: u16 = hour.parse().ok()?;
    let minute: u16 = minute.parse().ok()?;
    (hour < 24 && minute < 60).then_some(hour * 60 + minute)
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
        } else if ch.is_whitespace() {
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
            .map(|(key, value)| (key.clone(), scalar_text(value)))
            .collect(),
        Value::Null => BTreeMap::from([(DEFAULT_STATE_VARIABLE.to_owned(), "default".into())]),
        value => BTreeMap::from([(DEFAULT_STATE_VARIABLE.to_owned(), scalar_text(value))]),
    }
}

fn state_updates(value: &Value) -> Result<Vec<(String, String)>> {
    match value {
        Value::Object(map) => Ok(map
            .iter()
            .map(|(key, value)| (key.clone(), scalar_text(value)))
            .collect()),
        Value::Null | Value::Array(_) => Err(PecronError::InvalidInput(
            "set_state must be a string, scalar, or object".into(),
        )),
        value => Ok(vec![(DEFAULT_STATE_VARIABLE.into(), scalar_text(value))]),
    }
}

fn load_rule_states(path: &Path) -> Option<BTreeMap<String, String>> {
    let payload = serde_json::from_slice::<Value>(&fs::read(path).ok()?).ok()?;
    let object = payload.as_object()?;
    if let Some(Value::Object(states)) = object.get("states") {
        if !states.is_empty() {
            return Some(
                states
                    .iter()
                    .map(|(key, value)| (key.clone(), scalar_text(value)))
                    .collect(),
            );
        }
    }
    object
        .get("state")
        .filter(|value| !value.is_null())
        .map(|value| BTreeMap::from([(DEFAULT_STATE_VARIABLE.into(), scalar_text(value))]))
}

fn resolve_rule_state_path(configured: Option<&Path>, legacy: Option<&Path>) -> Result<PathBuf> {
    let selected = env::var_os(RULE_STATE_ENV)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .or_else(|| configured.map(Path::to_path_buf))
        .or_else(|| legacy.map(Path::to_path_buf))
        .or_else(|| home_dir().map(|home| home.join(RULE_STATE_FILE)))
        .ok_or_else(|| {
            PecronError::InvalidInput("cannot locate a home directory for rule state".into())
        })?;
    expand_home(selected)
}

fn expand_home(path: PathBuf) -> Result<PathBuf> {
    let text = path.to_string_lossy();
    if text == "~" || text.starts_with("~/") || text.starts_with("~\\") {
        let home = home_dir().ok_or_else(|| {
            PecronError::InvalidInput("cannot expand home in rule-state path".into())
        })?;
        return if text == "~" {
            Ok(home)
        } else {
            Ok(home.join(text[2..].replace('\\', std::path::MAIN_SEPARATOR_STR)))
        };
    }
    Ok(path)
}

fn home_dir() -> Option<PathBuf> {
    env::var_os("HOME")
        .or_else(|| env::var_os("USERPROFILE"))
        .map(PathBuf::from)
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
    let id = TEMP_FILE_ID.fetch_add(1, Ordering::Relaxed);
    let file_name = path.file_name().unwrap_or_default().to_string_lossy();
    let temporary = path.with_file_name(format!(".{file_name}.{}.{}.tmp", std::process::id(), id));
    let result = (|| {
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&temporary).map_err(|error| {
            PecronError::InvalidInput(format!("{purpose} state file cannot be created: {error}"))
        })?;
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
        fs::rename(&temporary, path).map_err(|error| {
            PecronError::InvalidInput(format!("{purpose} state file cannot be replaced: {error}"))
        })?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(path, fs::Permissions::from_mode(0o600)).map_err(|error| {
                PecronError::InvalidInput(format!(
                    "{purpose} state permissions cannot be restricted: {error}"
                ))
            })?;
        }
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
fn scalar_text(value: &Value) -> String {
    value
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| value.to_string())
}

fn is_state_scalar(value: &Value) -> bool {
    matches!(value, Value::String(_) | Value::Number(_) | Value::Bool(_))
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
