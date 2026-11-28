# Automation rules and output restoration

The Rust policy layer mirrors the automation behavior in
`../planning/pecron-monitor/monitor_rules.py`, `monitor_restore.py`, and
`output_state.py`. It is a library API: creating the engine loads state but
does not evaluate rules, start workers, or write device controls. The host
passes current telemetry and calls the policy methods when its monitor receives
new data or online/offline events.

## Rule behavior

`AutomationEngine` supports battery, voltage, input/output power, exact-time,
time-window, startup, single-state, and named-state conditions. Trigger clauses
on one rule are ANDed. Missing telemetry does not count as zero, and ordinary
rule evaluation is skipped when both battery percentage and voltage are
unusable. `schedule_between` uses a start-inclusive, end-exclusive interval and
supports midnight wrapping. Cooldowns use the rule name and preserve the
upstream default of five minutes.

Persisted states use `{"states": {...}, "updated_at": "..."}` and read the
older `{"state": "..."}` format. The state path precedence is
`PECRON_RULE_STATE_PATH`, `rule_state.path`, legacy `rule_state_path`, then
`~/.pecron-monitor-rules.json`. State writes use an owner-only temporary file,
fsync, and same-directory rename.

An action can set AC, DC, or UPS mode, update one or more state variables, or
invoke a command. AC/DC/UPS requests require the target device and named
control capability. `RoutedRuleExecutor` then resolves the alias against that
device's TSL and uses `ControlRouter`, which rejects read-only or incompatible
properties before transport I/O. Actions run in AC, DC, UPS, state, command
order. A failing action stops later actions for that rule; subsequent rules
still evaluate.

External commands never use a shell. A string command is split with quote and
backslash handling, or callers can configure an argv array directly. No command
executor is installed by default. To enable processes, explicitly attach
`ProcessRuleCommandExecutor` to `RoutedRuleExecutor`; its default timeout limit
is 300 seconds, while each rule defaults to 30 seconds and may request at most
300 seconds. The command receives rule context as JSON on stdin.

```rust,no_run
use std::sync::Arc;
use unofficial_pecron_api_rs::{
    AppConfig, AutomationEngine, InitialDeviceSnapshot, ProcessRuleCommandExecutor,
    RoutedRuleExecutor, RuleDevice,
};

async fn evaluate_rules(
    config: &AppConfig,
    router: Arc<unofficial_pecron_api_rs::ControlRouter>,
    telemetry: &serde_json::Value,
) -> unofficial_pecron_api_rs::Result<()> {
    let mut engine = AutomationEngine::from_config(config)?;
    let mut executor = RoutedRuleExecutor::new(router)
        .with_command_executor(Arc::new(ProcessRuleCommandExecutor::default()));
    // Register each device with its cloud identity and current TSL properties.
    // executor.register_device(device, properties);
    let capabilities = [RuleDevice::new("DEVICE_KEY", ["ac_switch_hm".to_owned()])];
    let startup = [InitialDeviceSnapshot {
        device_key: "DEVICE_KEY",
        telemetry,
        battery_percent: 35,
    }];
    let _ = engine
        .evaluate_init(&startup, 1_800_000_000.0, "07:05", &capabilities, &executor)
        .await;
    Ok(())
}
```

Pass `init: false` to `RuleEvaluationContext` for regular evaluation. The host
provides epoch seconds and local `HH:MM`, which makes cooldown and schedule
behavior deterministic in tests and lets embedders choose their time zone.

## Snapshot and restore behavior

`RestoreManager` records an offline timestamp even when restoration is
disabled. It saves the current AC/DC values only when restoration is enabled
and either SoC is at or below 10% (configurable) or an optional voltage
threshold is crossed. Missing switch values are stored as off, matching the
upstream snapshot contract. Snapshot files use
`PECRON_STATE_PATH`, `restore_outputs_after_shutdown.state_path`, then
`~/.pecron-monitor-state.json` and retain the upstream JSON structure.

An online event produces a plan only if the snapshot is present and fresh, the
offline interval has reached its configured minimum (120 seconds by default),
and no plan is already claimed for that device. A persisted snapshot without
an in-memory offline event remains eligible after a process restart. The host
must run or release each returned plan. `run_restore` reads live AC/DC state,
sets only mismatched outputs, verifies observed state on the next attempt, and
clears the snapshot on success or timeout. AC and DC failures are isolated.
Cancellation leaves the snapshot available for a later retry.

The manager does not create a task or thread. Call it from the host's online or
offline event handler, for example when consuming MQTT `onl_` events, and pass
the application's watch cancellation channel to `run_restore`:

```rust,no_run
use tokio::sync::watch;
use unofficial_pecron_api_rs::{RestoreManager, RestoreActionExecutor, Result};

async fn on_device_online(
    manager: &mut RestoreManager,
    device_key: &str,
    now_unix_seconds: i64,
    controls: &dyn RestoreActionExecutor,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<()> {
    if let Some(plan) = manager.device_online(device_key, now_unix_seconds)? {
        let _report = manager.run_restore(&plan, controls, shutdown).await?;
    }
    Ok(())
}
```

## Upstream regression coverage

`tests/rules_contract.rs` maps to upstream
`test_rules_voltage.py`, `test_rules_multivar.py`,
`test_rules_engine_state.py`, `test_rules_compound.py`, and
`test_rules_boundaries.py`. `tests/output_restore_contract.rs` maps to
`test_restore_outputs.py` and `test_restore_boundaries.py`. The suites use
synthetic telemetry, temporary paths, fake action/restore executors, and a fake
Tokio clock; they do not contact Pecron devices or services.
