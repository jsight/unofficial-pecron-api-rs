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
supports midnight wrapping. Each endpoint accepts one or two digits for the
hour and minute, such as `["6:05", "7:0"]`. Exact `schedule` times use
`HH:MM`. Cooldowns use the rule name and preserve the upstream default of
five minutes.

Persisted states use `{"states": {...}, "updated_at": "..."}` and read the
older `{"state": "..."}` format. The state path precedence is
`PECRON_RULE_STATE_PATH`, nonempty `rule_state.path`, nonempty legacy
`rule_state_path`, then `~/.pecron-monitor-rules.json`. Empty environment and
config path values are treated as unset. Configured paths expand `~`; the
environment override is used as written. Configured paths follow the host's
`pathlib.Path.expanduser()` behavior, including named-user expansion on POSIX.
The default home follows platform rules: POSIX uses `HOME` and then the current
UID's passwd entry; Windows uses `USERPROFILE` and then `HOMEPATH` with optional
`HOMEDRIVE` joining. State values use Python-compatible stringification for
JSON scalars and containers (for example, booleans become `True` or `False`,
and nested object order is preserved). Empty/false legacy `state` values fall
back to configured initial state; corrupt JSON and non-NotFound read errors
emit a `log` warning, while a missing file and valid non-object JSON remain
quiet. State writes use a random exclusive same-directory temporary file,
owner-only permissions, fsync, and atomic rename; a named update leaves sibling
variables intact, unchanged state does not rewrite the file, and a failed save
keeps the live state unchanged so the same update can be retried.

An action can set AC, DC, or UPS mode, update one or more state variables, or
invoke a command. AC/DC/UPS requests require the target device and named
control capability. `RoutedRuleExecutor` then resolves the alias against that
device's TSL and uses `ControlRouter`, which rejects read-only or incompatible
properties before transport I/O. Actions run in AC, DC, UPS, state, command
order. A declined write or terminal read-back mismatch is reported and
later actions in the same rule continue. Errors such as an indeterminate
MQTT publish end that rule's action sequence. Subsequent rules still evaluate.

External commands never use a shell. A string command uses Python-compatible
POSIX quoting, or callers can configure an argv array directly. No command
executor is installed by default. To enable processes, explicitly attach
`ProcessRuleCommandExecutor` to `RoutedRuleExecutor`; its default timeout limit
is 300 seconds, while each rule defaults to 30 seconds and may request at most
300 seconds. The command receives rule context as JSON on stdin.

CLI and app logs report nonempty stdout and stderr from completed commands.
Each stream is captured up to 64 KiB and logged up to 4 KiB after redaction
and terminal-character filtering. The reporter suppresses echoed input
and redacts credential-shaped fields and recognized secret values.
Embedding hosts can attach a callback with
`ProcessRuleCommandExecutor::with_output_reporter`. Command failures still
return their exit status through the execution result.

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

Set `restore_outputs_after_shutdown.enabled` to `true` to run automatic
restore in `pecron monitor`, `pecron status --watch`, the TUI, or the Home Assistant app. The
feature is off by default. It requires Pecron cloud MQTT `onl_` messages for
offline and recovery detection, even when telemetry and controls use Wi-Fi
or BLE. The Home Assistant MQTT broker reports availability independently.
`local_only`, `wifi_only`, `ble_only`, and `rest_only` do not start the Pecron
MQTT availability stream.
Restore can turn a previously enabled outlet back on after the station
recovers. The managed worker uses the same writable control catalog and
transport routing as automation rules.

This example enables the policy with the default percentage and timing values.

```yaml
restore_outputs_after_shutdown:
  enabled: true
  shutdown_threshold_pct: 10
  minimum_offline_seconds: 120
  retry_interval_seconds: 30
  retry_timeout_seconds: 600
  snapshot_max_age_seconds: 86400
```

Set `shutdown_threshold_voltage` to add a cutoff in volts. The Home Assistant
app exposes the same policy in its options and stores snapshots in
`/data/output-state.json` by default. A disconnect or stream gap discards the in-memory
observations and waits for a subsequent offline event before starting new
reconciliation. During recovery, the managed worker waits for each output's
state before writing a mismatch. It cancels active attempts on shutdown or a
new offline event and keeps their snapshots for a later recovery.

`RestoreManager` records an offline timestamp even when restoration is
disabled. It saves the current AC/DC values only when restoration is enabled
and either SoC is at or below 10% (configurable) or an optional voltage
threshold is crossed. During normal monitoring, call
`observe_outputs_while_healthy` with fresh, merged device readings. It remembers
each present AC/DC switch independently only when SoC is strictly above the
configured percentage threshold and, when configured, voltage is known and
strictly above its threshold. At shutdown, remembered values take precedence
per output over the final telemetry packet; missing remembered values use the
final packet, then default to off. An online transition clears the prior
observation session so stale switch values cannot carry into another shutdown.
Snapshot files use
`PECRON_STATE_PATH`, `restore_outputs_after_shutdown.state_path`, then
`~/.pecron-monitor-state.json` and retain the upstream JSON structure.
The environment override is a literal path. A configured path can use `~/`.
On Unix, the default uses the current user's OS home when `HOME` is unset.
The reader skips malformed individual snapshots and reports their count. If
the whole file is unreadable or malformed, reads return no snapshots and
mutations preserve the existing file. Move or repair a damaged file before
new snapshots can be written there.
Snapshot writers in the same canonical directory share an in-process lock.
This covers separate library hosts and file-name aliases. Coordinate writes
externally if several processes share a snapshot file.

An online event produces a plan only if the snapshot is present and fresh, the
offline interval has reached its configured minimum (120 seconds by default),
and no plan is already claimed for that device. A persisted snapshot without
an in-memory offline event remains eligible after a process restart. The host
must run or release each returned plan. `run_restore` reads live AC/DC state,
sets only mismatched outputs, verifies observed state on the next attempt, and
clears the snapshot on success or timeout. AC and DC failures are isolated.
Cancellation leaves the snapshot available for a later retry.

For hosts managing their own lifecycle, call `RestoreManager` from the online or
offline event handler, for example when consuming MQTT `onl_` events. Feed
healthy observations during normal monitoring and pass the application's
watch cancellation channel to `run_restore`. If the host has a `SystemTime`
for an event, use `device_offline_at_time` or `device_online_at_time` to
retain the same microsecond precision as managed MQTT. A snapshot remains
eligible when its age is exactly the configured maximum.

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
