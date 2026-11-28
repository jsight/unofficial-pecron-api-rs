use std::{
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use serde_json::{Value, json};
use unofficial_pecron_api_rs::{
    AppConfig, AutomationEngine, BackendWrite, ControlAlias, ControlBackend, ControlRouter,
    ControlVerification, Device, InitialDeviceSnapshot, PecronError, Result, RuleActionExecutor,
    RuleCommandExecutor, RuleCommandRequest, RuleConfig, RuleDevice, RuleEvaluationContext,
    RuleStateConfig, TransportKind, TslProperty,
};

static NEXT_PATH: AtomicU64 = AtomicU64::new(0);

fn state_path() -> PathBuf {
    std::env::temp_dir().join(format!(
        "gur-pecron-rules-{}-{}.json",
        std::process::id(),
        NEXT_PATH.fetch_add(1, Ordering::Relaxed)
    ))
}

fn rule(name: &str, condition: Value, action: Value, cooldown: u64) -> RuleConfig {
    RuleConfig {
        name: name.into(),
        device_key: None,
        condition,
        action,
        cooldown_minutes: Some(cooldown),
    }
}

fn make_engine(rules: Vec<RuleConfig>, initial: Value) -> AutomationEngine {
    AutomationEngine::new(
        rules,
        RuleStateConfig {
            initial_state: initial,
            path: Some(state_path()),
        },
        None,
    )
    .unwrap()
}

fn device(controls: &[&str]) -> RuleDevice {
    RuleDevice::new("DK", controls.iter().map(|code| (*code).to_owned()))
}

fn input<'a>(
    data: &'a Value,
    battery_percent: i64,
    now: f64,
    local_time: &'a str,
) -> RuleEvaluationContext<'a> {
    RuleEvaluationContext {
        device_key: "DK",
        telemetry: data,
        battery_percent,
        now_unix_seconds: now,
        local_time,
        init: false,
    }
}

#[derive(Default)]
struct FakeExecutor {
    calls: Mutex<Vec<String>>,
    commands: Mutex<Vec<RuleCommandRequest>>,
    fail_control: Option<ControlAlias>,
}

#[async_trait]
impl RuleActionExecutor for FakeExecutor {
    async fn set_control(
        &self,
        device_key: &str,
        control: ControlAlias,
        enabled: bool,
    ) -> Result<()> {
        self.calls
            .lock()
            .unwrap()
            .push(format!("{device_key}:{}:{enabled}", control.code()));
        if self.fail_control == Some(control) {
            return Err(PecronError::Command {
                message: "synthetic write failure".into(),
                code: None,
            });
        }
        Ok(())
    }

    async fn run_command(&self, request: RuleCommandRequest) -> Result<()> {
        self.commands.lock().unwrap().push(request);
        Ok(())
    }
}

#[tokio::test]
async fn voltage_thresholds_missing_data_and_safety_guard_follow_upstream() {
    let definitions = [
        (json!({"voltage_below":48.0}), json!({"voltage":47.9}), true),
        (
            json!({"voltage_below":48.0}),
            json!({"voltage":48.1}),
            false,
        ),
        (json!({"voltage_above":54.0}), json!({"voltage":54.1}), true),
        (json!({"voltage_below":48.0}), json!({}), false),
    ];
    for (condition, data, fires) in definitions {
        let mut engine = make_engine(
            vec![rule("voltage", condition, json!({"set_ac":false}), 0)],
            json!("normal"),
        );
        let executor = FakeExecutor::default();
        let outcomes = engine
            .evaluate(
                input(&data, 50, 100.0, "07:00"),
                &[device(&["ac_switch_hm"])],
                &executor,
            )
            .await;
        assert_eq!(!outcomes.is_empty(), fires, "condition={data}");
        assert_eq!(executor.calls.lock().unwrap().len(), usize::from(fires));
    }

    let mut invalid = make_engine(
        vec![rule(
            "invalid",
            json!({"battery_below":50}),
            json!({"set_ac":true}),
            0,
        )],
        json!("normal"),
    );
    let executor = FakeExecutor::default();
    assert!(
        invalid
            .evaluate(
                input(&json!({}), 0, 100.0, "07:00"),
                &[device(&["ac_switch_hm"])],
                &executor
            )
            .await
            .is_empty()
    );
    assert!(executor.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn compound_power_rules_use_components_but_do_not_guess_missing_load() {
    let condition = json!({"voltage_below":50.5,"output_power_below":2000});
    let mut engine = make_engine(
        vec![rule("compound", condition, json!({"set_ac":false}), 0)],
        json!("normal"),
    );
    let executor = FakeExecutor::default();
    let device = device(&["ac_switch_hm"]);
    let met = json!({"voltage":50.0,"ac_data_output_hm":{"ac_output_power":0},"dc_data_output_hm":{"dc_output_power":0}});
    assert_eq!(
        engine
            .evaluate(
                input(&met, 30, 100.0, "07:00"),
                std::slice::from_ref(&device),
                &executor
            )
            .await
            .len(),
        1
    );
    assert_eq!(
        executor.calls.lock().unwrap().len(),
        1,
        "genuine component zero remains measurable"
    );
    let missing = json!({"voltage":50.0});
    assert!(
        engine
            .evaluate(input(&missing, 30, 101.0, "07:00"), &[device], &executor)
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn input_and_output_power_above_below_triggers_use_component_fallback() {
    let cases = [
        (
            json!({"input_power_below":1}),
            json!({"ac_data_input_hm":{"ac_input_power":0},"dc_data_input_hm":{"dc_input_power":0}}),
        ),
        (
            json!({"input_power_above":50}),
            json!({"ac_data_input_hm":{"ac_input_power":30},"dc_data_input_hm":{"dc_input_power":30}}),
        ),
        (
            json!({"output_power_above":250}),
            json!({"ac_data_output_hm":{"ac_output_power":200},"dc_data_output_hm":{"dc_output_power":100}}),
        ),
        (
            json!({"output_power_below":100}),
            json!({"ac_data_output_hm":{"ac_output_power":30},"dc_data_output_hm":{"dc_output_power":40}}),
        ),
    ];
    for (condition, data) in cases {
        let mut engine = make_engine(
            vec![rule("power", condition, json!({"set_dc":true}), 0)],
            json!("normal"),
        );
        let executor = FakeExecutor::default();
        assert_eq!(
            engine
                .evaluate(
                    input(&data, 40, 100.0, "07:00"),
                    &[device(&["dc_switch_hm"])],
                    &executor
                )
                .await
                .len(),
            1,
            "data={data}"
        );
    }
    let mut missing = make_engine(
        vec![rule(
            "missing power",
            json!({"input_power_below":10}),
            json!({"set_dc":true}),
            0,
        )],
        json!("normal"),
    );
    assert!(
        missing
            .evaluate(
                input(&json!({"voltage":52}), 40, 100.0, "07:00"),
                &[device(&["dc_switch_hm"])],
                &FakeExecutor::default()
            )
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn named_rule_state_gates_persists_reloads_and_migrates_legacy_files() {
    let path = state_path();
    let mut engine = AutomationEngine::new(
        vec![rule(
            "state",
            json!({"state":{"mode":"peak","charge":"armed"},"battery_below":50}),
            json!({"set_state":{"mode":"low"}}),
            0,
        )],
        RuleStateConfig {
            initial_state: json!({"mode":"peak","charge":"armed"}),
            path: Some(path.clone()),
        },
        None,
    )
    .unwrap();
    let executor = FakeExecutor::default();
    let data = json!({"voltage":52.0});
    let outcomes = engine
        .evaluate(input(&data, 40, 100.0, "07:00"), &[device(&[])], &executor)
        .await;
    assert_eq!(outcomes[0].actions_completed, ["set_state"]);
    assert_eq!(engine.states().get("mode").map(String::as_str), Some("low"));
    assert_eq!(
        engine.states().get("charge").map(String::as_str),
        Some("armed")
    );
    let written: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(written["states"], json!({"mode":"low","charge":"armed"}));
    let reloaded = AutomationEngine::new(
        vec![],
        RuleStateConfig {
            initial_state: json!("normal"),
            path: Some(path.clone()),
        },
        None,
    )
    .unwrap();
    assert_eq!(reloaded.states(), engine.states());
    std::fs::write(&path, br#"{"state":"legacy-low","updated_at":"x"}"#).unwrap();
    let migrated = AutomationEngine::new(
        vec![],
        RuleStateConfig {
            initial_state: json!("normal"),
            path: Some(path.clone()),
        },
        None,
    )
    .unwrap();
    assert_eq!(
        migrated.states().get("default").map(String::as_str),
        Some("legacy-low")
    );
    let _ = std::fs::remove_file(path);
}

#[tokio::test]
async fn state_gate_requires_match_and_state_only_rules_do_not_fire() {
    let rules = vec![
        rule(
            "wrong",
            json!({"state":"peak","battery_below":50}),
            json!({"set_ac":true}),
            0,
        ),
        rule(
            "state only",
            json!({"state":"normal"}),
            json!({"set_dc":true}),
            0,
        ),
    ];
    let mut engine = make_engine(rules, json!("normal"));
    let executor = FakeExecutor::default();
    assert!(
        engine
            .evaluate(
                input(&json!({"voltage":52}), 40, 100.0, "07:00"),
                &[device(&["ac_switch_hm", "dc_switch_hm"])],
                &executor
            )
            .await
            .is_empty()
    );
    assert!(executor.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn named_state_allowlists_match_any_value_and_require_every_variable() {
    let mut matches = make_engine(
        vec![rule(
            "states",
            json!({"states":{"mode":["peak","shoulder"],"charge":"armed"},"battery_below":50}),
            json!({"set_dc":true}),
            0,
        )],
        json!({"mode":"shoulder","charge":"armed"}),
    );
    let executor = FakeExecutor::default();
    let target = [device(&["dc_switch_hm"])];
    assert_eq!(
        matches
            .evaluate(
                input(&json!({"voltage":52}), 40, 100.0, "07:00"),
                &target,
                &executor
            )
            .await
            .len(),
        1
    );
    let mut mismatch = make_engine(
        vec![rule(
            "states",
            json!({"states":{"mode":["peak","shoulder"],"charge":"armed"},"battery_below":50}),
            json!({"set_dc":true}),
            0,
        )],
        json!({"mode":"shoulder","charge":"idle"}),
    );
    assert!(
        mismatch
            .evaluate(
                input(&json!({"voltage":52}), 40, 100.0, "07:00"),
                &target,
                &executor
            )
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn schedules_support_exact_minute_and_midnight_wrapping_boundaries() {
    assert!(unofficial_pecron_api_rs::rules::rule_time_window_matches(
        "22:00", "22:00", "06:00"
    ));
    assert!(unofficial_pecron_api_rs::rules::rule_time_window_matches(
        "05:59", "22:00", "06:00"
    ));
    assert!(!unofficial_pecron_api_rs::rules::rule_time_window_matches(
        "06:00", "22:00", "06:00"
    ));
    assert!(!unofficial_pecron_api_rs::rules::rule_time_window_matches(
        "07:00", "07:00", "07:00"
    ));
    assert!(!unofficial_pecron_api_rs::rules::rule_time_window_matches(
        "07:00", "07:80", "08:00"
    ));
    let mut engine = make_engine(
        vec![rule(
            "schedule",
            json!({"schedule":"07:05"}),
            json!({"set_ac":true}),
            0,
        )],
        json!("normal"),
    );
    let executor = FakeExecutor::default();
    assert_eq!(
        engine
            .evaluate(
                input(&json!({"voltage":52}), 40, 100.0, "07:05"),
                &[device(&["ac_switch_hm"])],
                &executor
            )
            .await
            .len(),
        1
    );
    assert!(
        engine
            .evaluate(
                input(&json!({"voltage":52}), 40, 101.0, "07:06"),
                &[device(&["ac_switch_hm"])],
                &executor
            )
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn init_rules_run_once_and_init_false_never_triggers_normally() {
    let mut engine = make_engine(
        vec![
            rule("startup", json!({"init":true}), json!({"set_ac":false}), 0),
            rule(
                "false init",
                json!({"init":false}),
                json!({"set_dc":false}),
                0,
            ),
        ],
        json!("normal"),
    );
    let executor = FakeExecutor::default();
    let data = json!({"voltage":52});
    let devices = [device(&["ac_switch_hm", "dc_switch_hm"])];
    let snapshots = [InitialDeviceSnapshot {
        device_key: "DK",
        telemetry: &data,
        battery_percent: 40,
    }];
    assert_eq!(
        engine
            .evaluate_init(&snapshots, 100.0, "07:00", &devices, &executor)
            .await
            .len(),
        1
    );
    assert!(
        engine
            .evaluate_init(&snapshots, 101.0, "07:00", &devices, &executor)
            .await
            .is_empty()
    );
    assert_eq!(
        executor.calls.lock().unwrap().as_slice(),
        ["DK:ac_switch_hm:false"]
    );
}

#[tokio::test]
async fn cooldown_equality_and_rule_identity_are_deterministic() {
    let mut engine = make_engine(
        vec![rule(
            "cool",
            json!({"battery_below":50}),
            json!({"set_ac":true}),
            1,
        )],
        json!("normal"),
    );
    let executor = FakeExecutor::default();
    let device = [device(&["ac_switch_hm"])];
    let data = json!({"voltage":52});
    assert_eq!(
        engine
            .evaluate(input(&data, 40, 100.0, "07:00"), &device, &executor)
            .await
            .len(),
        1
    );
    assert!(
        engine
            .evaluate(input(&data, 40, 159.0, "07:00"), &device, &executor)
            .await
            .is_empty()
    );
    assert_eq!(
        engine
            .evaluate(input(&data, 40, 160.0, "07:00"), &device, &executor)
            .await
            .len(),
        1
    );
}

#[tokio::test]
async fn actions_require_registered_target_and_advertised_controls_then_keep_fixed_order() {
    let rules = vec![rule(
        "ordered",
        json!({"battery_below":50}),
        json!({"device_key":"TARGET","set_ac":true,"set_dc":false,"set_ups":true,"set_state":"armed","run_command":["notify","--flag"],"timeout_seconds":4}),
        0,
    )];
    let mut engine = make_engine(rules, json!("normal"));
    let executor = FakeExecutor::default();
    let target = RuleDevice::new("TARGET", ["ac_switch_hm".into(), "ups_status_hm".into()]);
    let outcomes = engine
        .evaluate(
            input(&json!({"voltage":52}), 40, 100.0, "07:00"),
            &[target],
            &executor,
        )
        .await;
    assert_eq!(
        outcomes[0].actions_completed,
        ["set_ac", "set_ups", "set_state", "run_command"]
    );
    assert_eq!(
        executor.calls.lock().unwrap().as_slice(),
        ["TARGET:ac_switch_hm:true", "TARGET:ups_status_hm:true"]
    );
    {
        let commands = executor.commands.lock().unwrap();
        assert_eq!(commands[0].argv, ["notify", "--flag"]);
        assert_eq!(commands[0].timeout, Duration::from_secs(4));
        assert_eq!(commands[0].context["state"], "armed");
        assert_eq!(commands[0].context["device_key"], "DK");
        assert_eq!(commands[0].context["target_device_key"], "TARGET");
    }

    let mut missing = make_engine(
        vec![rule(
            "missing",
            json!({"battery_below":50}),
            json!({"set_ac":true}),
            0,
        )],
        json!("normal"),
    );
    let result = missing
        .evaluate(
            input(&json!({"voltage":52}), 40, 100.0, "07:00"),
            &[],
            &executor,
        )
        .await;
    assert!(
        result[0]
            .error
            .as_deref()
            .unwrap()
            .contains("not registered")
    );
}

#[tokio::test]
async fn action_failure_stops_that_rule_but_later_rules_still_run() {
    let mut engine = make_engine(
        vec![
            rule(
                "broken",
                json!({"battery_below":50}),
                json!({"set_ac":true,"set_dc":true}),
                0,
            ),
            rule(
                "independent",
                json!({"battery_below":50}),
                json!({"set_ups":true}),
                0,
            ),
        ],
        json!("normal"),
    );
    let executor = FakeExecutor {
        fail_control: Some(ControlAlias::Ac),
        ..FakeExecutor::default()
    };
    let all = [device(&["ac_switch_hm", "dc_switch_hm", "ups_status_hm"])];
    let results = engine
        .evaluate(
            input(&json!({"voltage":52}), 40, 100.0, "07:00"),
            &all,
            &executor,
        )
        .await;
    assert_eq!(results.len(), 2);
    assert!(
        results[0]
            .error
            .as_deref()
            .unwrap()
            .contains("synthetic write failure")
    );
    assert_eq!(
        executor.calls.lock().unwrap().as_slice(),
        ["DK:ac_switch_hm:true", "DK:ups_status_hm:true"]
    );
}

struct CountingBackend(std::sync::atomic::AtomicUsize);

#[async_trait]
impl ControlBackend for CountingBackend {
    fn kind(&self) -> TransportKind {
        TransportKind::CloudRest
    }

    fn supports(
        &self,
        _device: &Device,
        _property: &TslProperty,
        _value: &unofficial_pecron_api_rs::PropertyValue,
    ) -> bool {
        true
    }

    async fn write(
        &self,
        _device: &Device,
        _property: &TslProperty,
        _value: &unofficial_pecron_api_rs::PropertyValue,
        _verify: bool,
    ) -> Result<BackendWrite> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(BackendWrite::Applied {
            verification: ControlVerification::AcceptedOnly,
            ticket: None,
        })
    }
}

#[tokio::test]
async fn routed_rule_writes_still_require_a_writable_tsl_property() {
    let backend = Arc::new(CountingBackend(std::sync::atomic::AtomicUsize::new(0)));
    let router = Arc::new(ControlRouter::new(vec![backend.clone()]));
    let dev = Device {
        product_key: "PK".into(),
        device_key: "DK".into(),
        ..Device::default()
    };
    let property = |writable| TslProperty {
        code: "ac_switch_hm".into(),
        name: "AC".into(),
        data_type: "BOOL".into(),
        sub_type: if writable { "RW" } else { "R" }.into(),
        writable,
        specs: None,
        enum_values: vec![],
        int_spec: None,
    };
    let mut blocked = unofficial_pecron_api_rs::RoutedRuleExecutor::new(router.clone());
    blocked.register_device(dev.clone(), vec![property(false)]);
    let mut engine = make_engine(
        vec![rule(
            "explicit",
            json!({"battery_below":50}),
            json!({"set_ac":true}),
            0,
        )],
        json!("normal"),
    );
    let result = engine
        .evaluate(
            input(&json!({"voltage":52}), 40, 100.0, "07:00"),
            &[device(&["ac_switch_hm"])],
            &blocked,
        )
        .await;
    assert!(result[0].error.is_some());
    assert_eq!(
        backend.0.load(Ordering::Relaxed),
        0,
        "read-only TSL blocks before transport write"
    );

    let mut allowed = unofficial_pecron_api_rs::RoutedRuleExecutor::new(router);
    allowed.register_device(dev, vec![property(true)]);
    let result = engine
        .evaluate(
            input(&json!({"voltage":52}), 40, 101.0, "07:00"),
            &[device(&["ac_switch_hm"])],
            &allowed,
        )
        .await;
    assert_eq!(result[0].actions_completed, ["set_ac"]);
    assert_eq!(backend.0.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn configured_commands_are_denied_until_a_command_executor_is_installed() {
    let router = Arc::new(ControlRouter::new(vec![]));
    let mut routed = unofficial_pecron_api_rs::RoutedRuleExecutor::new(router);
    routed.register_device(
        Device {
            product_key: "PK".into(),
            device_key: "DK".into(),
            ..Device::default()
        },
        vec![],
    );
    let mut engine = make_engine(
        vec![rule(
            "command",
            json!({"battery_below":50}),
            json!({"run_command":["notify","battery"]}),
            0,
        )],
        json!("normal"),
    );
    let result = engine
        .evaluate(
            input(&json!({"voltage":52}), 40, 100.0, "07:00"),
            &[device(&[])],
            &routed,
        )
        .await;
    assert!(
        result[0]
            .error
            .as_deref()
            .unwrap()
            .contains("explicitly configured command executor")
    );
}

#[test]
fn argv_strings_support_quotes_without_shell_expansion() {
    assert_eq!(
        unofficial_pecron_api_rs::rules::parse_rule_command_argv(&json!(
            "notify --title 'low battery' \"a b\""
        ))
        .unwrap(),
        ["notify", "--title", "low battery", "a b"]
    );
    assert!(
        unofficial_pecron_api_rs::rules::parse_rule_command_argv(&json!("notify 'unterminated"))
            .is_err()
    );
    assert!(
        unofficial_pecron_api_rs::rules::parse_rule_command_argv(&json!(["", "argument"])).is_err()
    );
    assert_eq!(
        unofficial_pecron_api_rs::rules::parse_rule_command_argv(&json!("notify $HOME")).unwrap(),
        ["notify", "$HOME"]
    );
}

#[test]
fn app_configuration_rejects_unknown_or_unsafe_rule_shapes() {
    let config = AppConfig {
        rules: vec![rule(
            "typo",
            json!({"volatge_below":48}),
            json!({"set_ac":true}),
            0,
        )],
        ..AppConfig::default()
    };
    assert!(
        config
            .validate()
            .unwrap_err()
            .to_string()
            .contains("unsupported condition")
    );
    let config = AppConfig {
        rules: vec![rule(
            "action",
            json!({"battery_below":50}),
            json!({"set_ac":"yes"}),
            0,
        )],
        ..AppConfig::default()
    };
    assert!(
        config
            .validate()
            .unwrap_err()
            .to_string()
            .contains("must be boolean")
    );
    let config = AppConfig {
        rules: vec![rule(
            "command",
            json!({"battery_below":50}),
            json!({"run_command":[]}),
            0,
        )],
        ..AppConfig::default()
    };
    assert!(config.validate().is_err());
}

#[cfg(unix)]
#[tokio::test]
async fn explicitly_configured_process_executor_uses_argv_and_kills_timeouts() {
    let runner = unofficial_pecron_api_rs::ProcessRuleCommandExecutor::default();
    runner
        .execute(RuleCommandRequest {
            argv: vec!["/bin/cat".into()],
            timeout: Duration::from_secs(2),
            context: json!({"rule":"safe"}),
        })
        .await
        .unwrap();
    let timed_out = runner
        .execute(RuleCommandRequest {
            argv: vec!["/bin/sleep".into(), "2".into()],
            timeout: Duration::from_millis(30),
            context: json!({}),
        })
        .await;
    assert!(timed_out.unwrap_err().to_string().contains("timed out"));
}
