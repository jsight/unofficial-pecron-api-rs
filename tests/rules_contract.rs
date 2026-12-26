use std::{
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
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
async fn rule_command_context_contains_default_and_named_state_payload() {
    // Upstream tests/unit/test_rules_multivar.py::test_run_command_payload_includes_states_dict
    // verifies the `states` map and a null legacy `state` when no default is set.
    for (label, initial, expected_state) in [
        (
            "named-only",
            json!({"mode":"peak","charge":"armed"}),
            Value::Null,
        ),
        (
            "with-default",
            json!({"default":"normal","mode":"peak","charge":"armed"}),
            json!("normal"),
        ),
    ] {
        let expected_states = initial.clone();
        let mut engine = make_engine(
            vec![rule(
                label,
                json!({"battery_below":50}),
                json!({"run_command":["notify"]}),
                0,
            )],
            initial,
        );
        let executor = FakeExecutor::default();
        let outcomes = engine
            .evaluate(
                input(&json!({"voltage":52}), 40, 100.0, "07:00"),
                &[device(&[])],
                &executor,
            )
            .await;

        assert_eq!(outcomes.len(), 1, "command context case {label}");
        let commands = executor.commands.lock().unwrap();
        assert_eq!(commands.len(), 1, "command context case {label}");
        assert_eq!(commands[0].context.get("state"), Some(&expected_state));
        assert_eq!(commands[0].context["states"], expected_states);
    }
}

#[tokio::test]
async fn state_and_states_guard_forms_follow_upstream_string_and_precedence_rules() {
    // Covers upstream test_rules_multivar.py state/states gates and
    // test_rules_engine_state.py::test_states_gate_accepts_any_listed_state.
    // `_rule_state_matches` gives `state` precedence and stringifies legacy
    // values, while `states: null` means there is no guard.
    let cases = [
        (
            "list state uses Python str()",
            json!({"state":["normal","peak"],"battery_below":50}),
            json!("['normal', 'peak']"),
        ),
        (
            "null state uses Python str()",
            json!({"state":null,"battery_below":50}),
            json!("None"),
        ),
        (
            "named state map stringifies null values",
            json!({"state":{"mode":null},"battery_below":50}),
            json!({"mode":"None"}),
        ),
        (
            "string states checks default directly",
            json!({"states":"normal","battery_below":50}),
            json!("normal"),
        ),
        (
            "array states checks any stringified member",
            json!({"states":["normal","peak"],"battery_below":50}),
            json!("peak"),
        ),
        (
            "null states adds no guard",
            json!({"states":null,"battery_below":50}),
            json!("unrelated"),
        ),
        (
            "named allowlist stringifies null members",
            json!({"states":{"mode":[null,"peak"]},"battery_below":50}),
            json!({"mode":"None"}),
        ),
        (
            "named dict allowlist iterates its keys",
            json!({"states":{"mode":{"peak":false}},"battery_below":50}),
            json!({"mode":"peak"}),
        ),
        (
            "state key takes precedence over states",
            json!({"state":"normal","states":42,"battery_below":50}),
            json!("normal"),
        ),
    ];

    for (label, condition, initial_state) in cases {
        let mut engine = make_engine(
            vec![rule(label, condition, json!({"set_dc":true}), 0)],
            initial_state,
        );
        let outcomes = engine
            .evaluate(
                input(&json!({"voltage":52}), 40, 100.0, "07:00"),
                &[device(&["dc_switch_hm"])],
                &FakeExecutor::default(),
            )
            .await;
        assert_eq!(outcomes.len(), 1, "upstream state guard case: {label}");
    }
}

#[test]
fn non_iterable_named_state_allowlist_is_rejected_as_python_would_fail() {
    // Python raises TypeError while iterating either value in a named
    // allowlist; Rust rejects them early with its typed config error.
    for (label, allowlist) in [("number", json!(42)), ("null", Value::Null)] {
        let result = AutomationEngine::new(
            vec![rule(
                label,
                json!({"states":{"mode":allowlist}}),
                json!({"set_dc":true}),
                0,
            )],
            RuleStateConfig {
                initial_state: json!({"mode":"peak"}),
                path: Some(state_path()),
            },
            None,
        );

        assert!(
            matches!(result, Err(PecronError::InvalidInput(_))),
            "non-iterable {label} allowlist should fail validation"
        );
    }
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
async fn rule_schedule_window_accepts_unpadded_valid_endpoints() {
    use unofficial_pecron_api_rs::rules::rule_time_window_matches;

    let mut config = AppConfig {
        rules: vec![rule(
            "Breakfast",
            json!({"schedule_between":["6:05","7:0"],"voltage_above":51}),
            json!({"set_ac":true}),
            0,
        )],
        ..Default::default()
    };
    config.validate().unwrap();
    let mut engine = make_engine(config.rules.clone(), json!("normal"));
    let executor = FakeExecutor::default();
    let data = json!({"voltage":52});
    let devices = [device(&["ac_switch_hm"])];
    for (idx, (clock, due)) in [
        ("06:04", false),
        ("06:05", true),
        ("06:59", true),
        ("07:00", false),
    ]
    .into_iter()
    .enumerate()
    {
        let outcomes = engine
            .evaluate(
                input(&data, 40, 100.0 + idx as f64, clock),
                &devices,
                &executor,
            )
            .await;
        assert_eq!(outcomes.len(), usize::from(due), "{clock}");
    }
    assert!(rule_time_window_matches("22:01", "22:1", "6:5"));
    assert!(rule_time_window_matches("00:00", "22:1", "6:5"));
    assert!(rule_time_window_matches("06:04", "22:1", "6:5"));
    assert!(!rule_time_window_matches("06:05", "22:1", "6:5"));
    assert!(!rule_time_window_matches("06:05", "6:5", "06:05"));

    for malformed in [
        "24:0", "7:60", "7:", ":05", "7:0:0", "+7:05", "7: 5", "007:5",
    ] {
        config.rules[0].condition = json!({"schedule_between":[malformed,"8:0"]});
        assert!(config.validate().is_err(), "{malformed}");
        assert!(!rule_time_window_matches("07:05", malformed, "8:0"));
    }
    for malformed in [json!(["6:0"]), json!([6, "7:0"]), json!("6:0–7:0")] {
        config.rules[0].condition = json!({"schedule_between":malformed});
        assert!(config.validate().is_err(), "{malformed}");
    }
    config.rules[0].condition = json!({"schedule":"7:05"});
    assert!(config.validate().is_err());
    config.rules[0].condition = json!({"schedule":"07:05"});
    config.validate().unwrap();
    let mut engine = make_engine(config.rules, json!("normal"));
    assert!(
        engine
            .evaluate(input(&data, 40, 100.0, "7:05"), &devices, &executor)
            .await
            .is_empty()
    );
    assert_eq!(
        engine
            .evaluate(input(&data, 40, 101.0, "07:05"), &devices, &executor)
            .await
            .len(),
        1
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

#[derive(Default)]
struct HangingInitExecutor {
    control_calls: AtomicUsize,
    started: tokio::sync::Notify,
}

#[async_trait]
impl RuleActionExecutor for HangingInitExecutor {
    async fn set_control(
        &self,
        _device_key: &str,
        _control: ControlAlias,
        _enabled: bool,
    ) -> Result<()> {
        self.control_calls.fetch_add(1, Ordering::SeqCst);
        self.started.notify_one();
        std::future::pending().await
    }

    async fn run_command(&self, _request: RuleCommandRequest) -> Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn canceled_init_action_is_not_replayed_when_initialization_retries() {
    let mut engine = make_engine(
        vec![rule(
            "startup",
            json!({"init": true}),
            json!({"set_ac": true}),
            0,
        )],
        json!("normal"),
    );
    let executor = HangingInitExecutor::default();
    let devices = [device(&["ac_switch_hm"])];
    let telemetry = json!({});
    let snapshots = [InitialDeviceSnapshot {
        device_key: "DK",
        telemetry: &telemetry,
        battery_percent: -1,
    }];

    {
        let evaluation = engine.evaluate_init(&snapshots, 100.0, "07:00", &devices, &executor);
        tokio::pin!(evaluation);
        tokio::select! {
            _ = executor.started.notified() => {},
            outcomes = &mut evaluation => panic!("init action unexpectedly completed: {outcomes:?}"),
        }
    }

    assert_eq!(executor.control_calls.load(Ordering::SeqCst), 1);
    assert!(
        engine
            .evaluate_init(&snapshots, 101.0, "07:01", &devices, &executor)
            .await
            .is_empty()
    );
    assert_eq!(executor.control_calls.load(Ordering::SeqCst), 1);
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
async fn rule_cooldown_isolated_per_device() {
    let mut engine = make_engine(
        vec![rule(
            "low battery",
            json!({"battery_below":50}),
            json!({"device_key":"TARGET","set_ac":false}),
            30,
        )],
        json!("normal"),
    );
    let executor = FakeExecutor::default();
    let devices = [
        RuleDevice::new("DK", ["ac_switch_hm".into()]),
        RuleDevice::new("DK2", ["ac_switch_hm".into()]),
        RuleDevice::new("TARGET", ["ac_switch_hm".into()]),
    ];
    let data = json!({"voltage":52});
    let evaluate_for = |device_key, now| RuleEvaluationContext {
        device_key,
        telemetry: &data,
        battery_percent: 40,
        now_unix_seconds: now,
        local_time: "07:00",
        init: false,
    };

    let first = engine
        .evaluate(evaluate_for("DK", 100_000.0), &devices, &executor)
        .await;
    assert_eq!(first.len(), 1, "first device fires");
    assert_eq!(first[0].target_device_key, "TARGET");
    let second = engine
        .evaluate(evaluate_for("DK2", 100_060.0), &devices, &executor)
        .await;
    assert_eq!(
        second.len(),
        1,
        "second triggering device fires independently"
    );
    assert_eq!(second[0].target_device_key, "TARGET");
    assert!(
        engine
            .evaluate(evaluate_for("DK", 100_060.0), &devices, &executor)
            .await
            .is_empty(),
        "the first device remains inside its own cooldown"
    );
    assert!(
        engine
            .evaluate(evaluate_for("DK2", 101_859.999), &devices, &executor)
            .await
            .is_empty(),
        "the second device is suppressed just before equality"
    );
    assert_eq!(
        engine
            .evaluate(evaluate_for("DK2", 101_860.0), &devices, &executor)
            .await
            .len(),
        1,
        "the second device fires at exact cooldown equality"
    );
    assert_eq!(
        executor.calls.lock().unwrap().as_slice(),
        [
            "TARGET:ac_switch_hm:false",
            "TARGET:ac_switch_hm:false",
            "TARGET:ac_switch_hm:false",
        ],
        "cooldown identity uses each trigger device even when both actions target the same device"
    );

    let mut targeted_rule = rule(
        "targeted",
        json!({"battery_below":50}),
        json!({"set_ac":false}),
        30,
    );
    targeted_rule.device_key = Some("DK".into());
    let mut targeted_engine = make_engine(vec![targeted_rule], json!("normal"));
    assert_eq!(
        targeted_engine
            .evaluate(evaluate_for("DK", 200_000.0), &devices, &executor)
            .await
            .len(),
        1
    );
    assert!(
        targeted_engine
            .evaluate(evaluate_for("DK2", 200_060.0), &devices, &executor)
            .await
            .is_empty(),
        "an explicitly targeted rule only evaluates for its configured trigger device"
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
        datapoint_id: None,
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
async fn routed_rule_definite_decline_continues_without_reporting_write() {
    use unofficial_pecron_api_rs::RoutedRuleExecutor;

    #[derive(Clone, Copy)]
    enum AcOutcome {
        Declined,
        Mismatch,
        Exception,
        Indeterminate,
    }

    struct Backend {
        kind: TransportKind,
        ac: AcOutcome,
        calls: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl ControlBackend for Backend {
        fn kind(&self) -> TransportKind {
            self.kind
        }

        fn supports(
            &self,
            _: &Device,
            _: &TslProperty,
            _: &unofficial_pecron_api_rs::PropertyValue,
        ) -> bool {
            true
        }

        async fn write(
            &self,
            _: &Device,
            property: &TslProperty,
            _: &unofficial_pecron_api_rs::PropertyValue,
            _: bool,
        ) -> Result<BackendWrite> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("{:?}:{}", self.kind, property.code));
            if property.code == ControlAlias::Ac.code() {
                return match self.ac {
                    AcOutcome::Declined => Ok(BackendWrite::Unavailable),
                    AcOutcome::Mismatch => Ok(BackendWrite::Applied {
                        verification: ControlVerification::Mismatch,
                        ticket: None,
                    }),
                    AcOutcome::Exception => {
                        Err(PecronError::Transport("synthetic exception".into()))
                    }
                    AcOutcome::Indeterminate => Err(PecronError::MqttPublishIndeterminate {
                        message: "synthetic indeterminate result".into(),
                    }),
                };
            }
            Ok(BackendWrite::Applied {
                verification: ControlVerification::Verified,
                ticket: None,
            })
        }
    }

    struct CommandRecorder(Arc<Mutex<Vec<String>>>);

    #[async_trait]
    impl RuleCommandExecutor for CommandRecorder {
        async fn execute(&self, request: RuleCommandRequest) -> Result<()> {
            assert_eq!(request.argv, ["/fake"]);
            assert_eq!(request.context["states"]["default"], "changed");
            self.0.lock().unwrap().push("command".into());
            Ok(())
        }
    }

    for (kind, ac, should_continue, diagnostic) in [
        (TransportKind::Wifi, AcOutcome::Declined, true, "declined"),
        (TransportKind::Wifi, AcOutcome::Mismatch, true, "read-back"),
        (
            TransportKind::CloudMqtt,
            AcOutcome::Exception,
            false,
            "synthetic exception",
        ),
        (
            TransportKind::CloudMqtt,
            AcOutcome::Indeterminate,
            false,
            "indeterminate",
        ),
    ] {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let mut backends: Vec<Arc<dyn ControlBackend>> = vec![Arc::new(Backend {
            kind,
            ac,
            calls: calls.clone(),
        })];
        if kind == TransportKind::CloudMqtt {
            backends.push(Arc::new(Backend {
                kind: TransportKind::CloudRest,
                ac: AcOutcome::Declined,
                calls: calls.clone(),
            }));
        }
        let codes = [
            ControlAlias::Ac.code(),
            ControlAlias::Dc.code(),
            ControlAlias::Ups.code(),
        ];
        let properties = codes
            .iter()
            .map(|code| TslProperty {
                code: (*code).into(),
                data_type: "BOOL".into(),
                sub_type: "RW".into(),
                writable: true,
                datapoint_id: None,
                name: (*code).into(),
                specs: None,
                enum_values: Vec::new(),
                int_spec: None,
            })
            .collect();
        let mut routed = RoutedRuleExecutor::new(Arc::new(ControlRouter::new(backends)))
            .with_command_executor(Arc::new(CommandRecorder(calls.clone())));
        routed.register_device(
            Device {
                product_key: "PK".into(),
                device_key: "DK".into(),
                ..Device::default()
            },
            properties,
        );
        let mut engine = make_engine(
            vec![
                rule(
                    "first",
                    json!({"battery_below":50}),
                    json!({
                        "set_ac": true, "set_dc": true, "set_state": "changed", "run_command": ["/fake"]
                    }),
                    5,
                ),
                rule(
                    "later",
                    json!({"battery_below":50}),
                    json!({"set_ups":true}),
                    5,
                ),
            ],
            json!("normal"),
        );
        let data = json!({"voltage":52});
        let targets = [device(&codes)];
        let outcomes = engine
            .evaluate(input(&data, 40, 100.0, "07:00"), &targets, &routed)
            .await;
        assert_eq!(outcomes.len(), 2);
        assert!(outcomes[0].error.as_deref().unwrap().contains(diagnostic));
        let expected_actions: &[&str] = if should_continue {
            &["set_dc", "set_state", "run_command"]
        } else {
            &[]
        };
        assert_eq!(outcomes[0].actions_completed, expected_actions);
        assert_eq!(outcomes[1].actions_completed, ["set_ups"]);
        assert!(outcomes[1].error.is_none());
        assert!(
            engine
                .evaluate(input(&data, 40, 101.0, "07:00"), &targets, &routed)
                .await
                .is_empty()
        );
        let mut expected = vec![format!("{kind:?}:{}", ControlAlias::Ac.code())];
        if should_continue {
            expected.extend([
                format!("{kind:?}:{}", ControlAlias::Dc.code()),
                "command".into(),
            ]);
        }
        expected.push(format!("{kind:?}:{}", ControlAlias::Ups.code()));
        assert_eq!(*calls.lock().unwrap(), expected);
        match ac {
            AcOutcome::Declined => assert!(matches!(
                routed.set_control("DK", ControlAlias::Ac, true).await,
                Err(PecronError::InvalidInput(message))
                    if message == "no configured control transport supports this device and value"
            )),
            AcOutcome::Mismatch => {
                assert!(
                    routed
                        .set_control("DK", ControlAlias::Ac, true)
                        .await
                        .is_ok()
                );
            }
            AcOutcome::Exception | AcOutcome::Indeterminate => {}
        }
        if should_continue {
            std::fs::remove_file(engine.state_path()).unwrap();
        }
    }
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

#[tokio::test]
async fn rule_command_string_quoting_keeps_literal_backslashes() {
    use unofficial_pecron_api_rs::rules::parse_rule_command_argv;

    let cases: &[(&str, &[&str])] = &[
        (
            r#"/runner "A\q" "say \"hello\"" "C:\\pecron" "\$HOME" "\`x\`""#,
            &[
                "/runner",
                r"A\q",
                "say \"hello\"",
                r"C:\pecron",
                r"\$HOME",
                r"\`x\`",
            ],
        ),
        (
            r#"/runner plain\ space 'A\q' "" mixed''word 'a b'"c" #tag $(literal)"#,
            &[
                "/runner",
                "plain space",
                r"A\q",
                "",
                "mixedword",
                "a bc",
                "#tag",
                "$(literal)",
            ],
        ),
        (
            "/runner\talpha\r\nbeta\u{a0}gamma\u{b}delta escape\\\nnewline \"keep\\\nslash\"",
            &[
                "/runner",
                "alpha",
                "beta\u{a0}gamma\u{b}delta",
                "escape\nnewline",
                "keep\\\nslash",
            ],
        ),
    ];
    for (command, expected) in cases {
        assert_eq!(parse_rule_command_argv(&json!(command)).unwrap(), *expected);
        let mut engine = make_engine(
            vec![rule(
                "external",
                json!({"battery_below":50}),
                json!({"run_command":command}),
                0,
            )],
            json!("normal"),
        );
        let executor = FakeExecutor::default();
        let outcomes = engine
            .evaluate(
                input(&json!({"voltage":52}), 40, 100.0, "07:00"),
                &[device(&[])],
                &executor,
            )
            .await;
        assert_eq!(outcomes[0].actions_completed, ["run_command"]);
        assert_eq!(executor.commands.lock().unwrap()[0].argv, *expected);
    }
    for malformed in [
        r#"/runner "unterminated"#,
        r"/runner 'unterminated",
        "/runner trailing\\",
    ] {
        assert!(parse_rule_command_argv(&json!(malformed)).is_err());
    }
    assert_eq!(
        parse_rule_command_argv(&json!(["/runner", "", r"A\q", "a b"])).unwrap(),
        ["/runner", "", r"A\q", "a b"]
    );
    assert!(parse_rule_command_argv(&json!(["/runner", 42])).is_err());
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
async fn rule_command_success_preserves_bounded_output_reports_for_completed_processes() {
    let entries = Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = entries.clone();
    let runner = unofficial_pecron_api_rs::ProcessRuleCommandExecutor::default()
        .with_output_reporter(move |output| captured.lock().unwrap().push(output));
    runner
        .execute(RuleCommandRequest {
            argv: vec![
                "/bin/sh".into(),
                "-c".into(),
                "printf '  result ready\n'; printf 'notice\n' >&2".into(),
            ],
            timeout: Duration::from_secs(2),
            context: json!({"rule":"synthetic"}),
        })
        .await
        .unwrap();
    let error = runner
        .execute(RuleCommandRequest {
            argv: vec![
                "/bin/sh".into(),
                "-c".into(),
                "printf 'partial output\n'; printf 'failure detail\n' >&2; exit 7".into(),
            ],
            timeout: Duration::from_secs(2),
            context: json!({"rule":"synthetic"}),
        })
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        PecronError::Command { code: Some(7), message } if message == "command exited with status 7: /bin/sh"
    ));
    runner
        .execute(RuleCommandRequest {
            argv: vec!["/bin/cat".into()],
            timeout: Duration::from_secs(2),
            context: json!({"rule":"synthetic", "password":"synthetic-private"}),
        })
        .await
        .unwrap();
    runner
        .execute(RuleCommandRequest {
            argv: vec!["/bin/sh".into(), "-c".into(), "printf '  \n'".into()],
            timeout: Duration::from_secs(2),
            context: json!({}),
        })
        .await
        .unwrap();
    runner
        .execute(RuleCommandRequest {
            argv: vec!["/bin/sh".into(), "-c".into(), "printf '%070000d' 0".into()],
            timeout: Duration::from_secs(2),
            context: json!({}),
        })
        .await
        .unwrap();
    let reports = entries.lock().unwrap();
    assert_eq!(reports.len(), 3);
    assert_eq!(reports[0].stdout.as_deref(), Some("result ready"));
    assert_eq!(reports[0].stderr.as_deref(), Some("notice"));
    assert_eq!(reports[1].stdout.as_deref(), Some("partial output"));
    assert_eq!(reports[1].stderr.as_deref(), Some("failure detail"));
    let bounded = reports[2].stdout.as_deref().unwrap();
    assert!(bounded.len() <= 4096);
    assert!(bounded.ends_with("[truncated]"));
    assert!(reports[2].stderr.is_none());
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

#[cfg(unix)]
#[tokio::test]
async fn process_executor_deadline_includes_descendant_inherited_pipes() {
    let runner = unofficial_pecron_api_rs::ProcessRuleCommandExecutor::default();
    let started = Instant::now();
    let result = runner
        .execute(RuleCommandRequest {
            // The shell exits immediately; its harmless sleep child inherits
            // stdout/stderr and keeps the pipe readers open.
            argv: vec!["/bin/sh".into(), "-c".into(), "sleep 5 & exit 0".into()],
            timeout: Duration::from_millis(100),
            context: json!({"rule":"pipe-deadline"}),
        })
        .await;
    assert!(result.unwrap_err().to_string().contains("timed out"));
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "the configured timeout must include inherited-pipe EOF; elapsed {:?}",
        started.elapsed()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn process_timeout_bounds_stdin_write_when_descendant_inherits_only_stdin() {
    let pid_file = state_path().with_extension("stdin-only-descendant-pid");
    let _ = std::fs::remove_file(&pid_file);
    let runner = unofficial_pecron_api_rs::ProcessRuleCommandExecutor::default();
    let started = Instant::now();
    let result = runner
        .execute(RuleCommandRequest {
            // Duplicate stdin before starting the background command: Dash
            // redirects background fd 0 to /dev/null unless the command has
            // an explicit redirection. The child then inherits only stdin,
            // closes both output pipes, and never reads. The large JSON
            // context fills the pipe after the root shell exits successfully.
            argv: vec![
                "/bin/sh".into(),
                "-c".into(),
                "exec 3<&0; sleep 5 <&3 3<&- >/dev/null 2>&1 & echo $! > \"$1\"; exit 0".into(),
                "sh".into(),
                pid_file.to_string_lossy().into_owned(),
            ],
            timeout: Duration::from_millis(500),
            context: json!({"payload":"x".repeat(1024 * 1024 - 32)}),
        })
        .await;
    assert!(result.unwrap_err().to_string().contains("timed out"));
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "a descendant holding only stdin must remain bounded; elapsed {:?}",
        started.elapsed()
    );

    if let Ok(pid) = std::fs::read_to_string(&pid_file) {
        let _ = std::process::Command::new("/bin/kill")
            .args(["-KILL", pid.trim()])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status();
    }
    let _ = std::fs::remove_file(pid_file);
}

#[cfg(unix)]
#[test]
fn saturated_blocking_pool_does_not_delay_command_timeout_or_run_it_late() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let marker = state_path().with_extension("late-command-marker");
    let _ = std::fs::remove_file(&marker);
    runtime.block_on(async {
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        tokio::task::spawn_blocking(move || {
            let _ = entered_tx.send(());
            let _ = release_rx.recv();
        });
        entered_rx.await.unwrap();

        let runner = unofficial_pecron_api_rs::ProcessRuleCommandExecutor::default();
        let started = Instant::now();
        let result = tokio::time::timeout(
            Duration::from_millis(500),
            runner.execute(RuleCommandRequest {
                argv: vec![
                    "/bin/sh".into(),
                    "-c".into(),
                    "sleep 0.35; printf late > \"$1\"".into(),
                    "sh".into(),
                    marker.to_string_lossy().into_owned(),
                ],
                timeout: Duration::from_millis(100),
                context: json!({}),
            }),
        )
        .await
        .expect("the deadline must not wait for blocking-pool admission");
        assert!(result.unwrap_err().to_string().contains("timed out"));
        assert!(started.elapsed() < Duration::from_millis(400));

        release_tx.send(()).unwrap();
        tokio::time::sleep(Duration::from_millis(400)).await;
    });
    assert!(
        !marker.exists(),
        "no queued command may start after its deadline"
    );
    let _ = std::fs::remove_file(marker);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn process_timeout_does_not_wait_for_setsid_descendant_inherited_pipes() {
    let pid_file = state_path().with_extension("escaped-child-pid");
    let root_pid_file = state_path().with_extension("escaped-root-pid");
    let _ = std::fs::remove_file(&pid_file);
    let _ = std::fs::remove_file(&root_pid_file);
    let runner = unofficial_pecron_api_rs::ProcessRuleCommandExecutor::default();
    let started = Instant::now();
    let root_pid_path = root_pid_file.clone();
    let child_pid_path = pid_file.clone();
    let execution = tokio::spawn(async move {
        runner
            .execute(RuleCommandRequest {
            argv: vec![
                "/bin/sh".into(),
                "-c".into(),
                "echo $$ > \"$1\"; setsid /bin/sh -c 'echo $$ > \"$2\"; sleep 5' escaped ignored \"$2\" & exit 0".into(),
                "sh".into(),
                root_pid_path.to_string_lossy().into_owned(),
                child_pid_path.to_string_lossy().into_owned(),
            ],
            timeout: Duration::from_millis(500),
            context: json!({}),
        })
            .await
    });

    // The root shell exits while its setsid child keeps the captured pipes
    // open. It must remain an unreaped zombie until timeout cleanup signals
    // the original process group, preventing the numeric PGID from being
    // recycled before that signal.
    let observation_started = Instant::now();
    let mut observed_unreaped_root = false;
    while observation_started.elapsed() < Duration::from_millis(400) {
        if let Ok(pid) = std::fs::read_to_string(&root_pid_file) {
            if let Ok(stat) = std::fs::read_to_string(format!("/proc/{}/stat", pid.trim())) {
                if let Some(command_end) = stat.rfind(')') {
                    if stat[command_end + 2..].starts_with('Z') {
                        observed_unreaped_root = true;
                        break;
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        observed_unreaped_root,
        "the process-group leader must remain unreaped while an escaped descendant owns its pipes"
    );

    let result = execution.await.expect("process executor task must finish");
    assert!(result.unwrap_err().to_string().contains("timed out"));
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "escaped descendants must not hold a blocking stdio worker; elapsed {:?}",
        started.elapsed()
    );

    if let Ok(pid) = std::fs::read_to_string(&pid_file) {
        let _ = std::process::Command::new("/bin/kill")
            .args(["-KILL", pid.trim()])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status();
    }
    let _ = std::fs::remove_file(pid_file);
    let _ = std::fs::remove_file(root_pid_file);
}

#[cfg(unix)]
#[tokio::test]
async fn timed_out_command_does_not_prevent_later_rule_from_running() {
    let router = Arc::new(ControlRouter::new(vec![]));
    let mut routed = unofficial_pecron_api_rs::RoutedRuleExecutor::new(router)
        .with_command_executor(Arc::new(
            unofficial_pecron_api_rs::ProcessRuleCommandExecutor::default(),
        ));
    routed.register_device(
        Device {
            product_key: "PK".into(),
            device_key: "DK".into(),
            ..Device::default()
        },
        vec![],
    );
    let mut engine = make_engine(
        vec![
            rule(
                "descendant-holds-pipes",
                json!({"battery_below":50}),
                json!({
                    "run_command":["/bin/sh","-c","sleep 5 & exit 0"],
                    "timeout_seconds":1
                }),
                0,
            ),
            rule(
                "runs-after-timeout",
                json!({"battery_below":50}),
                json!({"set_state":"continued"}),
                0,
            ),
        ],
        json!("initial"),
    );
    let started = Instant::now();
    let outcomes = engine
        .evaluate(
            input(&json!({"voltage":52}), 40, 100.0, "07:00"),
            &[device(&[])],
            &routed,
        )
        .await;
    assert!(started.elapsed() < Duration::from_secs(2));
    assert_eq!(outcomes.len(), 2);
    assert!(
        outcomes[0]
            .error
            .as_deref()
            .is_some_and(|error| error.contains("timed out"))
    );
    assert_eq!(outcomes[1].actions_completed, ["set_state"]);
    assert_eq!(engine.states()["default"], "continued");
}
