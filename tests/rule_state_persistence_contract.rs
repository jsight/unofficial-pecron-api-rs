use std::{
    ffi::OsString,
    fs,
    path::{Path, PathBuf},
    sync::{Mutex, MutexGuard},
};

use serde_json::{Value, json};
use unofficial_pecron_api_rs::{PecronError, RuleStateConfig, RuleStateStore};

static ENV_LOCK: Mutex<()> = Mutex::new(());

struct ClearedRuleStateEnv(Option<OsString>);

impl ClearedRuleStateEnv {
    fn new() -> Self {
        let old = std::env::var_os("PECRON_RULE_STATE_PATH");
        // Rust 2024 marks process environment mutation unsafe. These tests
        // serialize access and restore the exact prior value on drop.
        unsafe { std::env::remove_var("PECRON_RULE_STATE_PATH") };
        Self(old)
    }
}

impl Drop for ClearedRuleStateEnv {
    fn drop(&mut self) {
        if let Some(value) = self.0.take() {
            unsafe { std::env::set_var("PECRON_RULE_STATE_PATH", value) };
        }
    }
}

fn isolated_environment() -> (MutexGuard<'static, ()>, ClearedRuleStateEnv) {
    let lock = ENV_LOCK.lock().unwrap();
    let env = ClearedRuleStateEnv::new();
    (lock, env)
}

fn state_path(label: &str) -> PathBuf {
    let directory = std::env::temp_dir().join(format!(
        "pecron-rule-state-{label}-{}",
        uuid::Uuid::new_v4()
    ));
    fs::create_dir_all(&directory).unwrap();
    directory.join("state.json")
}

fn cleanup_state_path(path: &PathBuf) {
    if path.is_dir() {
        let _ = fs::remove_dir_all(path);
    } else if path.exists() {
        let _ = fs::remove_file(path);
    }
    if let Some(parent) = path.parent() {
        let _ = fs::remove_dir_all(parent);
    }
}

fn load_from(path: &Path, initial_state: Value) -> RuleStateStore {
    RuleStateStore::new(
        &RuleStateConfig {
            initial_state,
            path: Some(path.to_path_buf()),
        },
        None,
    )
    .unwrap()
}

#[test]
fn corruption_and_falsey_legacy_state_fall_back_like_upstream_rule_boundaries() {
    let (_lock, _env) = isolated_environment();
    let initial = json!({"mode":"safe","charge":"idle"});
    for (label, contents) in [
        ("corrupt", "{not-json"),
        ("array", "[\"unsafe\"]"),
        ("empty-object", "{}"),
        ("legacy-empty-string", "{\"state\":\"\"}"),
        ("legacy-zero", "{\"state\":0}"),
        ("legacy-false", "{\"state\":false}"),
        ("legacy-null", "{\"state\":null}"),
    ] {
        let path = state_path(label);
        fs::write(&path, contents).unwrap();
        let store = load_from(&path, initial.clone());
        assert_eq!(
            store.states(),
            &std::collections::BTreeMap::from([
                ("charge".to_owned(), "idle".to_owned()),
                ("mode".to_owned(), "safe".to_owned()),
            ]),
            "upstream test_rules_boundaries.py corrupt/non-object/empty and truthy legacy fallback: {label}"
        );
        cleanup_state_path(&path);
    }
}

#[test]
fn invalid_utf8_rule_state_propagates_instead_of_falling_back() {
    let (_lock, _env) = isolated_environment();
    let path = state_path("invalid-utf8");
    fs::write(
        &path,
        [
            b'{', b'"', b's', b't', b'a', b't', b'e', b'"', b':', b'"', 0xff, b'"', b'}',
        ],
    )
    .unwrap();

    let error = RuleStateStore::new(
        &RuleStateConfig {
            initial_state: json!({"mode":"safe"}),
            path: Some(path.clone()),
        },
        None,
    )
    .unwrap_err();

    assert!(matches!(
        error,
        PecronError::InvalidInput(message) if message.contains("UTF-8")
    ));
    cleanup_state_path(&path);
}

#[test]
fn legacy_numeric_state_uses_python_integer_and_float_truthiness() {
    let (_lock, _env) = isolated_environment();
    let initial = json!({"mode":"safe"});
    for (label, contents, expected) in [
        (
            "legacy-positive-overflow",
            r#"{"state":1e10000}"#,
            Some("inf"),
        ),
        (
            "legacy-negative-overflow",
            r#"{"state":-1e10000}"#,
            Some("-inf"),
        ),
        ("legacy-underflow", r#"{"state":1e-10000}"#, None),
        (
            "legacy-large-integer",
            r#"{"state":18446744073709551617}"#,
            Some("18446744073709551617"),
        ),
    ] {
        let path = state_path(label);
        fs::write(&path, contents).unwrap();
        let store = load_from(&path, initial.clone());
        if let Some(expected) = expected {
            assert_eq!(
                store.states(),
                &std::collections::BTreeMap::from([("default".to_owned(), expected.to_owned())]),
                "Python's legacy truthiness and str() for {label}"
            );
        } else {
            assert_eq!(
                store.states(),
                &std::collections::BTreeMap::from([("mode".to_owned(), "safe".to_owned())]),
                "Python treats underflowed 0.0 as false for {label}"
            );
        }
        cleanup_state_path(&path);
    }
}

#[test]
fn unreachable_rule_state_path_falls_back_quietly_like_path_exists() {
    let (_lock, _env) = isolated_environment();
    let path = state_path("non-directory-parent");
    let directory = path.parent().unwrap().to_path_buf();
    let file_parent = directory.join("ordinary-file");
    fs::write(&file_parent, b"not a directory").unwrap();

    let unreachable = file_parent.join("state.json");
    let store = load_from(&unreachable, json!({"mode":"safe"}));
    assert_eq!(
        store.states(),
        &std::collections::BTreeMap::from([("mode".to_owned(), "safe".to_owned())]),
        "upstream Path.exists returns false for ENOTDIR and uses configured initial state"
    );

    fs::remove_file(file_parent).unwrap();
    fs::remove_dir(directory).unwrap();
}

#[test]
fn named_state_file_wins_and_legacy_nonempty_file_migrates_with_python_scalar_text() {
    let (_lock, _env) = isolated_environment();
    let path = state_path("named-precedence");
    fs::write(
        &path,
        br#"{"states":{"mode":false,"empty":null},"state":"ignored"}"#,
    )
    .unwrap();
    let store = load_from(&path, json!("initial"));
    assert_eq!(
        store.states(),
        &std::collections::BTreeMap::from([
            ("empty".to_owned(), "None".to_owned()),
            ("mode".to_owned(), "False".to_owned()),
        ]),
        "upstream test_rules_multivar.py named states override the legacy single state"
    );

    fs::write(&path, br#"{"state":"legacy-low","updated_at":"x"}"#).unwrap();
    let migrated = load_from(&path, json!("normal"));
    assert_eq!(
        migrated.states(),
        &std::collections::BTreeMap::from([("default".to_owned(), "legacy-low".to_owned())]),
        "upstream test_legacy_persisted_state_file_is_migrated"
    );
    cleanup_state_path(&path);
}

#[test]
fn initial_and_set_state_values_use_upstream_python_string_conversion() {
    let (_lock, _env) = isolated_environment();
    let path = state_path("python-coercion");
    let mut store = load_from(
        &path,
        json!({"enabled":true,"disabled":false,"missing":null}),
    );
    assert_eq!(
        store.states().get("enabled").map(String::as_str),
        Some("True")
    );
    assert_eq!(
        store.states().get("disabled").map(String::as_str),
        Some("False")
    );
    assert_eq!(
        store.states().get("missing").map(String::as_str),
        Some("None")
    );
    assert!(store.set(&json!({"small":1e-6,"large":1e16})).unwrap());
    assert_eq!(
        store.states().get("small").map(String::as_str),
        Some("1e-06")
    );
    assert_eq!(
        store.states().get("large").map(String::as_str),
        Some("1e+16")
    );
    assert!(
        store
            .set(&json!({"exponent_cutoff":1e-5,"fixed_cutoff":1e-4}))
            .unwrap()
    );
    assert_eq!(
        store.states().get("exponent_cutoff").map(String::as_str),
        Some("1e-05")
    );
    assert_eq!(
        store.states().get("fixed_cutoff").map(String::as_str),
        Some("0.0001")
    );
    let python_sized_numbers: Value = serde_json::from_str(
        r#"{"above_u64":18446744073709551617,"below_i64":-9223372036854775809,"negative_integer_zero":-0,"shortest_float":0.10000000000000001,"integral_float":1.00,"overflowing_float":1e10000}"#,
    )
    .unwrap();
    assert!(store.set(&python_sized_numbers).unwrap());
    for (name, expected) in [
        ("above_u64", "18446744073709551617"),
        ("below_i64", "-9223372036854775809"),
        ("negative_integer_zero", "0"),
        ("shortest_float", "0.1"),
        ("integral_float", "1.0"),
        ("overflowing_float", "inf"),
    ] {
        assert_eq!(
            store.states().get(name).map(String::as_str),
            Some(expected),
            "Python json.loads/str conversion for {name}"
        );
    }
    let tie_case = serde_json::Number::from_f64(f64::from_bits(0x4315_db6e_634c_5f4d)).unwrap();
    assert!(
        store
            .set(&json!({"shortest_tie":Value::Number(tie_case)}))
            .unwrap()
    );
    assert_eq!(
        store.states().get("shortest_tie").map(String::as_str),
        Some("1538060417439699.2")
    );
    assert!(store.set(&json!({"ordered":{"z":true,"a":null}})).unwrap());
    assert_eq!(
        store.states().get("ordered").map(String::as_str),
        Some("{'z': True, 'a': None}")
    );
    assert!(
        store
            .set(&json!({
                "unicode":["\u{00a0}","\u{200b}","\u{0301}","\u{fe0f}"],
                "quotes":["a'b","a\"b","line\nbreak","slash\\path"]
            }))
            .unwrap()
    );
    assert_eq!(
        store.states().get("unicode").map(String::as_str),
        Some("['\\xa0', '\\u200b', '\u{0301}', '\u{fe0f}']")
    );
    assert_eq!(
        store.states().get("quotes").map(String::as_str),
        Some("[\"a'b\", 'a\"b', 'line\\nbreak', 'slash\\\\path']")
    );

    assert!(
        store
            .set(&json!({"enabled":false,"items":["peak",1]}))
            .unwrap()
    );
    assert_eq!(
        store.states().get("enabled").map(String::as_str),
        Some("False")
    );
    assert_eq!(
        store.states().get("items").map(String::as_str),
        Some("['peak', 1]")
    );
    assert!(store.set(&json!(["low", 2])).unwrap());
    assert_eq!(
        store.states().get("default").map(String::as_str),
        Some("['low', 2]"),
        "upstream _set_rule_states wraps every non-dict value in the legacy default variable"
    );
    assert!(store.set(&Value::Null).unwrap());
    assert_eq!(
        store.states().get("default").map(String::as_str),
        Some("None")
    );
    cleanup_state_path(&path);
}

#[test]
fn named_updates_preserve_siblings_skip_noop_writes_and_save_atomically() {
    let (_lock, _env) = isolated_environment();
    let path = state_path("updates");
    let mut store = load_from(&path, json!({"mode":"peak","charge":"idle"}));
    assert!(store.set(&json!({"mode":"on"})).unwrap());
    assert_eq!(store.states().get("mode").map(String::as_str), Some("on"));
    assert_eq!(
        store.states().get("charge").map(String::as_str),
        Some("idle"),
        "upstream test_set_state_named_var_leaves_others_unchanged"
    );

    let saved = fs::read(&path).unwrap();
    let mut document: Value = serde_json::from_slice(&saved).unwrap();
    assert_eq!(document["states"], json!({"mode":"on","charge":"idle"}));
    assert!(document["updated_at"].as_str().is_some());
    document["updated_at"] = json!("no-op-sentinel");
    fs::write(&path, serde_json::to_vec(&document).unwrap()).unwrap();
    let sentinel = fs::read(&path).unwrap();
    assert!(!store.set(&json!({"mode":"on"})).unwrap());
    assert_eq!(
        fs::read(&path).unwrap(),
        sentinel,
        "a noncanonical sentinel catches rewrites even within the same timestamp second"
    );

    let reloaded = load_from(&path, json!("normal"));
    assert_eq!(reloaded.states(), store.states());
    assert_no_temporary_siblings(&path);

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    cleanup_state_path(&path);
}

#[test]
fn failed_atomic_replace_removes_the_temporary_state_file() {
    let (_lock, _env) = isolated_environment();
    let path = state_path("replace-failure");
    fs::create_dir(&path).unwrap();
    let mut store = load_from(&path, json!("normal"));
    assert!(store.set(&json!("low")).is_err());
    assert_eq!(
        store.states().get("default").map(String::as_str),
        Some("normal")
    );
    assert_no_temporary_siblings(&path);
    let _ = fs::remove_dir(&path);
    assert!(store.set(&json!("low")).unwrap());
    assert_eq!(
        store.states().get("default").map(String::as_str),
        Some("low")
    );
    let reloaded = load_from(&path, json!("normal"));
    assert_eq!(
        reloaded.states().get("default").map(String::as_str),
        Some("low")
    );
    cleanup_state_path(&path);
}

fn assert_no_temporary_siblings(path: &Path) {
    let parent = path.parent().unwrap();
    let leftovers = fs::read_dir(parent)
        .unwrap()
        .filter_map(Result::ok)
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|entry| entry.starts_with(".pecron-rules-") && entry.ends_with(".tmp"))
        .collect::<Vec<_>>();
    assert!(
        leftovers.is_empty(),
        "atomic persistence left temporary files: {leftovers:?}"
    );
}
