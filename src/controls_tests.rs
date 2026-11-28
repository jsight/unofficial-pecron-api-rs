use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::sync::{Mutex, watch};

use super::*;

#[derive(Debug, Clone, Copy)]
enum FakeMode {
    Unavailable,
    Apply,
    Mismatch,
}

struct FakeBackend {
    kind: TransportKind,
    device_key: String,
    product_key: String,
    mode: FakeMode,
    values: Arc<Mutex<HashMap<String, Value>>>,
    writes: Arc<Mutex<Vec<i64>>>,
    attempts: Arc<AtomicUsize>,
    reads: Arc<AtomicUsize>,
    events: Arc<Mutex<Vec<TransportKind>>>,
    mismatch_values: HashSet<i64>,
    fail_values: HashSet<i64>,
    fail_reads_on: HashSet<usize>,
}

impl FakeBackend {
    fn new(kind: TransportKind, device_key: &str, mode: FakeMode) -> Self {
        Self {
            kind,
            device_key: device_key.into(),
            product_key: "product-1".into(),
            mode,
            values: Arc::new(Mutex::new(HashMap::new())),
            writes: Arc::new(Mutex::new(Vec::new())),
            attempts: Arc::new(AtomicUsize::new(0)),
            reads: Arc::new(AtomicUsize::new(0)),
            events: Arc::new(Mutex::new(Vec::new())),
            mismatch_values: HashSet::new(),
            fail_values: HashSet::new(),
            fail_reads_on: HashSet::new(),
        }
    }

    async fn with_value(self, code: &str, value: Value) -> Self {
        self.values.lock().await.insert(code.into(), value);
        self
    }

    fn mismatches(mut self, values: impl IntoIterator<Item = i64>) -> Self {
        self.mismatch_values = values.into_iter().collect();
        self
    }

    fn fails(mut self, values: impl IntoIterator<Item = i64>) -> Self {
        self.fail_values = values.into_iter().collect();
        self
    }

    fn fails_read_calls(mut self, calls: impl IntoIterator<Item = usize>) -> Self {
        self.fail_reads_on = calls.into_iter().collect();
        self
    }
}

#[async_trait]
impl ControlBackend for FakeBackend {
    fn kind(&self) -> TransportKind {
        self.kind
    }

    fn supports(&self, device: &Device, _property: &TslProperty, _value: &PropertyValue) -> bool {
        device.device_key == self.device_key && device.product_key == self.product_key
    }

    async fn write(
        &self,
        _device: &Device,
        property: &TslProperty,
        value: &PropertyValue,
        verify: bool,
    ) -> Result<BackendWrite> {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        self.events.lock().await.push(self.kind);
        if matches!(self.mode, FakeMode::Unavailable) {
            return Ok(BackendWrite::Unavailable);
        }
        let integer_value = match value {
            PropertyValue::Integer(value) => Some(*value),
            PropertyValue::Bool(value) => Some(i64::from(*value)),
            PropertyValue::Float(value) => value.parse().ok(),
            PropertyValue::Text(value) => value.parse().ok(),
        };
        if let Some(value) = integer_value {
            self.writes.lock().await.push(value);
            if self.fail_values.contains(&value) {
                return Err(crate::PecronError::Transport(
                    "synthetic write failure".into(),
                ));
            }
        }
        match self.mode {
            FakeMode::Unavailable => {
                unreachable!("unavailable mode returned before recording a write")
            }
            FakeMode::Mismatch => Ok(BackendWrite::Applied {
                verification: ControlVerification::Mismatch,
                ticket: None,
            }),
            FakeMode::Apply => {
                if let Some(value) = integer_value {
                    if !self.mismatch_values.contains(&value) {
                        self.values
                            .lock()
                            .await
                            .insert(property.code.clone(), json!(value));
                    }
                } else if let PropertyValue::Bool(value) = value {
                    self.values
                        .lock()
                        .await
                        .insert(property.code.clone(), json!(value));
                } else if let PropertyValue::Text(value) = value {
                    self.values
                        .lock()
                        .await
                        .insert(property.code.clone(), json!(value));
                }
                Ok(BackendWrite::Applied {
                    verification: if matches!(
                        self.kind,
                        TransportKind::CloudMqtt | TransportKind::CloudRest
                    ) {
                        ControlVerification::AcceptedOnly
                    } else if verify {
                        ControlVerification::Verified
                    } else {
                        ControlVerification::NotRequested
                    },
                    ticket: None,
                })
            }
        }
    }

    async fn read_value(&self, _device: &Device, property: &TslProperty) -> Result<Option<Value>> {
        let read_number = self.reads.fetch_add(1, Ordering::SeqCst) + 1;
        if self.fail_reads_on.contains(&read_number) {
            return Err(crate::PecronError::Transport(
                "synthetic read failure".into(),
            ));
        }
        Ok(self.values.lock().await.get(&property.code).cloned())
    }
}

fn device(key: &str) -> Device {
    Device {
        product_key: "product-1".into(),
        device_key: key.into(),
        ..Device::default()
    }
}

fn bool_property(code: &str, writable: bool) -> TslProperty {
    TslProperty {
        code: code.into(),
        name: code.into(),
        data_type: "BOOL".into(),
        sub_type: if writable { "RW" } else { "R" }.into(),
        writable,
        specs: None,
        enum_values: vec![],
        int_spec: None,
    }
}

fn int_property() -> TslProperty {
    TslProperty {
        code: "limit".into(),
        name: "Limit".into(),
        data_type: "INT".into(),
        sub_type: "RW".into(),
        writable: true,
        specs: None,
        enum_values: vec![],
        int_spec: Some(crate::TslIntSpec {
            min: Some("0".into()),
            max: Some("4".into()),
            step: Some("1".into()),
            unit: Some("A".into()),
        }),
    }
}

fn enum_property() -> TslProperty {
    TslProperty {
        code: "mode".into(),
        name: "Mode".into(),
        data_type: "ENUM".into(),
        sub_type: "RW".into(),
        writable: true,
        specs: None,
        enum_values: vec![
            crate::TslEnumValue {
                value: "0".into(),
                name: "Off".into(),
            },
            crate::TslEnumValue {
                value: "2".into(),
                name: "High".into(),
            },
        ],
        int_spec: None,
    }
}

fn backend(value: FakeBackend) -> Arc<dyn ControlBackend> {
    Arc::new(value)
}

#[tokio::test]
async fn router_uses_ble_then_wifi_and_only_falls_back_when_no_write_was_sent() {
    let ble = FakeBackend::new(TransportKind::Ble, "device-1", FakeMode::Unavailable);
    let events = ble.events.clone();
    let wifi = FakeBackend::new(TransportKind::Wifi, "device-1", FakeMode::Apply);
    let wifi_events = wifi.events.clone();
    let router = ControlRouter::new(vec![backend(wifi), backend(ble)]);
    let property = bool_property("dc_switch_hm", true);
    let result = router
        .set(
            &device("device-1"),
            &property,
            PropertyValue::Bool(true),
            true,
        )
        .await
        .unwrap();

    assert_eq!(result.transport, TransportKind::Wifi);
    assert_eq!(result.verification, ControlVerification::Verified);
    assert_eq!(*events.lock().await, [TransportKind::Ble]);
    assert_eq!(*wifi_events.lock().await, [TransportKind::Wifi]);

    let ble = FakeBackend::new(TransportKind::Ble, "device-1", FakeMode::Mismatch);
    let ble_attempts = ble.attempts.clone();
    let wifi = FakeBackend::new(TransportKind::Wifi, "device-1", FakeMode::Apply);
    let wifi_attempts = wifi.attempts.clone();
    let router = ControlRouter::new(vec![backend(wifi), backend(ble)]);
    let result = router
        .set(
            &device("device-1"),
            &property,
            PropertyValue::Bool(false),
            true,
        )
        .await
        .unwrap();
    assert_eq!(result.transport, TransportKind::Ble);
    assert_eq!(result.verification, ControlVerification::Mismatch);
    assert_eq!(ble_attempts.load(Ordering::SeqCst), 1);
    assert_eq!(wifi_attempts.load(Ordering::SeqCst), 0);

    let ble = FakeBackend::new(TransportKind::Ble, "device-1", FakeMode::Unavailable);
    let wifi = FakeBackend::new(TransportKind::Wifi, "device-1", FakeMode::Unavailable);
    let mqtt = FakeBackend::new(TransportKind::CloudMqtt, "device-1", FakeMode::Apply);
    let mqtt_attempts = mqtt.attempts.clone();
    let rest = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply);
    let rest_attempts = rest.attempts.clone();
    let router = ControlRouter::new(vec![
        backend(rest),
        backend(mqtt),
        backend(wifi),
        backend(ble),
    ]);
    let result = router
        .set(
            &device("device-1"),
            &property,
            PropertyValue::Bool(true),
            true,
        )
        .await
        .unwrap();
    assert_eq!(result.transport, TransportKind::CloudMqtt);
    assert_eq!(result.verification, ControlVerification::AcceptedOnly);
    assert_eq!(mqtt_attempts.load(Ordering::SeqCst), 1);
    assert_eq!(rest_attempts.load(Ordering::SeqCst), 0);

    let mqtt = FakeBackend::new(TransportKind::CloudMqtt, "device-1", FakeMode::Unavailable);
    let rest = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply);
    let router = ControlRouter::new(vec![backend(mqtt), backend(rest)]);
    let result = router
        .set(
            &device("device-1"),
            &property,
            PropertyValue::Bool(false),
            true,
        )
        .await
        .unwrap();
    assert_eq!(result.transport, TransportKind::CloudRest);
}

#[tokio::test]
async fn read_only_wrong_typed_and_out_of_range_writes_never_reach_a_backend() {
    let fake = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply);
    let attempts = fake.attempts.clone();
    let router = ControlRouter::new(vec![backend(fake)]);

    assert!(
        router
            .set(
                &device("device-1"),
                &bool_property("readonly", false),
                PropertyValue::Bool(true),
                true,
            )
            .await
            .is_err()
    );
    let mut malformed_spec = int_property();
    malformed_spec.int_spec.as_mut().unwrap().step = Some("step-secret-like-invalid".into());
    assert!(
        router
            .set(
                &device("device-1"),
                &malformed_spec,
                PropertyValue::Integer(2),
                true,
            )
            .await
            .is_err()
    );
    assert!(
        router
            .set(
                &device("device-1"),
                &int_property(),
                PropertyValue::Text("2".into()),
                true,
            )
            .await
            .is_err()
    );
    assert!(
        router
            .set(
                &device("device-1"),
                &int_property(),
                PropertyValue::Integer(5),
                true,
            )
            .await
            .is_err()
    );
    assert!(
        router
            .set(
                &device("device-2"),
                &int_property(),
                PropertyValue::Integer(2),
                true,
            )
            .await
            .is_err()
    );
    let wrong_product = Device {
        product_key: "product-2".into(),
        device_key: "device-1".into(),
        ..Device::default()
    };
    assert!(
        router
            .set(
                &wrong_product,
                &int_property(),
                PropertyValue::Integer(2),
                true,
            )
            .await
            .is_err()
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 0);
}

#[test]
fn enum_options_integer_range_steps_and_default_local_codes_are_checked() {
    let property = enum_property();
    assert!(validate_control_value(&property, &PropertyValue::Integer(2)).is_ok());
    assert!(validate_control_value(&property, &PropertyValue::Integer(1)).is_err());
    assert!(validate_control_value(&property, &PropertyValue::Text("0".into())).is_ok());
    assert!(validate_control_value(&property, &PropertyValue::Text("other".into())).is_err());
    assert!(validate_control_value(&int_property(), &PropertyValue::Integer(3)).is_ok());
    let mut malformed = int_property();
    malformed.int_spec.as_mut().unwrap().step = Some("not-a-step".into());
    assert!(validate_control_value(&malformed, &PropertyValue::Integer(2)).is_err());
    assert_eq!(normalize_probe_integer(&json!(true)), Some(1));
    assert_eq!(normalize_probe_integer(&json!("enabled")), Some(1));
    assert_eq!(normalize_probe_integer(&json!("2.9")), Some(2));

    let defaults = default_control_datapoints();
    assert_eq!(defaults["ac_switch_hm"], 40);
    assert_eq!(defaults["dc_switch_hm"], 38);
    assert_eq!(defaults["battery_heating_mode"], 91);
    let overrides = json!({
        "custom_toggle": {"id": 120, "type": "BOOL", "access": "RW"},
        "readonly_toggle": {"id": 121, "type": "BOOL", "access": "R"},
        "numeric_control": {"id": 122, "type": "INT", "access": "RW"}
    });
    let mappings = control_datapoints_with_overrides(Some(&overrides)).unwrap();
    assert_eq!(mappings["custom_toggle"], 120);
    assert!(!mappings.contains_key("readonly_toggle"));
    assert!(!mappings.contains_key("numeric_control"));
    let duplicate = json!({"collision": {"id": 40, "type": "BOOL", "access": "RW"}});
    assert!(control_datapoints_with_overrides(Some(&duplicate)).is_err());
}

#[tokio::test]
async fn wifi_backend_is_bound_to_the_exact_product_device_pair_and_tsl_code() {
    let target = device("device-1");
    let transport =
        crate::transport::tcp::LocalTcpTransport::new("127.0.0.1", "AAAAAAAAAAAAAAAAAAAAAA==")
            .unwrap();
    let wifi = WifiControlBackend::new(&target, transport, default_control_datapoints()).unwrap();
    let property = bool_property("dc_switch_hm", true);

    assert!(wifi.supports(&target, &property, &PropertyValue::Bool(true)));
    let wrong_product = Device {
        product_key: "product-2".into(),
        device_key: target.device_key.clone(),
        ..Device::default()
    };
    assert!(!wifi.supports(&wrong_product, &property, &PropertyValue::Bool(true)));
    assert!(!wifi.supports(
        &target,
        &bool_property("unmapped_control", true),
        &PropertyValue::Bool(true)
    ));
    assert!(!wifi.supports(&target, &property, &PropertyValue::Integer(1)));
}

#[tokio::test]
async fn aliases_resolve_to_the_same_tsl_gated_write_path() {
    let fake = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply);
    let router = ControlRouter::new(vec![backend(fake)]);
    let properties = vec![bool_property("ac_switch_hm", true)];
    let result = router
        .set_alias(
            &device("device-1"),
            &properties,
            ControlAlias::Ac,
            true,
            true,
        )
        .await
        .unwrap();
    assert_eq!(result.property_code, "ac_switch_hm");
    assert!(
        router
            .set_alias(&device("device-1"), &[], ControlAlias::Ac, true, true,)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn probe_stops_on_fresh_readback_mismatch_and_restores_original_value() {
    let fake = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply)
        .with_value("limit", json!(0))
        .await
        .mismatches([2]);
    let writes = fake.writes.clone();
    let router = ControlRouter::new(vec![backend(fake)]);
    let (sender, mut receiver) = watch::channel(false);
    let report = router
        .probe_values(
            &device("device-1"),
            &int_property(),
            &ControlProbePolicy {
                min_value: 1,
                max_value: 4,
                max_candidates: 4,
                settle_delay: Duration::ZERO,
                operation_timeout: Duration::from_secs(1),
            },
            &mut receiver,
        )
        .await
        .unwrap();
    drop(sender);

    assert_eq!(report.valid_values, [1]);
    assert_eq!(report.stop_value, Some(2));
    assert_eq!(report.stop_reason, ControlProbeStopReason::Mismatch);
    assert_eq!(report.restoration, ProbeRestoration::Confirmed);
    assert_eq!(*writes.lock().await, [1, 2, 0]);
}

#[tokio::test]
async fn probe_cooperative_cancellation_restores_before_returning() {
    let fake = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply)
        .with_value("limit", json!(0))
        .await;
    let writes = fake.writes.clone();
    let router = Arc::new(ControlRouter::new(vec![backend(fake)]));
    let (sender, mut receiver) = watch::channel(false);
    let device = device("device-1");
    let property = int_property();
    let router_for_probe = router.clone();
    let probe = tokio::spawn(async move {
        router_for_probe
            .probe_values(
                &device,
                &property,
                &ControlProbePolicy {
                    min_value: 1,
                    max_value: 4,
                    max_candidates: 4,
                    settle_delay: Duration::from_millis(30),
                    operation_timeout: Duration::from_secs(1),
                },
                &mut receiver,
            )
            .await
    });
    for _ in 0..100 {
        if !writes.lock().await.is_empty() {
            break;
        }
        tokio::task::yield_now().await;
    }
    sender.send(true).unwrap();
    let report = tokio::time::timeout(Duration::from_secs(2), probe)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    assert_eq!(report.stop_reason, ControlProbeStopReason::Cancelled);
    assert_eq!(report.restoration, ProbeRestoration::Confirmed);
    assert_eq!(*writes.lock().await, [1, 0]);
}

#[tokio::test]
async fn probe_restoration_failure_is_returned_as_an_error() {
    let fake = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply)
        .with_value("limit", json!(0))
        .await
        .fails([0]);
    let router = ControlRouter::new(vec![backend(fake)]);
    let (sender, mut receiver) = watch::channel(false);
    let result = router
        .probe_values(
            &device("device-1"),
            &int_property(),
            &ControlProbePolicy {
                min_value: 1,
                max_value: 1,
                max_candidates: 1,
                settle_delay: Duration::ZERO,
                operation_timeout: Duration::from_secs(1),
            },
            &mut receiver,
        )
        .await;
    drop(sender);

    assert!(matches!(result, Err(crate::PecronError::Command { .. })));
}

#[tokio::test]
async fn probe_restores_after_candidate_write_or_readback_failure_and_at_candidate_cap() {
    let policy = ControlProbePolicy {
        min_value: 1,
        max_value: 4,
        max_candidates: 4,
        settle_delay: Duration::ZERO,
        operation_timeout: Duration::from_secs(1),
    };
    let fake = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply)
        .with_value("limit", json!(0))
        .await
        .fails([2]);
    let writes = fake.writes.clone();
    let router = ControlRouter::new(vec![backend(fake)]);
    let (sender, mut receiver) = watch::channel(false);
    let report = router
        .probe_values(&device("device-1"), &int_property(), &policy, &mut receiver)
        .await
        .unwrap();
    drop(sender);
    assert_eq!(report.stop_reason, ControlProbeStopReason::WriteFailed);
    assert_eq!(*writes.lock().await, [1, 2, 0]);

    let fake = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply)
        .with_value("limit", json!(0))
        .await
        .fails_read_calls([2]);
    let writes = fake.writes.clone();
    let router = ControlRouter::new(vec![backend(fake)]);
    let (sender, mut receiver) = watch::channel(false);
    let report = router
        .probe_values(&device("device-1"), &int_property(), &policy, &mut receiver)
        .await
        .unwrap();
    drop(sender);
    assert_eq!(report.stop_reason, ControlProbeStopReason::ReadbackFailed);
    assert_eq!(*writes.lock().await, [1, 0]);

    let fake = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply)
        .with_value("limit", json!(0))
        .await;
    let writes = fake.writes.clone();
    let router = ControlRouter::new(vec![backend(fake)]);
    let (sender, mut receiver) = watch::channel(false);
    let report = router
        .probe_values(
            &device("device-1"),
            &int_property(),
            &ControlProbePolicy {
                max_candidates: 2,
                ..policy
            },
            &mut receiver,
        )
        .await
        .unwrap();
    drop(sender);
    assert_eq!(report.valid_values, [1, 2]);
    assert_eq!(
        report.stop_reason,
        ControlProbeStopReason::CandidateLimitReached
    );
    assert_eq!(*writes.lock().await, [1, 2, 0]);
}
