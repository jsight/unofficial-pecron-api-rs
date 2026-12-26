use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

#[cfg(feature = "cloud-mqtt")]
use std::collections::VecDeque;

use async_trait::async_trait;
#[cfg(feature = "cloud-mqtt")]
use reqwest::Url;
use serde_json::{Value, json};
use tokio::sync::{Mutex, Notify, oneshot, watch};
#[cfg(feature = "cloud-mqtt")]
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

use super::*;

#[test]
fn upstream_tsl_control_validation_probe_cannot_bypass_access_or_datapoint_limit() {
    let mut property = TslProperty::from_api(&json!({
        "code": "probe_enum", "id": 50, "subType": "R", "dataType": "ENUM",
        "specs": [{"value": "legacy", "name": "Legacy option"}]
    }))
    .unwrap();
    let text = PropertyValue::Text("legacy".into());
    assert!(validate_probe_write_value(&property, &text).is_err());
    property.sub_type = "RW".into();
    property.writable = true;
    assert!(validate_probe_write_value(&property, &text).is_ok());
    assert!(validate_probe_write_value(&property, &PropertyValue::Integer(99)).is_ok());
    property.datapoint_id = Some(8192);
    assert!(validate_probe_write_value(&property, &PropertyValue::Integer(99)).is_err());
}

#[derive(Debug, Clone, Copy)]
enum FakeMode {
    Unavailable,
    Apply,
    Mismatch,
    Error,
}

#[cfg(feature = "cloud-mqtt")]
type ControlTestPublishes = Arc<Mutex<Vec<(String, Vec<u8>, u8)>>>;

#[cfg(feature = "cloud-mqtt")]
#[derive(Clone)]
struct ControlTestMqttConnector {
    scripts: Arc<Mutex<VecDeque<Vec<crate::MqttConnectionEvent>>>>,
    published: ControlTestPublishes,
    block_publish: bool,
    definitely_not_sent: bool,
    synchronously_accept: bool,
    accepted_count: Arc<AtomicUsize>,
}

#[cfg(feature = "cloud-mqtt")]
impl ControlTestMqttConnector {
    fn new(
        scripts: impl IntoIterator<Item = Vec<crate::MqttConnectionEvent>>,
        block_publish: bool,
    ) -> Self {
        Self {
            scripts: Arc::new(Mutex::new(scripts.into_iter().collect())),
            published: Arc::new(Mutex::new(Vec::new())),
            block_publish,
            definitely_not_sent: false,
            synchronously_accept: false,
            accepted_count: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn with_queue_full(mut self) -> Self {
        self.definitely_not_sent = true;
        self
    }

    fn with_synchronous_acceptance(mut self) -> Self {
        self.synchronously_accept = true;
        self
    }
}

#[cfg(feature = "cloud-mqtt")]
#[async_trait]
impl crate::MqttConnector for ControlTestMqttConnector {
    async fn connect(
        &self,
        _config: &crate::CloudMqttConfig,
    ) -> Result<Box<dyn crate::MqttConnection>> {
        let events = self.scripts.lock().await.pop_front().unwrap_or_default();
        Ok(Box::new(ControlTestMqttConnection {
            events: Mutex::new(events.into()),
            published: self.published.clone(),
            block_publish: self.block_publish,
            definitely_not_sent: self.definitely_not_sent,
            synchronously_accept: self.synchronously_accept,
            accepted_count: self.accepted_count.clone(),
        }))
    }
}

#[cfg(feature = "cloud-mqtt")]
struct ControlTestMqttConnection {
    events: Mutex<VecDeque<crate::MqttConnectionEvent>>,
    published: ControlTestPublishes,
    block_publish: bool,
    definitely_not_sent: bool,
    synchronously_accept: bool,
    accepted_count: Arc<AtomicUsize>,
}

#[cfg(feature = "cloud-mqtt")]
#[async_trait]
impl crate::MqttConnection for ControlTestMqttConnection {
    async fn next_event(&mut self) -> Result<crate::MqttConnectionEvent> {
        match self.events.lock().await.pop_front() {
            Some(event) => Ok(event),
            None => std::future::pending().await,
        }
    }

    async fn subscribe(&mut self, _topic: &str, _qos: u8) -> Result<()> {
        Ok(())
    }

    fn try_publish(
        &mut self,
        _topic: &str,
        _payload: &[u8],
        _qos: u8,
    ) -> crate::MqttPublishAdmission {
        if self.definitely_not_sent {
            crate::MqttPublishAdmission::DefinitelyNotSent
        } else if self.synchronously_accept {
            self.accepted_count.fetch_add(1, Ordering::SeqCst);
            crate::MqttPublishAdmission::Accepted
        } else {
            crate::MqttPublishAdmission::Unsupported
        }
    }

    async fn publish(&mut self, topic: &str, payload: Vec<u8>, qos: u8) -> Result<()> {
        if self.definitely_not_sent {
            return Err(crate::PecronError::MqttPublishNotSent {
                message: "synthetic request queue is full".into(),
            });
        }
        self.published
            .lock()
            .await
            .push((topic.to_owned(), payload, qos));
        if self.block_publish {
            std::future::pending().await
        }
        Ok(())
    }

    async fn disconnect(&mut self) -> Result<()> {
        Ok(())
    }
}

#[cfg(feature = "cloud-mqtt")]
fn mqtt_control_config(timeout: Duration) -> crate::CloudMqttConfig {
    mqtt_control_config_for(
        timeout,
        [crate::MqttDevice::new("product-1", "device-1").unwrap()],
    )
}

#[cfg(feature = "cloud-mqtt")]
fn mqtt_control_config_for(
    timeout: Duration,
    devices: impl IntoIterator<Item = crate::MqttDevice>,
) -> crate::CloudMqttConfig {
    let mut config = crate::CloudMqttConfig::new(
        crate::Region::US,
        "synthetic-user",
        "synthetic-token",
        devices,
    )
    .unwrap();
    config.set_command_timeout(timeout).unwrap();
    config.set_reconnect_policy(
        crate::MqttReconnectPolicy::new(Duration::from_secs(1), Duration::from_secs(1)).unwrap(),
    );
    config
}

#[cfg(feature = "cloud-mqtt")]
async fn control_rest_server(
    status: u16,
    body: &'static str,
) -> (Url, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = [0_u8; 4096];
        let _ = stream.read(&mut request).await;
        let reason = if status == 200 { "OK" } else { "Error" };
        let response = format!(
            "HTTP/1.1 {status} {reason}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(response.as_bytes()).await.unwrap();
        stream.shutdown().await.unwrap();
    });
    (Url::parse(&format!("http://{address}/")).unwrap(), task)
}

#[cfg(feature = "cloud-mqtt")]
async fn control_rest_capture_server(
    body: &'static str,
) -> (Url, tokio::task::JoinHandle<Vec<u8>>) {
    control_rest_capture_response(Some((200, body))).await
}

#[cfg(feature = "cloud-mqtt")]
async fn control_rest_capture_response(
    response: Option<(u16, &'static str)>,
) -> (Url, tokio::task::JoinHandle<Vec<u8>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        let mut buffer = [0_u8; 1024];
        loop {
            let read = stream.read(&mut buffer).await.unwrap();
            assert_ne!(read, 0, "client closed before sending its full request");
            request.extend_from_slice(&buffer[..read]);
            let Some(header_end) = request.windows(4).position(|window| window == b"\r\n\r\n")
            else {
                continue;
            };
            let headers = String::from_utf8_lossy(&request[..header_end]);
            let content_length = headers
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().ok())
                        .flatten()
                })
                .unwrap_or(0);
            if request.len() >= header_end + 4 + content_length {
                break;
            }
        }
        if let Some((status, body)) = response {
            let retry_after = if status == 429 {
                "retry-after: 17\r\n"
            } else {
                ""
            };
            let response = format!(
                "HTTP/1.1 {status} Test\r\ncontent-type: application/json\r\ncontent-length: {}\r\n{retry_after}connection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
        }
        stream.shutdown().await.unwrap();
        request
    });
    (Url::parse(&format!("http://{address}/")).unwrap(), task)
}

#[cfg(feature = "cloud-mqtt")]
async fn connected_control_mqtt() -> (
    Arc<ControlTestMqttConnector>,
    crate::CloudMqttHandle,
    watch::Sender<bool>,
    tokio::task::JoinHandle<Result<()>>,
) {
    let connector = Arc::new(ControlTestMqttConnector::new(
        [vec![crate::MqttConnectionEvent::Connected]],
        false,
    ));
    let (session, handle) = crate::CloudMqttSession::with_connector(
        mqtt_control_config(Duration::from_secs(1)),
        connector.clone(),
    );
    let mut events = handle.subscribe();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let runner = tokio::spawn(session.run(shutdown_rx));
    assert_eq!(
        events.recv().await.unwrap(),
        crate::CloudMqttEvent::Connected
    );
    (connector, handle, shutdown_tx, runner)
}

#[cfg(all(feature = "cli", feature = "cloud-mqtt"))]
#[tokio::test]
async fn cli_oneshot_switch_reports_fresh_ac_dc_state_over_mqtt() {
    let (connector, handle, shutdown, runner) = connected_control_mqtt().await;
    let target = device("device-1");
    let cache = Arc::new(crate::MqttStatusCache::default());
    let mqtt = crate::CloudMqttControlBackend::new_for_device(
        handle,
        &target,
        default_control_datapoints(),
    )
    .unwrap()
    .with_status_cache(cache.clone());
    let router = ControlRouter::new(vec![Arc::new(mqtt)]);
    router
        .set(
            &target,
            &bool_property("ac_switch_hm", true),
            PropertyValue::Bool(true),
            true,
        )
        .await
        .unwrap();
    router
        .set(
            &target,
            &bool_property("dc_switch_hm", true),
            PropertyValue::Bool(false),
            true,
        )
        .await
        .unwrap();
    cache
        .record(
            "device-1",
            json!({"ac_switch_hm":true,"dc_switch_hm":false})
                .as_object()
                .unwrap()
                .clone(),
        )
        .await;

    let read = router.read_output_switches(&target);
    let inject = async {
        loop {
            if connector.published.lock().await.len() == 3 {
                break;
            }
            tokio::task::yield_now().await;
        }
        cache
            .record(
                "device-1",
                json!({"dc_switch_hm":true}).as_object().unwrap().clone(),
            )
            .await;
    };
    let (states, ()) = timeout(Duration::from_secs(8), async { tokio::join!(read, inject) })
        .await
        .unwrap();
    assert_eq!(states, (None, Some(true)));
    let publishes = connector.published.lock().await;
    assert_eq!(publishes.len(), 3);
    for ((topic, packet, qos), command) in publishes.iter().zip([0x0013, 0x0013, 0x0011]) {
        assert_eq!(topic, "q/1/d/qdproduct-1device-1/bus");
        assert_eq!(*qos, 1);
        assert_eq!(
            crate::protocol::parse_unstuffed_packet(packet)
                .unwrap()
                .command,
            command
        );
    }
    drop(publishes);
    shutdown.send(true).unwrap();
    runner.await.unwrap().unwrap();
}

#[cfg(feature = "cloud-mqtt")]
static NEXT_MQTT_CONTROL_RULE_STATE: AtomicUsize = AtomicUsize::new(0);

struct FakeBackend {
    kind: TransportKind,
    device_key: String,
    product_key: String,
    mode: FakeMode,
    values: Arc<Mutex<HashMap<String, Value>>>,
    writes: Arc<Mutex<Vec<i64>>>,
    write_values: Arc<Mutex<Vec<PropertyValue>>>,
    attempts: Arc<AtomicUsize>,
    reads: Arc<AtomicUsize>,
    events: Arc<Mutex<Vec<TransportKind>>>,
    mismatch_values: HashSet<i64>,
    fail_values: HashSet<i64>,
    fail_reads_on: HashSet<usize>,
    first_write_gate: Option<Arc<FakeWriteGate>>,
}

struct FakeWriteGate {
    started: Mutex<Option<oneshot::Sender<()>>>,
    release: Notify,
    used: AtomicBool,
}

impl FakeWriteGate {
    fn new() -> (Arc<Self>, oneshot::Receiver<()>) {
        let (started, started_rx) = oneshot::channel();
        (
            Arc::new(Self {
                started: Mutex::new(Some(started)),
                release: Notify::new(),
                used: AtomicBool::new(false),
            }),
            started_rx,
        )
    }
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
            write_values: Arc::new(Mutex::new(Vec::new())),
            attempts: Arc::new(AtomicUsize::new(0)),
            reads: Arc::new(AtomicUsize::new(0)),
            events: Arc::new(Mutex::new(Vec::new())),
            mismatch_values: HashSet::new(),
            fail_values: HashSet::new(),
            fail_reads_on: HashSet::new(),
            first_write_gate: None,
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

    fn with_first_write_gate(mut self, gate: Arc<FakeWriteGate>) -> Self {
        self.first_write_gate = Some(gate);
        self
    }
}

#[async_trait]
impl ControlBackend for FakeBackend {
    fn kind(&self) -> TransportKind {
        self.kind
    }

    fn supports(&self, device: &Device, property: &TslProperty, _value: &PropertyValue) -> bool {
        device.device_key == self.device_key
            && device.product_key == self.product_key
            && (!matches!(self.kind, TransportKind::Ble | TransportKind::Wifi)
                || is_local_boolean_type(&property.data_type))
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
        if matches!(self.mode, FakeMode::Error) {
            return Err(crate::PecronError::Transport(
                "synthetic local transport failure".into(),
            ));
        }
        self.write_values.lock().await.push(value.clone());
        let integer_value = match value {
            PropertyValue::Integer(value) => Some(*value),
            PropertyValue::Bool(value) => Some(i64::from(*value)),
            PropertyValue::Float(value) => value.parse().ok(),
            PropertyValue::Text(value) => value.parse().ok(),
        };
        if let Some(value) = integer_value {
            let gate = if matches!(self.mode, FakeMode::Apply) {
                self.first_write_gate
                    .as_ref()
                    .map(Arc::clone)
                    .filter(|gate| !gate.used.swap(true, Ordering::SeqCst))
            } else {
                None
            };
            if let Some(gate) = gate {
                let values = self.values.clone();
                let writes = self.writes.clone();
                let code = property.code.clone();
                let (finished, finished_rx) = oneshot::channel();
                tokio::spawn(async move {
                    if let Some(started) = gate.started.lock().await.take() {
                        let _ = started.send(());
                    }
                    gate.release.notified().await;
                    writes.lock().await.push(value);
                    values.lock().await.insert(code, json!(value));
                    let _ = finished.send(());
                });
                finished_rx.await.map_err(|_| {
                    crate::PecronError::Transport("synthetic delayed write stopped".into())
                })?;
                return Ok(BackendWrite::Applied {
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
                });
            }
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
            FakeMode::Error => unreachable!("synthetic error returned before applying write"),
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
        datapoint_id: None,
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
        datapoint_id: None,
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
        datapoint_id: None,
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
async fn router_uses_ble_then_wifi_and_falls_through_after_bool_mismatch() {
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
    assert_eq!(result.transport, TransportKind::Wifi);
    assert_eq!(result.verification, ControlVerification::Verified);
    assert_eq!(ble_attempts.load(Ordering::SeqCst), 1);
    assert_eq!(wifi_attempts.load(Ordering::SeqCst), 1);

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
async fn non_bool_controls_try_rest_before_mqtt_and_stop_on_rest_acceptance() {
    let rest = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply);
    let rest_events = rest.events.clone();
    let mqtt = FakeBackend::new(TransportKind::CloudMqtt, "device-1", FakeMode::Apply);
    let mqtt_events = mqtt.events.clone();
    let router = ControlRouter::new(vec![backend(mqtt), backend(rest)]);

    let result = router
        .set(
            &device("device-1"),
            &enum_property(),
            PropertyValue::Integer(2),
            false,
        )
        .await
        .unwrap();

    assert_eq!(result.transport, TransportKind::CloudRest);
    assert_eq!(*rest_events.lock().await, [TransportKind::CloudRest]);
    assert!(mqtt_events.lock().await.is_empty());
}

#[tokio::test]
async fn non_boolean_rest_rejection_falls_back_to_mqtt() {
    let rest = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Unavailable);
    let rest_events = rest.events.clone();
    let mqtt = FakeBackend::new(TransportKind::CloudMqtt, "device-1", FakeMode::Apply);
    let mqtt_events = mqtt.events.clone();
    let router = ControlRouter::new(vec![backend(mqtt), backend(rest)]);

    let result = router
        .set(
            &device("device-1"),
            &enum_property(),
            PropertyValue::Integer(2),
            false,
        )
        .await
        .unwrap();

    assert_eq!(result.transport, TransportKind::CloudMqtt);
    assert_eq!(*rest_events.lock().await, [TransportKind::CloudRest]);
    assert_eq!(*mqtt_events.lock().await, [TransportKind::CloudMqtt]);
}

#[tokio::test]
async fn non_bool_rest_error_does_not_fall_back_to_mqtt() {
    let rest = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Error);
    let rest_events = rest.events.clone();
    let mqtt = FakeBackend::new(TransportKind::CloudMqtt, "device-1", FakeMode::Apply);
    let mqtt_events = mqtt.events.clone();
    let router = ControlRouter::new(vec![backend(mqtt), backend(rest)]);

    let error = router
        .set(
            &device("device-1"),
            &enum_property(),
            PropertyValue::Integer(2),
            false,
        )
        .await
        .unwrap_err();

    assert!(matches!(error, crate::PecronError::Transport(_)));
    assert_eq!(*rest_events.lock().await, [TransportKind::CloudRest]);
    assert!(mqtt_events.lock().await.is_empty());
}

#[tokio::test]
async fn router_bool_local_failures_preserve_mismatch_without_cloud_write() {
    let ble = FakeBackend::new(TransportKind::Ble, "device-1", FakeMode::Mismatch);
    let ble_events = ble.events.clone();
    let wifi = FakeBackend::new(TransportKind::Wifi, "device-1", FakeMode::Error);
    let wifi_events = wifi.events.clone();
    let router = ControlRouter::new(vec![backend(wifi), backend(ble)]);
    let result = router
        .set(
            &device("device-1"),
            &bool_property("dc_switch_hm", true),
            PropertyValue::Bool(true),
            true,
        )
        .await
        .unwrap();

    assert_eq!(result.transport, TransportKind::Ble);
    assert_eq!(result.verification, ControlVerification::Mismatch);
    assert_eq!(*ble_events.lock().await, [TransportKind::Ble]);
    assert_eq!(*wifi_events.lock().await, [TransportKind::Wifi]);
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn router_bool_local_failures_skip_nonexact_types_and_use_cloud() {
    for data_type in ["", "BOOLEAN", "future-type", " BOOL "] {
        let ble = FakeBackend::new(TransportKind::Ble, "device-1", FakeMode::Apply);
        let ble_events = ble.events.clone();
        let wifi = FakeBackend::new(TransportKind::Wifi, "device-1", FakeMode::Apply);
        let wifi_events = wifi.events.clone();
        let mqtt = FakeBackend::new(TransportKind::CloudMqtt, "device-1", FakeMode::Apply);
        let mqtt_events = mqtt.events.clone();
        let router = ControlRouter::new(vec![backend(mqtt), backend(wifi), backend(ble)]);
        let mut property = bool_property("dc_switch_hm", true);
        property.data_type = data_type.into();
        let result = router
            .set(
                &device("device-1"),
                &property,
                PropertyValue::Bool(true),
                true,
            )
            .await
            .unwrap();

        assert_eq!(
            result.transport,
            TransportKind::CloudMqtt,
            "type={data_type:?}"
        );
        assert_eq!(result.verification, ControlVerification::AcceptedOnly);
        assert!(ble_events.lock().await.is_empty(), "type={data_type:?}");
        assert!(wifi_events.lock().await.is_empty(), "type={data_type:?}");
        assert_eq!(*mqtt_events.lock().await, [TransportKind::CloudMqtt]);
    }
}

#[tokio::test]
async fn router_defaults_omitted_control_type_to_local_bool_and_preserves_case_only() {
    let ble = FakeBackend::new(TransportKind::Ble, "device-1", FakeMode::Apply);
    let ble_events = ble.events.clone();
    let router = ControlRouter::new(vec![backend(ble)]);
    let property = TslProperty::from_api(&json!({
        "code": "custom_switch",
        "id": 731,
        "subType": "RW"
    }))
    .unwrap();

    let result = router
        .set(
            &device("device-1"),
            &property,
            PropertyValue::Bool(true),
            true,
        )
        .await
        .unwrap();
    assert_eq!(result.transport, TransportKind::Ble);
    assert_eq!(*ble_events.lock().await, [TransportKind::Ble]);
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn local_verification_mismatch_routes_to_cloud_fallback() {
    let ble = FakeBackend::new(TransportKind::Ble, "device-1", FakeMode::Mismatch);
    let ble_events = ble.events.clone();
    let wifi = FakeBackend::new(TransportKind::Wifi, "device-1", FakeMode::Mismatch);
    let wifi_events = wifi.events.clone();
    let mqtt = FakeBackend::new(TransportKind::CloudMqtt, "device-1", FakeMode::Apply);
    let mqtt_events = mqtt.events.clone();
    let router = ControlRouter::new(vec![backend(mqtt), backend(wifi), backend(ble)]);

    let result = router
        .set(
            &device("device-1"),
            &bool_property("dc_switch_hm", true),
            PropertyValue::Bool(true),
            true,
        )
        .await
        .unwrap();

    assert_eq!(result.transport, TransportKind::CloudMqtt);
    assert_eq!(result.verification, ControlVerification::AcceptedOnly);
    assert_eq!(*ble_events.lock().await, [TransportKind::Ble]);
    assert_eq!(*wifi_events.lock().await, [TransportKind::Wifi]);
    assert_eq!(*mqtt_events.lock().await, [TransportKind::CloudMqtt]);
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn router_bool_local_failures_fall_through_mqtt_then_rest() {
    let ble = FakeBackend::new(TransportKind::Ble, "device-1", FakeMode::Mismatch);
    let ble_events = ble.events.clone();
    let wifi = FakeBackend::new(TransportKind::Wifi, "device-1", FakeMode::Mismatch);
    let wifi_events = wifi.events.clone();
    let mqtt = FakeBackend::new(TransportKind::CloudMqtt, "device-1", FakeMode::Unavailable);
    let mqtt_events = mqtt.events.clone();
    let rest = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply);
    let rest_events = rest.events.clone();
    let router = ControlRouter::new(vec![
        backend(rest),
        backend(mqtt),
        backend(wifi),
        backend(ble),
    ]);
    let result = router
        .set(
            &device("device-1"),
            &bool_property("dc_switch_hm", true),
            PropertyValue::Bool(true),
            true,
        )
        .await
        .unwrap();

    assert_eq!(result.transport, TransportKind::CloudRest);
    assert_eq!(result.verification, ControlVerification::AcceptedOnly);
    assert_eq!(*ble_events.lock().await, [TransportKind::Ble]);
    assert_eq!(*wifi_events.lock().await, [TransportKind::Wifi]);
    assert_eq!(*mqtt_events.lock().await, [TransportKind::CloudMqtt]);
    assert_eq!(*rest_events.lock().await, [TransportKind::CloudRest]);
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn router_bool_local_failures_from_transport_errors_fall_through_to_mqtt() {
    let ble = FakeBackend::new(TransportKind::Ble, "device-1", FakeMode::Error);
    let ble_events = ble.events.clone();
    let wifi = FakeBackend::new(TransportKind::Wifi, "device-1", FakeMode::Error);
    let wifi_events = wifi.events.clone();
    let mqtt = FakeBackend::new(TransportKind::CloudMqtt, "device-1", FakeMode::Apply);
    let mqtt_events = mqtt.events.clone();
    let rest = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply);
    let rest_events = rest.events.clone();
    let router = ControlRouter::new(vec![
        backend(rest),
        backend(mqtt),
        backend(wifi),
        backend(ble),
    ]);
    let result = router
        .set(
            &device("device-1"),
            &bool_property("dc_switch_hm", true),
            PropertyValue::Bool(true),
            true,
        )
        .await
        .unwrap();

    assert_eq!(result.transport, TransportKind::CloudMqtt);
    assert_eq!(result.verification, ControlVerification::AcceptedOnly);
    assert_eq!(*ble_events.lock().await, [TransportKind::Ble]);
    assert_eq!(*wifi_events.lock().await, [TransportKind::Wifi]);
    assert_eq!(*mqtt_events.lock().await, [TransportKind::CloudMqtt]);
    assert!(rest_events.lock().await.is_empty());
}

#[cfg(feature = "cloud-mqtt")]
fn cloud_mqtt_control_backend(handle: crate::CloudMqttHandle) -> Arc<dyn ControlBackend> {
    Arc::new(
        crate::CloudMqttControlBackend::new_for_device(
            handle,
            &device("device-1"),
            HashMap::from([("ac_switch_hm".to_owned(), 40)]),
        )
        .unwrap(),
    )
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn managed_rule_control_catalog_refresh_enables_new_session_control_after_recovery() {
    let connector = Arc::new(ControlTestMqttConnector::new(
        [vec![crate::MqttConnectionEvent::Connected]],
        false,
    ));
    let (mqtt, handle) = crate::CloudMqttSession::with_connector(
        mqtt_control_config(Duration::from_secs(1)),
        connector.clone(),
    );
    let (shutdown, shutdown_receiver) = watch::channel(false);
    let runner = tokio::spawn(mqtt.run(shutdown_receiver));
    let mut events = handle.subscribe();
    assert_eq!(
        events.recv().await.unwrap(),
        crate::CloudMqttEvent::Connected
    );

    let session = crate::CloudMqttControlSession::default();
    let backend = Arc::new(
        crate::CloudMqttControlBackend::new_for_device_session(
            session.clone(),
            &device("device-1"),
            HashMap::new(),
        )
        .unwrap(),
    );
    let router = ControlRouter::new(vec![backend]);
    let property = bool_property("ac_switch_hm", true);
    assert!(
        router
            .set(
                &device("device-1"),
                &property,
                PropertyValue::Bool(true),
                false
            )
            .await
            .is_err(),
        "cloud route stays unavailable before recovery attaches a session"
    );

    session
        .replace_device_datapoints("device-1", HashMap::from([("ac_switch_hm".to_owned(), 47)]))
        .await;
    session.replace(Some(handle)).await;
    let result = router
        .set(
            &device("device-1"),
            &property,
            PropertyValue::Bool(true),
            false,
        )
        .await
        .unwrap();
    assert_eq!(result.transport, TransportKind::CloudMqtt);
    let published = connector.published.lock().await;
    assert_eq!(published.len(), 1);
    let ttlv = crate::protocol::parse_unstuffed_packet(&published[0].1).unwrap();
    assert_eq!(
        crate::protocol::parse_fields(&ttlv.payload).unwrap()[0].id,
        47,
        "recovered datapoint map enables a control absent at startup"
    );
    drop(published);

    session.replace(None).await;
    assert!(
        router
            .set(
                &device("device-1"),
                &property,
                PropertyValue::Bool(true),
                false
            )
            .await
            .is_err(),
        "cloud route stops using a session after runtime shutdown"
    );
    let _ = shutdown.send(true);
    runner.await.unwrap().unwrap();
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test(start_paused = true)]
async fn mqtt_control_publish_timeout_falls_back_to_rest_before_publish() {
    let connector = Arc::new(ControlTestMqttConnector::new(
        [
            vec![
                crate::MqttConnectionEvent::Connected,
                crate::MqttConnectionEvent::Disconnected {
                    reason: "synthetic outage".into(),
                },
            ],
            vec![crate::MqttConnectionEvent::Connected],
        ],
        false,
    ));
    let (session, handle) = crate::CloudMqttSession::with_connector(
        mqtt_control_config(Duration::from_millis(100)),
        connector.clone(),
    );
    let mut events = handle.subscribe();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let runner = tokio::spawn(session.run(shutdown_rx));
    assert_eq!(
        events.recv().await.unwrap(),
        crate::CloudMqttEvent::Connected
    );
    assert!(matches!(
        events.recv().await.unwrap(),
        crate::CloudMqttEvent::Disconnected { .. }
    ));

    let rest = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply);
    let rest_attempts = rest.attempts.clone();
    let router = ControlRouter::new(vec![cloud_mqtt_control_backend(handle), backend(rest)]);
    let result = router
        .set(
            &device("device-1"),
            &bool_property("ac_switch_hm", true),
            PropertyValue::Bool(true),
            true,
        )
        .await
        .unwrap();
    assert_eq!(result.transport, TransportKind::CloudRest);
    assert_eq!(rest_attempts.load(Ordering::SeqCst), 1);
    assert!(connector.published.lock().await.is_empty());

    tokio::time::advance(Duration::from_secs(1)).await;
    assert_eq!(
        events.recv().await.unwrap(),
        crate::CloudMqttEvent::Connected
    );
    tokio::task::yield_now().await;
    assert!(connector.published.lock().await.is_empty());
    shutdown_tx.send(true).unwrap();
    runner.await.unwrap().unwrap();
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn mqtt_control_publish_adapter_queue_full_allows_rest_fallback() {
    let connector = Arc::new(
        ControlTestMqttConnector::new([vec![crate::MqttConnectionEvent::Connected]], false)
            .with_queue_full(),
    );
    let (session, handle) = crate::CloudMqttSession::with_connector(
        mqtt_control_config(Duration::from_secs(1)),
        connector.clone(),
    );
    let mut events = handle.subscribe();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let runner = tokio::spawn(session.run(shutdown_rx));
    assert_eq!(
        events.recv().await.unwrap(),
        crate::CloudMqttEvent::Connected
    );

    let rest = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply);
    let rest_attempts = rest.attempts.clone();
    let router = ControlRouter::new(vec![cloud_mqtt_control_backend(handle), backend(rest)]);
    let result = router
        .set(
            &device("device-1"),
            &bool_property("ac_switch_hm", true),
            PropertyValue::Bool(true),
            true,
        )
        .await
        .unwrap();
    assert_eq!(result.transport, TransportKind::CloudRest);
    assert_eq!(rest_attempts.load(Ordering::SeqCst), 1);
    assert!(connector.published.lock().await.is_empty());
    shutdown_tx.send(true).unwrap();
    runner.await.unwrap().unwrap();
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test(start_paused = true)]
async fn mqtt_control_publish_deadline_racing_queue_full_still_falls_back_to_rest() {
    let connector = Arc::new(
        ControlTestMqttConnector::new([vec![crate::MqttConnectionEvent::Connected]], false)
            .with_queue_full(),
    );
    let (mut session, handle) = crate::CloudMqttSession::with_connector(
        mqtt_control_config(Duration::from_millis(100)),
        connector.clone(),
    );
    let admission_gate = crate::cloud::mqtt::PublishTestGate::new();
    session.pause_after_sync_admission_for_test(admission_gate.clone());
    let mut events = handle.subscribe();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let runner = tokio::spawn(session.run(shutdown_rx));
    assert_eq!(
        events.recv().await.unwrap(),
        crate::CloudMqttEvent::Connected
    );

    let rest = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply);
    let rest_attempts = rest.attempts.clone();
    let _session_handle = handle.clone();
    let router = ControlRouter::new(vec![cloud_mqtt_control_backend(handle), backend(rest)]);
    let control = tokio::spawn(async move {
        router
            .set(
                &device("device-1"),
                &bool_property("ac_switch_hm", true),
                PropertyValue::Bool(true),
                true,
            )
            .await
    });

    admission_gate.wait_until_reached().await;
    tokio::time::advance(Duration::from_millis(100)).await;
    tokio::task::yield_now().await;
    assert!(
        !control.is_finished(),
        "deadline must wait for the in-progress synchronous admission result"
    );
    admission_gate.resume();

    let result = control.await.unwrap().unwrap();
    assert_eq!(result.transport, TransportKind::CloudRest);
    assert_eq!(rest_attempts.load(Ordering::SeqCst), 1);
    assert!(connector.published.lock().await.is_empty());
    shutdown_tx.send(true).unwrap();
    runner.await.unwrap().unwrap();
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test(start_paused = true)]
async fn mqtt_control_publish_admission_stamp_is_stable_when_result_delivery_is_late() {
    let connector = Arc::new(
        ControlTestMqttConnector::new([vec![crate::MqttConnectionEvent::Connected]], false)
            .with_synchronous_acceptance(),
    );
    let (mut session, handle) = crate::CloudMqttSession::with_connector(
        mqtt_control_config(Duration::from_millis(100)),
        connector.clone(),
    );
    let admission_gate = crate::cloud::mqtt::PublishTestGate::new();
    session.pause_after_sync_admission_for_test(admission_gate.clone());
    let mut events = handle.subscribe();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let runner = tokio::spawn(session.run(shutdown_rx));
    assert_eq!(
        events.recv().await.unwrap(),
        crate::CloudMqttEvent::Connected
    );

    let rest = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply);
    let rest_attempts = rest.attempts.clone();
    let _session_handle = handle.clone();
    let router = ControlRouter::new(vec![cloud_mqtt_control_backend(handle), backend(rest)]);
    let control = tokio::spawn(async move {
        router
            .set(
                &device("device-1"),
                &bool_property("ac_switch_hm", true),
                PropertyValue::Bool(true),
                true,
            )
            .await
    });

    admission_gate.wait_until_reached().await;
    tokio::time::advance(Duration::from_millis(100)).await;
    tokio::task::yield_now().await;
    assert!(
        !control.is_finished(),
        "deadline must wait for the in-progress synchronous admission result"
    );
    admission_gate.resume();

    let result = control.await.unwrap().unwrap();
    assert_eq!(result.transport, TransportKind::CloudMqtt);
    assert_eq!(rest_attempts.load(Ordering::SeqCst), 0);
    assert_eq!(connector.accepted_count.load(Ordering::SeqCst), 1);
    shutdown_tx.send(true).unwrap();
    runner.await.unwrap().unwrap();
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test(start_paused = true)]
async fn mqtt_control_publish_indeterminate_does_not_fall_back_to_rest() {
    let connector = Arc::new(ControlTestMqttConnector::new(
        [vec![crate::MqttConnectionEvent::Connected]],
        true,
    ));
    let (session, handle) = crate::CloudMqttSession::with_connector(
        mqtt_control_config(Duration::from_millis(100)),
        connector.clone(),
    );
    let mut events = handle.subscribe();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let runner = tokio::spawn(session.run(shutdown_rx));
    assert_eq!(
        events.recv().await.unwrap(),
        crate::CloudMqttEvent::Connected
    );

    let rest = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply);
    let rest_attempts = rest.attempts.clone();
    let router = ControlRouter::new(vec![cloud_mqtt_control_backend(handle), backend(rest)]);
    let result = router
        .set(
            &device("device-1"),
            &bool_property("ac_switch_hm", true),
            PropertyValue::Bool(true),
            true,
        )
        .await;
    assert!(matches!(
        result,
        Err(crate::PecronError::MqttPublishIndeterminate { .. })
    ));
    assert_eq!(rest_attempts.load(Ordering::SeqCst), 0);
    assert_eq!(connector.published.lock().await.len(), 1);
    assert_eq!(connector.published.lock().await[0].2, 1);
    shutdown_tx.send(true).unwrap();
    runner.await.unwrap().unwrap();
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test(start_paused = true)]
async fn mqtt_control_publish_timeout_does_not_prevent_later_rule_from_running() {
    let connector = Arc::new(ControlTestMqttConnector::new(
        [vec![crate::MqttConnectionEvent::Connected]],
        true,
    ));
    let (session, handle) = crate::CloudMqttSession::with_connector(
        mqtt_control_config(Duration::from_millis(100)),
        connector.clone(),
    );
    let mut events = handle.subscribe();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let runner = tokio::spawn(session.run(shutdown_rx));
    assert_eq!(
        events.recv().await.unwrap(),
        crate::CloudMqttEvent::Connected
    );

    let rest = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply);
    let rest_attempts = rest.attempts.clone();
    let router = Arc::new(ControlRouter::new(vec![
        cloud_mqtt_control_backend(handle),
        backend(rest),
    ]));
    let mut routed = crate::RoutedRuleExecutor::new(router);
    routed.register_device(
        device("device-1"),
        vec![bool_property("ac_switch_hm", true)],
    );
    let state_path = std::env::temp_dir().join(format!(
        "gur-mqtt-control-rule-state-{}-{}.json",
        std::process::id(),
        NEXT_MQTT_CONTROL_RULE_STATE.fetch_add(1, Ordering::Relaxed)
    ));
    let mut engine = crate::AutomationEngine::new(
        vec![
            crate::RuleConfig {
                name: "timed-out-mqtt-control".into(),
                device_key: None,
                condition: json!({"battery_below": 80}),
                action: json!({"set_ac": true}),
                cooldown_minutes: Some(0),
            },
            crate::RuleConfig {
                name: "continue-after-timeout".into(),
                device_key: None,
                condition: json!({"battery_below": 80}),
                action: json!({"set_state": {"continued": "yes"}}),
                cooldown_minutes: Some(0),
            },
        ],
        crate::RuleStateConfig {
            initial_state: json!("normal"),
            path: Some(state_path.clone()),
        },
        None,
    )
    .unwrap();
    let telemetry = json!({"voltage": 52.0});
    let outcomes = engine
        .evaluate(
            crate::RuleEvaluationContext {
                device_key: "device-1",
                telemetry: &telemetry,
                battery_percent: 50,
                now_unix_seconds: 1_800_000_000.0,
                local_time: "07:00",
                init: false,
            },
            &[crate::RuleDevice::new(
                "device-1",
                ["ac_switch_hm".to_owned()],
            )],
            &routed,
        )
        .await;
    assert!(outcomes[0].error.is_some());
    assert_eq!(outcomes[1].actions_completed, ["set_state"]);
    assert!(outcomes[1].error.is_none());
    assert_eq!(rest_attempts.load(Ordering::SeqCst), 0);
    assert_eq!(connector.published.lock().await.len(), 1);
    let _ = std::fs::remove_file(state_path);
    shutdown_tx.send(true).unwrap();
    runner.await.unwrap().unwrap();
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn mqtt_control_publish_connected_qos1_returns_accepted_only() {
    let connector = Arc::new(ControlTestMqttConnector::new(
        [vec![crate::MqttConnectionEvent::Connected]],
        false,
    ));
    let (session, handle) = crate::CloudMqttSession::with_connector(
        mqtt_control_config(Duration::from_secs(1)),
        connector.clone(),
    );
    let mut events = handle.subscribe();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let runner = tokio::spawn(session.run(shutdown_rx));
    assert_eq!(
        events.recv().await.unwrap(),
        crate::CloudMqttEvent::Connected
    );

    let rest = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply);
    let rest_attempts = rest.attempts.clone();
    let router = ControlRouter::new(vec![cloud_mqtt_control_backend(handle), backend(rest)]);
    let result = router
        .set(
            &device("device-1"),
            &bool_property("ac_switch_hm", true),
            PropertyValue::Bool(true),
            true,
        )
        .await
        .unwrap();
    assert_eq!(result.transport, TransportKind::CloudMqtt);
    assert_eq!(result.verification, ControlVerification::AcceptedOnly);
    assert_eq!(rest_attempts.load(Ordering::SeqCst), 0);
    let published = connector.published.lock().await;
    assert_eq!(published.len(), 1);
    assert_eq!(published[0].0, "q/1/d/qdproduct-1device-1/bus");
    assert_eq!(published[0].2, 1);
    shutdown_tx.send(true).unwrap();
    drop(published);
    runner.await.unwrap().unwrap();
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn mqtt_control_writes_use_selected_tsl_ids_and_bind_maps_per_device() {
    let connector = Arc::new(ControlTestMqttConnector::new(
        [vec![crate::MqttConnectionEvent::Connected]],
        false,
    ));
    let config = mqtt_control_config_for(
        Duration::from_secs(1),
        [
            crate::MqttDevice::new("product-1", "device-1").unwrap(),
            crate::MqttDevice::new("product-1", "device-2").unwrap(),
            crate::MqttDevice::new("product-1", "device-3").unwrap(),
        ],
    );
    let (session, handle) = crate::CloudMqttSession::with_connector(config, connector.clone());
    let mut events = handle.subscribe();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let runner = tokio::spawn(session.run(shutdown_rx));
    assert_eq!(
        events.recv().await.unwrap(),
        crate::CloudMqttEvent::Connected
    );

    let property_one = TslProperty::from_api(&json!({
        "code": "custom_switch", "id": 731, "dataType": "BOOL", "subType": "RW"
    }))
    .unwrap();
    let property_two = TslProperty::from_api(&json!({
        "code": "custom_switch", "id": 732, "dataType": "future-type", "subType": "RW"
    }))
    .unwrap();
    let property_three = TslProperty::from_api(&json!({
        "code": "low_id_switch", "id": 31, "dataType": "BOOL", "subType": "RW"
    }))
    .unwrap();
    let device_one = device("device-1");
    let device_two = device("device-2");
    let device_three = device("device-3");
    let backend_one = Arc::new(
        crate::CloudMqttControlBackend::new_for_device(
            handle.clone(),
            &device_one,
            control_datapoints_for_tsl(std::slice::from_ref(&property_one), None).unwrap(),
        )
        .unwrap(),
    );
    let backend_two = Arc::new(
        crate::CloudMqttControlBackend::new_for_device(
            handle.clone(),
            &device_two,
            control_datapoints_for_tsl(std::slice::from_ref(&property_two), None).unwrap(),
        )
        .unwrap(),
    );
    let backend_three = Arc::new(
        crate::CloudMqttControlBackend::new_for_device(
            handle.clone(),
            &device_three,
            control_datapoints_for_tsl(std::slice::from_ref(&property_three), None).unwrap(),
        )
        .unwrap(),
    );
    assert!(!backend_one.supports(&device_two, &property_one, &PropertyValue::Bool(true)));
    let wrong_product = Device {
        product_key: "product-2".into(),
        device_key: "device-1".into(),
        ..Device::default()
    };
    assert!(!backend_one.supports(&wrong_product, &property_one, &PropertyValue::Bool(true)));
    assert!(
        crate::CloudMqttControlBackend::new_for_device(
            handle.clone(),
            &wrong_product,
            control_datapoints_for_tsl(std::slice::from_ref(&property_one), None).unwrap(),
        )
        .is_err()
    );

    let router_one = ControlRouter::new(vec![backend_one]);
    assert!(
        router_one
            .set(&device_two, &property_one, PropertyValue::Bool(true), false,)
            .await
            .is_err()
    );
    assert!(connector.published.lock().await.is_empty());
    let result_one = router_one
        .set(&device_one, &property_one, PropertyValue::Bool(true), false)
        .await
        .unwrap();
    assert_eq!(result_one.transport, TransportKind::CloudMqtt);

    let router_two = ControlRouter::new(vec![backend_two]);
    let result_two = router_two
        .set(
            &device_two,
            &property_two,
            PropertyValue::Bool(false),
            false,
        )
        .await
        .unwrap();
    assert_eq!(result_two.transport, TransportKind::CloudMqtt);

    let router_three = ControlRouter::new(vec![backend_three]);
    let result_three = router_three
        .set(
            &device_three,
            &property_three,
            PropertyValue::Bool(false),
            false,
        )
        .await
        .unwrap();
    assert_eq!(result_three.transport, TransportKind::CloudMqtt);

    let published = connector.published.lock().await;
    assert_eq!(published.len(), 3);
    assert_eq!(published[0].2, 1);
    let packet_one = crate::protocol::parse_unstuffed_packet(&published[0].1).unwrap();
    assert_eq!(packet_one.command, 0x0013);
    assert_eq!(
        crate::protocol::parse_fields(&packet_one.payload).unwrap(),
        [crate::protocol::TtlvField {
            id: 731,
            value: crate::protocol::TtlvValue::Bool(true)
        }]
    );
    assert_eq!(published[1].2, 1);
    let packet_two = crate::protocol::parse_unstuffed_packet(&published[1].1).unwrap();
    assert_eq!(packet_two.command, 0x0013);
    assert_eq!(
        crate::protocol::parse_fields(&packet_two.payload).unwrap(),
        [crate::protocol::TtlvField {
            id: 732,
            value: crate::protocol::TtlvValue::Bool(false)
        }]
    );
    let packet_three = crate::protocol::parse_unstuffed_packet(&published[2].1).unwrap();
    assert_eq!(packet_three.command, 0x0013);
    assert_eq!(packet_three.payload, [0xf8]); // MQTT keeps minimal-width TTLV tags.
    shutdown_tx.send(true).unwrap();
    drop(published);
    runner.await.unwrap().unwrap();
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn mqtt_control_backend_writes_typed_enum_ttlv_for_numeric_controls() {
    let connector = Arc::new(ControlTestMqttConnector::new(
        [vec![crate::MqttConnectionEvent::Connected]],
        false,
    ));
    let (session, handle) = crate::CloudMqttSession::with_connector(
        mqtt_control_config(Duration::from_secs(1)),
        connector.clone(),
    );
    let mut events = handle.subscribe();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let runner = tokio::spawn(session.run(shutdown_rx));
    assert_eq!(
        events.recv().await.unwrap(),
        crate::CloudMqttEvent::Connected
    );

    let backend = crate::CloudMqttControlBackend::new_for_device(
        handle,
        &device("device-1"),
        HashMap::from([("mode".to_owned(), 51)]),
    )
    .unwrap();
    let router = ControlRouter::new(vec![Arc::new(backend)]);
    let result = router
        .set(
            &device("device-1"),
            &enum_property(),
            PropertyValue::Integer(2),
            false,
        )
        .await
        .unwrap();
    assert_eq!(result.transport, TransportKind::CloudMqtt);

    let published = connector.published.lock().await;
    assert_eq!(published.len(), 1);
    assert_eq!(published[0].0, "q/1/d/qdproduct-1device-1/bus");
    assert_eq!(published[0].2, 1);
    let packet = crate::protocol::parse_unstuffed_packet(&published[0].1).unwrap();
    assert_eq!(packet.command, 0x0013);
    assert_eq!(packet.payload, [0x01, 0x9a, 0x02]);
    drop(published);
    shutdown_tx.send(true).unwrap();
    runner.await.unwrap().unwrap();
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn composed_rest_code_200_stops_before_mqtt_even_without_device_result() {
    for body in [r#"{"code":200}"#, r#"{"code":200.0}"#, r#"{"code":2e2}"#] {
        let (endpoint, server) = control_rest_server(200, body).await;
        let mut client = crate::CloudClient::with_test_endpoint(crate::Region::US, endpoint);
        client.set_test_access_token("synthetic-token");
        let rest = Arc::new(crate::CloudRestControlBackend::new(Arc::new(client)));
        let (connector, handle, shutdown, runner) = connected_control_mqtt().await;
        let mqtt = crate::CloudMqttControlBackend::new_for_device(
            handle,
            &device("device-1"),
            HashMap::from([("mode".to_owned(), 51)]),
        )
        .unwrap();
        let router = ControlRouter::new(vec![Arc::new(mqtt), rest]);
        let result = router
            .set(
                &device("device-1"),
                &enum_property(),
                PropertyValue::Integer(2),
                false,
            )
            .await
            .unwrap();
        assert_eq!(result.transport, TransportKind::CloudRest);
        assert!(connector.published.lock().await.is_empty());
        server.await.unwrap();
        shutdown.send(true).unwrap();
        runner.await.unwrap().unwrap();
    }
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn recovered_numeric_switch_aliases_keep_boolean_values_in_rest_payloads() {
    for (code, data_type, alias) in [
        ("ac_switch_hm", "INT", crate::ControlAlias::Ac),
        ("dc_switch_hm", "ENUM", crate::ControlAlias::Dc),
        ("ups_status_hm", "LONG", crate::ControlAlias::Ups),
    ] {
        for (integer, expected) in [(0, false), (1, true)] {
            let (endpoint, server) = control_rest_capture_server(r#"{"code":200}"#).await;
            let mut client = crate::CloudClient::with_test_endpoint(crate::Region::US, endpoint);
            client.set_test_access_token("synthetic-token");
            let backend = crate::CloudRestControlBackend::new(Arc::new(client));
            let property = crate::TslProperty::from_api(&json!({
                "code": code,
                "id": 47,
                "dataType": data_type,
                "subType": "RW",
                "specs": [
                    {"value": 0, "name": "Off"},
                    {"value": 1, "name": "On"}
                ]
            }))
            .unwrap();
            let routed = Arc::new(crate::ControlRouter::new(vec![Arc::new(backend)]));
            let mut executor = crate::RoutedRuleExecutor::new_for_devices();
            executor.register_device_with_router(
                device("device-1"),
                vec![property.clone()],
                routed.clone(),
            );
            crate::RuleActionExecutor::set_control(&executor, "device-1", alias, expected)
                .await
                .unwrap();

            let request = server.await.unwrap();
            let request = String::from_utf8(request).unwrap();
            let (_, request_body) = request.split_once("\r\n\r\n").unwrap();
            let request_body: Value = serde_json::from_str(request_body).unwrap();
            let data: Vec<Value> =
                serde_json::from_str(request_body["data"].as_str().unwrap()).unwrap();
            assert_eq!(data, [json!({(code): expected})]);

            // An explicit integer property write keeps its caller-provided
            // JSON type even though the property code is also a rule switch.
            let (endpoint, server) = control_rest_capture_server(r#"{"code":200}"#).await;
            let mut client = crate::CloudClient::with_test_endpoint(crate::Region::US, endpoint);
            client.set_test_access_token("synthetic-token");
            let backend = crate::CloudRestControlBackend::new(Arc::new(client));
            let explicit_router = crate::ControlRouter::new(vec![Arc::new(backend)]);
            explicit_router
                .set(
                    &device("device-1"),
                    &property,
                    PropertyValue::Integer(integer),
                    false,
                )
                .await
                .unwrap();
            let request = server.await.unwrap();
            let request = String::from_utf8(request).unwrap();
            let (_, request_body) = request.split_once("\r\n\r\n").unwrap();
            let request_body: Value = serde_json::from_str(request_body).unwrap();
            let data: Vec<Value> =
                serde_json::from_str(request_body["data"].as_str().unwrap()).unwrap();
            assert_eq!(data, [json!({(code): integer})]);
        }
    }
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn control_aliases_honor_numeric_tsl_and_preserve_rest_bool() {
    let target = device("device-1");
    for (alias, data_type, datapoint, tag_lo) in [
        (ControlAlias::Ac, "INT", 47, 0x7a),
        (ControlAlias::Dc, "ENUM", 48, 0x82),
        (ControlAlias::Ups, "LONG", 49, 0x8a),
    ] {
        for (enabled, accepted) in [(true, true), (false, false), (true, false)] {
            let response = if accepted {
                r#"{"code":200}"#
            } else {
                r#"{"code":4007}"#
            };
            let (endpoint, server) = control_rest_capture_server(response).await;
            let mut client = crate::CloudClient::with_test_endpoint(crate::Region::US, endpoint);
            client.set_test_access_token("synthetic-token");
            let rest = CloudRestControlBackend::new(Arc::new(client));
            let (connector, handle, shutdown, runner) = connected_control_mqtt().await;
            let code = alias.code();
            let mqtt = crate::CloudMqttControlBackend::new_for_device(
                handle,
                &target,
                HashMap::from([(code.into(), datapoint)]),
            )
            .unwrap();
            let local = FakeBackend::new(TransportKind::Ble, "device-1", FakeMode::Apply);
            let attempts = local.attempts.clone();
            let router = ControlRouter::new(vec![backend(local), Arc::new(mqtt), Arc::new(rest)]);
            let property = TslProperty::from_api(&json!({
                "code":code, "id":datapoint, "dataType":data_type, "subType":"RW"
            }))
            .unwrap();
            let result = router
                .set_alias(&target, &[property], alias, enabled, true)
                .await
                .unwrap();
            assert_eq!(result.property_code, code);
            assert_eq!(result.value, PropertyValue::Integer(i64::from(enabled)));
            assert_eq!(
                result.transport,
                if accepted {
                    TransportKind::CloudRest
                } else {
                    TransportKind::CloudMqtt
                }
            );
            assert_eq!(attempts.load(Ordering::SeqCst), 0);
            let request = String::from_utf8(server.await.unwrap()).unwrap();
            let body: Value =
                serde_json::from_str(request.split_once("\r\n\r\n").unwrap().1).unwrap();
            let data: Value = serde_json::from_str(body["data"].as_str().unwrap()).unwrap();
            assert_eq!(data, json!([{(code):enabled}]));
            let publishes = connector.published.lock().await;
            assert_eq!(publishes.len(), usize::from(!accepted));
            if let Some((topic, bytes, qos)) = publishes.first() {
                assert_eq!(topic, "q/1/d/qdproduct-1device-1/bus");
                assert_eq!(*qos, 1);
                let packet = crate::protocol::parse_unstuffed_packet(bytes).unwrap();
                assert_eq!(packet.command, 0x0013);
                assert_eq!(packet.payload, [0x01, tag_lo, u8::from(enabled)]);
            }
            drop(publishes);
            shutdown.send(true).unwrap();
            runner.await.unwrap().unwrap();
        }
    }
}

#[tokio::test]
async fn control_unknown_type_routing_preserves_missing_and_explicit_descriptors() {
    let mut cases = vec![
        (
            TslProperty::from_api(&json!({"code":"ac_switch_hm","id":742,"subType":"RW"})).unwrap(),
            true,
        ),
        (
            serde_json::from_value(json!({
                "code":"ac_switch_hm","id":742,"name":"Cached","sub_type":"RW","writable":true
            }))
            .unwrap(),
            true,
        ),
    ];
    for value in [
        json!("vendorSwitch"),
        json!(""),
        json!("BOOLEAN"),
        json!(" BOOL "),
        Value::Null,
        json!({"type":true}),
    ] {
        let live = TslProperty::from_api(&json!({
            "code":"ac_switch_hm","id":742,"subType":"RW","dataType":value.clone()
        }))
        .unwrap();
        let cached: std::result::Result<TslProperty, _> = serde_json::from_value(json!({
            "code":"ac_switch_hm","id":742,"name":"Cached","sub_type":"RW","writable":true,"data_type":value
        }));
        cases.push((live, false));
        if value.is_string() {
            cases.push((cached.unwrap(), false));
        } else {
            assert!(cached.is_err());
        }
    }
    let target = device("device-1");
    for (property, local) in cases {
        let wifi = FakeBackend::new(TransportKind::Wifi, "device-1", FakeMode::Apply);
        let ble = FakeBackend::new(TransportKind::Ble, "device-1", FakeMode::Apply);
        let rest = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply);
        let mqtt = FakeBackend::new(TransportKind::CloudMqtt, "device-1", FakeMode::Apply);
        let count = rest.attempts.clone();
        let router = ControlRouter::new(vec![
            backend(wifi),
            backend(ble),
            backend(rest),
            backend(mqtt),
        ]);
        let result = router
            .set_alias(&target, &[property], ControlAlias::Ac, true, true)
            .await
            .unwrap();
        assert_eq!(
            result.transport,
            if local {
                TransportKind::Ble
            } else {
                TransportKind::CloudRest
            }
        );
        assert_eq!(count.load(Ordering::SeqCst), usize::from(!local));
    }
    assert!(TslProperty::from_api(&json!({"code":"custom","id":"742","subType":"RW"})).is_none());
    assert!(
        serde_json::from_value::<TslProperty>(json!({
            "code":"custom","id":"742","name":"Malformed","sub_type":"RW","writable":true
        }))
        .is_err()
    );
    assert!(
        serde_json::from_value::<TslProperty>(json!({
            "code":"custom","id":8192,"name":"Malformed","sub_type":"RW","writable":true
        }))
        .is_err()
    );
    let cached_nested = serde_json::from_value::<TslProperty>(json!({
        "code":"custom","id":742,"name":"Malformed type","sub_type":"RW","writable":true,
        "data_type":{"type":"BOOL"},
    }));
    assert!(cached_nested.is_err());
    let live_nested = TslProperty::from_api(&json!({
        "code":"custom","id":742,"subType":"RW","dataType":{"type":"BOOL"},
    }))
    .unwrap();
    assert_eq!(live_nested.data_type, "BOOL");
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn control_unknown_type_routing_handles_live_missing_type_as_explicit_unknown() {
    let (endpoint, peer) = control_rest_capture_server(
        r#"{"code":200,"data":{"properties":[{"code":"custom_bool","id":742,"subType":"RW"}]}}"#,
    )
    .await;
    let mut client = crate::CloudClient::with_test_endpoint(crate::Region::US, endpoint);
    client.set_test_access_token("synthetic-token");
    let target = device("device-1");
    let catalog = client.get_product_tsl_catalog(&target).await.unwrap();
    assert!(catalog.is_complete());
    let property = &catalog.properties()[0];
    assert!(property.data_type.is_empty());
    let wifi = FakeBackend::new(TransportKind::Wifi, "device-1", FakeMode::Apply);
    let rest = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply);
    let router = ControlRouter::new(vec![backend(wifi), backend(rest)]);
    let result = router
        .set(&target, property, PropertyValue::Bool(true), true)
        .await
        .unwrap();
    assert_eq!(result.transport, TransportKind::CloudRest);
    assert!(
        String::from_utf8_lossy(&peer.await.unwrap())
            .starts_with("GET /v2/binding/enduserapi/productTSL?")
    );
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn control_unknown_type_routing_gates_mqtt_on_rest_outcome() {
    use crate::CloudMqttControlBackend;

    let target = device("device-1");
    let property = TslProperty::from_api(&json!({
        "code":"custom_bool", "id":742, "dataType":"vendorSwitch", "subType":"RW"
    }))
    .unwrap();
    for (reply, expected) in [
        (Some(r#"{"code":200}"#), Some(TransportKind::CloudRest)),
        (Some(r#"{"code":4007}"#), Some(TransportKind::CloudMqtt)),
        (Some("invalid response"), None),
        (None, Some(TransportKind::CloudMqtt)),
    ] {
        let (rest, responder) = if let Some(reply) = reply {
            let (endpoint, peer) = control_rest_capture_server(reply).await;
            let mut client = crate::CloudClient::with_test_endpoint(crate::Region::US, endpoint);
            client.set_test_access_token("synthetic-token");
            (CloudRestControlBackend::new(Arc::new(client)), Some(peer))
        } else {
            (
                CloudRestControlBackend::new_for_session(CloudRestControlSession::new(
                    None,
                    vec![],
                )),
                None,
            )
        };
        let (connector, handle, shutdown, runner) = connected_control_mqtt().await;
        let mqtt = CloudMqttControlBackend::new_for_device(
            handle,
            &target,
            HashMap::from([(property.code.clone(), 742)]),
        )
        .unwrap();
        let wifi = FakeBackend::new(TransportKind::Wifi, "device-1", FakeMode::Apply);
        let ble = FakeBackend::new(TransportKind::Ble, "device-1", FakeMode::Apply);
        let wifi_calls = wifi.attempts.clone();
        let ble_calls = ble.attempts.clone();
        let router = ControlRouter::new(vec![
            backend(wifi),
            Arc::new(mqtt),
            backend(ble),
            Arc::new(rest),
        ]);
        let result = router
            .set(&target, &property, PropertyValue::Bool(true), true)
            .await;
        if let Some(expected) = expected {
            assert_eq!(result.unwrap().transport, expected);
        } else {
            assert!(result.is_err());
        }
        assert_eq!(wifi_calls.load(Ordering::SeqCst), 0);
        assert_eq!(ble_calls.load(Ordering::SeqCst), 0);
        if let Some(peer) = responder {
            let request = String::from_utf8(peer.await.unwrap()).unwrap();
            let body: Value =
                serde_json::from_str(request.split_once("\r\n\r\n").unwrap().1).unwrap();
            let data: Value = serde_json::from_str(body["data"].as_str().unwrap()).unwrap();
            assert_eq!(data, json!([{"custom_bool":true}]));
        }
        let publishes = connector.published.lock().await;
        assert_eq!(
            publishes.len(),
            usize::from(expected == Some(TransportKind::CloudMqtt))
        );
        if let Some((topic, bytes, qos)) = publishes.first() {
            assert_eq!(topic, "q/1/d/qdproduct-1device-1/bus");
            assert_eq!(*qos, 1);
            let frame = crate::protocol::parse_unstuffed_packet(bytes).unwrap();
            assert_eq!(frame.command, 0x0013);
            assert_eq!(frame.payload, [0x17, 0x31]);
        }
        drop(publishes);
        shutdown.send(true).unwrap();
        runner.await.unwrap().unwrap();
    }
    let rest = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply);
    let attempts = rest.attempts.clone();
    let router = ControlRouter::new(vec![backend(rest)]);
    let mut read_only = property.clone();
    read_only.sub_type = "R".into();
    read_only.writable = false;
    let mut invalid = property.clone();
    invalid.datapoint_id = Some(8192);
    for (candidate, value) in [
        (&property, PropertyValue::Integer(1)),
        (&read_only, PropertyValue::Bool(true)),
        (&invalid, PropertyValue::Bool(true)),
    ] {
        assert!(router.set(&target, candidate, value, true).await.is_err());
    }
    assert_eq!(attempts.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn control_aliases_honor_numeric_tsl_and_preserve_rest_bool_keeps_boolean_order() {
    let target = device("device-1");
    let ble = FakeBackend::new(TransportKind::Ble, "device-1", FakeMode::Unavailable);
    let events = ble.events.clone();
    let mut wifi = FakeBackend::new(TransportKind::Wifi, "device-1", FakeMode::Unavailable);
    let mut mqtt = FakeBackend::new(TransportKind::CloudMqtt, "device-1", FakeMode::Unavailable);
    let mut rest = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply);
    wifi.events = events.clone();
    mqtt.events = events.clone();
    rest.events = events.clone();
    let router = ControlRouter::new(vec![
        backend(rest),
        backend(mqtt),
        backend(wifi),
        backend(ble),
    ]);
    let readonly = bool_property("ac_switch_hm", false);
    assert!(
        router
            .set_alias(&target, &[readonly], ControlAlias::Ac, true, true)
            .await
            .is_err()
    );
    assert!(
        router
            .set_alias(&target, &[], ControlAlias::Ac, true, true)
            .await
            .is_err()
    );
    let valid = bool_property("ac_switch_hm", true);
    let malformed = TslProperty {
        sub_type: "RW_GARBAGE".into(),
        ..valid.clone()
    };
    let conflict = TslProperty {
        datapoint_id: Some(47),
        ..valid.clone()
    };
    assert!(
        router
            .set_alias(&target, &[malformed], ControlAlias::Ac, true, true)
            .await
            .is_err()
    );
    assert!(
        router
            .set_alias(
                &target,
                &[valid.clone(), conflict],
                ControlAlias::Ac,
                true,
                true
            )
            .await
            .is_err()
    );
    assert!(events.lock().await.is_empty());
    let result = router
        .set_alias(
            &target,
            std::slice::from_ref(&valid),
            ControlAlias::Ac,
            true,
            true,
        )
        .await
        .unwrap();
    assert_eq!(
        *events.lock().await,
        [
            TransportKind::Ble,
            TransportKind::Wifi,
            TransportKind::CloudMqtt,
            TransportKind::CloudRest
        ]
    );
    assert_eq!(result.verification, ControlVerification::AcceptedOnly);
    let local = ControlRouter::new(vec![backend(FakeBackend::new(
        TransportKind::Ble,
        "device-1",
        FakeMode::Apply,
    ))]);
    for (verify, expected) in [
        (true, ControlVerification::Verified),
        (false, ControlVerification::NotRequested),
    ] {
        assert_eq!(
            local
                .set_alias(
                    &target,
                    std::slice::from_ref(&valid),
                    ControlAlias::Ac,
                    true,
                    verify
                )
                .await
                .unwrap()
                .verification,
            expected
        );
    }
}

#[test]
fn boolean_switch_enum_aliases_allow_zero_and_one_without_option_metadata() {
    for code in ["ac_switch_hm", "dc_switch_hm", "ups_status_hm"] {
        let property = crate::TslProperty::from_api(&json!({
            "code": code,
            "id": 47,
            "dataType": "ENUM",
            "subType": "RW"
        }))
        .unwrap();
        assert!(property.enum_values.is_empty());
        for value in [0, 1] {
            crate::validate_control_value(&property, &PropertyValue::Integer(value)).unwrap();
        }
        assert!(crate::validate_control_value(&property, &PropertyValue::Integer(2)).is_err());
    }

    let unrelated = crate::TslProperty::from_api(&json!({
        "code": "operating_mode",
        "id": 48,
        "dataType": "ENUM",
        "subType": "RW"
    }))
    .unwrap();
    assert!(crate::validate_control_value(&unrelated, &PropertyValue::Integer(1)).is_err());
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn composed_rest_explicit_non_200_falls_back_to_exact_typed_mqtt_packet() {
    let (endpoint, server) = control_rest_server(200, r#"{"code":500,"msg":"declined"}"#).await;
    let mut client = crate::CloudClient::with_test_endpoint(crate::Region::US, endpoint);
    client.set_test_access_token("synthetic-token");
    let rest = Arc::new(crate::CloudRestControlBackend::new(Arc::new(client)));
    let (connector, handle, shutdown, runner) = connected_control_mqtt().await;
    let mqtt = crate::CloudMqttControlBackend::new_for_device(
        handle,
        &device("device-1"),
        HashMap::from([("mode".to_owned(), 51)]),
    )
    .unwrap();
    let router = ControlRouter::new(vec![Arc::new(mqtt), rest]);
    let result = router
        .set(
            &device("device-1"),
            &enum_property(),
            PropertyValue::Integer(2),
            false,
        )
        .await
        .unwrap();
    assert_eq!(result.transport, TransportKind::CloudMqtt);
    let published = connector.published.lock().await;
    assert_eq!(published.len(), 1);
    assert_eq!(published[0].0, "q/1/d/qdproduct-1device-1/bus");
    assert_eq!(published[0].2, 1);
    let packet = crate::protocol::parse_unstuffed_packet(&published[0].1).unwrap();
    assert_eq!(packet.command, 0x0013);
    assert_eq!(packet.payload, [0x01, 0x9a, 0x02]);
    drop(published);
    server.await.unwrap();
    shutdown.send(true).unwrap();
    runner.await.unwrap().unwrap();
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn composed_rest_explicit_non_200_falls_back_for_int_and_long_controls() {
    for data_type in ["INT", "LONG"] {
        let (endpoint, server) = control_rest_server(200, r#"{"code":500,"msg":"declined"}"#).await;
        let mut client = crate::CloudClient::with_test_endpoint(crate::Region::US, endpoint);
        client.set_test_access_token("synthetic-token");
        let rest = Arc::new(crate::CloudRestControlBackend::new(Arc::new(client)));
        let (connector, handle, shutdown, runner) = connected_control_mqtt().await;
        let mqtt = crate::CloudMqttControlBackend::new_for_device(
            handle,
            &device("device-1"),
            HashMap::from([("limit".to_owned(), 51)]),
        )
        .unwrap();
        let router = ControlRouter::new(vec![Arc::new(mqtt), rest]);
        let mut property = int_property();
        property.data_type = data_type.into();
        let result = router
            .set(
                &device("device-1"),
                &property,
                PropertyValue::Integer(2),
                false,
            )
            .await
            .unwrap();
        assert_eq!(result.transport, TransportKind::CloudMqtt);
        let published = connector.published.lock().await;
        assert_eq!(published.len(), 1);
        assert_eq!(published[0].0, "q/1/d/qdproduct-1device-1/bus");
        assert_eq!(published[0].2, 1);
        let packet = crate::protocol::parse_unstuffed_packet(&published[0].1).unwrap();
        assert_eq!(packet.command, 0x0013);
        assert_eq!(packet.payload, [0x01, 0x9a, 0x02]);
        drop(published);
        server.await.unwrap();
        shutdown.send(true).unwrap();
        runner.await.unwrap().unwrap();
    }
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn numeric_rest_indeterminate_never_publishes_mqtt() {
    for response in [
        None,
        Some((500, r#"{"code":500}"#)),
        Some((307, r#"{"code":4007}"#)),
        Some((200, "not-json")),
        Some((200, "{}")),
        Some((429, "")),
        Some((200, r#"{"code":4026}"#)),
        Some((200, r#"{"code":429}"#)),
    ] {
        let (endpoint, server) = control_rest_capture_response(response).await;
        let mut client = crate::CloudClient::with_test_endpoint(crate::Region::US, endpoint);
        client.set_test_access_token("synthetic-token");
        let rest = Arc::new(CloudRestControlBackend::new(Arc::new(client)));
        let (connector, handle, shutdown, runner) = connected_control_mqtt().await;
        let mqtt = crate::CloudMqttControlBackend::new_for_device(
            handle,
            &device("device-1"),
            HashMap::from([("mode".to_owned(), 51)]),
        )
        .unwrap();
        let router = ControlRouter::new(vec![Arc::new(mqtt), rest]);
        let error = tokio::time::timeout(
            Duration::from_secs(3),
            router.set(
                &device("device-1"),
                &enum_property(),
                PropertyValue::Integer(2),
                false,
            ),
        )
        .await
        .unwrap()
        .unwrap_err();
        match response {
            Some((429, _)) => assert!(matches!(
                error,
                PecronError::RateLimited { code: None, retry_after: Some(delay), .. }
                    if delay == Duration::from_secs(17)
            )),
            Some((200, r#"{"code":4026}"#)) => assert!(matches!(
                error,
                PecronError::RateLimited {
                    code: Some(4026),
                    ..
                }
            )),
            Some((200, r#"{"code":429}"#)) => assert!(matches!(
                error,
                PecronError::RateLimited {
                    code: Some(429),
                    ..
                }
            )),
            Some((307, _) | (200, "{}")) => {
                assert!(matches!(error, PecronError::InvalidResponse(_)))
            }
            _ => assert!(matches!(error, PecronError::Http(_))),
        }
        assert!(connector.published.lock().await.is_empty());
        let request = String::from_utf8(server.await.unwrap()).unwrap();
        assert!(request.starts_with("POST /v2/binding/enduserapi/batchControlDevice "));
        let (_, body) = request.split_once("\r\n\r\n").unwrap();
        let body: Value = serde_json::from_str(body).unwrap();
        assert_eq!(body["data"], r#"[{"mode":2}]"#);
        assert_eq!(
            body["deviceList"],
            json!([{"productKey":"product-1","deviceKey":"device-1"}])
        );
        shutdown.send(true).unwrap();
        runner.await.unwrap().unwrap();
    }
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

#[test]
fn control_writes_use_selected_tsl_datapoint_ids() {
    let defaults = control_datapoints_for_tsl(&default_control_tsl(), None).unwrap();
    assert_eq!(defaults["ac_switch_hm"], 40);
    assert_eq!(defaults["dc_switch_hm"], 38);

    let device_one = [TslProperty::from_api(&json!({
        "code": "custom_switch", "id": 731, "dataType": "BOOL", "subType": "RW"
    }))
    .unwrap()];
    let device_two = [TslProperty::from_api(&json!({
        "code": "custom_switch", "id": 732, "dataType": "BOOL", "subType": "RW"
    }))
    .unwrap()];
    let mappings_one = control_datapoints_for_tsl(&device_one, None).unwrap();
    let mappings_two = control_datapoints_for_tsl(&device_two, None).unwrap();
    assert_eq!(mappings_one["custom_switch"], 731);
    assert_eq!(mappings_two["custom_switch"], 732);

    let cached = TslProperty::from_api(&json!({
        "code": "cached_switch", "id": 733, "dataType": "BOOL", "subType": "RW"
    }))
    .unwrap();
    let selected_cache = tsl_or_default_controls(Vec::new(), Some(vec![cached]));
    let cached_mapping = control_datapoints_for_tsl(&selected_cache, None).unwrap();
    assert_eq!(cached_mapping["cached_switch"], 733);
    assert!(!cached_mapping.contains_key("ac_switch_hm"));

    let selected_live = tsl_or_default_controls(
        device_one.to_vec(),
        Some(vec![
            TslProperty::from_api(&json!({
                "code": "custom_switch", "id": 734, "dataType": "BOOL", "subType": "RW"
            }))
            .unwrap(),
        ]),
    );
    assert_eq!(
        control_datapoints_for_tsl(&selected_live, None).unwrap()["custom_switch"],
        731
    );

    // A sparse live catalog is authoritative. It cannot silently borrow the
    // static default ID when its selected row lacks a datapoint ID.
    let sparse = [TslProperty::from_api(&json!({
        "code": "ac_switch_hm", "dataType": "BOOL", "subType": "RW"
    }))
    .unwrap()];
    assert!(
        control_datapoints_for_tsl(&sparse, None)
            .unwrap()
            .is_empty()
    );

    // Explicit per-device controls_json mappings win over selected live TSL;
    // the TSL property remains the separate write authorization boundary.
    let overrides = json!({
        "custom_switch": {"id": 740, "type": "BOOL", "access": "RW"}
    });
    let overridden = control_datapoints_for_tsl(&device_one, Some(&overrides)).unwrap();
    assert_eq!(overridden["custom_switch"], 740);

    let numeric = [TslProperty::from_api(&json!({
        "code": "numeric_control", "id": 743, "dataType": "INT", "subType": "RW"
    }))
    .unwrap()];
    let numeric_override = json!({
        "numeric_control": {"id": 744, "type": "INT", "access": "RW"}
    });
    assert_eq!(
        control_datapoints_for_tsl(&numeric, Some(&numeric_override)).unwrap()["numeric_control"],
        744
    );

    let read_only = [TslProperty::from_api(&json!({
        "code": "read_only_switch", "id": 741, "dataType": "BOOL", "subType": "R"
    }))
    .unwrap()];
    assert!(
        control_datapoints_for_tsl(&read_only, None)
            .unwrap()
            .is_empty()
    );
    assert!(
        control_datapoints_for_tsl(
            &device_one,
            Some(&json!({"other": {"id": 731, "type": "BOOL", "access": "RW"}}))
        )
        .is_err()
    );

    let duplicated_code = [
        TslProperty::from_api(&json!({
            "code": "ambiguous", "id": 750, "dataType": "BOOL", "subType": "RW"
        }))
        .unwrap(),
        TslProperty::from_api(&json!({
            "code": "ambiguous", "id": 751, "dataType": "BOOL", "subType": "RW"
        }))
        .unwrap(),
    ];
    assert!(
        !control_datapoints_for_tsl(&duplicated_code, None)
            .unwrap()
            .contains_key("ambiguous")
    );
    let shared_with_read_only = [
        TslProperty::from_api(&json!({
            "code": "writable", "id": 752, "dataType": "BOOL", "subType": "RW"
        }))
        .unwrap(),
        TslProperty::from_api(&json!({
            "code": "locked", "id": 752, "dataType": "BOOL", "subType": "R"
        }))
        .unwrap(),
    ];
    assert!(
        control_datapoints_for_tsl(&shared_with_read_only, None)
            .unwrap()
            .is_empty()
    );
    let override_over_readonly_id = json!({
        "custom_switch": {"id": 741, "type": "BOOL", "access": "RW"}
    });
    assert!(control_datapoints_for_tsl(&read_only, Some(&override_over_readonly_id)).is_err());
    let case_insensitive_access = TslProperty::from_api(&json!({
        "code": "lowercase_rw", "id": 753, "dataType": "BOOL", "subType": "rw"
    }))
    .unwrap();
    assert!(case_insensitive_access.writable);
    assert_eq!(
        control_datapoints_for_tsl(&[case_insensitive_access], None).unwrap()["lowercase_rw"],
        753
    );

    let unknown_type = TslProperty::from_api(&json!({
        "code": "unknown_type_switch", "id": 742, "dataType": "future-type", "subType": "RW"
    }))
    .unwrap();
    assert!(validate_control_value(&unknown_type, &PropertyValue::Bool(true)).is_ok());
    assert!(validate_control_value(&unknown_type, &PropertyValue::Integer(1)).is_err());
    assert!(!is_local_boolean_type(&unknown_type.data_type));
}

#[test]
fn default_tsl_metadata_matches_all_upstream_ids_types_and_writable_access() {
    let defaults = default_control_tsl();
    let actual = defaults
        .iter()
        .map(|property| {
            (
                property.code.as_str(),
                property.datapoint_id.unwrap(),
                property.data_type.as_str(),
                property.sub_type.as_str(),
                property.writable,
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        actual,
        [
            ("ac_switch_hm", 40, "BOOL", "RW", true),
            ("dc_switch_hm", 38, "BOOL", "RW", true),
            ("ups_status_hm", 27, "BOOL", "RW", true),
            ("auto_light_flag_as", 43, "BOOL", "RW", true),
            ("machine_screen_light_as", 45, "ENUM", "RW", true),
            ("eco_quite_mode_as", 44, "BOOL", "RW", true),
            ("ups_start_charge_value_as", 46, "INT", "RW", true),
            ("ac_charging_power_ios", 50, "INT", "RW", true),
            ("device_touch_locking_as", 42, "BOOL", "RW", true),
            ("device_standy_times_as", 51, "INT", "RW", true),
            ("battery_heating_mode", 91, "INT", "RW", true),
            ("charging_limit_voltage", 92, "INT", "RW", true),
            ("discharge_limiting_voltage", 93, "INT", "RW", true),
            ("charging_current_limit", 94, "INT", "RW", true),
            ("discharge_limiting_current", 95, "INT", "RW", true),
        ]
    );
    let datapoints = default_control_datapoints();
    for property in defaults {
        assert_eq!(
            datapoints[property.code.as_str()],
            property.datapoint_id.unwrap()
        );
    }
    let brightness = default_control_tsl()
        .into_iter()
        .find(|property| property.code == "machine_screen_light_as")
        .unwrap();
    assert!(validate_control_value(&brightness, &PropertyValue::Integer(2)).is_ok());
    assert!(validate_control_value(&brightness, &PropertyValue::Integer(5)).is_err());
}

#[tokio::test]
async fn explicit_sparse_tsl_wins_and_read_only_fallback_code_never_reaches_a_backend() {
    let sparse_read_only = TslProperty {
        datapoint_id: Some(40),
        code: "ac_switch_hm".into(),
        name: "AC output reported read-only".into(),
        data_type: "BOOL".into(),
        sub_type: "R".into(),
        writable: false,
        specs: None,
        enum_values: Vec::new(),
        int_spec: None,
    };
    let selected = tsl_or_default_controls(Vec::new(), Some(vec![sparse_read_only.clone()]));
    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0], sparse_read_only.clone());
    assert!(
        !selected
            .iter()
            .any(|property| property.code == "dc_switch_hm")
    );

    let fake = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply);
    let attempts = fake.attempts.clone();
    let router = ControlRouter::new(vec![backend(fake)]);
    assert!(
        router
            .set(
                &device("device-1"),
                &selected[0],
                PropertyValue::Bool(true),
                true,
            )
            .await
            .is_err()
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn malformed_nonempty_cached_tsl_fails_closed_without_default_or_backend_write() {
    let malformed_rows = [json!({
        "code": "ac_switch_hm",
        "id": 40,
        "name": "Malformed AC metadata",
        "data_type": {"unexpected": "object"},
        "sub_type": "RW",
        "writable": true
    })];
    let parsed = malformed_rows
        .iter()
        .filter_map(|value| serde_json::from_value::<TslProperty>(value.clone()).ok())
        .collect::<Vec<_>>();
    assert!(parsed.is_empty());

    let selected = tsl_or_default_controls(Vec::new(), Some(parsed));
    assert!(selected.is_empty());
    let fake = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply);
    let attempts = fake.attempts.clone();
    let router = ControlRouter::new(vec![backend(fake)]);
    if let Some(property) = selected
        .iter()
        .find(|property| property.code == "ac_switch_hm")
    {
        let _ = router
            .set(
                &device("device-1"),
                property,
                PropertyValue::Bool(true),
                true,
            )
            .await;
    }
    assert_eq!(attempts.load(Ordering::SeqCst), 0);

    // A valid read-only row is retained as the explicit sparse catalog and is
    // rejected by the shared router before any transport can write.
    let read_only = TslProperty {
        datapoint_id: Some(40),
        code: "ac_switch_hm".into(),
        name: "AC output (read-only)".into(),
        data_type: "BOOL".into(),
        sub_type: "R".into(),
        writable: false,
        specs: None,
        enum_values: Vec::new(),
        int_spec: None,
    };
    let explicit = tsl_or_default_controls(Vec::new(), Some(vec![read_only]));
    assert!(
        router
            .set(
                &device("device-1"),
                &explicit[0],
                PropertyValue::Bool(true),
                true,
            )
            .await
            .is_err()
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 0);
}

#[test]
fn nonempty_live_tsl_has_precedence_over_cache_and_defaults() {
    let live = TslProperty {
        datapoint_id: Some(700),
        code: "live_sparse_property".into(),
        name: "Live sparse property".into(),
        data_type: "BOOL".into(),
        sub_type: "R".into(),
        writable: false,
        specs: None,
        enum_values: Vec::new(),
        int_spec: None,
    };
    let cached = TslProperty {
        datapoint_id: Some(701),
        code: "cached_property".into(),
        name: "Cached property".into(),
        data_type: "INT".into(),
        sub_type: "RW".into(),
        writable: true,
        specs: None,
        enum_values: Vec::new(),
        int_spec: None,
    };

    let resolved = tsl_or_default_controls(vec![live.clone()], Some(vec![cached]));

    assert_eq!(resolved, [live]);
    assert!(
        !resolved
            .iter()
            .any(|property| property.code == "ac_switch_hm")
    );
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
#[cfg(feature = "cloud-mqtt")]
async fn probe_readback_finds_nested_key_without_weakening_wire_verification() {
    let cases = [
        (
            r#"{"code":200,"data":{"customizeTslInfo":[{"resourceCode":"limit","resourceValce":1},{"resourceCode":"limit","resourceValce":2},{"resourceCode":"limit","resourceValce":""}]}}"#,
            Some(json!(2)),
        ),
        (
            r#"{"code":200,"data":{"customizeTslInfo":[{"resourceCode":"limit","resourceValce":""},{"resourceCode":"x","resourceValce":{"limit":1}},{"resourceCode":"y","resourceValce":{"limit":3}},{"resourceCode":"x","resourceValce":{"limit":2}}]}}"#,
            Some(json!(2)),
        ),
        (
            r#"{"code":200,"data":{"customizeTslInfo":[{"resourceCode":"x","resourceValce":{"limit":9}},{"resourceCode":"limit","resourceValce":12}]}}"#,
            Some(json!(12)),
        ),
        (
            r#"{"code":200,"data":{"customizeTslInfo":[{"resourceCode":"x","resourceValce":{"limit":9}},{"resourceCode":"limit","resourceValce":null}]}}"#,
            None,
        ),
        (
            r#"{"code":200,"data":{"customizeTslInfo":[{"resourceCode":"x","resourceValce":[{"limit":null,"deep":{"limit":8}},{"nested":{"limit":5}},{"limit":7}]},{"resourceCode":"y","resourceValce":{"limit":1}}]}}"#,
            Some(json!(5)),
        ),
        (
            r#"{"code":200,"data":{"customizeTslInfo":[{"resourceCode":"x","dataType":"ARRAY","resourceValce":"[{\"outer\":{\"limit\":9}}]"}]}}"#,
            Some(json!(9)),
        ),
        (
            r#"{"code":200,"data":{"customizeTslInfo":[{"resourceCode":"x","dataType":"TEXT","resourceValce":"{\"limit\":9}"},{"resourceCode":"y","dataType":"JSON","resourceValce":"\"{\\\"limit\\\":9}\""}]}}"#,
            None,
        ),
    ];
    for (body, expected) in cases {
        let (endpoint, server) = control_rest_capture_server(body).await;
        let mut client = crate::CloudClient::with_test_endpoint(crate::Region::US, endpoint);
        client.set_test_access_token("synthetic-probe-token");
        let router = ControlRouter::new(vec![Arc::new(CloudRestControlBackend::new(Arc::new(
            client,
        )))]);
        assert_eq!(
            router
                .read_control_value(&device("device-1"), &int_property(), true)
                .await
                .unwrap(),
            expected,
        );
        let request = String::from_utf8(server.await.unwrap()).unwrap();
        assert!(request.starts_with("GET /v2/binding/enduserapi/getDeviceBusinessAttributes"));
        assert!(request.contains("pk=product-1"));
        assert!(request.contains("dk=device-1"));
    }
}

#[tokio::test]
async fn probe_original_numeric_forms_normalize_without_saturation() {
    let policy = ControlProbePolicy {
        min_value: 3,
        max_value: 3,
        max_candidates: 1,
        settle_delay: Duration::ZERO,
        operation_timeout: Duration::from_secs(1),
    };
    for (original, expected) in [
        (json!(2.0), 2),
        (json!(" 2.0 "), 2),
        (json!(" 2e0 "), 2),
        (json!("1_2.95"), 12),
        (json!("１２.９５"), 12),
        (json!(true), 1),
        (json!("Enabled"), 1),
        (json!(" OFF "), 0),
        (json!("-9223372036854775808.0"), i64::MIN),
        (json!("9223372036854775807.9"), i64::MAX),
    ] {
        let fake = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply)
            .with_value("limit", original.clone())
            .await;
        let writes = fake.writes.clone();
        let router = ControlRouter::new(vec![backend(fake)]);
        let (_sender, mut cancellation) = watch::channel(false);
        let report = router
            .probe_values(
                &device("device-1"),
                &int_property(),
                &policy,
                &mut cancellation,
            )
            .await
            .unwrap();
        assert_eq!(report.original_value, original);
        assert_eq!(*writes.lock().await, [3, expected]);
        assert_eq!(report.restoration, ProbeRestoration::Confirmed);
    }

    for original in [
        json!("garbage"),
        json!("1_.95"),
        json!("NaN"),
        json!("inf"),
        json!("9223372036854775808"),
        json!("-9223372036854775809"),
        json!("-9223372036854775809.0"),
        serde_json::from_str("9223372036854775808.0").unwrap(),
        serde_json::from_str("-9223372036854775809").unwrap(),
    ] {
        let fake = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply)
            .with_value("limit", original.clone())
            .await;
        let writes = fake.writes.clone();
        let router = ControlRouter::new(vec![backend(fake)]);
        let (_sender, mut cancellation) = watch::channel(false);
        assert!(
            router
                .probe_values(
                    &device("device-1"),
                    &int_property(),
                    &policy,
                    &mut cancellation
                )
                .await
                .is_err(),
            "{original}"
        );
        assert!(writes.lock().await.is_empty(), "{original}");
    }
}

#[tokio::test]
async fn probe_pre_dispatch_cancellation_never_writes() {
    let policy = ControlProbePolicy {
        min_value: 1,
        max_value: 1,
        max_candidates: 1,
        settle_delay: Duration::ZERO,
        operation_timeout: Duration::from_secs(30),
    };
    let mut enumeration = enum_property();
    enumeration.enum_values = vec![crate::TslEnumValue {
        value: "auto".into(),
        name: "Automatic".into(),
    }];
    for (property, original) in [
        (int_property(), json!(3)),
        (enumeration.clone(), json!("auto")),
    ] {
        let fake = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply)
            .with_value(&property.code, original)
            .await;
        let attempts = fake.attempts.clone();
        let reads = fake.reads.clone();
        let router = ControlRouter::new(vec![backend(fake)]);
        let (_sender, mut stop) = watch::channel(true);
        let report = router
            .probe_values(&device("device-1"), &property, &policy, &mut stop)
            .await
            .unwrap();
        assert_eq!(report.stop_reason, ControlProbeStopReason::Cancelled);
        assert_eq!(report.restoration, ProbeRestoration::NotNeeded);
        assert!(report.original_value.is_null());
        assert_eq!(reads.load(Ordering::SeqCst), 0);
        assert_eq!(attempts.load(Ordering::SeqCst), 0);
    }

    let fake = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply)
        .with_value("limit", json!(3))
        .await;
    let reads = fake.reads.clone();
    let attempts = fake.attempts.clone();
    let values = fake.values.clone();
    let hold = values.lock().await;
    let router = ControlRouter::new(vec![backend(fake)]);
    let (sender, mut stop) = watch::channel(false);
    let reading = tokio::spawn(async move {
        router
            .probe_values(&device("device-1"), &int_property(), &policy, &mut stop)
            .await
    });
    tokio::time::timeout(Duration::from_secs(1), async {
        while reads.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    sender.send(true).unwrap();
    let report = tokio::time::timeout(Duration::from_secs(1), reading)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(report.stop_reason, ControlProbeStopReason::Cancelled);
    assert_eq!(report.restoration, ProbeRestoration::NotNeeded);
    assert_eq!(attempts.load(Ordering::SeqCst), 0);
    assert_eq!(hold.get("limit"), Some(&json!(3)));
}

#[tokio::test]
async fn probe_pre_dispatch_cancellation_never_writes_when_routes_decline() {
    let policy = ControlProbePolicy {
        min_value: 1,
        max_value: 1,
        max_candidates: 1,
        settle_delay: Duration::ZERO,
        operation_timeout: Duration::from_secs(1),
    };
    let mut enumeration = enum_property();
    enumeration.enum_values = vec![crate::TslEnumValue {
        value: "auto".into(),
        name: "Automatic".into(),
    }];
    let fake = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Unavailable)
        .with_value("mode", json!("auto"))
        .await;
    let attempts = fake.attempts.clone();
    let writes = fake.write_values.clone();
    let router = ControlRouter::new(vec![backend(fake)]);
    let (_sender, mut stop) = watch::channel(false);
    let report = router
        .probe_values(&device("device-1"), &enumeration, &policy, &mut stop)
        .await
        .unwrap();
    assert_eq!(report.stop_reason, ControlProbeStopReason::WriteFailed);
    assert_eq!(report.restoration, ProbeRestoration::NotNeeded);
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert!(writes.lock().await.is_empty());

    // The enum label is known, but the only reader cannot write numeric
    // properties, so no route can guarantee that this original is encodable.
    let fake = FakeBackend::new(TransportKind::Wifi, "device-1", FakeMode::Apply)
        .with_value("mode", json!("auto"))
        .await;
    let attempts = fake.attempts.clone();
    let router = ControlRouter::new(vec![backend(fake)]);
    assert!(matches!(
        router.probe_values(&device("device-1"), &enumeration, &policy, &mut stop).await,
        Err(PecronError::InvalidInput(message)) if message.contains("can encode")
    ));
    assert_eq!(attempts.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn probe_pre_dispatch_cancellation_never_writes_on_a_fallback_after_cancel() {
    struct DeclineOnCancel {
        cancellation: watch::Sender<bool>,
    }
    #[async_trait]
    impl ControlBackend for DeclineOnCancel {
        fn kind(&self) -> TransportKind {
            TransportKind::CloudRest
        }

        fn supports(&self, _: &Device, _: &TslProperty, _: &PropertyValue) -> bool {
            true
        }

        async fn read_value(&self, _: &Device, _: &TslProperty) -> Result<Option<Value>> {
            Ok(Some(json!(2)))
        }

        async fn write(
            &self,
            _: &Device,
            _: &TslProperty,
            _: &PropertyValue,
            _: bool,
        ) -> Result<BackendWrite> {
            self.cancellation.send(true).unwrap();
            Ok(BackendWrite::Unavailable)
        }
    }
    let fallback = FakeBackend::new(TransportKind::CloudMqtt, "device-1", FakeMode::Apply);
    let writes = fallback.attempts.clone();
    let (sender, mut cancellation) = watch::channel(false);
    let router = ControlRouter::new(vec![
        Arc::new(DeclineOnCancel {
            cancellation: sender,
        }),
        backend(fallback),
    ]);
    let report = router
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
            &mut cancellation,
        )
        .await
        .unwrap();
    assert_eq!(writes.load(Ordering::SeqCst), 0);
    assert_eq!(report.stop_reason, ControlProbeStopReason::Cancelled);
    assert_eq!(report.restoration, ProbeRestoration::NotNeeded);
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn probe_pre_dispatch_cancellation_never_writes_unencodable_mqtt_original() {
    let (connector, handle, stop, runner) = connected_control_mqtt().await;
    let mqtt = Arc::new(CloudMqttControlBackend::new(
        handle,
        HashMap::from([("limit".into(), 47), ("mode".into(), 48)]),
    ));
    let reader = FakeBackend::new(TransportKind::Wifi, "device-1", FakeMode::Apply)
        .with_value("limit", json!(11))
        .await
        .with_value("mode", json!("auto"))
        .await;
    let router = ControlRouter::new(vec![mqtt, backend(reader)]);
    let (_sender, mut cancellation) = watch::channel(false);
    let policy = ControlProbePolicy {
        min_value: 5,
        max_value: 5,
        max_candidates: 1,
        settle_delay: Duration::ZERO,
        operation_timeout: Duration::from_secs(1),
    };
    let mut enumeration = enum_property();
    enumeration.enum_values.push(crate::TslEnumValue {
        value: "auto".into(),
        name: "Automatic".into(),
    });
    assert!(
        router
            .probe_values(
                &device("device-1"),
                &enumeration,
                &policy,
                &mut cancellation
            )
            .await
            .is_err()
    );
    assert!(connector.published.lock().await.is_empty());
    let report = router
        .probe_values(
            &device("device-1"),
            &int_property(),
            &policy,
            &mut cancellation,
        )
        .await
        .unwrap();
    assert_eq!(report.stop_reason, ControlProbeStopReason::Mismatch);
    assert_eq!(report.restoration, ProbeRestoration::Confirmed);
    let published = connector.published.lock().await;
    let wire = published
        .iter()
        .map(|(_, payload, _)| {
            let packet = crate::protocol::parse_unstuffed_packet(payload).unwrap();
            assert_eq!(packet.command, 0x0013);
            packet.payload
        })
        .collect::<Vec<_>>();
    // MQTT writes use unsigned varints for the datapoint tag and value.
    assert_eq!(wire, [vec![0x01, 0x7a, 5], vec![0x01, 0x7a, 11]]);
    drop(published);
    stop.send(true).unwrap();
    runner.await.unwrap().unwrap();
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
async fn probe_cancellation_waits_for_in_flight_write_before_restoration() {
    let (gate, write_started) = FakeWriteGate::new();
    let fake = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply)
        .with_value("limit", json!(0))
        .await
        .with_first_write_gate(gate.clone());
    let writes = fake.writes.clone();
    let values = fake.values.clone();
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
                    max_value: 2,
                    max_candidates: 2,
                    settle_delay: Duration::ZERO,
                    operation_timeout: Duration::from_secs(1),
                },
                &mut receiver,
            )
            .await
    });

    tokio::time::timeout(Duration::from_secs(1), write_started)
        .await
        .expect("candidate write should start")
        .expect("fake write should signal its start");
    sender.send(true).unwrap();
    tokio::task::yield_now().await;
    assert!(
        !probe.is_finished(),
        "cancellation must wait for the dispatched write before restoration"
    );

    gate.release.notify_one();
    let report = tokio::time::timeout(Duration::from_secs(1), probe)
        .await
        .expect("probe should restore after the in-flight write completes")
        .unwrap()
        .unwrap();

    assert_eq!(report.stop_reason, ControlProbeStopReason::Cancelled);
    assert_eq!(report.restoration, ProbeRestoration::Confirmed);
    assert_eq!(*writes.lock().await, [1, 0]);
    assert_eq!(values.lock().await.get("limit"), Some(&json!(0)));
}

#[tokio::test]
async fn probe_owner_drop_preserves_original_restoration_during_write() {
    let policy = ControlProbePolicy {
        min_value: 1,
        max_value: 1,
        max_candidates: 1,
        settle_delay: Duration::ZERO,
        operation_timeout: Duration::from_secs(1),
    };
    let (gate, started) = FakeWriteGate::new();
    let fake = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply)
        .with_value("limit", json!(0))
        .await
        .with_first_write_gate(gate.clone());
    let writes = fake.writes.clone();
    let attempts = fake.attempts.clone();
    let router = ControlRouter::new(vec![backend(fake)]);
    let operation = router
        .start_probe(&device("device-1"), &int_property(), &policy)
        .unwrap();
    let mut completion = operation.completion();
    tokio::time::timeout(Duration::from_secs(1), started)
        .await
        .unwrap()
        .unwrap();
    drop(operation);
    drop(router);
    tokio::task::yield_now().await;
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert!(completion.borrow().is_none());
    gate.release.notify_one();
    let completed =
        tokio::time::timeout(Duration::from_secs(1), completion.wait_for(Option::is_some))
            .await
            .unwrap()
            .unwrap();
    assert!(
        matches!(&*completed, Some(ControlProbeCompletion::Finished(report))
        if report.restoration == ProbeRestoration::Confirmed && report.stop_reason == ControlProbeStopReason::Cancelled)
    );
    assert_eq!(*writes.lock().await, [1, 0]);
}

#[tokio::test(start_paused = true)]
async fn probe_owner_drop_preserves_original_restoration_during_settle() {
    let policy = ControlProbePolicy {
        min_value: 1,
        max_value: 1,
        max_candidates: 1,
        settle_delay: Duration::from_secs(30),
        operation_timeout: Duration::from_secs(1),
    };
    let fake = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply)
        .with_value("limit", json!(0))
        .await;
    let values = fake.values.clone();
    let writes = fake.writes.clone();
    let reads = fake.reads.clone();
    let router = ControlRouter::new(vec![backend(fake)]);
    let (_sender, mut cancellation) = watch::channel(false);
    let caller = tokio::spawn(async move {
        router
            .probe_values(
                &device("device-1"),
                &int_property(),
                &policy,
                &mut cancellation,
            )
            .await
    });
    for _ in 0..1_000 {
        if values.lock().await.get("limit") == Some(&json!(1)) {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(values.lock().await.get("limit"), Some(&json!(1)));
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    for _ in 0..1_000 {
        if values.lock().await.get("limit") == Some(&json!(0)) {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(values.lock().await.get("limit"), Some(&json!(0)));
    tokio::time::advance(Duration::from_secs(30)).await;
    assert_eq!(*writes.lock().await, [1, 0]);
}

#[tokio::test]
async fn probe_owner_drop_preserves_original_restoration_during_readback_and_reports_failure() {
    struct ReadbackGate {
        backend: FakeBackend,
        reached: Arc<Notify>,
        reads: AtomicUsize,
    }
    #[async_trait]
    impl ControlBackend for ReadbackGate {
        fn kind(&self) -> TransportKind {
            self.backend.kind()
        }
        fn supports(&self, device: &Device, property: &TslProperty, value: &PropertyValue) -> bool {
            self.backend.supports(device, property, value)
        }
        async fn write(
            &self,
            device: &Device,
            property: &TslProperty,
            value: &PropertyValue,
            verify: bool,
        ) -> Result<BackendWrite> {
            self.backend.write(device, property, value, verify).await
        }
        async fn read_value(
            &self,
            device: &Device,
            property: &TslProperty,
        ) -> Result<Option<Value>> {
            if self.reads.fetch_add(1, Ordering::SeqCst) == 1 {
                self.reached.notify_one();
                return std::future::pending().await;
            }
            self.backend.read_value(device, property).await
        }
    }
    for fails_restore in [false, true] {
        let reached = Arc::new(Notify::new());
        let mut fake = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply)
            .with_value("limit", json!(0))
            .await;
        if fails_restore {
            fake = fake.fails([0]);
        }
        let writes = fake.writes.clone();
        let values = fake.values.clone();
        let router = ControlRouter::new(vec![Arc::new(ReadbackGate {
            backend: fake,
            reached: reached.clone(),
            reads: AtomicUsize::new(0),
        })]);
        let operation = router
            .start_probe(
                &device("device-1"),
                &int_property(),
                &ControlProbePolicy {
                    min_value: 1,
                    max_value: 1,
                    max_candidates: 1,
                    settle_delay: Duration::ZERO,
                    operation_timeout: Duration::from_secs(3),
                },
            )
            .unwrap();
        let mut completion = operation.completion();
        tokio::time::timeout(Duration::from_secs(1), reached.notified())
            .await
            .unwrap();
        assert_eq!(values.lock().await.get("limit"), Some(&json!(1)));
        drop(operation);
        let completed =
            tokio::time::timeout(Duration::from_secs(1), completion.wait_for(Option::is_some))
                .await
                .unwrap()
                .unwrap()
                .clone();
        if fails_restore {
            assert_eq!(
                completed,
                Some(ControlProbeCompletion::Failed(
                    ControlProbeFailure::RestorationUnconfirmed
                ))
            );
        } else {
            assert!(
                matches!(completed, Some(ControlProbeCompletion::Finished(report))
                if report.restoration == ProbeRestoration::Confirmed)
            );
            assert_eq!(values.lock().await.get("limit"), Some(&json!(0)));
        }
        assert_eq!(*writes.lock().await, [1, 0]);
    }
}

#[tokio::test]
async fn probe_owner_drop_preserves_original_restoration_observer_reports_initial_failure() {
    let fake = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply)
        .fails_read_calls([1]);
    let router = ControlRouter::new(vec![backend(fake)]);
    let operation = router
        .start_probe(
            &device("device-1"),
            &int_property(),
            &ControlProbePolicy {
                min_value: 1,
                max_value: 1,
                max_candidates: 1,
                settle_delay: Duration::ZERO,
                operation_timeout: Duration::from_secs(1),
            },
        )
        .unwrap();
    let completion = operation.completion();
    assert!(matches!(
        operation.finish().await,
        Err(PecronError::Transport(message)) if message == "synthetic read failure"
    ));
    assert_eq!(
        *completion.borrow(),
        Some(ControlProbeCompletion::Failed(
            ControlProbeFailure::BeforeDispatch
        ))
    );
}

#[tokio::test]
async fn probe_owner_drop_preserves_original_restoration_before_dispatch_without_a_write() {
    let fake = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply)
        .with_value("limit", json!(0))
        .await;
    let attempts = fake.attempts.clone();
    let reads = fake.reads.clone();
    let values = fake.values.clone();
    let hold = values.lock().await;
    let router = ControlRouter::new(vec![backend(fake)]);
    let operation = router
        .start_probe(
            &device("device-1"),
            &int_property(),
            &ControlProbePolicy {
                min_value: 1,
                max_value: 1,
                max_candidates: 1,
                settle_delay: Duration::ZERO,
                operation_timeout: Duration::from_secs(3),
            },
        )
        .unwrap();
    let mut completion = operation.completion();
    tokio::time::timeout(Duration::from_secs(1), async {
        while reads.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(operation);
    let completed =
        tokio::time::timeout(Duration::from_secs(1), completion.wait_for(Option::is_some))
            .await
            .unwrap()
            .unwrap();
    assert!(
        matches!(&*completed, Some(ControlProbeCompletion::Finished(report))
        if report.restoration == ProbeRestoration::NotNeeded && report.stop_reason == ControlProbeStopReason::Cancelled)
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 0);
    assert_eq!(hold.get("limit"), Some(&json!(0)));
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

#[tokio::test]
async fn probe_discovers_values_beyond_tsl_advertised_range() {
    let mut integer = int_property();
    integer
        .int_spec
        .as_mut()
        .expect("integer fixture has a range")
        .max = Some("2".into());
    let integer_backend = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply)
        .with_value("limit", json!(0))
        .await;
    let integer_writes = integer_backend.writes.clone();
    let integer_reads = integer_backend.reads.clone();
    let integer_values = integer_backend.values.clone();
    let integer_router = ControlRouter::new(vec![backend(integer_backend)]);
    let (integer_sender, mut integer_cancellation) = watch::channel(false);
    let integer_report = integer_router
        .probe_values(
            &device("device-1"),
            &integer,
            &ControlProbePolicy {
                min_value: 0,
                // This is the CLI's default probe maximum. The explicit
                // candidate cap must still bound the writes well below it.
                max_value: 255,
                max_candidates: 4,
                settle_delay: Duration::ZERO,
                operation_timeout: Duration::from_secs(1),
            },
            &mut integer_cancellation,
        )
        .await
        .unwrap();
    drop(integer_sender);

    assert_eq!(integer_report.valid_values, [0, 1, 2, 3]);
    assert_eq!(
        integer_report.stop_reason,
        ControlProbeStopReason::CandidateLimitReached
    );
    assert_eq!(*integer_writes.lock().await, [0, 1, 2, 3, 0]);
    assert_eq!(integer_reads.load(Ordering::SeqCst), 6);
    assert_eq!(integer_values.lock().await.get("limit"), Some(&json!(0)));

    let mut enumeration = enum_property();
    enumeration.enum_values.truncate(1);
    let enum_backend = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply)
        .with_value("mode", json!(0))
        .await;
    let enum_writes = enum_backend.writes.clone();
    let enum_reads = enum_backend.reads.clone();
    let enum_values = enum_backend.values.clone();
    let enum_router = ControlRouter::new(vec![backend(enum_backend)]);
    let (enum_sender, mut enum_cancellation) = watch::channel(false);
    let enum_report = enum_router
        .probe_values(
            &device("device-1"),
            &enumeration,
            &ControlProbePolicy {
                min_value: 0,
                max_value: 255,
                max_candidates: 4,
                settle_delay: Duration::ZERO,
                operation_timeout: Duration::from_secs(1),
            },
            &mut enum_cancellation,
        )
        .await
        .unwrap();
    drop(enum_sender);

    assert_eq!(enum_report.valid_values, [0, 1, 2, 3]);
    assert_eq!(
        enum_report.stop_reason,
        ControlProbeStopReason::CandidateLimitReached
    );
    assert_eq!(*enum_writes.lock().await, [0, 1, 2, 3, 0]);
    assert_eq!(enum_reads.load(Ordering::SeqCst), 6);
    assert_eq!(enum_values.lock().await.get("mode"), Some(&json!(0)));
}

#[tokio::test]
async fn textual_enum_original_is_restored_once_after_probe() {
    let mut property = enum_property();
    property.enum_values = vec![crate::TslEnumValue {
        value: "auto".into(),
        name: "Automatic".into(),
    }];
    let fake = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply)
        .with_value("mode", json!("auto"))
        .await;
    let write_values = fake.write_values.clone();
    let values = fake.values.clone();
    let router = ControlRouter::new(vec![backend(fake)]);
    let (sender, mut cancellation) = watch::channel(false);
    let report = router
        .probe_values(
            &device("device-1"),
            &property,
            &ControlProbePolicy {
                min_value: 0,
                max_value: 1,
                max_candidates: 2,
                settle_delay: Duration::ZERO,
                operation_timeout: Duration::from_secs(1),
            },
            &mut cancellation,
        )
        .await
        .unwrap();
    drop(sender);

    assert_eq!(report.original_value, json!("auto"));
    assert_eq!(report.valid_values, [0, 1]);
    assert_eq!(report.restoration, ProbeRestoration::Confirmed);
    assert_eq!(
        *write_values.lock().await,
        [
            PropertyValue::Integer(0),
            PropertyValue::Integer(1),
            PropertyValue::Text("auto".into()),
        ]
    );
    assert_eq!(values.lock().await.get("mode"), Some(&json!("auto")));
}

#[tokio::test]
async fn probe_tries_off_step_values_and_the_inclusive_maximum() {
    let mut property = int_property();
    let spec = property.int_spec.as_mut().unwrap();
    spec.max = Some("2".into());
    spec.step = Some("2".into());
    let fake = FakeBackend::new(TransportKind::CloudRest, "device-1", FakeMode::Apply)
        .with_value("limit", json!(0))
        // Candidate 3 is both off-step and the inclusive policy maximum. The
        // device rejects it by returning the preceding value on read-back.
        .await
        .mismatches([3]);
    let writes = fake.writes.clone();
    let values = fake.values.clone();
    let router = ControlRouter::new(vec![backend(fake)]);
    let (sender, mut cancellation) = watch::channel(false);
    let report = router
        .probe_values(
            &device("device-1"),
            &property,
            &ControlProbePolicy {
                min_value: 0,
                max_value: 3,
                max_candidates: 4,
                settle_delay: Duration::ZERO,
                operation_timeout: Duration::from_secs(1),
            },
            &mut cancellation,
        )
        .await
        .unwrap();
    drop(sender);

    assert_eq!(report.valid_values, [0, 1, 2]);
    assert_eq!(report.stop_value, Some(3));
    assert_eq!(report.stop_reason, ControlProbeStopReason::Mismatch);
    assert_eq!(*writes.lock().await, [0, 1, 2, 3, 0]);
    assert_eq!(values.lock().await.get("limit"), Some(&json!(0)));
}
