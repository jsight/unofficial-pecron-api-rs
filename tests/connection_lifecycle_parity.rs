#![cfg(all(feature = "ble", feature = "cloud-mqtt"))]

use std::{
    collections::{HashMap, HashSet, VecDeque},
    net::{IpAddr, Ipv4Addr},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use aes::Aes128;
use async_trait::async_trait;
use cbc::Encryptor;
use cipher::{BlockEncryptMut, KeyIvInit, block_padding::Pkcs7};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{mpsc, watch},
    task::JoinHandle,
    time::timeout,
};
use unofficial_pecron_api_rs::{
    AppConfig, AuthenticatedWifiAddressDiscovery, BackendWrite, CloudClient, CloudMqttConfig,
    CloudMqttControlBackend, CloudMqttEvent, CloudMqttSession, CloudMqttStatusSource, ConfigDevice,
    ConfigStore, ControlBackend, Device, DeviceAuthenticator, DeviceTelemetry, LanScanner, Monitor,
    MonitorDevice, MonitorPolicy, MonitorQuality, MqttConnection, MqttConnectionEvent,
    MqttConnector, MqttDevice, MqttReconnectPolicy, MqttStatusCache, PecronError, PropertyValue,
    Region, Result, SourceObservation, StatusSource, TransportCoordinator, TransportKind,
    TransportMode, TransportPolicy, TslProperty, WifiAddressDiscovery, match_ble_advertisement,
    protocol, select_bound_devices,
    transport::{
        ble::{
            BLE_DEVICE_PREFIX, BleAdvertisement, BleBackend, BleGattConnection, BleGattSelection,
            BleTransport, BleTransportConfig,
        },
        selection::BleStatusSource,
    },
};
use url::Url;

const SYNTHETIC_AUTH_KEY: &str = "MDEyMzQ1Njc4OWFiY2RlZg==";
const SYNTHETIC_DEVICE_KEY: &str = "ACD9296AD469";
const SYNTHETIC_AES_KEY: [u8; 16] = *b"0123456789abcdef";
const SYNTHETIC_BLE_CHALLENGE: [u8; 16] = *b"0123456789abcdef";

struct HttpResponse {
    status: u16,
    body: &'static str,
}

async fn fake_cloud_api(responses: Vec<HttpResponse>) -> (Url, JoinHandle<Vec<Vec<u8>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let mut requests = Vec::new();
        for response in responses {
            let (mut stream, _) = listener.accept().await.unwrap();
            let request = read_http_request(&mut stream).await;
            requests.push(request);
            let reason = match response.status {
                200 => "OK",
                404 => "Not Found",
                _ => "Synthetic",
            };
            let body = response.body;
            let response_text = format!(
                "HTTP/1.1 {} {reason}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                response.status,
                body.len()
            );
            stream.write_all(response_text.as_bytes()).await.unwrap();
            stream.shutdown().await.unwrap();
        }
        requests
    });
    (Url::parse(&format!("http://{address}")).unwrap(), task)
}

async fn read_http_request(stream: &mut TcpStream) -> Vec<u8> {
    let mut request = Vec::new();
    let mut chunk = [0_u8; 2048];
    loop {
        let count = stream.read(&mut chunk).await.unwrap();
        if count == 0 {
            break;
        }
        request.extend_from_slice(&chunk[..count]);
        if let Some(header_end) = request.windows(4).position(|window| window == b"\r\n\r\n") {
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
    }
    request
}

struct GuidanceMqttConnector {
    scripts: Mutex<VecDeque<Vec<MqttConnectionEvent>>>,
}

#[async_trait]
impl MqttConnector for GuidanceMqttConnector {
    async fn connect(&self, _config: &CloudMqttConfig) -> Result<Box<dyn MqttConnection>> {
        let events = self.scripts.lock().unwrap().pop_front().unwrap_or_default();
        Ok(Box::new(GuidanceMqttConnection {
            events: Mutex::new(events.into()),
        }))
    }
}

struct GuidanceMqttConnection {
    events: Mutex<VecDeque<MqttConnectionEvent>>,
}

#[async_trait]
impl MqttConnection for GuidanceMqttConnection {
    async fn next_event(&mut self) -> Result<MqttConnectionEvent> {
        let event = self.events.lock().unwrap().pop_front();
        match event {
            Some(event) => Ok(event),
            None => std::future::pending().await,
        }
    }

    async fn subscribe(&mut self, _topic: &str, _qos: u8) -> Result<()> {
        Ok(())
    }

    async fn publish(&mut self, _topic: &str, _payload: Vec<u8>, _qos: u8) -> Result<()> {
        Ok(())
    }

    async fn disconnect(&mut self) -> Result<()> {
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PublishedMqttPacket {
    topic: String,
    payload: Vec<u8>,
    qos: u8,
}

#[derive(Default)]
struct ReadRequestMqttState {
    published: Vec<PublishedMqttPacket>,
    order: Vec<String>,
    ignore_first_response: HashSet<String>,
    delay_next_response: HashMap<String, Duration>,
    response_values_by_device: HashMap<String, serde_json::Map<String, serde_json::Value>>,
}

struct ReadRequestMqttConnector {
    state: Arc<Mutex<ReadRequestMqttState>>,
}

struct ReadRequestMqttConnection {
    incoming: mpsc::UnboundedReceiver<MqttConnectionEvent>,
    sender: mpsc::UnboundedSender<MqttConnectionEvent>,
    devices: HashMap<String, String>,
    state: Arc<Mutex<ReadRequestMqttState>>,
}

#[async_trait]
impl MqttConnector for ReadRequestMqttConnector {
    async fn connect(&self, config: &CloudMqttConfig) -> Result<Box<dyn MqttConnection>> {
        let (sender, incoming) = mpsc::unbounded_channel();
        sender
            .send(MqttConnectionEvent::Connected)
            .map_err(|error| PecronError::Transport(error.to_string()))?;
        let devices = config
            .subscriptions()
            .iter()
            .filter_map(|topic| {
                let channel = topic.split('/').nth(3)?;
                let device_key = channel.strip_prefix("qdPK1")?;
                Some((channel.to_owned(), device_key.to_owned()))
            })
            .collect();
        Ok(Box::new(ReadRequestMqttConnection {
            incoming,
            sender,
            devices,
            state: self.state.clone(),
        }))
    }
}

#[async_trait]
impl MqttConnection for ReadRequestMqttConnection {
    async fn next_event(&mut self) -> Result<MqttConnectionEvent> {
        self.incoming
            .recv()
            .await
            .ok_or_else(|| PecronError::Transport("synthetic MQTT event stream ended".into()))
    }

    async fn subscribe(&mut self, _topic: &str, _qos: u8) -> Result<()> {
        Ok(())
    }

    async fn publish(&mut self, topic: &str, payload: Vec<u8>, qos: u8) -> Result<()> {
        let channel = topic
            .split('/')
            .nth(3)
            .ok_or_else(|| PecronError::Transport("invalid synthetic publish topic".into()))?;
        let device_key = self
            .devices
            .get(channel)
            .cloned()
            .ok_or_else(|| PecronError::DeviceNotFound(channel.to_owned()))?;
        let packet = protocol::parse_unstuffed_packet(&payload)?;
        if !matches!(packet.command, 0x0011 | 0x0013) {
            return Err(PecronError::Transport(format!(
                "unexpected synthetic MQTT command 0x{:04x}",
                packet.command
            )));
        }
        let (should_respond, response_delay, response_values) = {
            let mut state = self.state.lock().unwrap();
            state.order.push(format!("mqtt:{device_key}"));
            state.published.push(PublishedMqttPacket {
                topic: topic.to_owned(),
                payload,
                qos,
            });
            let should_respond =
                packet.command == 0x0011 && !state.ignore_first_response.remove(&device_key);
            let response_delay = should_respond
                .then(|| state.delay_next_response.remove(&device_key))
                .flatten();
            let response_values = should_respond
                .then(|| state.response_values_by_device.get(&device_key).cloned())
                .flatten();
            (should_respond, response_delay, response_values)
        };
        let percentage = if device_key == SYNTHETIC_DEVICE_KEY {
            77
        } else {
            65
        };
        if should_respond {
            let response_values = response_values.unwrap_or_else(|| {
                serde_json::Map::from_iter([
                    ("battery_percentage".into(), serde_json::json!(percentage)),
                    ("battery_temp".into(), serde_json::json!(22)),
                ])
            });
            let response = MqttConnectionEvent::Message {
                topic: format!("q/2/d/{channel}/bus_"),
                payload: serde_json::json!({
                    "deviceKey": device_key,
                    "data": {"kv": response_values}
                })
                .to_string()
                .into_bytes(),
            };
            if let Some(delay) = response_delay {
                let sender = self.sender.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(delay).await;
                    let _ = sender.send(response);
                });
            } else {
                self.sender
                    .send(response)
                    .map_err(|error| PecronError::Transport(error.to_string()))?;
            }
        }
        Ok(())
    }

    async fn disconnect(&mut self) -> Result<()> {
        Ok(())
    }
}

struct OrderedNoDataSource {
    kind: TransportKind,
    device_key: String,
    state: Arc<Mutex<ReadRequestMqttState>>,
    values: Option<serde_json::Map<String, serde_json::Value>>,
}

#[async_trait]
impl StatusSource for OrderedNoDataSource {
    fn kind(&self) -> TransportKind {
        self.kind
    }

    async fn read_status(&self, _device_key: &str) -> Result<Option<SourceObservation>> {
        self.state
            .lock()
            .unwrap()
            .order
            .push(format!("{:?}:{}", self.kind, self.device_key));
        Ok(self.values.clone().map(SourceObservation::now))
    }
}

fn guidance_system_message(code: i64) -> MqttConnectionEvent {
    MqttConnectionEvent::Message {
        topic: format!("q/2/d/qdPK1{SYNTHETIC_DEVICE_KEY}/sys_"),
        payload: format!(
            r#"{{"deviceKey":"{SYNTHETIC_DEVICE_KEY}","code":{code},"msg":"secret vendor quota text","type":"BUSI-ERROR"}}"#
        )
        .into_bytes(),
    }
}

fn guidance_online_barrier() -> MqttConnectionEvent {
    MqttConnectionEvent::Message {
        topic: format!("q/2/d/qdPK1{SYNTHETIC_DEVICE_KEY}/onl_"),
        payload: format!(r#"{{"deviceKey":"{SYNTHETIC_DEVICE_KEY}","data":{{"value":2}}}}"#)
            .into_bytes(),
    }
}

async fn run_guidance_mqtt_runtime(
    config: CloudMqttConfig,
    connector: Arc<dyn MqttConnector>,
    cache: Arc<MqttStatusCache>,
    expected_guidance: usize,
    expected_system_code: i64,
) -> Vec<String> {
    let (session, handle) = CloudMqttSession::with_connector(config, connector);
    let events = handle.subscribe();
    let (shutdown, receiver) = watch::channel(false);
    let (guidance_sender, mut guidance_receiver) = mpsc::unbounded_channel();
    let observer_cache = cache.clone();
    let observer_shutdown = receiver.clone();
    let observer = tokio::spawn(async move {
        observer_cache
            .run_cloud_mqtt_events(events, observer_shutdown, guidance_sender)
            .await;
    });
    let session = tokio::spawn(session.run(receiver));
    let mut messages = Vec::new();
    for _ in 0..expected_guidance {
        messages.push(
            timeout(Duration::from_secs(2), guidance_receiver.recv())
                .await
                .expect("managed MQTT observer should deliver guidance")
                .expect("managed MQTT guidance channel should stay open"),
        );
    }
    timeout(Duration::from_secs(2), async {
        loop {
            let status = cache
                .cloud_availability()
                .snapshot(SYNTHETIC_DEVICE_KEY)
                .await;
            if status.is_some_and(|status| {
                status.system_error_code == Some(expected_system_code)
                    && status.online == Some(false)
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("managed MQTT observer should reach the post-guidance status barrier");
    assert!(matches!(
        guidance_receiver.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    shutdown.send(true).unwrap();
    session.await.unwrap().unwrap();
    observer.await.unwrap();
    messages
}

struct FakeLanScanner(Vec<IpAddr>);

#[async_trait]
impl LanScanner for FakeLanScanner {
    async fn candidates(&self) -> Result<Vec<IpAddr>> {
        Ok(self.0.clone())
    }
}

struct FakeWifiAuthenticator {
    expected_key: String,
}

#[async_trait]
impl DeviceAuthenticator for FakeWifiAuthenticator {
    async fn verify(&self, device: &ConfigDevice, _address: IpAddr) -> Result<bool> {
        Ok(device
            .auth_key
            .as_ref()
            .is_some_and(|key| key.expose_secret() == self.expected_key))
    }
}

struct FakeLocalStatusSource {
    kind: TransportKind,
    dropped: Option<Arc<AtomicBool>>,
}

#[tokio::test]
async fn renewal_replaces_only_cloud_status_sources() {
    let local_dropped = Arc::new(AtomicBool::new(false));
    let old_cloud_dropped = Arc::new(AtomicBool::new(false));
    let new_cloud_dropped = Arc::new(AtomicBool::new(false));
    let source = |kind, dropped| -> Arc<dyn StatusSource> {
        Arc::new(FakeLocalStatusSource { kind, dropped })
    };
    let coordinator = TransportCoordinator::new(
        TransportPolicy::default(),
        "E300LFP",
        vec![
            source(TransportKind::Wifi, Some(local_dropped.clone())),
            source(TransportKind::CloudRest, Some(old_cloud_dropped.clone())),
        ],
    )
    .unwrap();
    let device = Device {
        device_key: SYNTHETIC_DEVICE_KEY.into(),
        product_key: "original-product".into(),
        ..Device::default()
    };
    let monitor = Monitor::new(
        MonitorPolicy::default(),
        vec![MonitorDevice::new(device, Arc::new(coordinator))],
    )
    .unwrap();
    assert!(
        monitor
            .replace_cloud_sources(
                SYNTHETIC_DEVICE_KEY,
                vec![],
                vec![
                    source(TransportKind::CloudRest, None),
                    source(TransportKind::CloudRest, None)
                ],
            )
            .await
            .is_err()
    );
    assert!(!old_cloud_dropped.load(Ordering::SeqCst));
    monitor
        .replace_cloud_sources(
            SYNTHETIC_DEVICE_KEY,
            vec![],
            vec![source(
                TransportKind::CloudRest,
                Some(new_cloud_dropped.clone()),
            )],
        )
        .await
        .unwrap();
    assert!(old_cloud_dropped.load(Ordering::SeqCst));
    assert!(!local_dropped.load(Ordering::SeqCst));
    assert!(!new_cloud_dropped.load(Ordering::SeqCst));
    monitor
        .replace_cloud_sources(SYNTHETIC_DEVICE_KEY, vec![], vec![])
        .await
        .unwrap();
    assert!(new_cloud_dropped.load(Ordering::SeqCst));
    assert!(!local_dropped.load(Ordering::SeqCst));
    assert_eq!(monitor.devices()[0].device.device_key, SYNTHETIC_DEVICE_KEY);
}

impl Drop for FakeLocalStatusSource {
    fn drop(&mut self) {
        if let Some(dropped) = &self.dropped {
            dropped.store(true, Ordering::SeqCst);
        }
    }
}

#[async_trait]
impl StatusSource for FakeLocalStatusSource {
    fn kind(&self) -> TransportKind {
        self.kind
    }

    async fn read_status(&self, _device_key: &str) -> Result<Option<SourceObservation>> {
        let mut values = serde_json::Map::new();
        values.insert(
            "host_packet_data_jdb".into(),
            serde_json::json!({
                "host_packet_voltage": 120,
                "host_packet_temp": 25,
                "host_packet_current": 0
            }),
        );
        Ok(Some(SourceObservation::now(values)))
    }
}

#[derive(Default)]
struct FakeGattState {
    indications: VecDeque<Vec<u8>>,
    commands: Vec<u16>,
    status: Option<Vec<u8>>,
    single_link: bool,
    opened: usize,
    active: usize,
    disconnected: usize,
    hold_status: Option<(
        tokio::sync::oneshot::Sender<()>,
        tokio::sync::oneshot::Receiver<()>,
    )>,
}

#[derive(Clone, Default)]
struct FakeGattBackend {
    state: Arc<Mutex<FakeGattState>>,
}

#[async_trait]
impl BleBackend for FakeGattBackend {
    async fn scan(&self, _duration: Duration) -> Result<Vec<BleAdvertisement>> {
        Ok(vec![BleAdvertisement {
            address: "AA:BB:CC:DD:EE:D4:69".into(),
            name: format!("{BLE_DEVICE_PREFIX}-ACD9296AD469"),
            rssi: Some(-47),
        }])
    }

    async fn connect(
        &self,
        _address: &str,
        _selection: &BleGattSelection,
    ) -> Result<Box<dyn BleGattConnection>> {
        let mut state = self.state.lock().unwrap();
        if state.single_link && state.active != 0 {
            return Err(PecronError::Transport(
                "fake peripheral only permits one connection".into(),
            ));
        }
        state.opened += 1;
        state.active += 1;
        Ok(Box::new(FakeGattConnection {
            state: self.state.clone(),
        }))
    }
}

struct FakeGattConnection {
    state: Arc<Mutex<FakeGattState>>,
}

#[async_trait]
impl BleGattConnection for FakeGattConnection {
    async fn request_mtu(&mut self, _mtu: u16) -> Result<Option<u16>> {
        Ok(Some(256))
    }

    async fn enable_indications(&mut self) -> Result<()> {
        Ok(())
    }

    async fn write(&mut self, bytes: &[u8]) -> Result<()> {
        let packet = protocol::parse_stuffed_packet(bytes)?;
        let hold = {
            let mut state = self.state.lock().unwrap();
            state.commands.push(packet.command);
            let response = match packet.command {
                0x7032 => Some((
                    0x7033,
                    protocol::encode_bytes_field(1, &SYNTHETIC_BLE_CHALLENGE)?,
                )),
                0x7034 => Some((0x7035, vec![0x00, 0x1a, 0x00, 0x00])),
                0x0013 => Some((0x7036, vec![0x00, 0x0a, 0x00, 0x00])),
                0x0011 => Some((
                    0x0014,
                    state.status.clone().unwrap_or_else(encrypted_host_status),
                )),
                _ => None,
            };
            if let Some((command, payload)) = response {
                state
                    .indications
                    .push_back(protocol::build_local_packet(7, command, &payload)?);
            }
            if packet.command == 0x0011 {
                state.hold_status.take()
            } else {
                None
            }
        };
        if let Some((started, release)) = hold {
            started.send(()).unwrap();
            release.await.unwrap();
        }
        Ok(())
    }

    async fn next_indication(&mut self) -> Result<Option<Vec<u8>>> {
        Ok(self.state.lock().unwrap().indications.pop_front())
    }

    async fn disconnect(&mut self) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        state.active -= 1;
        state.disconnected += 1;
        state.indications.clear();
        Ok(())
    }
}

fn encrypted_host_status() -> Vec<u8> {
    let plaintext = [
        0x01, 0x1c, 0x00, 0x02, // host_packet_data_jdb struct with two fields
        0x00, 0x12, 0x00, 120, // host packet voltage
        0x00, 0x22, 0x00, 25, // host packet temperature
    ];
    Encryptor::<Aes128>::new(
        (&SYNTHETIC_AES_KEY).into(),
        (&SYNTHETIC_BLE_CHALLENGE).into(),
    )
    .encrypt_padded_vec_mut::<Pkcs7>(&plaintext)
}

#[tokio::test]
async fn cli_oneshot_switch_reports_fresh_ac_dc_state_over_local_ble() {
    let device = Device {
        device_key: SYNTHETIC_DEVICE_KEY.into(),
        product_key: "synthetic".into(),
        ..Device::default()
    };
    let gatt = Arc::new(FakeGattBackend::default());
    let mut values = Vec::new();
    for (id, enabled) in [(40, true), (38, false)] {
        let packet = protocol::build_write_bool(1, id, enabled).unwrap();
        values.extend_from_slice(&protocol::parse_unstuffed_packet(&packet).unwrap().payload);
    }
    gatt.state.lock().unwrap().status = Some(
        Encryptor::<Aes128>::new(
            (&SYNTHETIC_AES_KEY).into(),
            (&SYNTHETIC_BLE_CHALLENGE).into(),
        )
        .encrypt_padded_vec_mut::<Pkcs7>(&values),
    );
    let transport = BleTransport::with_backend(
        SYNTHETIC_AUTH_KEY,
        Some("AA:BB:CC:DD:EE:D4:69".into()),
        Some(SYNTHETIC_DEVICE_KEY.into()),
        BleTransportConfig {
            challenge_timeout: Duration::from_millis(10),
            status_timeout: Duration::from_millis(10),
            status_quiet_timeout: Duration::from_millis(1),
            retry_delay: Duration::ZERO,
            ..BleTransportConfig::default()
        },
        gatt.clone(),
    )
    .unwrap();
    let backend = unofficial_pecron_api_rs::BleControlBackend::new(
        &device,
        transport,
        HashMap::from([("ac_switch_hm".into(), 40), ("dc_switch_hm".into(), 38)]),
    )
    .unwrap();
    let router = unofficial_pecron_api_rs::ControlRouter::new(vec![Arc::new(backend)]);
    assert_eq!(
        router.read_output_switches(&device).await,
        (Some(true), Some(false))
    );
    assert_eq!(
        gatt.state.lock().unwrap().commands,
        [0x7032, 0x7034, 0x0011]
    );
}

#[tokio::test]
async fn managed_ble_control_reuses_status_session_without_overlap() {
    use unofficial_pecron_api_rs::{
        BleControlBackend, ControlVerification,
        transport::{ble::BleDeviceSession, selection::StatusTsl},
    };

    let fixture = |key: &str| {
        let device = Device {
            device_key: key.into(),
            product_key: "synthetic".into(),
            ..Device::default()
        };
        let gatt = Arc::new(FakeGattBackend::default());
        let property = TslProperty::from_api(
            &serde_json::json!({"code":"ac_switch_hm","id":47,"dataType":"BOOL","subType":"RW"}),
        )
        .unwrap();
        let packet = protocol::build_write_bool(1, 47, true).unwrap();
        let values = protocol::parse_unstuffed_packet(&packet).unwrap().payload;
        {
            let mut fake = gatt.state.lock().unwrap();
            fake.single_link = true;
            fake.status = Some(
                Encryptor::<Aes128>::new(
                    (&SYNTHETIC_AES_KEY).into(),
                    (&SYNTHETIC_BLE_CHALLENGE).into(),
                )
                .encrypt_padded_vec_mut::<Pkcs7>(&values),
            );
        }
        let transport = BleTransport::with_backend(
            SYNTHETIC_AUTH_KEY,
            Some("AA:BB:CC:DD:EE:D4:69".into()),
            Some(key.into()),
            BleTransportConfig {
                challenge_timeout: Duration::from_millis(30),
                status_timeout: Duration::from_millis(30),
                status_quiet_timeout: Duration::from_millis(1),
                retry_delay: Duration::ZERO,
                control_indication_timeout: Duration::from_millis(1),
                ..BleTransportConfig::default()
            },
            gatt.clone(),
        )
        .unwrap();
        let session = BleDeviceSession::new(transport);
        let source = Arc::new(BleStatusSource::for_session(
            session.clone(),
            StatusTsl::new(vec![property.clone()]),
        ));
        let control =
            Arc::new(BleControlBackend::for_session(&device, session.clone(), None).unwrap());
        (device, property, gatt, source, control, session)
    };
    let (device, property, gatt, source, control, session) = fixture(SYNTHETIC_DEVICE_KEY);
    assert_eq!(
        control
            .write(&device, &property, &PropertyValue::Bool(true), true)
            .await
            .unwrap(),
        BackendWrite::Unavailable
    );
    assert_eq!(gatt.state.lock().unwrap().opened, 0);
    source.ensure_connected(&device.device_key).await.unwrap();
    assert_eq!(
        source
            .read_status(&device.device_key)
            .await
            .unwrap()
            .unwrap()
            .values["ac_switch_hm"],
        true
    );

    let (started, waiting) = tokio::sync::oneshot::channel();
    let (release, hold) = tokio::sync::oneshot::channel();
    gatt.state.lock().unwrap().hold_status = Some((started, hold));
    let active_write = tokio::spawn({
        let (control, device, property) = (control.clone(), device.clone(), property.clone());
        async move {
            control
                .write(&device, &property, &PropertyValue::Bool(true), true)
                .await
        }
    });
    timeout(Duration::from_secs(1), waiting)
        .await
        .unwrap()
        .unwrap();
    let mut next_read = Box::pin(source.read_status(&device.device_key));
    assert!(futures_util::poll!(&mut next_read).is_pending());
    assert_eq!(
        gatt.state.lock().unwrap().commands,
        [0x7032, 0x7034, 0x0011, 0x0013, 0x0011]
    );

    let (peer, _, peer_gatt, peer_source, _, _) = fixture("112233445566");
    assert!(
        timeout(
            Duration::from_secs(1),
            peer_source.read_status(&peer.device_key)
        )
        .await
        .unwrap()
        .unwrap()
        .is_some()
    );
    assert_eq!(peer_gatt.state.lock().unwrap().opened, 1);
    release.send(()).unwrap();
    assert!(matches!(
        active_write.await.unwrap().unwrap(),
        BackendWrite::Applied {
            verification: ControlVerification::Verified,
            ..
        }
    ));
    assert!(next_read.await.unwrap().is_some());
    assert_eq!(gatt.state.lock().unwrap().opened, 1);

    let (started, waiting) = tokio::sync::oneshot::channel();
    let (_release, hold) = tokio::sync::oneshot::channel();
    gatt.state.lock().unwrap().hold_status = Some((started, hold));
    let interrupted = tokio::spawn({
        let (source, key) = (source.clone(), device.device_key.clone());
        async move { source.read_status(&key).await }
    });
    timeout(Duration::from_secs(1), waiting)
        .await
        .unwrap()
        .unwrap();
    interrupted.abort();
    assert!(interrupted.await.unwrap_err().is_cancelled());
    assert_eq!(
        control
            .write(&device, &property, &PropertyValue::Bool(true), true)
            .await
            .unwrap(),
        BackendWrite::Unavailable
    );
    assert_eq!(gatt.state.lock().unwrap().disconnected, 1);
    assert!(
        source
            .read_status(&device.device_key)
            .await
            .unwrap()
            .is_some()
    );
    {
        let state = gatt.state.lock().unwrap();
        assert_eq!((state.opened, state.active), (2, 1));
        assert_eq!(
            state
                .commands
                .iter()
                .filter(|command| **command == 0x0013)
                .count(),
            1
        );
    }
    let explicit = BleControlBackend::for_session(
        &device,
        session,
        Some(HashMap::from([("ac_switch_hm".to_owned(), 51)])),
    )
    .unwrap();
    assert!(matches!(
        explicit
            .write(&device, &property, &PropertyValue::Bool(true), true)
            .await
            .unwrap(),
        BackendWrite::Applied {
            verification: ControlVerification::Mismatch,
            ..
        }
    ));
    assert!(
        gatt.state
            .lock()
            .unwrap()
            .commands
            .ends_with(&[0x0013, 0x0011])
    );
    assert_eq!(
        source
            .read_status(&device.device_key)
            .await
            .unwrap()
            .unwrap()
            .values["ac_switch_hm"],
        true
    );
}

fn local_monitor(
    device: &Device,
    kind: TransportKind,
    cloud: Arc<unofficial_pecron_api_rs::CloudAvailabilityCache>,
    dropped: Option<Arc<AtomicBool>>,
) -> Result<Monitor> {
    let source: Arc<dyn StatusSource> = Arc::new(FakeLocalStatusSource { kind, dropped });
    monitor_with_source(device, source, cloud)
}

fn monitor_with_source(
    device: &Device,
    source: Arc<dyn StatusSource>,
    cloud: Arc<unofficial_pecron_api_rs::CloudAvailabilityCache>,
) -> Result<Monitor> {
    let mode = TransportMode::LocalOnly;
    let poll = Duration::from_secs(70);
    let policy = TransportPolicy::new(mode, poll)?;
    let coordinator = Arc::new(
        TransportCoordinator::new(policy, &device.product_name, vec![source])?
            .with_cloud_availability(cloud),
    );
    let monitor_policy = MonitorPolicy::new(poll, mode)?
        .with_collection_window(Duration::ZERO, Duration::from_secs(1))?;
    Monitor::new(
        monitor_policy,
        vec![MonitorDevice::new(device.clone(), coordinator).with_model(&device.product_name)],
    )
}

async fn wait_for_mqtt_status(cache: &MqttStatusCache, device_key: &str) {
    timeout(Duration::from_secs(2), async {
        loop {
            if cache.read_status(device_key).await.unwrap().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the synthetic broker should deliver its bus_ response");
}

#[tokio::test]
async fn mqtt_status_cycle_publishes_read_request() {
    let device_a = SYNTHETIC_DEVICE_KEY;
    let device_b = "112233445566";
    let device_c = "CCDDEEFF0011";
    let devices = [
        MqttDevice::new("PK1", device_a).unwrap(),
        MqttDevice::new("PK1", device_b).unwrap(),
        MqttDevice::new("PK1", device_c).unwrap(),
    ];
    let config =
        CloudMqttConfig::new(Region::US, "synthetic-user", "synthetic-token", devices).unwrap();
    let state = Arc::new(Mutex::new(ReadRequestMqttState::default()));
    let connector = Arc::new(ReadRequestMqttConnector {
        state: state.clone(),
    });
    let (session, handle) = CloudMqttSession::with_connector(config, connector);
    let cache = Arc::new(MqttStatusCache::default());
    cache.bind_cloud_mqtt_session(&handle);
    let arrivals = handle.subscribe_with_arrival();
    let (shutdown, shutdown_rx) = watch::channel(false);
    let (guidance_sender, _guidance) = mpsc::unbounded_channel();
    let event_cache = cache.clone();
    let event_shutdown = shutdown_rx.clone();
    let event_task = tokio::spawn(async move {
        event_cache
            .run_cloud_mqtt_arrivals(arrivals, event_shutdown, guidance_sender)
            .await;
    });
    let session_task = tokio::spawn(session.run(shutdown_rx));

    let automatic =
        TransportPolicy::new(TransportMode::Automatic, Duration::from_secs(70)).unwrap();
    let make_coordinator = |device_key: &str| {
        let local: Arc<dyn StatusSource> = Arc::new(OrderedNoDataSource {
            kind: TransportKind::Wifi,
            device_key: device_key.to_owned(),
            state: state.clone(),
            values: None,
        });
        let cloud: Arc<dyn StatusSource> =
            Arc::new(CloudMqttStatusSource::new(&cache, handle.clone()));
        TransportCoordinator::new(automatic.clone(), "E300LFP", vec![local, cloud]).unwrap()
    };
    let coordinator_a = make_coordinator(device_a);
    let coordinator_b = make_coordinator(device_b);

    let _first_a = coordinator_a.poll(device_a).await;
    wait_for_mqtt_status(&cache, device_a).await;
    let status_a = coordinator_a.poll(device_a).await;
    assert_eq!(
        status_a
            .telemetry
            .as_ref()
            .and_then(|telemetry| telemetry.raw.get("battery_percentage")),
        Some(&serde_json::json!(77))
    );

    let _first_b = coordinator_b.poll(device_b).await;
    wait_for_mqtt_status(&cache, device_b).await;
    let status_b = coordinator_b.poll(device_b).await;
    assert_eq!(
        status_b
            .telemetry
            .as_ref()
            .and_then(|telemetry| telemetry.raw.get("battery_percentage")),
        Some(&serde_json::json!(65))
    );

    let published = state.lock().unwrap().published.clone();
    assert_eq!(published.len(), 4);
    for (index, (device_key, request)) in [
        (device_a, &published[0]),
        (device_a, &published[1]),
        (device_b, &published[2]),
        (device_b, &published[3]),
    ]
    .into_iter()
    .enumerate()
    {
        let channel = format!("qdPK1{device_key}");
        assert_eq!(request.topic, format!("q/1/d/{channel}/bus"));
        assert_eq!(request.qos, 1);
        assert_eq!(
            request.payload,
            protocol::build_read_request((index + 1) as u16).unwrap()
        );
    }
    let order = state.lock().unwrap().order.clone();
    assert_eq!(
        order,
        [
            format!("Wifi:{device_a}"),
            format!("mqtt:{device_a}"),
            format!("Wifi:{device_a}"),
            format!("mqtt:{device_a}"),
            format!("Wifi:{device_b}"),
            format!("mqtt:{device_b}"),
            format!("Wifi:{device_b}"),
            format!("mqtt:{device_b}"),
        ]
    );

    let device = Device {
        product_key: "PK1".into(),
        device_key: device_a.into(),
        ..Device::default()
    };
    let control = CloudMqttControlBackend::new_for_device(
        handle.clone(),
        &device,
        HashMap::from([("ac_switch_hm".to_owned(), 7)]),
    )
    .unwrap();
    let property = TslProperty {
        datapoint_id: Some(7),
        code: "ac_switch_hm".into(),
        name: "AC output".into(),
        data_type: "BOOL".into(),
        sub_type: "RW".into(),
        writable: true,
        specs: None,
        enum_values: Vec::new(),
        int_spec: None,
    };
    assert!(matches!(
        control
            .write(&device, &property, &PropertyValue::Bool(true), false)
            .await
            .unwrap(),
        BackendWrite::Applied { .. }
    ));
    let after_control = state.lock().unwrap().published.last().unwrap().clone();
    assert_eq!(after_control.topic, format!("q/1/d/qdPK1{device_a}/bus"));
    assert_eq!(after_control.qos, 1);
    assert_eq!(
        after_control.payload,
        protocol::build_write_bool(5, 7, true).unwrap()
    );

    let before_local_modes = state.lock().unwrap().published.len();
    let before_ble_order = state.lock().unwrap().order.len();
    let ble_values =
        serde_json::Map::from_iter([("ac_output_voltage_io".into(), serde_json::json!(120))]);
    let ble: Arc<dyn StatusSource> = Arc::new(OrderedNoDataSource {
        kind: TransportKind::Ble,
        device_key: device_a.to_owned(),
        state: state.clone(),
        values: Some(ble_values),
    });
    let wifi: Arc<dyn StatusSource> = Arc::new(OrderedNoDataSource {
        kind: TransportKind::Wifi,
        device_key: device_a.to_owned(),
        state: state.clone(),
        values: None,
    });
    let active_mqtt: Arc<dyn StatusSource> =
        Arc::new(CloudMqttStatusSource::new(&cache, handle.clone()));
    let rest: Arc<dyn StatusSource> = Arc::new(OrderedNoDataSource {
        kind: TransportKind::CloudRest,
        device_key: device_a.to_owned(),
        state: state.clone(),
        values: None,
    });
    let ble_coordinator = TransportCoordinator::new(
        automatic.clone(),
        "E300LFP",
        vec![ble, wifi, active_mqtt, rest],
    )
    .unwrap();
    assert!(ble_coordinator.poll(device_a).await.telemetry.is_some());
    assert_eq!(state.lock().unwrap().published.len(), before_local_modes);
    assert_eq!(
        state.lock().unwrap().order[before_ble_order..],
        [format!("Ble:{device_a}")]
    );

    let before_empty_ble_order = state.lock().unwrap().order.len();
    let before_empty_ble_publish = state.lock().unwrap().published.len();
    let empty_ble: Arc<dyn StatusSource> = Arc::new(OrderedNoDataSource {
        kind: TransportKind::Ble,
        device_key: device_c.to_owned(),
        state: state.clone(),
        values: Some(serde_json::Map::new()),
    });
    let empty_wifi: Arc<dyn StatusSource> = Arc::new(OrderedNoDataSource {
        kind: TransportKind::Wifi,
        device_key: device_c.to_owned(),
        state: state.clone(),
        values: None,
    });
    let empty_mqtt: Arc<dyn StatusSource> =
        Arc::new(CloudMqttStatusSource::new(&cache, handle.clone()));
    let empty_rest: Arc<dyn StatusSource> = Arc::new(OrderedNoDataSource {
        kind: TransportKind::CloudRest,
        device_key: device_c.to_owned(),
        state: state.clone(),
        values: None,
    });
    let empty_ble_coordinator = TransportCoordinator::new(
        automatic,
        "E300LFP",
        vec![empty_ble, empty_wifi, empty_mqtt, empty_rest],
    )
    .unwrap();
    let _ = empty_ble_coordinator.poll(device_c).await;
    let after_empty_ble_order = state.lock().unwrap().order.clone();
    assert_eq!(
        &after_empty_ble_order[before_empty_ble_order..before_empty_ble_order + 3],
        [
            format!("Ble:{device_c}"),
            format!("Wifi:{device_c}"),
            format!("mqtt:{device_c}"),
        ]
    );
    assert!(state.lock().unwrap().published.len() > before_empty_ble_publish);

    let before_local_only = state.lock().unwrap().published.len();
    let local_only =
        TransportPolicy::new(TransportMode::LocalOnly, Duration::from_secs(70)).unwrap();
    let local: Arc<dyn StatusSource> = Arc::new(OrderedNoDataSource {
        kind: TransportKind::Wifi,
        device_key: device_a.to_owned(),
        state: state.clone(),
        values: None,
    });
    let mqtt: Arc<dyn StatusSource> = Arc::new(CloudMqttStatusSource::new(&cache, handle.clone()));
    let local_coordinator =
        TransportCoordinator::new(local_only, "E300LFP", vec![local, mqtt]).unwrap();
    let _ = local_coordinator.poll(device_a).await;
    assert_eq!(state.lock().unwrap().published.len(), before_local_only);

    shutdown.send(true).unwrap();
    session_task.await.unwrap().unwrap();
    event_task.await.unwrap();
}

#[tokio::test]
async fn mqtt_status_once_retries_an_incomplete_device() {
    let device_key = SYNTHETIC_DEVICE_KEY;
    let already_complete_key = "112233445566";
    let config = CloudMqttConfig::new(
        Region::US,
        "synthetic-user",
        "synthetic-token",
        [
            MqttDevice::new("PK1", device_key).unwrap(),
            MqttDevice::new("PK1", already_complete_key).unwrap(),
        ],
    )
    .unwrap();
    let state = Arc::new(Mutex::new(ReadRequestMqttState {
        ignore_first_response: HashSet::from([device_key.to_owned()]),
        ..ReadRequestMqttState::default()
    }));
    let connector = Arc::new(ReadRequestMqttConnector {
        state: state.clone(),
    });
    let (session, handle) = CloudMqttSession::with_connector(config, connector);
    let cache = Arc::new(MqttStatusCache::default());
    cache.bind_cloud_mqtt_session(&handle);
    let arrivals = handle.subscribe_with_arrival();
    let (shutdown, shutdown_rx) = watch::channel(false);
    let (guidance_sender, _guidance) = mpsc::unbounded_channel();
    let event_cache = cache.clone();
    let event_shutdown = shutdown_rx.clone();
    let event_task = tokio::spawn(async move {
        event_cache
            .run_cloud_mqtt_arrivals(arrivals, event_shutdown, guidance_sender)
            .await;
    });
    let session_task = tokio::spawn(session.run(shutdown_rx));
    timeout(Duration::from_secs(2), async {
        loop {
            if cache.cloud_availability().mqtt_connected().await == Some(true) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("synthetic MQTT session should connect before status collection");

    cache
        .record(
            already_complete_key,
            serde_json::Map::from_iter([
                ("battery_percentage".into(), serde_json::json!(65)),
                ("battery_temp".into(), serde_json::json!(22)),
            ]),
        )
        .await;

    let policy = TransportPolicy::new(TransportMode::MqttOnly, Duration::from_secs(70)).unwrap();
    let make_device = |key: &str| {
        let source: Arc<dyn StatusSource> =
            Arc::new(CloudMqttStatusSource::new(&cache, handle.clone()));
        let coordinator =
            Arc::new(TransportCoordinator::new(policy.clone(), "E300LFP", vec![source]).unwrap());
        MonitorDevice::new(
            Device {
                product_key: "PK1".into(),
                device_key: key.into(),
                product_name: "E300LFP".into(),
                ..Device::default()
            },
            coordinator,
        )
    };
    let monitor_policy = MonitorPolicy::new(Duration::from_secs(70), TransportMode::MqttOnly)
        .unwrap()
        .with_collection_window(Duration::from_millis(40), Duration::from_millis(1))
        .unwrap();
    let monitor = Monitor::new(
        monitor_policy,
        vec![make_device(device_key), make_device(already_complete_key)],
    )
    .unwrap();
    let snapshot = monitor.status_once().await.unwrap();
    assert!(
        snapshot.devices[0]
            .telemetry
            .as_ref()
            .is_some_and(DeviceTelemetry::has_telemetry_fields)
    );
    assert!(
        snapshot.devices[1]
            .telemetry
            .as_ref()
            .is_some_and(DeviceTelemetry::has_telemetry_fields)
    );
    assert_eq!(
        snapshot.devices[0]
            .telemetry
            .as_ref()
            .and_then(|telemetry| telemetry.raw.get("battery_percentage")),
        Some(&serde_json::json!(77))
    );
    assert_eq!(
        snapshot.devices[1]
            .telemetry
            .as_ref()
            .and_then(|telemetry| telemetry.raw.get("battery_percentage")),
        Some(&serde_json::json!(65))
    );
    let requests = state.lock().unwrap().published.clone();
    assert!(
        requests.len() >= 4,
        "one-shot should repeat the full device pass while a device is incomplete"
    );
    for request in &requests {
        assert!(
            request.topic == format!("q/1/d/qdPK1{device_key}/bus")
                || request.topic == format!("q/1/d/qdPK1{already_complete_key}/bus"),
            "unexpected device topic {}",
            request.topic
        );
        assert_eq!(request.qos, 1);
        let packet = protocol::parse_unstuffed_packet(&request.payload).unwrap();
        assert_eq!(packet.command, 0x0011);
        assert_eq!(
            request.payload,
            protocol::build_read_request(packet.packet_id).unwrap()
        );
    }
    let count_for = |key: &str| {
        requests
            .iter()
            .filter(|request| request.topic == format!("q/1/d/qdPK1{key}/bus"))
            .count()
    };
    let incomplete_device_requests = count_for(device_key);
    let completed_peer_requests = count_for(already_complete_key);
    assert!(
        incomplete_device_requests >= 2,
        "incomplete device gets retried"
    );
    assert_eq!(
        completed_peer_requests, incomplete_device_requests,
        "upstream one-shot retries repeat the full device pass, including a peer that completed earlier"
    );
    let mut packet_ids = requests
        .iter()
        .map(|request| {
            protocol::parse_unstuffed_packet(&request.payload)
                .unwrap()
                .packet_id
        })
        .collect::<Vec<_>>();
    packet_ids.sort_unstable();
    assert_eq!(
        packet_ids,
        (1..=requests.len() as u16).collect::<Vec<_>>(),
        "the read requests share one monotonic session packet-id sequence"
    );

    shutdown.send(true).unwrap();
    session_task.await.unwrap().unwrap();
    event_task.await.unwrap();
}

#[tokio::test]
async fn mqtt_status_once_uses_late_cached_response_without_republishing() {
    let device_key = SYNTHETIC_DEVICE_KEY;
    let config = CloudMqttConfig::new(
        Region::US,
        "synthetic-user",
        "synthetic-token",
        [MqttDevice::new("PK1", device_key).unwrap()],
    )
    .unwrap();
    let state = Arc::new(Mutex::new(ReadRequestMqttState {
        delay_next_response: HashMap::from([(device_key.to_owned(), Duration::from_millis(2))]),
        ..ReadRequestMqttState::default()
    }));
    let connector = Arc::new(ReadRequestMqttConnector {
        state: state.clone(),
    });
    let (session, handle) = CloudMqttSession::with_connector(config, connector);
    let cache = Arc::new(MqttStatusCache::default());
    cache.bind_cloud_mqtt_session(&handle);
    let arrivals = handle.subscribe_with_arrival();
    let (shutdown, shutdown_rx) = watch::channel(false);
    let (guidance_sender, _guidance) = mpsc::unbounded_channel();
    let event_cache = cache.clone();
    let event_shutdown = shutdown_rx.clone();
    let event_task = tokio::spawn(async move {
        event_cache
            .run_cloud_mqtt_arrivals(arrivals, event_shutdown, guidance_sender)
            .await;
    });
    let session_task = tokio::spawn(session.run(shutdown_rx));
    timeout(Duration::from_secs(2), async {
        loop {
            if cache.cloud_availability().mqtt_connected().await == Some(true) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("synthetic MQTT session should connect before status collection");

    let source: Arc<dyn StatusSource> =
        Arc::new(CloudMqttStatusSource::new(&cache, handle.clone()));
    let coordinator = Arc::new(
        TransportCoordinator::new(
            TransportPolicy::new(TransportMode::MqttOnly, Duration::from_secs(70)).unwrap(),
            "E300LFP",
            vec![source],
        )
        .unwrap(),
    );
    let device = Device {
        product_key: "PK1".into(),
        device_key: device_key.into(),
        product_name: "E300LFP".into(),
        ..Device::default()
    };
    let policy = MonitorPolicy::new(Duration::from_secs(70), TransportMode::MqttOnly)
        .unwrap()
        .with_collection_window(Duration::from_millis(80), Duration::from_millis(20))
        .unwrap();
    let monitor = Monitor::new(policy, vec![MonitorDevice::new(device, coordinator)]).unwrap();
    let snapshot = monitor.status_once().await.unwrap();
    assert!(
        snapshot.devices[0]
            .telemetry
            .as_ref()
            .is_some_and(DeviceTelemetry::has_telemetry_fields)
    );
    assert_eq!(
        state.lock().unwrap().published.len(),
        1,
        "a qualified reply received before the next retry should complete the one-shot without another cloud read"
    );

    shutdown.send(true).unwrap();
    session_task.await.unwrap().unwrap();
    event_task.await.unwrap();
}

#[tokio::test]
async fn mqtt_status_once_merges_local_partial_data_with_late_cloud_data() {
    let device_key = SYNTHETIC_DEVICE_KEY;
    let config = CloudMqttConfig::new(
        Region::US,
        "synthetic-user",
        "synthetic-token",
        [MqttDevice::new("PK1", device_key).unwrap()],
    )
    .unwrap();
    let state = Arc::new(Mutex::new(ReadRequestMqttState {
        delay_next_response: HashMap::from([(device_key.to_owned(), Duration::from_millis(2))]),
        response_values_by_device: HashMap::from([(
            device_key.to_owned(),
            serde_json::Map::from_iter([("battery_temp".into(), serde_json::json!(22))]),
        )]),
        ..ReadRequestMqttState::default()
    }));
    let connector = Arc::new(ReadRequestMqttConnector {
        state: state.clone(),
    });
    let (session, handle) = CloudMqttSession::with_connector(config, connector);
    let cache = Arc::new(MqttStatusCache::default());
    // The delayed reply below carries only temperature, but the MQTT cache's
    // accumulated view retains this older SOC. A passive cache check must
    // apply the unread packet delta and preserve the newer local battery.
    cache
        .record(
            device_key,
            serde_json::Map::from_iter([("battery_percentage".into(), serde_json::json!(41))]),
        )
        .await;
    cache.bind_cloud_mqtt_session(&handle);
    let arrivals = handle.subscribe_with_arrival();
    let (shutdown, shutdown_rx) = watch::channel(false);
    let (guidance_sender, _guidance) = mpsc::unbounded_channel();
    let event_cache = cache.clone();
    let event_shutdown = shutdown_rx.clone();
    let event_task = tokio::spawn(async move {
        event_cache
            .run_cloud_mqtt_arrivals(arrivals, event_shutdown, guidance_sender)
            .await;
    });
    let session_task = tokio::spawn(session.run(shutdown_rx));
    timeout(Duration::from_secs(2), async {
        loop {
            if cache.cloud_availability().mqtt_connected().await == Some(true) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("synthetic MQTT session should connect before status collection");

    let local_values =
        serde_json::Map::from_iter([("battery_percentage".into(), serde_json::json!(90))]);
    let local: Arc<dyn StatusSource> = Arc::new(OrderedNoDataSource {
        kind: TransportKind::Wifi,
        device_key: device_key.to_owned(),
        state: state.clone(),
        values: Some(local_values),
    });
    let cloud: Arc<dyn StatusSource> = Arc::new(CloudMqttStatusSource::new(&cache, handle.clone()));
    let coordinator = Arc::new(
        TransportCoordinator::new(
            TransportPolicy::new(TransportMode::Automatic, Duration::from_secs(70)).unwrap(),
            "E300LFP",
            vec![local, cloud],
        )
        .unwrap(),
    );
    let policy = MonitorPolicy::new(Duration::from_secs(70), TransportMode::Automatic)
        .unwrap()
        .with_collection_window(Duration::from_millis(80), Duration::from_millis(20))
        .unwrap();
    let monitor = Monitor::new(
        policy,
        vec![MonitorDevice::new(
            Device {
                product_key: "PK1".into(),
                device_key: device_key.into(),
                product_name: "E300LFP".into(),
                ..Device::default()
            },
            coordinator,
        )],
    )
    .unwrap();

    let snapshot = monitor.status_once().await.unwrap();
    let telemetry = snapshot.devices[0].telemetry.as_ref().unwrap();
    assert!(telemetry.has_telemetry_fields());
    assert_eq!(
        telemetry.raw.get("battery_percentage"),
        Some(&serde_json::json!(90))
    );
    assert_eq!(
        telemetry.raw.get("battery_temp"),
        Some(&serde_json::json!(22))
    );
    assert_eq!(state.lock().unwrap().published.len(), 1);

    shutdown.send(true).unwrap();
    session_task.await.unwrap().unwrap();
    event_task.await.unwrap();
}

#[tokio::test]
async fn mqtt_system_error_guidance_is_rate_limited() {
    let mut config = CloudMqttConfig::new(
        Region::US,
        "synthetic-user",
        "synthetic-token",
        [MqttDevice::new("PK1", SYNTHETIC_DEVICE_KEY).unwrap()],
    )
    .unwrap();
    config.set_reconnect_policy(
        MqttReconnectPolicy::new(Duration::from_millis(1), Duration::from_millis(1)).unwrap(),
    );
    let connector = Arc::new(GuidanceMqttConnector {
        scripts: Mutex::new(
            vec![
                vec![
                    MqttConnectionEvent::Connected,
                    guidance_system_message(4007),
                    guidance_system_message(4007),
                    guidance_system_message(4026),
                    MqttConnectionEvent::Disconnected {
                        reason: "synthetic reconnect".into(),
                    },
                ],
                vec![
                    MqttConnectionEvent::Connected,
                    guidance_system_message(4007),
                    guidance_system_message(4026),
                    guidance_online_barrier(),
                    MqttConnectionEvent::Disconnected {
                        reason: "synthetic end after barrier".into(),
                    },
                ],
            ]
            .into(),
        ),
    });
    let cache = Arc::new(MqttStatusCache::default());
    let availability = cache.cloud_availability();
    availability.set_poll_interval(85).await;
    let messages = run_guidance_mqtt_runtime(config, connector, cache.clone(), 4, 4026).await;

    assert_eq!(
        messages.iter().filter(|line| line.contains("4007")).count(),
        1
    );
    assert_eq!(
        messages.iter().filter(|line| line.contains("4026")).count(),
        2
    );
    assert_eq!(
        messages
            .iter()
            .filter(|line| line.contains("Current poll interval=85s"))
            .count(),
        1
    );
    assert_eq!(
        messages
            .iter()
            .filter(|line| line.contains("raise it"))
            .count(),
        1
    );
    assert!(
        messages
            .iter()
            .all(|line| !line.contains("secret vendor quota text"))
    );

    let device = Device {
        device_name: "E300LFP_D469".into(),
        product_key: "PK1".into(),
        device_key: SYNTHETIC_DEVICE_KEY.into(),
        product_name: "E300LFP".into(),
        online: true,
        ..Device::default()
    };
    let monitor = local_monitor(&device, TransportKind::Wifi, availability, None).unwrap();
    let snapshot = monitor.poll_once().await.unwrap();
    assert_eq!(
        snapshot.devices[0]
            .cloud_availability
            .as_ref()
            .unwrap()
            .system_error_code,
        Some(4026)
    );
    let rendered = snapshot.to_human();
    assert!(rendered.contains("Pecron system code 4026"));
    assert!(!rendered.contains("secret vendor quota text"));

    let mut next_config = CloudMqttConfig::new(
        Region::US,
        "synthetic-user",
        "synthetic-token",
        [MqttDevice::new("PK1", SYNTHETIC_DEVICE_KEY).unwrap()],
    )
    .unwrap();
    next_config.set_reconnect_policy(
        MqttReconnectPolicy::new(Duration::from_millis(1), Duration::from_millis(1)).unwrap(),
    );
    let next_runtime = Arc::new(MqttStatusCache::default());
    let next_connector = Arc::new(GuidanceMqttConnector {
        scripts: Mutex::new(
            vec![vec![
                MqttConnectionEvent::Connected,
                guidance_system_message(4007),
                guidance_system_message(4007),
                guidance_system_message(4026),
                guidance_system_message(4026),
                guidance_online_barrier(),
            ]]
            .into(),
        ),
    });
    let next_messages =
        run_guidance_mqtt_runtime(next_config, next_connector, next_runtime, 4, 4026).await;
    assert_eq!(
        next_messages
            .iter()
            .filter(|line| line.contains("4007"))
            .count(),
        1
    );
    assert_eq!(
        next_messages
            .iter()
            .filter(|line| line.contains("4026"))
            .count(),
        2
    );
    assert_eq!(
        next_messages
            .iter()
            .filter(|line| line.contains("raise it"))
            .count(),
        1
    );
    assert_eq!(
        next_messages
            .iter()
            .filter(|line| line.contains("Current poll interval is not available"))
            .count(),
        1
    );
}

#[tokio::test]
async fn configured_binding_survives_incomplete_account_list() {
    for account_response in [
        HttpResponse {
            status: 200,
            body: r#"{"code":200,"data":[]}"#,
        },
        HttpResponse {
            status: 503,
            body: "{}",
        },
    ] {
        let (client, server) = authenticated_cloud_fixture(vec![
            HttpResponse {
                status: 200,
                body: r#"{"code":200,"data":{"productName":"Station A"}}"#,
            },
            HttpResponse {
                status: 200,
                body: r#"{"code":200,"data":{}}"#,
            },
            account_response,
            HttpResponse {
                status: 200,
                body: r#"{"code":200,"data":{"properties":[]}}"#,
            },
            HttpResponse {
                status: 200,
                body: r#"{"code":200,"data":[{"productKey":"ProductA","deviceKey":"StationA","online":true}]}"#,
            },
        ])
        .await;
        let resolved = client
            .resolve_configured_device_bindings(&[
                cloud_candidate("ProductA", "StationA"),
                cloud_candidate("NoBinding", "StationB"),
            ])
            .await
            .unwrap();
        let verified = resolved[0].as_ref().unwrap();
        assert_eq!(verified.device_name, "Station A");
        assert_eq!(verified.product_name, "Station A");
        assert_eq!(verified.product_key, "ProductA");
        assert_eq!(verified.device_key, "StationA");
        assert!(resolved[1].is_none());
        assert!(
            client
                .get_product_tsl_catalog(verified)
                .await
                .unwrap()
                .is_complete()
        );
        assert_eq!(
            client.get_device_online_status(verified).await.unwrap()["online"],
            true
        );
        let requests = server.await.unwrap();
        let paths: Vec<_> = requests
            .iter()
            .skip(1)
            .map(|request| {
                std::str::from_utf8(request)
                    .unwrap()
                    .lines()
                    .next()
                    .unwrap()
            })
            .collect();
        assert!(paths.iter().all(|path| path.starts_with("GET ")));
        assert!(
            paths[0].contains("getDeviceBindingInfo?")
                && paths[0].contains("dk=StationA")
                && paths[0].contains("pk=ProductA")
        );
        assert!(paths[1].contains("getDeviceBindingInfo?") && paths[1].contains("dk=StationB"));
        assert!(paths[2].contains("userDeviceList"));
        assert!(paths[3].contains("productTSL") && paths[3].contains("pk=ProductA"));
        assert!(paths[4].contains("userDeviceList?pageNum=1&pageSize=100"));
    }
}

#[tokio::test]
async fn configured_binding_survives_incomplete_account_list_without_admitting_conflicts() {
    let (client, server) = authenticated_cloud_fixture(vec![
        HttpResponse {
            status: 200,
            body: r#"{"code":4007,"msg":"not bound"}"#,
        },
        HttpResponse {
            status: 200,
            body: r#"{"code":200,"data":[]}"#,
        },
        HttpResponse {
            status: 200,
            body: r#"{"code":200,"data":{"bound":false,"productName":"unbound"}}"#,
        },
        HttpResponse {
            status: 200,
            body: r#"{"code":200,"data":{"deviceKey":"different","productName":"conflict"}}"#,
        },
        HttpResponse {
            status: 200,
            body: r#"{"code":200,"data":{"unexpected":true}}"#,
        },
        HttpResponse {
            status: 200,
            body: r#"{"code":200,"data":{"productName":"Bad online metadata","online":[]}}"#,
        },
        HttpResponse {
            status: 404,
            body: "{}",
        },
        HttpResponse {
            status: 200,
            body: r#"{"code":200,"data":{"list":[
            {"deviceKey":"CORRECT","productKey":"canonical","deviceName":"Corrected"},
            {"deviceKey":"ambiguous","productKey":"P1"},
            {"deviceKey":"ambiguous","productKey":"P2"},
            {"deviceKey":"UNBOUND","productKey":"same"},
            {"deviceKey":"CONFLICT","productKey":"same"},
            {"deviceKey":"UNKNOWN","productKey":"same"},
            {"deviceKey":"MALFORMED","productKey":"same"},
            {"deviceKey":"LEGACY","productKey":"same","deviceName":"Legacy account listing"}
        ]}}"#,
        },
    ])
    .await;
    let resolved = client
        .resolve_configured_device_bindings(&[
            cloud_candidate("stale", "correct"),
            cloud_candidate("stale", "ambiguous"),
            cloud_candidate("same", "unbound"),
            cloud_candidate("same", "conflict"),
            cloud_candidate("same", "unknown"),
            cloud_candidate("same", "malformed"),
            cloud_candidate("same", "legacy"),
        ])
        .await
        .unwrap();
    assert_eq!(resolved[0].as_ref().unwrap().product_key, "canonical");
    assert_eq!(resolved[0].as_ref().unwrap().device_name, "Corrected");
    assert!(resolved[1..6].iter().all(Option::is_none));
    assert_eq!(
        resolved[6].as_ref().unwrap().device_name,
        "Legacy account listing"
    );
    let requests = server.await.unwrap();
    assert!(
        requests[1..8]
            .iter()
            .all(|request| String::from_utf8_lossy(request).contains("getDeviceBindingInfo"))
    );
    assert!(String::from_utf8_lossy(&requests[8]).contains("userDeviceList"));
}

fn cloud_candidate(product_key: &str, device_key: &str) -> Device {
    Device {
        product_key: product_key.into(),
        device_key: device_key.into(),
        device_name: "Configured fallback".into(),
        ..Device::default()
    }
}

#[tokio::test]
async fn configured_binding_survives_incomplete_account_list_with_name_fallback() {
    let (client, server) = authenticated_cloud_fixture(vec![
        HttpResponse {
            status: 200,
            body: r#"{"code":200,"data":{"productName":"Bound name"}}"#,
        },
        HttpResponse {
            status: 200,
            body: r#"{"code":200,"data":{"isBound":true}}"#,
        },
        HttpResponse {
            status: 200,
            body: r#"{"code":200,"data":{"isBound":true}}"#,
        },
        HttpResponse {
            status: 200,
            body: r#"{"code":200,"data":{"list":[
                {"productKey":"P1","name":"Catalog candidate"},
                {"productKey":"P2","name":"Catalog fallback"}
            ]}}"#,
        },
    ])
    .await;
    let configured = [
        cloud_candidate("P1", "name-from-binding"),
        cloud_candidate("P2", "name-from-catalog"),
        cloud_candidate("P3", "name-from-config"),
    ];
    let resolved = client
        .resolve_configured_device_bindings(&configured)
        .await
        .unwrap();
    let names: Vec<_> = resolved
        .iter()
        .map(|device| device.as_ref().unwrap().device_name.as_str())
        .collect();
    assert_eq!(
        names,
        ["Bound name", "Catalog fallback", "Configured fallback"]
    );
    let requests = server.await.unwrap();
    assert!(
        requests[1..4]
            .iter()
            .all(|r| String::from_utf8_lossy(r).contains("getDeviceBindingInfo"))
    );
    assert!(String::from_utf8_lossy(&requests[4]).contains("getProductList"));
}

#[tokio::test]
async fn configured_binding_survives_incomplete_account_list_preserving_rate_limit() {
    let (client, server) = authenticated_cloud_fixture(vec![HttpResponse {
        status: 200,
        body: r#"{"code":4026,"msg":"limit"}"#,
    }])
    .await;
    assert!(matches!(
        client
            .resolve_configured_device_bindings(&[cloud_candidate("P1", "DK")])
            .await,
        Err(PecronError::RateLimited {
            code: Some(4026),
            ..
        }),
    ));
    let requests = server.await.unwrap();
    assert_eq!(requests.len(), 2);
    assert!(String::from_utf8_lossy(&requests[1]).contains("getDeviceBindingInfo"));
}

#[tokio::test]
async fn configured_binding_survives_incomplete_account_list_preserving_auth_failures() {
    let (client, server) = authenticated_cloud_fixture(vec![HttpResponse {
        status: 200,
        body: r#"{"code":403,"msg":"authorization denied"}"#,
    }])
    .await;
    assert!(matches!(
        client
            .resolve_configured_device_bindings(&[cloud_candidate("P1", "DK")])
            .await,
        Err(PecronError::Api { code: 403, .. }),
    ));
    assert_eq!(server.await.unwrap().len(), 2);

    let (client, server) = authenticated_cloud_fixture(vec![
        HttpResponse {
            status: 200,
            body: r#"{"code":200,"data":{"productName":"Verified"}}"#,
        },
        HttpResponse {
            status: 200,
            body: r#"{"code":200,"data":{}}"#,
        },
        HttpResponse {
            status: 401,
            body: "{}",
        },
    ])
    .await;
    assert!(matches!(
        client.resolve_configured_device_bindings(&[
            cloud_candidate("P1", "DK1"), cloud_candidate("P2", "DK2"),
        ]).await,
        Err(PecronError::Http(error)) if error.status() == Some(reqwest::StatusCode::UNAUTHORIZED),
    ));
    let requests = server.await.unwrap();
    assert!(String::from_utf8_lossy(&requests[3]).contains("userDeviceList"));

    let (client, server) = authenticated_cloud_fixture(vec![
        HttpResponse {
            status: 200,
            body: r#"{"code":200,"data":{"bound":true}}"#,
        },
        HttpResponse {
            status: 429,
            body: "{}",
        },
    ])
    .await;
    assert!(matches!(
        client
            .resolve_configured_device_bindings(&[cloud_candidate("P1", "DK")])
            .await,
        Err(PecronError::RateLimited { .. }),
    ));
    let requests = server.await.unwrap();
    assert!(String::from_utf8_lossy(&requests[2]).contains("getProductList"));
}

#[tokio::test]
async fn configured_availability_reuses_one_paginated_account_snapshot() {
    let keys = [
        "EXPLICIT-OFFLINE",
        "LATER-PAGE",
        "UNKNOWN",
        "AMBIGUOUS",
        "UNBOUND",
    ];
    let mut responses: Vec<_> = keys
        .iter()
        .map(|_| HttpResponse {
            status: 404,
            body: "{}",
        })
        .collect();
    responses.extend([
        HttpResponse {
            status: 200,
            body: r#"{"code":200,"data":{"hasNextPage":true,"list":[
                {"productKey":"P1","deviceKey":"EXPLICIT-OFFLINE","onlineStatus":"false","value":1},
                {"productKey":"P1","deviceKey":"UNKNOWN","onlineStatus":"invalid"},
                {"productKey":"P1","deviceKey":"AMBIGUOUS","onlineStatus":true},
                {"productKey":"P2","deviceKey":"LATER-PAGE","onlineStatus":false}
            ]}}"#,
        },
        HttpResponse {
            status: 200,
            body: r#"{"code":200,"data":{"hasNextPage":false,"list":[
                {"productKey":"P1","deviceKey":"later-page","onlineStatus":null,"deviceStatus":" 在线 "},
                {"productKey":"P1","deviceKey":"ambiguous","onlineStatus":false}
            ]}}"#,
        },
    ]);
    let (client, server) = authenticated_cloud_fixture(responses).await;
    let candidates: Vec<_> = keys.iter().map(|key| cloud_candidate("P1", key)).collect();
    let (bound, status) = client
        .resolve_configured_device_bindings_with_status(&candidates)
        .await
        .unwrap();
    let cache = MqttStatusCache::default();
    let availability = cache.cloud_availability();
    for device in bound.iter().flatten() {
        availability
            .record_rest_status(&device.device_key, status.online(device))
            .await;
    }
    for (key, expected) in keys
        .into_iter()
        .zip([Some(false), Some(true), None, None, None])
    {
        let state = availability.snapshot(key).await;
        assert_eq!(
            state.as_ref().and_then(|status| status.online),
            expected,
            "{key}"
        );
        assert!(
            state.and_then(|status| status.mqtt_connected).is_none(),
            "{key}"
        );
    }
    assert!(availability.snapshot("LOCAL-ONLY").await.is_none());
    cache
        .record_event(&CloudMqttEvent::Online {
            device_key: "EXPLICIT-OFFLINE".into(),
            online: true,
        })
        .await;
    assert_eq!(
        availability
            .snapshot("EXPLICIT-OFFLINE")
            .await
            .unwrap()
            .online,
        Some(true)
    );

    let requests = server.await.unwrap();
    let online_queries: Vec<_> = requests
        .iter()
        .map(|request| String::from_utf8_lossy(request))
        .filter(|request| request.contains("userDeviceList"))
        .collect();
    assert_eq!(requests.len(), 1 + keys.len() + 2);
    assert_eq!(online_queries.len(), 2);
    assert!(online_queries[0].contains("pageNum=1&pageSize=100"));
    assert!(online_queries[1].contains("pageNum=2&pageSize=100"));
    assert!(
        status.online(&candidates[3]).is_none(),
        "duplicate pair is unknown"
    );
    assert!(
        status
            .online(&cloud_candidate("WRONG", "LATER-PAGE"))
            .is_none()
    );
    assert!(
        status
            .online(&cloud_candidate("p1", "LATER-PAGE"))
            .is_none()
    );
}

#[tokio::test]
async fn incomplete_account_pagination_cannot_supply_binding_or_availability() {
    const ROW: &str = r#"{"code":200,"data":{"hasNextPage":true,"list":[{"productKey":"p1","deviceKey":"dk","onlineStatus":1}]}}"#;
    const INVALID: &str = r#"{"code":200,"data":{"hasNextPage":{"next":true},"list":[{"productKey":"p1","deviceKey":"dk","onlineStatus":1}]}}"#;
    for (pages, expected_requests) in [
        (
            vec![HttpResponse {
                status: 200,
                body: INVALID,
            }],
            1,
        ),
        (
            vec![
                HttpResponse {
                    status: 200,
                    body: ROW,
                },
                HttpResponse {
                    status: 503,
                    body: "{}",
                },
            ],
            2,
        ),
    ] {
        let (client, server) = authenticated_cloud_fixture(pages).await;
        let device = cloud_candidate("p1", "dk");
        assert!(client.is_device_online(&device).await.is_err());
        let requests = server.await.unwrap();
        assert_eq!(requests.len(), expected_requests + 1);
        assert!(requests[1].starts_with(b"GET /v2/binding/enduserapi/userDeviceList?pageNum=1"));
    }
}

#[tokio::test]
async fn malformed_binding_online_metadata_cannot_override_verified_identity() {
    let (client, server) = authenticated_cloud_fixture(vec![
        HttpResponse {
            status: 200,
            body: r#"{"code":200,"data":{"bound":true,"productKey":"p1","deviceKey":"dk","productName":"Station","onlineStatus":{"unrecognized":1}}}"#,
        },
        HttpResponse {
            status: 503,
            body: "{}",
        },
    ])
    .await;
    let (bindings, status) = client
        .resolve_configured_device_bindings_with_status(&[cloud_candidate("p1", "dk")])
        .await
        .unwrap();
    let verified = bindings[0].as_ref().unwrap();
    assert_eq!(verified.product_name, "Station");
    assert_eq!(status.online(verified), None);
    assert_eq!(server.await.unwrap().len(), 3);
}

async fn authenticated_cloud_fixture(
    mut responses: Vec<HttpResponse>,
) -> (CloudClient, JoinHandle<Vec<Vec<u8>>>) {
    responses.insert(0, HttpResponse {
        status: 200,
        body: r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJzeW50aGV0aWMtdXNlciJ9.signature"}}}"#,
    });
    let (endpoint, server) = fake_cloud_api(responses).await;
    let mut client =
        CloudClient::with_http_client_and_base_url(Region::US, endpoint, reqwest::Client::new())
            .unwrap();
    client
        .login("unit@example.invalid", "synthetic-password")
        .await
        .unwrap();
    (client, server)
}

#[tokio::test]
async fn connection_lifecycle_parity_uses_fake_cloud_wifi_ble_and_mqtt_peers() {
    let responses = vec![
        HttpResponse {
            status: 200,
            body: r#"{"code":5031,"msg":"synthetic primary-domain mismatch"}"#,
        },
        HttpResponse {
            status: 200,
            body: r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJzeW50aGV0aWMtdXNlciJ9.signature"}}}"#,
        },
        HttpResponse {
            status: 200,
            body: r#"{"code":200,"data":{"list":[{"deviceName":"E300LFP_D469","productName":"E300LFP","productKey":"p11u2Q","deviceKey":"ACD9296AD469","onlineStatus":"0"}]}}"#,
        },
        HttpResponse {
            status: 404,
            body: r#"{"code":404,"msg":"synthetic unavailable"}"#,
        },
        HttpResponse {
            status: 404,
            body: r#"{"code":404,"msg":"synthetic unavailable"}"#,
        },
        HttpResponse {
            status: 200,
            body: r#"{"code":200,"data":{"authKey":"MDEyMzQ1Njc4OWFiY2RlZg=="}}"#,
        },
    ];
    let (endpoint, cloud_server) = fake_cloud_api(responses).await;
    let http = reqwest::Client::builder().build().unwrap();
    let mut client =
        CloudClient::with_http_client_and_base_url(Region::US, endpoint, http).unwrap();
    client
        .login("unit@example.invalid", "synthetic-password")
        .await
        .unwrap();
    let account_devices = client.get_devices().await.unwrap();
    assert_eq!(account_devices.len(), 1);
    assert!(!account_devices[0].online);
    let mut configured =
        select_bound_devices(&account_devices, &[SYNTHETIC_DEVICE_KEY.to_owned()], &[]).unwrap();
    let auth_error = client
        .get_device_auth_key_with_optional_regeneration(&account_devices[0], false)
        .await
        .unwrap_err();
    assert!(matches!(auth_error, PecronError::Http(_)));
    let auth_key = client
        .get_device_auth_key_with_optional_regeneration(&account_devices[0], true)
        .await
        .unwrap();
    assert_eq!(auth_key.expose_secret(), SYNTHETIC_AUTH_KEY);
    configured[0].auth_key = Some(auth_key.clone());
    configured[0].auto_discover = true;

    let expected_ip = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 60));
    let discovery = AuthenticatedWifiAddressDiscovery::new(
        configured[0].clone(),
        Arc::new(FakeLanScanner(vec![expected_ip])),
        Arc::new(FakeWifiAuthenticator {
            expected_key: SYNTHETIC_AUTH_KEY.into(),
        }),
    );
    let discovered_ip = discovery
        .discover_address(SYNTHETIC_DEVICE_KEY)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(discovered_ip, expected_ip);

    let ble = match_ble_advertisement(
        SYNTHETIC_DEVICE_KEY,
        [BleAdvertisement {
            address: "AA:BB:CC:DD:EE:D4:69".into(),
            name: "QUEC_BLE-ACD9296AD469".into(),
            rssi: Some(-47),
        }],
    )
    .unwrap()
    .unwrap();
    let ble_address = ble.address.clone();
    configured[0].lan_ip = Some(discovered_ip);
    configured[0].ble_enabled = Some(true);
    configured[0].ble_address = Some(ble_address.clone());

    let config = AppConfig {
        devices: configured,
        ..AppConfig::default()
    };
    let temp_dir = std::env::temp_dir().join(format!(
        "pecron-lifecycle-contract-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&temp_dir).unwrap();
    let config_path = temp_dir.join("config.yaml");
    let store = ConfigStore::new(&config_path);
    store.save(&config).unwrap();
    store
        .save_discovered_lan_ip(SYNTHETIC_DEVICE_KEY, discovered_ip)
        .unwrap();
    let saved = store.load().unwrap();
    assert_eq!(saved.devices[0].lan_ip, Some(discovered_ip));
    assert!(saved.devices[0].auto_discover);
    assert_eq!(
        saved.devices[0].ble_address.as_deref(),
        Some("AA:BB:CC:DD:EE:D4:69")
    );
    assert_eq!(
        saved.devices[0].auth_key.as_ref().unwrap().expose_secret(),
        SYNTHETIC_AUTH_KEY
    );

    let mqtt = MqttStatusCache::default();
    mqtt.record_event(&CloudMqttEvent::Connected).await;
    mqtt.record_event(&CloudMqttEvent::System {
        device_key: SYNTHETIC_DEVICE_KEY.into(),
        code: Some(4021),
        message: Some("device offline".into()),
        message_type: Some("BUSI-ERROR".into()),
    })
    .await;
    mqtt.record_event(&CloudMqttEvent::Disconnected {
        reason: "synthetic connection drop".into(),
    })
    .await;
    let cloud = mqtt.cloud_availability();
    let disconnected = cloud.snapshot(SYNTHETIC_DEVICE_KEY).await.unwrap();
    assert_eq!(disconnected.online, Some(false));
    assert_eq!(disconnected.mqtt_connected, Some(false));
    assert_eq!(disconnected.system_error_code, Some(4021));

    let offline_device = &account_devices[0];
    let gatt = Arc::new(FakeGattBackend::default());
    let observed_gatt_commands = gatt.state.clone();
    let ble_transport = BleTransport::with_backend(
        SYNTHETIC_AUTH_KEY,
        Some(ble_address),
        Some(SYNTHETIC_DEVICE_KEY.into()),
        BleTransportConfig {
            discovery_timeout: Duration::from_millis(10),
            connection_timeout: Duration::from_secs(1),
            gatt_timeout: Duration::from_secs(1),
            challenge_timeout: Duration::from_millis(10),
            challenge_quiet_timeout: Duration::from_millis(1),
            status_timeout: Duration::from_millis(10),
            status_quiet_timeout: Duration::from_millis(1),
            retry_delay: Duration::ZERO,
            control_indication_timeout: Duration::from_millis(1),
            ..BleTransportConfig::default()
        },
        gatt,
    )
    .unwrap();
    let ble_source: Arc<dyn StatusSource> = Arc::new(BleStatusSource::new(ble_transport));
    let ble_monitor = monitor_with_source(offline_device, ble_source, cloud.clone()).unwrap();
    let ble_snapshot = ble_monitor.poll_once().await.unwrap();
    let ble_status = &ble_snapshot.devices[0];
    assert_eq!(ble_status.source, Some(TransportKind::Ble));
    assert_eq!(ble_status.quality, MonitorQuality::Telemetry);
    assert_eq!(
        ble_status.cloud_availability.as_ref().unwrap().online,
        Some(false)
    );
    assert!(ble_snapshot.to_human().contains("Connection: BLE\n"));
    assert!(
        ble_snapshot
            .to_human()
            .contains("Cloud:         OFFLINE (local telemetry available)")
    );
    assert!(!ble_snapshot.to_human().contains("Connection: UNKNOWN"));
    assert!(
        !observed_gatt_commands
            .lock()
            .unwrap()
            .commands
            .contains(&0x0013),
        "the fake GATT peer observed no control write"
    );

    mqtt.record_event(&CloudMqttEvent::Connected).await;
    mqtt.record_event(&CloudMqttEvent::Online {
        device_key: SYNTHETIC_DEVICE_KEY.into(),
        online: true,
    })
    .await;
    let reconnected = cloud.snapshot(SYNTHETIC_DEVICE_KEY).await.unwrap();
    assert_eq!(reconnected.online, Some(true));
    assert_eq!(reconnected.mqtt_connected, Some(true));

    let wifi_monitor =
        local_monitor(offline_device, TransportKind::Wifi, cloud.clone(), None).unwrap();
    let wifi_snapshot = wifi_monitor.poll_once().await.unwrap();
    assert_eq!(wifi_snapshot.devices[0].source, Some(TransportKind::Wifi));
    assert_eq!(wifi_snapshot.devices[0].quality, MonitorQuality::Telemetry);
    assert!(!wifi_snapshot.to_human().contains("Connection: UNKNOWN"));

    let dropped = Arc::new(AtomicBool::new(false));
    let cleanup_monitor = local_monitor(
        offline_device,
        TransportKind::Wifi,
        cloud.clone(),
        Some(dropped.clone()),
    )
    .unwrap();
    let (shutdown, receiver) = watch::channel(false);
    let (snapshots, mut snapshot_receiver) = mpsc::channel(1);
    let monitor_task =
        tokio::spawn(async move { cleanup_monitor.run_to_channel(receiver, snapshots).await });
    let streamed = timeout(Duration::from_secs(2), snapshot_receiver.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(streamed.devices[0].quality, MonitorQuality::Telemetry);
    let _ = shutdown.send(true);
    monitor_task.await.unwrap().unwrap();
    assert!(
        dropped.load(Ordering::SeqCst),
        "monitor shutdown drops its local source"
    );

    let requests = cloud_server.await.unwrap();
    assert_eq!(requests.len(), 6);
    let rendered = requests
        .iter()
        .map(|request| String::from_utf8_lossy(request).to_ascii_lowercase())
        .collect::<Vec<_>>();
    assert!(rendered[0].starts_with("post /v2/enduser/enduserapi/emailpwdlogin"));
    assert!(rendered[0].contains("userdomain=c.dm.10351.1"));
    assert!(rendered[1].contains("u.dm.10351.1"));
    assert!(rendered[2].starts_with("get /v2/binding/enduserapi/userdevicelist"));
    assert!(rendered[3].starts_with("post /v2/binding/enduserapi/getauthkey"));
    assert!(rendered[4].starts_with("post /v2/binding/enduserapi/getauthkey"));
    assert!(rendered[5].starts_with("post /v2/binding/enduserapi/regenerateauthkey"));
    assert!(
        rendered
            .iter()
            .all(|request| !request.contains("batchcontroldevice"))
    );

    std::fs::remove_dir_all(temp_dir).unwrap();
}

struct RenewalMqttConnector {
    observed: mpsc::UnboundedSender<String>,
    expected_tokens: Mutex<VecDeque<String>>,
}

struct RenewalMqttConnection {
    announced: bool,
    observed: mpsc::UnboundedSender<String>,
}

#[tokio::test]
async fn reporting_reset_survives_token_renewal_without_replay() {
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    use std::time::{SystemTime, UNIX_EPOCH};
    use unofficial_pecron_api_rs::{
        CloudRenewalDevice, CloudSessionRenewal, SecretString,
        warmup::{
            CloudHighFrequencyReportingControl, HighFrequencyWarmupPolicy,
            HighFrequencyWarmupSession, HighFrequencyWarmupTarget, WarmupRenewal,
        },
    };

    let old_expiry = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 120;
    let token = |expiry| {
        let claims = URL_SAFE_NO_PAD.encode(format!(r#"{{"uid":"test-account","exp":{expiry}}}"#));
        format!("header.{claims}.fixture")
    };
    let old_token = token(old_expiry);
    let new_token = token(old_expiry + 7200);
    let login = |token: &str| {
        serde_json::json!({"code":200,"data":{"accessToken":{"token":token}}}).to_string()
    };
    for (operator_shutdown, reset_reply, renewed_binding) in [
        (false, Some(r#"{"code":200}"#), Some("new-product")),
        (true, None, Some("")),
        (true, Some(r#"{"code":200}"#), None),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let (reset_sent, reset_seen) = tokio::sync::oneshot::channel();
        let (reset_release, reset_hold) = tokio::sync::oneshot::channel();
        let (login_sent, login_seen) = tokio::sync::oneshot::channel();
        let (login_release, login_hold) = tokio::sync::oneshot::channel();
        let mut replies = vec![
            Some(login(&old_token)),
            Some(r#"{"code":200,"data":{"properties":[{"code":"high_frequency_reporting","id":51,"dataType":"INT","subType":"RW"}]}}"#.into()),
            Some(r#"{"code":200}"#.into()),
            reset_reply.map(ToOwned::to_owned),
            Some(if renewed_binding.is_some() { login(&new_token) } else { r#"{"code":5001}"#.into() }),
        ];
        if let Some(product) = renewed_binding {
            replies.push(Some(r#"{"code":4007}"#.into()));
            if product.is_empty() {
                replies.push(Some(r#"{"code":200,"data":[]}"#.into()));
            } else {
                replies.push(Some(serde_json::json!({"code":200,"data":[{"productKey":product,"deviceKey":"DK","deviceName":"Corrected"}]}).to_string()));
                replies.push(Some(r#"{"code":200,"data":{"properties":[]}}"#.into()));
            }
        }
        let server = tokio::spawn(async move {
            let mut requests = Vec::new();
            let mut reset = Some((reset_sent, reset_hold));
            let mut renew = Some((login_sent, login_hold));
            for (index, body) in replies.into_iter().enumerate() {
                let (mut stream, _) = listener.accept().await.unwrap();
                requests.push(read_http_request(&mut stream).await);
                let gate = match index {
                    3 => reset.take(),
                    4 => renew.take(),
                    _ => None,
                };
                if let Some((arrived, hold)) = gate {
                    arrived.send(()).unwrap();
                    hold.await.unwrap();
                }
                if let Some(body) = body {
                    let http = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    stream.write_all(http.as_bytes()).await.unwrap();
                }
                stream.shutdown().await.unwrap();
            }
            requests
        });
        timeout(Duration::from_secs(8), async {
            let mut cloud = CloudClient::with_http_client_and_base_url(
                Region::US,
                endpoint,
                reqwest::Client::new(),
            )
            .unwrap();
            cloud
                .login("fixture@example.invalid", "fixture-pass")
                .await
                .unwrap();
            let target = Device {
                product_key: "old-product".into(),
                device_key: "DK".into(),
                ..Device::default()
            };
            let config = CloudMqttConfig::from_tokens(
                Region::US,
                cloud.tokens().unwrap(),
                std::slice::from_ref(&target),
            )
            .unwrap();
            let (observed, mut broker) = mpsc::unbounded_channel();
            let (session, mqtt) = CloudMqttSession::with_connector(
                config,
                Arc::new(RenewalMqttConnector {
                    observed,
                    expected_tokens: Mutex::new(VecDeque::from([
                        old_token.clone(),
                        new_token.clone(),
                    ])),
                }),
            );
            let (mqtt_stop, mqtt_shutdown) = watch::channel(false);
            let mqtt_runner = tokio::spawn(session.run(mqtt_shutdown));
            assert_eq!(broker.recv().await.unwrap(), "connect");
            for _ in 0..3 {
                broker.recv().await.unwrap();
            }
            let cloud = Arc::new(tokio::sync::Mutex::new(cloud));
            let control = Arc::new(
                CloudHighFrequencyReportingControl::new(cloud.clone()).with_mqtt_session(
                    unofficial_pecron_api_rs::CloudMqttControlSession::new(Some(mqtt.clone())),
                ),
            );
            let (renewal_wait, warmup_lease) = WarmupRenewal::coordinate();
            let mut warmup = HighFrequencyWarmupSession::start_coordinated(
                HighFrequencyWarmupPolicy {
                    enabled: true,
                    duration: Duration::from_secs(45),
                    stagger: Duration::ZERO,
                },
                [HighFrequencyWarmupTarget {
                    device: target.clone(),
                    model: "E1500LFP".into(),
                    online: Some(true),
                }],
                control,
                None,
                Some(warmup_lease),
            )
            .await
            .unwrap();
            assert_eq!(warmup.report().enabled_devices, 1);
            let (stop, mut stopped) = watch::channel(false);
            let worker = tokio::spawn(async move {
                tokio::select! {
                    _ = warmup.renewal_requested() => {},
                    _ = stopped.wait_for(|stop| *stop) => {},
                }
                warmup.finish().await
            });
            if operator_shutdown {
                stop.send_replace(true);
            }
            let (renewal, mut handoffs) = CloudSessionRenewal::start_managed_with_warmup(
                cloud.clone(),
                "fixture@example.invalid".into(),
                SecretString::new("fixture-pass"),
                vec![CloudRenewalDevice {
                    device: target.clone(),
                    binding: Some(target.clone()),
                    properties: vec![],
                }],
                Some(renewal_wait),
                Some(mqtt.clone()),
            );
            reset_seen.await.unwrap();
            assert!(
                broker.try_recv().is_err(),
                "MQTT stays connected while reset is pending"
            );
            let cache = MqttStatusCache::default();
            let local = local_monitor(
                &target,
                TransportKind::Wifi,
                cache.cloud_availability(),
                None,
            )
            .unwrap();
            assert_eq!(
                local.poll_once().await.unwrap().devices[0].source,
                Some(TransportKind::Wifi)
            );
            reset_release.send(()).unwrap();
            let report = worker.await.unwrap();
            assert_eq!(report.restored_devices, usize::from(reset_reply.is_some()));
            assert_eq!(report.restore_failures, usize::from(reset_reply.is_none()));
            assert_eq!(broker.recv().await.unwrap(), "disconnect");
            login_seen.await.unwrap();
            assert!(cloud.lock().await.tokens().is_none());
            login_release.send(()).unwrap();
            if let Some(product) = renewed_binding {
                let handoff = handoffs.recv().await.unwrap();
                assert_eq!(handoff.changed_keys, ["DK"]);
                assert_eq!(
                    handoff.devices[0]
                        .binding
                        .as_ref()
                        .map(|binding| binding.product_key.as_str()),
                    (!product.is_empty()).then_some(product)
                );
                handoff.routes_installed();
                assert_eq!(broker.recv().await.unwrap(), "connect");
                assert!(matches!(
                    cloud
                        .lock()
                        .await
                        .get_device_business_attributes_raw(&target)
                        .await,
                    Err(PecronError::DeviceNotFound(_))
                ));
            }
            let requests = server.await.unwrap();
            let writes: Vec<_> = requests
                .iter()
                .map(|request| String::from_utf8_lossy(request))
                .filter(|request| request.contains("batchControlDevice"))
                .collect();
            assert_eq!(writes.len(), 2);
            for (request, value) in writes.into_iter().zip([3, 0]) {
                let body: serde_json::Value =
                    serde_json::from_str(request.split_once("\r\n\r\n").unwrap().1).unwrap();
                let fields: serde_json::Value =
                    serde_json::from_str(body["data"].as_str().unwrap()).unwrap();
                assert_eq!(
                    fields,
                    serde_json::json!([{"high_frequency_reporting":value}])
                );
            }
            renewal.stop().await;
            mqtt_stop.send(true).unwrap();
            mqtt_runner.await.unwrap().unwrap();
        })
        .await
        .expect("warm-up cleanup and renewal complete within the gated fixture deadline");
    }
}

#[async_trait]
impl MqttConnector for RenewalMqttConnector {
    async fn connect(&self, config: &CloudMqttConfig) -> Result<Box<dyn MqttConnection>> {
        assert!(
            self.expected_tokens
                .lock()
                .unwrap()
                .pop_front()
                .is_some_and(|expected| expected == config.access_token()),
            "MQTT connects with the expected account token"
        );
        self.observed.send("connect".into()).unwrap();
        Ok(Box::new(RenewalMqttConnection {
            announced: false,
            observed: self.observed.clone(),
        }))
    }
}

#[async_trait]
impl MqttConnection for RenewalMqttConnection {
    async fn next_event(&mut self) -> Result<MqttConnectionEvent> {
        if !self.announced {
            self.announced = true;
            return Ok(MqttConnectionEvent::Connected);
        }
        std::future::pending().await
    }

    async fn subscribe(&mut self, topic: &str, qos: u8) -> Result<()> {
        assert_eq!(qos, 1);
        self.observed.send(topic.to_owned()).unwrap();
        Ok(())
    }

    async fn publish(&mut self, _topic: &str, _payload: Vec<u8>, _qos: u8) -> Result<()> {
        self.observed.send("publish".into()).unwrap();
        Ok(())
    }

    async fn disconnect(&mut self) -> Result<()> {
        self.observed.send("disconnect".into()).unwrap();
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn cloud_token_expiry_reauthenticates_and_resubscribes() {
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    use std::time::{SystemTime, UNIX_EPOCH};
    use unofficial_pecron_api_rs::{CloudSessionRenewal, SecretString};

    let now_seconds = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let make_token = |exp| {
        let payload = URL_SAFE_NO_PAD.encode(format!(r#"{{"uid":"test-account","exp":{exp}}}"#));
        format!("header.{payload}.fixture")
    };
    let initial_exp = now_seconds + 100;
    let old_token = make_token(initial_exp);
    let new_token = make_token(now_seconds + 7200);
    let auth_response = |token: &str| {
        serde_json::json!({"code":200,"data":{"accessToken":{"token":token}}}).to_string()
    };
    let no_expiry = URL_SAFE_NO_PAD.encode(br#"{"uid":"test-account"}"#);
    let responses = [
        auth_response(&old_token),
        r#"{"code":5001}"#.to_owned(),
        auth_response(&format!("header.{no_expiry}.fixture")),
        auth_response(&new_token),
        r#"{"code":200,"data":{"productName":"Test station","productKey":"product","deviceKey":"device"}}"#.to_owned(),
        r#"{"code":200,"data":{}}"#.to_owned(),
        r#"{"code":200,"data":[]}"#.to_owned(),
    ];
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let (failure_sent, failure_seen) = tokio::sync::oneshot::channel();
    let (login_allowed, after_failure) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let mut requests = Vec::new();
        let mut hold = Some((failure_sent, after_failure));
        for (index, response) in responses.into_iter().enumerate() {
            if index == 2 {
                let (failed, permit) = hold.take().unwrap();
                failed.send(()).unwrap();
                permit.await.unwrap();
            }
            let (mut connection, _) = listener.accept().await.unwrap();
            requests.push(read_http_request(&mut connection).await);
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{response}",
                response.len()
            );
            connection.write_all(response.as_bytes()).await.unwrap();
            connection.shutdown().await.unwrap();
        }
        requests
    });

    let mut client =
        CloudClient::with_http_client_and_base_url(Region::US, base_url, reqwest::Client::new())
            .unwrap();
    client
        .login("renewal@example.invalid", "synthetic-pass")
        .await
        .unwrap();
    let due_at = UNIX_EPOCH + Duration::from_secs(initial_exp - 300);
    let lead = Duration::from_secs(300);
    // SystemTime on Windows represents time in 100 ns intervals.
    let boundary_offset = Duration::from_micros(1);
    assert!(!client.token_needs_refresh(due_at - boundary_offset, lead));
    assert!(!client.token_needs_refresh(due_at, lead));
    assert!(client.token_needs_refresh(due_at + boundary_offset, lead));

    let device = Device {
        product_key: "product".into(),
        device_key: "device".into(),
        ..Device::default()
    };
    let mut removed = Device {
        product_key: "removed-product".into(),
        device_key: "removed-device".into(),
        ..Device::default()
    };
    let devices = vec![device, removed.clone()];
    let config =
        CloudMqttConfig::from_tokens(Region::US, client.tokens().unwrap(), &devices).unwrap();
    let mut expected = vec!["connect".to_owned()];
    expected.extend(config.subscriptions());
    let (observed, mut broker) = mpsc::unbounded_channel();
    let (session, handle) = CloudMqttSession::with_connector(
        config,
        Arc::new(RenewalMqttConnector {
            observed,
            expected_tokens: Mutex::new(VecDeque::from([old_token, new_token.clone()])),
        }),
    );
    let (shutdown, shutdown_rx) = watch::channel(false);
    let mqtt = tokio::spawn(session.run(shutdown_rx));
    for message in &expected {
        assert_eq!(&broker.recv().await.unwrap(), message);
    }

    let client = Arc::new(tokio::sync::Mutex::new(client));
    let renewal = CloudSessionRenewal::start(
        client.clone(),
        "renewal@example.invalid".into(),
        SecretString::new("synthetic-pass"),
        devices,
        Some(handle.clone()),
    );
    assert_eq!(broker.recv().await.unwrap(), "disconnect");
    failure_seen.await.unwrap();
    assert!(client.lock().await.tokens().is_none());
    assert!(matches!(
        handle.publish_device_packet("device", vec![1]).await,
        Err(PecronError::MqttPublishNotSent { .. })
    ));
    assert!(
        broker.try_recv().is_err(),
        "failed reauthentication cannot reuse the old MQTT token"
    );

    login_allowed.send(()).unwrap();
    for message in &expected[..4] {
        assert_eq!(&broker.recv().await.unwrap(), message);
    }
    assert!(
        broker.try_recv().is_err(),
        "removed station is not resubscribed"
    );
    assert!(matches!(
        handle
            .publish_device_packet(&removed.device_key, vec![1])
            .await,
        Err(PecronError::MqttPublishNotSent { .. })
    ));
    assert!(matches!(
        client
            .lock()
            .await
            .get_device_properties(&mut removed)
            .await,
        Err(PecronError::DeviceNotFound(_))
    ));
    assert!(matches!(
        client
            .lock()
            .await
            .get_device_business_attributes_raw(&removed)
            .await,
        Err(PecronError::DeviceNotFound(_))
    ));
    assert_eq!(
        client.lock().await.tokens().unwrap().access_token(),
        new_token
    );
    renewal.stop().await;
    shutdown.send(true).unwrap();
    mqtt.await.unwrap().unwrap();
    assert_eq!(broker.recv().await.unwrap(), "disconnect");
    assert_eq!(server.await.unwrap().len(), 7);
}

#[tokio::test(start_paused = true)]
async fn monitor_token_refresh_renews_initial_login_without_expiry() {
    use unofficial_pecron_api_rs::{CloudRenewalDevice, CloudSessionRenewal, SecretString};
    let (endpoint, server) = fake_cloud_api([
        r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJ0ZXN0LWFjY291bnQifQ.fixture"}}}"#,
        r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJ0ZXN0LWFjY291bnQiLCJleHAiOjQxMDI0NDQ4MDB9.fixture"}}}"#,
        r#"{"code":200,"data":{"productName":"Station","productKey":"pk","deviceKey":"DK"}}"#,
    ].into_iter().map(|body| HttpResponse { status: 200, body }).collect()).await;
    let mut cloud =
        CloudClient::with_http_client_and_base_url(Region::US, endpoint, reqwest::Client::new())
            .unwrap();
    cloud
        .login("renewal@example.invalid", "synthetic-pass")
        .await
        .unwrap();
    let active = Arc::new(tokio::sync::Mutex::new(cloud));
    let device = Device {
        product_key: "pk".into(),
        device_key: "DK".into(),
        ..Device::default()
    };
    let properties = vec![
        TslProperty::from_api(
            &serde_json::json!({"code":"ac_switch_hm","id":40,"dataType":"BOOL","subType":"RW"}),
        )
        .unwrap(),
    ];
    let (renewal, mut handoffs) = CloudSessionRenewal::start_managed(
        active.clone(),
        "renewal@example.invalid".into(),
        SecretString::new("synthetic-pass"),
        vec![CloudRenewalDevice {
            device: device.clone(),
            binding: Some(device),
            properties,
        }],
        None,
    );
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(59)).await;
    assert_eq!(active.lock().await.tokens().unwrap().expires_at(), None);
    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::time::resume();
    timeout(Duration::from_secs(3), async {
        loop {
            if active
                .lock()
                .await
                .tokens()
                .and_then(|tokens| tokens.expires_at())
                .is_some()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(handoffs.try_recv().is_err(), "the binding stayed unchanged");
    renewal.stop().await;
    assert_eq!(server.await.unwrap().len(), 3);
}

#[tokio::test]
async fn cloud_token_renewal_rebinds_corrected_product_with_fresh_tsl() {
    use unofficial_pecron_api_rs::{CloudRenewalDevice, CloudSessionRenewal, SecretString};

    const OLD_TOKEN: &str = "header.eyJ1aWQiOiJ0ZXN0LWFjY291bnQiLCJleHAiOjF9.fixture";
    const NEW_TOKEN: &str = "header.eyJ1aWQiOiJ0ZXN0LWFjY291bnQiLCJleHAiOjQxMDI0NDQ4MDB9.fixture";
    const OLD_LOGIN: &str = r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJ0ZXN0LWFjY291bnQiLCJleHAiOjF9.fixture"}}}"#;
    const NEW_LOGIN: &str = r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJ0ZXN0LWFjY291bnQiLCJleHAiOjQxMDI0NDQ4MDB9.fixture"}}}"#;
    const VERIFIED_PEER: &str =
        r#"{"code":200,"data":{"productName":"Peer","productKey":"peer","deviceKey":"peer"}}"#;
    const REJECT_BINDING: &str = r#"{"code":4007}"#;
    const ACCOUNT_LIST: &str = r#"{"code":200,"data":[{"deviceName":"Corrected","productKey":"corrected","deviceKey":"dk"}]}"#;
    let old_property = TslProperty::from_api(&serde_json::json!({
        "code":"ac_switch_hm", "id":40, "dataType":"BOOL", "subType":"RW"
    }))
    .unwrap();
    let identity = |product_key: &str, device_key: &str| Device {
        product_key: product_key.into(),
        device_key: device_key.into(),
        ..Device::default()
    };
    for (catalog, expected_id) in [
        (
            r#"{"code":200,"data":{"properties":[{"code":"ac_switch_hm","id":47,"dataType":"BOOL","subType":"RW"}]}}"#,
            Some(47),
        ),
        (
            r#"{"code":200,"data":{"properties":[{"code":"ac_switch_hm","id":"invalid","dataType":"BOOL","subType":"RW"}]}}"#,
            None,
        ),
    ] {
        timeout(Duration::from_secs(5), async {
            let (endpoint, server) = fake_cloud_api(
                [
                    OLD_LOGIN,
                    NEW_LOGIN,
                    VERIFIED_PEER,
                    REJECT_BINDING,
                    REJECT_BINDING,
                    ACCOUNT_LIST,
                    catalog,
                    r#"{"code":200,"data":{"customizeTslInfo":[]}}"#,
                ]
                .into_iter()
                .map(|body| HttpResponse { status: 200, body })
                .collect(),
            )
            .await;
            let mut client = CloudClient::with_http_client_and_base_url(
                Region::US,
                endpoint,
                reqwest::Client::new(),
            )
            .unwrap();
            client
                .login("renewal@example.invalid", "synthetic-pass")
                .await
                .unwrap();
            let devices = vec![
                identity("peer", "peer"),
                identity("old", "DK"),
                identity("revoked", "revoked"),
            ];
            let mqtt_config =
                CloudMqttConfig::from_tokens(Region::US, client.tokens().unwrap(), &devices)
                    .unwrap();
            let initial_topics = mqtt_config.subscriptions();
            let (observed, mut broker) = mpsc::unbounded_channel();
            let (session, handle) = CloudMqttSession::with_connector(
                mqtt_config,
                Arc::new(RenewalMqttConnector {
                    observed,
                    expected_tokens: Mutex::new(VecDeque::from([
                        OLD_TOKEN.into(),
                        NEW_TOKEN.into(),
                    ])),
                }),
            );
            let (shutdown, shutdown_rx) = watch::channel(false);
            let mqtt = tokio::spawn(session.run(shutdown_rx));
            assert_eq!(broker.recv().await.unwrap(), "connect");
            for topic in initial_topics {
                assert_eq!(broker.recv().await.unwrap(), topic);
            }
            let client = Arc::new(tokio::sync::Mutex::new(client));
            let (renewal, mut handoffs) = CloudSessionRenewal::start_managed(
                client.clone(),
                "renewal@example.invalid".into(),
                SecretString::new("synthetic-pass"),
                devices
                    .iter()
                    .cloned()
                    .map(|device| CloudRenewalDevice {
                        device: device.clone(),
                        binding: Some(device),
                        properties: vec![old_property.clone()],
                    })
                    .collect(),
                Some(handle.clone()),
            );
            assert_eq!(broker.recv().await.unwrap(), "disconnect");
            let handoff = handoffs.recv().await.unwrap();
            assert_eq!(handoff.changed_keys, ["DK", "revoked"]);
            assert_eq!(handoff.devices[0].properties[0].datapoint_id, Some(40));
            assert_eq!(handoff.devices[1].device.device_key, "DK");
            let corrected = handoff.devices[1].binding.clone().unwrap();
            assert_eq!(corrected.product_key, "corrected");
            assert_eq!(
                handoff.devices[1]
                    .properties
                    .first()
                    .and_then(|property| property.datapoint_id),
                expected_id
            );
            assert!(
                handoff.devices[2].properties.is_empty() && handoff.devices[2].binding.is_none()
            );
            assert!(client.lock().await.tokens().is_none());
            assert!(matches!(
                handle.publish_device_packet("DK", vec![40]).await,
                Err(PecronError::MqttPublishNotSent { .. })
            ));
            assert!(broker.try_recv().is_err());

            handoff.routes_installed();
            assert_eq!(broker.recv().await.unwrap(), "connect");
            for channel in ["qdpeerpeer", "qdcorrecteddk"] {
                for suffix in ["bus_", "ack_", "onl_"] {
                    assert_eq!(
                        broker.recv().await.unwrap(),
                        format!("q/2/d/{channel}/{suffix}")
                    );
                }
            }
            assert!(broker.try_recv().is_err());
            assert!(matches!(
                client
                    .lock()
                    .await
                    .get_device_business_attributes_raw(&devices[1])
                    .await,
                Err(PecronError::DeviceNotFound(_))
            ));
            client
                .lock()
                .await
                .get_device_business_attributes_raw(&corrected)
                .await
                .unwrap();
            renewal.stop().await;
            shutdown.send(true).unwrap();
            mqtt.await.unwrap().unwrap();
            let requests = server.await.unwrap();
            assert_eq!(requests.len(), 8);
            assert!(String::from_utf8_lossy(&requests[6]).contains("productTSL?pk=corrected"));
            assert!(String::from_utf8_lossy(&requests[7]).contains("pk=corrected"));
        })
        .await
        .expect("managed token renewal and verified routes complete within the test deadline");
    }
}

#[tokio::test]
async fn cloud_token_renewal_rebinds_corrected_product_cancels_pending_verification() {
    use unofficial_pecron_api_rs::{CloudRenewalDevice, CloudSessionRenewal, SecretString};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let (stalled, waiting) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        for body in [
            r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJ0ZXN0LWFjY291bnQiLCJleHAiOjF9.fixture"}}}"#,
            r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJ0ZXN0LWFjY291bnQiLCJleHAiOjQxMDI0NDQ4MDB9.fixture"}}}"#,
            r#"{"code":4007}"#,
            r#"{"code":200,"data":[{"deviceName":"Corrected","productKey":"new-pk","deviceKey":"dk"}]}"#,
        ] {
            let (mut stream, _) = listener.accept().await.unwrap();
            read_http_request(&mut stream).await;
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
            stream.shutdown().await.unwrap();
        }
        let (mut stream, _) = listener.accept().await.unwrap();
        let request = read_http_request(&mut stream).await;
        assert!(String::from_utf8_lossy(&request).contains("productTSL?pk=new-pk"));
        stalled.send(()).unwrap();
        let mut byte = [0];
        assert_eq!(stream.read(&mut byte).await.unwrap(), 0);
    });
    timeout(Duration::from_secs(4), async {
        let mut cloud = CloudClient::with_http_client_and_base_url(
            Region::US,
            endpoint,
            reqwest::Client::new(),
        )
        .unwrap();
        cloud
            .login("renewal@example.invalid", "synthetic-pass")
            .await
            .unwrap();
        let active = Arc::new(tokio::sync::Mutex::new(cloud));
        let device = Device {
            product_key: "old-pk".into(),
            device_key: "DK".into(),
            ..Device::default()
        };
        let (renewal, mut handoffs) = CloudSessionRenewal::start_managed(
            active.clone(),
            "renewal@example.invalid".into(),
            SecretString::new("synthetic-pass"),
            vec![CloudRenewalDevice {
                device: device.clone(),
                binding: Some(device),
                properties: Vec::new(),
            }],
            None,
        );
        waiting.await.unwrap();
        renewal.stop().await;
        assert!(handoffs.recv().await.is_none());
        assert!(active.lock().await.tokens().is_none());
        server.await.unwrap();
    })
    .await
    .expect("stopping managed renewal cancels the in-flight TSL request");
}

#[tokio::test]
async fn cloud_token_renewal_rebinds_corrected_product_reconciles_expired_handoff() {
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    use std::time::{SystemTime, UNIX_EPOCH};
    use unofficial_pecron_api_rs::{CloudRenewalDevice, CloudSessionRenewal, SecretString};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let (short_expiry, expires_at) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let mut short_expiry = Some(short_expiry);
        for index in 0..7 {
            let (mut stream, _) = listener.accept().await.unwrap();
            read_http_request(&mut stream).await;
            let body = match index {
                0 | 1 | 5 => {
                    let expiry = match index {
                        0 => 1,
                        1 => SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs() + 3,
                        _ => 4102444800,
                    };
                    if index == 1 {
                        short_expiry.take().unwrap().send(expiry).unwrap();
                    }
                    let claims = URL_SAFE_NO_PAD.encode(format!(r#"{{"uid":"test-account","exp":{expiry}}}"#));
                    serde_json::json!({"code":200,"data":{"accessToken":{"token":format!("header.{claims}.fixture")}}}).to_string()
                }
                2 => r#"{"code":4007}"#.into(),
                3 => r#"{"code":200,"data":[{"deviceName":"Corrected","productKey":"new-pk","deviceKey":"DK"}]}"#.into(),
                4 => r#"{"code":200,"data":{"properties":[{"code":"ac_switch_hm","id":47,"dataType":"BOOL","subType":"RW"}]}}"#.into(),
                _ => r#"{"code":200,"data":{"productName":"Original","productKey":"old-pk","deviceKey":"DK"}}"#.into(),
            };
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
            stream.shutdown().await.unwrap();
        }
    });
    let mut cloud =
        CloudClient::with_http_client_and_base_url(Region::US, endpoint, reqwest::Client::new())
            .unwrap();
    cloud
        .login("renewal@example.invalid", "synthetic-pass")
        .await
        .unwrap();
    let active = Arc::new(tokio::sync::Mutex::new(cloud));
    let device = Device {
        product_key: "old-pk".into(),
        device_key: "DK".into(),
        ..Device::default()
    };
    let property = TslProperty::from_api(&serde_json::json!({
        "code":"ac_switch_hm", "id":40, "dataType":"BOOL", "subType":"RW"
    }))
    .unwrap();
    let (renewal, mut handoffs) = CloudSessionRenewal::start_managed(
        active.clone(),
        "renewal@example.invalid".into(),
        SecretString::new("synthetic-pass"),
        vec![CloudRenewalDevice {
            device: device.clone(),
            binding: Some(device),
            properties: vec![property],
        }],
        None,
    );
    let first = timeout(Duration::from_secs(2), handoffs.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.devices[0].properties[0].datapoint_id, Some(47));
    let expiry = UNIX_EPOCH + Duration::from_secs(expires_at.await.unwrap());
    tokio::time::sleep(
        expiry.duration_since(SystemTime::now()).unwrap_or_default() + Duration::from_millis(20),
    )
    .await;
    tokio::time::pause();
    first.routes_installed();
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(61)).await;
    tokio::time::resume();
    let retry = timeout(Duration::from_secs(3), handoffs.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(retry.changed_keys, ["DK"]);
    assert_eq!(
        retry.devices[0].binding.as_ref().unwrap().product_key,
        "old-pk"
    );
    assert_eq!(retry.devices[0].properties[0].datapoint_id, Some(40));
    assert!(active.lock().await.tokens().is_none());
    retry.routes_installed();
    renewal.stop().await;
    server.await.unwrap();
}
