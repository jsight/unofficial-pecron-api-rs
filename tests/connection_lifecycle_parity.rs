#![cfg(all(feature = "ble", feature = "cloud-mqtt"))]

use std::{
    collections::VecDeque,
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
    AppConfig, AuthenticatedWifiAddressDiscovery, CloudClient, CloudMqttEvent, ConfigDevice,
    ConfigStore, Device, DeviceAuthenticator, LanScanner, Monitor, MonitorDevice, MonitorPolicy,
    MonitorQuality, MqttStatusCache, PecronError, Region, Result, SourceObservation, StatusSource,
    TransportCoordinator, TransportKind, TransportMode, TransportPolicy, WifiAddressDiscovery,
    match_ble_advertisement, protocol, select_bound_devices,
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
        let packet = protocol::parse_packet(bytes)?;
        let mut state = self.state.lock().unwrap();
        state.commands.push(packet.command);
        let response = match packet.command {
            0x7032 => Some((
                0x7033,
                protocol::encode_bytes_field(1, &SYNTHETIC_BLE_CHALLENGE)?,
            )),
            0x7034 => Some((0x7035, vec![0x00, 0x1a, 0x00, 0x00])),
            0x0011 => Some((0x0014, encrypted_host_status())),
            _ => None,
        };
        if let Some((command, payload)) = response {
            state
                .indications
                .push_back(protocol::build_local_packet(7, command, &payload)?);
        }
        Ok(())
    }

    async fn next_indication(&mut self) -> Result<Option<Vec<u8>>> {
        Ok(self.state.lock().unwrap().indications.pop_front())
    }

    async fn disconnect(&mut self) -> Result<()> {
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

#[tokio::test]
async fn connection_lifecycle_parity_uses_fake_cloud_wifi_ble_and_mqtt_peers() {
    let responses = vec![
        HttpResponse {
            status: 200,
            body: r#"{"code":5031,"msg":"synthetic primary-domain mismatch"}"#,
        },
        HttpResponse {
            status: 200,
            body: r#"{"code":200,"data":{"accessToken":{"token":"synthetic-access-token"}}}"#,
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
    configured[0].ble_enabled = true;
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
