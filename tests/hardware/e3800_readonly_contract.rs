#[path = "e3800_readonly_harness.rs"]
mod harness;
#[path = "runner_harness.rs"]
mod runner;

use std::time::Duration;

use aes::Aes128;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use cbc::Encryptor;
use cipher::{BlockEncryptMut, KeyIvInit, block_padding::Pkcs7};
use runner::{
    DeviceCheckOutcome, E3800Candidate, preflight_e3800_targets, redact_device_key, run_devices,
};
use serde_json::{Map, Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};
use unofficial_pecron_api_rs::{
    READ_ONLY_LOCAL_COMMANDS, ReadOnlyCommandGuard, protocol,
    transport::ControlValue,
    transport::tcp::{LocalTcpTransport, TcpTransportConfig},
};

const KEY: [u8; 16] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];
const CHALLENGE: &[u8] = b"0123456789abcdef";
const SESSION_IV: [u8; 16] = *b"0123456789abcdef";

#[test]
fn e3800_model_filter_and_required_sensor_paths_match_upstream() {
    assert_eq!(harness::READ_WINDOW, Duration::from_secs(45));
    assert_eq!(harness::SOCKET_TIMEOUT, Duration::from_secs(5));
    assert_eq!(harness::RETRY_DELAY, Duration::from_secs(1));
    assert_eq!(harness::FIRST_READ_DELAY, Duration::from_millis(500));
    assert!(harness::model_is_allowed("E3800"));
    assert!(harness::model_is_allowed("E3800LFP"));
    assert!(!harness::model_is_allowed("E3600"));
    assert!(!harness::model_is_allowed("E3800LFP "));

    let status = Map::from_iter([
        (
            "host_packet_data_jdb".to_owned(),
            json!({
                "host_packet_electric_percentage": 73,
                "host_packet_voltage": 51.8,
                "host_packet_temp": 24.5,
            }),
        ),
        ("battery_percentage".to_owned(), json!(12)),
        ("battery_temp".to_owned(), json!(19.0)),
    ]);
    let readings = harness::required_readings(&status);
    assert_eq!(readings.battery_percent, Some(json!(73)));
    assert_eq!(readings.voltage, Some(json!(51.8)));
    assert_eq!(readings.temperature, Some(json!(24.5)));
    assert!(harness::readings_are_complete(&readings));

    let fallback = Map::from_iter([
        ("battery_percentage".to_owned(), json!(73)),
        ("battery_temp".to_owned(), json!(21)),
        (
            "host_packet_data_jdb".to_owned(),
            json!({"host_packet_voltage": 0}),
        ),
    ]);
    let fallback_readings = harness::required_readings(&fallback);
    assert_eq!(fallback_readings.battery_percent, Some(json!(73)));
    assert_eq!(fallback_readings.temperature, Some(json!(21)));
    assert!(!harness::readings_are_complete(&fallback_readings));

    let nulls = Map::from_iter([
        ("battery_percentage".to_owned(), Value::Null),
        ("battery_temp".to_owned(), Value::Null),
        (
            "host_packet_data_jdb".to_owned(),
            json!({"host_packet_voltage": 51.8}),
        ),
    ]);
    assert!(!harness::readings_are_complete(
        &harness::required_readings(&nulls)
    ));

    for voltage in ["0", "NaN", "inf", "-inf", "not-a-number"] {
        let invalid_voltage = Map::from_iter([(
            "host_packet_data_jdb".to_owned(),
            json!({
                "host_packet_electric_percentage": 73,
                "host_packet_voltage": voltage,
                "host_packet_temp": 24.5,
            }),
        )]);
        assert!(
            !harness::readings_are_complete(&harness::required_readings(&invalid_voltage)),
            "invalid voltage {voltage:?} must not satisfy the required reading"
        );
    }

    let string_voltage = Map::from_iter([(
        "host_packet_data_jdb".to_owned(),
        json!({
            "host_packet_electric_percentage": 73,
            "host_packet_voltage": "51.8",
            "host_packet_temp": 24.5,
        }),
    )]);
    assert!(harness::readings_are_complete(&harness::required_readings(
        &string_voltage
    )));

    let zero_battery_and_temperature = Map::from_iter([(
        "host_packet_data_jdb".to_owned(),
        json!({
            "host_packet_electric_percentage": 0,
            "host_packet_voltage": 51.8,
            "host_packet_temp": 0,
        }),
    )]);
    assert!(
        harness::readings_are_complete(&harness::required_readings(&zero_battery_and_temperature)),
        "zero battery and temperature are present readings, not missing data"
    );
    assert!(
        runner::status_has_required_values(&zero_battery_and_temperature),
        "the generic upstream hardware contract also accepts zero battery/temperature"
    );
}

#[test]
fn offline_and_incomplete_status_shapes_match_upstream_required_sensor_checks() {
    assert!(!harness::readings_are_complete(
        &harness::required_readings(&Map::new())
    ));
    assert!(!runner::status_has_required_values(&Map::new()));

    let missing_battery = Map::from_iter([
        (
            "host_packet_data_jdb".to_owned(),
            json!({"host_packet_voltage": 51.8, "host_packet_temp": 24.5}),
        ),
        ("battery_temp".to_owned(), json!(24.5)),
    ]);
    assert!(!harness::readings_are_complete(
        &harness::required_readings(&missing_battery)
    ));
    assert!(!runner::status_has_required_values(&missing_battery));

    let missing_temperature = Map::from_iter([(
        "host_packet_data_jdb".to_owned(),
        json!({"host_packet_electric_percentage": 73, "host_packet_voltage": 51.8}),
    )]);
    assert!(!harness::readings_are_complete(
        &harness::required_readings(&missing_temperature)
    ));
    assert!(!runner::status_has_required_values(&missing_temperature));

    let absent_voltage = Map::from_iter([(
        "host_packet_data_jdb".to_owned(),
        json!({"host_packet_electric_percentage": 73, "host_packet_temp": 24.5}),
    )]);
    assert!(!harness::readings_are_complete(
        &harness::required_readings(&absent_voltage)
    ));
    assert!(!runner::status_has_required_values(&absent_voltage));

    let zero_voltage = Map::from_iter([(
        "host_packet_data_jdb".to_owned(),
        json!({
            "host_packet_electric_percentage": 73,
            "host_packet_voltage": 0,
            "host_packet_temp": 24.5,
        }),
    )]);
    assert!(!runner::status_has_required_values(&zero_voltage));

    let valid_upstream_fallbacks = Map::from_iter([
        ("battery_percentage".to_owned(), json!(0)),
        ("battery_temp".to_owned(), json!(0)),
        (
            "host_packet_data_jdb".to_owned(),
            json!({"host_packet_voltage": 51.8}),
        ),
    ]);
    assert!(runner::status_has_required_values(
        &valid_upstream_fallbacks
    ));
}

#[tokio::test]
async fn runner_continues_after_failure_and_aggregates_redacted_device_labels() {
    assert_eq!(redact_device_key("abcd"), "****");
    assert_eq!(redact_device_key("abc"), "****");
    assert_eq!(redact_device_key("abcde"), "…bcde");

    let targets = ["device-secret-0001", "device-secret-0002"];
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed_calls = calls.clone();
    let summary = run_devices(
        &targets,
        |device| redact_device_key(device),
        move |_device| {
            let calls = observed_calls.clone();
            Box::pin(async move {
                let call = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if call == 0 {
                    DeviceCheckOutcome::failed(1)
                } else {
                    DeviceCheckOutcome::passed(1)
                }
            })
        },
    )
    .await;

    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    assert_eq!(summary.devices_checked, 2);
    assert_eq!(summary.checks_attempted, 2);
    assert_eq!(summary.failed_devices, ["…0001"]);
    let report = summary.report();
    assert!(report.contains("…0001"));
    assert!(!report.contains("device-secret"));

    let all_passed = run_devices(
        &targets,
        |device| redact_device_key(device),
        |_device| Box::pin(async { DeviceCheckOutcome::passed(1) }),
    )
    .await;
    assert_eq!(all_passed.devices_checked, 2);
    assert!(all_passed.failed_devices.is_empty());
    assert_eq!(all_passed.checks_attempted, 2);

    let no_devices: [&str; 0] = [];
    let empty = run_devices(
        &no_devices,
        |device| redact_device_key(device),
        |_device| Box::pin(async { DeviceCheckOutcome::passed(1) }),
    )
    .await;
    assert_eq!(empty.devices_checked, 0);
    assert_eq!(empty.checks_attempted, 0);
    assert!(empty.failed_devices.is_empty());
}

#[tokio::test]
async fn e3800_preflight_rejects_zero_targets_and_any_later_ble_only_target_before_connecting() {
    assert_eq!(
        preflight_e3800_targets([E3800Candidate {
            device_key: "other-model".to_owned(),
            model: "E300LFP".to_owned(),
            lan_ip: Some("192.168.1.2".to_owned()),
            auth_key_base64: None,
        }]),
        Err(vec![
            "no enabled E3800/E3800LFP device is configured".to_owned()
        ])
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let preflight = preflight_e3800_targets([
        E3800Candidate {
            device_key: "valid-first-device".to_owned(),
            model: "E3800".to_owned(),
            lan_ip: Some(address.ip().to_string()),
            auth_key_base64: Some(auth_b64()),
        },
        E3800Candidate {
            device_key: "unrelated-model".to_owned(),
            model: "E1500LFP".to_owned(),
            lan_ip: None,
            auth_key_base64: None,
        },
        E3800Candidate {
            device_key: "later-ble-only-device".to_owned(),
            model: "E3800LFP".to_owned(),
            lan_ip: None,
            auth_key_base64: Some(auth_b64()),
        },
    ]);
    assert!(preflight.is_err());
    assert!(preflight.unwrap_err()[0].contains("…vice"));
    assert!(
        timeout(Duration::from_millis(20), listener.accept())
            .await
            .is_err(),
        "a valid earlier E3800 must not be contacted before later target preflight"
    );

    let selected = preflight_e3800_targets([
        E3800Candidate {
            device_key: "valid-device".to_owned(),
            model: "E3800LFP".to_owned(),
            lan_ip: Some("192.168.1.60".to_owned()),
            auth_key_base64: Some(auth_b64()),
        },
        E3800Candidate {
            device_key: "other-model".to_owned(),
            model: "E300LFP".to_owned(),
            lan_ip: None,
            auth_key_base64: None,
        },
    ])
    .unwrap();
    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0].lan_ip, "192.168.1.60");
}

#[test]
fn read_only_guard_allowlist_excludes_control_before_transport() {
    let guard = ReadOnlyCommandGuard::new();
    assert_eq!(READ_ONLY_LOCAL_COMMANDS, &[0x7032, 0x7034, 0x0011]);
    for command in READ_ONLY_LOCAL_COMMANDS {
        assert!(guard.allows(*command));
    }
    assert!(!guard.allows(0x0013));
    assert!(!guard.allows(0x0012));

    let read_frame = protocol::build_local_packet(1, 0x0011, &[]).unwrap();
    assert!(guard.validate_packet(0x0011, &read_frame).is_ok());
    assert!(guard.validate_packet(0x0013, &read_frame).is_err());
    let control_frame = protocol::build_local_packet(2, 0x0013, &[]).unwrap();
    assert!(guard.validate_packet(0x0013, &control_frame).is_err());
    assert!(guard.validate_packet(0x0011, &control_frame).is_err());
    assert!(guard.validate_packet(0x0011, b"not-a-ttlv-frame").is_err());
    assert!(guard.has_violation());
    assert_eq!(guard.violation_commands(), vec![0x0011, 0x0013, 0x0013]);
}

#[tokio::test]
async fn read_only_guard_rejects_control_before_fake_peer_receives_bytes() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        fake_handshake(&mut stream).await;
        let mut byte = [0_u8; 1];
        let read = timeout(Duration::from_secs(1), stream.read(&mut byte))
            .await
            .expect("guarded control should close the session")
            .unwrap();
        assert_eq!(read, 0, "0x0013 bytes reached the fake target");
    });

    let mut config = fast_config();
    config.port = address.port();
    let mut transport =
        LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config)
            .unwrap()
            .with_outbound_command_guard(ReadOnlyCommandGuard::new());
    transport.connect().await.unwrap();
    let error = transport
        .send_control(40, ControlValue::Bool(true))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("0x0013"));
    assert!(!transport.is_connected());
    server.await.unwrap();
}

#[tokio::test]
async fn read_only_validation_retries_after_disconnect_and_stays_inside_deadline() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut first, _) = listener.accept().await.unwrap();
        fake_handshake(&mut first).await;
        assert_eq!(read_frame(&mut first).await.unwrap().command, 0x0011);
        // The client retries the empty read once, then disconnects this
        // attempt before reconnecting.
        assert_eq!(read_frame(&mut first).await.unwrap().command, 0x0011);
        assert_peer_eof(&mut first).await;

        let (mut second, _) = listener.accept().await.unwrap();
        fake_handshake(&mut second).await;
        assert_eq!(read_frame(&mut second).await.unwrap().command, 0x0011);
        send_packet(&mut second, 0x0014, &encrypted(status_fields())).await;
        assert_peer_eof(&mut second).await;
    });

    let started = std::time::Instant::now();
    let result = harness::validate_tcp(
        address.ip().to_string(),
        &auth_b64(),
        "E3800LFP",
        address.port(),
        harness::ReadTiming {
            window: Duration::from_millis(500),
            socket_timeout: Duration::from_millis(100),
            retry_delay: Duration::from_millis(1),
            first_read_delay: Duration::ZERO,
        },
    )
    .await
    .unwrap();
    assert!(started.elapsed() < Duration::from_secs(2));
    assert_eq!(result.attempts, 2);
    assert!(harness::readings_are_complete(&result.readings));
    server.await.unwrap();
}

#[tokio::test]
async fn offline_tcp_connection_failure_returns_incomplete_without_exceeding_deadline() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);

    let started = std::time::Instant::now();
    let result = harness::validate_tcp(
        address.ip().to_string(),
        &auth_b64(),
        "E3800",
        address.port(),
        harness::ReadTiming {
            window: Duration::from_millis(40),
            socket_timeout: Duration::from_secs(2),
            retry_delay: Duration::from_millis(2),
            first_read_delay: Duration::ZERO,
        },
    )
    .await
    .unwrap();

    assert!(started.elapsed() < Duration::from_millis(500));
    assert!(result.attempts > 0);
    assert!(!harness::readings_are_complete(&result.readings));
}

#[tokio::test]
async fn empty_tcp_response_is_incomplete_and_the_runner_can_retry() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        fake_handshake(&mut stream).await;
        assert_eq!(read_frame(&mut stream).await.unwrap().command, 0x0011);
        drop(stream);
    });

    let result = harness::validate_tcp(
        address.ip().to_string(),
        &auth_b64(),
        "E3800LFP",
        address.port(),
        harness::ReadTiming {
            window: Duration::from_millis(100),
            socket_timeout: Duration::from_millis(30),
            retry_delay: Duration::from_millis(2),
            first_read_delay: Duration::ZERO,
        },
    )
    .await
    .unwrap();
    assert!(result.attempts >= 1);
    assert!(!harness::readings_are_complete(&result.readings));
    server.await.unwrap();
}

#[tokio::test]
async fn handshake_stall_is_bounded_by_the_validation_deadline_and_closes_socket() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        assert_eq!(read_frame(&mut stream).await.unwrap().command, 0x7032);
        assert_peer_eof(&mut stream).await;
    });

    let started = std::time::Instant::now();
    let result = harness::validate_tcp(
        address.ip().to_string(),
        &auth_b64(),
        "E3800",
        address.port(),
        harness::ReadTiming {
            window: Duration::from_millis(70),
            socket_timeout: Duration::from_secs(2),
            retry_delay: Duration::ZERO,
            first_read_delay: Duration::ZERO,
        },
    )
    .await
    .unwrap();
    assert!(started.elapsed() < Duration::from_secs(1));
    assert!(result.attempts >= 1);
    assert!(!harness::readings_are_complete(&result.readings));
    server.await.unwrap();
}

#[tokio::test]
async fn nonempty_incomplete_response_disconnects_then_retries_to_complete_reading() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut first, _) = listener.accept().await.unwrap();
        fake_handshake(&mut first).await;
        assert_eq!(read_frame(&mut first).await.unwrap().command, 0x0011);
        send_packet(&mut first, 0x0014, &encrypted(incomplete_status_fields())).await;
        drop(first);

        let (mut second, _) = listener.accept().await.unwrap();
        fake_handshake(&mut second).await;
        assert_eq!(read_frame(&mut second).await.unwrap().command, 0x0011);
        send_packet(&mut second, 0x0014, &encrypted(status_fields())).await;
        assert_peer_eof(&mut second).await;
    });

    let result = harness::validate_tcp(
        address.ip().to_string(),
        &auth_b64(),
        "E3800LFP",
        address.port(),
        harness::ReadTiming {
            window: Duration::from_millis(500),
            socket_timeout: Duration::from_millis(100),
            retry_delay: Duration::from_millis(1),
            first_read_delay: Duration::ZERO,
        },
    )
    .await
    .unwrap();
    assert_eq!(result.attempts, 2);
    assert!(harness::readings_are_complete(&result.readings));
    server.await.unwrap();
}

#[tokio::test]
async fn read_only_validation_deadline_stops_reconnect_loop_and_cleans_up() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        // Keep the status read outstanding. The global validation deadline is
        // shorter than the per-socket timeout, so the client must cancel and
        // close this socket rather than waiting for the socket timeout.
        let (mut stream, _) = listener.accept().await.unwrap();
        fake_handshake(&mut stream).await;
        assert_eq!(read_frame(&mut stream).await.unwrap().command, 0x0011);
        assert_peer_eof(&mut stream).await;
    });

    let started = std::time::Instant::now();
    let result = harness::validate_tcp(
        address.ip().to_string(),
        &auth_b64(),
        "E3800",
        address.port(),
        harness::ReadTiming {
            window: Duration::from_millis(70),
            socket_timeout: Duration::from_secs(2),
            retry_delay: Duration::ZERO,
            first_read_delay: Duration::ZERO,
        },
    )
    .await
    .unwrap();
    assert!(started.elapsed() < Duration::from_secs(1));
    assert!(
        result.attempts >= 1,
        "deadline path must make a read attempt"
    );
    assert!(!harness::readings_are_complete(&result.readings));
    server.await.unwrap();
}

#[tokio::test]
async fn blocked_attempt_stays_failed_after_later_successful_read() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut first, _) = listener.accept().await.unwrap();
        fake_handshake(&mut first).await;
        // The blocked 0x0013 frame must never reach this peer.
        assert_peer_eof(&mut first).await;

        let (mut second, _) = listener.accept().await.unwrap();
        fake_handshake(&mut second).await;
        assert_eq!(read_frame(&mut second).await.unwrap().command, 0x0011);
        send_packet(&mut second, 0x0014, &encrypted(status_fields())).await;
        assert_peer_eof(&mut second).await;
    });

    let guard = ReadOnlyCommandGuard::new();
    let mut config = fast_config();
    config.port = address.port();
    let mut first_transport =
        LocalTcpTransport::with_config(address.ip().to_string(), &auth_b64(), config)
            .unwrap()
            .with_outbound_command_guard(guard.clone());
    first_transport.connect().await.unwrap();
    let blocked = first_transport
        .send_control(40, ControlValue::Bool(true))
        .await
        .unwrap_err();
    assert!(blocked.to_string().contains("0x0013"));
    assert!(guard.has_violation());
    assert!(!first_transport.is_connected());

    let result = harness::validate_tcp_with_guard(
        address.ip().to_string(),
        &auth_b64(),
        "E3800LFP",
        address.port(),
        harness::ReadTiming {
            window: Duration::from_millis(500),
            socket_timeout: Duration::from_millis(100),
            retry_delay: Duration::from_millis(1),
            first_read_delay: Duration::ZERO,
        },
        guard,
    )
    .await;
    assert!(result.is_err(), "a prior blocked command must remain fatal");
    server.await.unwrap();
}

fn auth_b64() -> String {
    STANDARD.encode(KEY)
}

fn fast_config() -> TcpTransportConfig {
    TcpTransportConfig {
        connect_timeout: Duration::from_secs(1),
        handshake_timeout: Duration::from_secs(1),
        packet_timeout: Duration::from_secs(1),
        multi_packet_timeout: Duration::from_millis(50),
        first_read_delay: Duration::ZERO,
        empty_read_retry_delay: Duration::ZERO,
        control_settle_delay: Duration::ZERO,
        ..TcpTransportConfig::default()
    }
}

async fn fake_handshake(stream: &mut TcpStream) {
    assert_eq!(read_frame(stream).await.unwrap().command, 0x7032);
    let random = protocol::encode_bytes_field(1, CHALLENGE).unwrap();
    send_packet(stream, 0x7033, &random).await;
    assert_eq!(read_frame(stream).await.unwrap().command, 0x7034);
    send_packet(stream, 0x7035, &[0x00, 0x1a, 0x00, 0x00]).await;
}

fn status_fields() -> Vec<u8> {
    let mut fields = Vec::new();
    // host_packet_data_jdb (id 35) with percentage, voltage and temperature.
    fields.extend_from_slice(&((35_u16 << 3) | 4).to_be_bytes());
    fields.extend_from_slice(&3_u16.to_be_bytes());
    fields.extend_from_slice(&number_field(1, 0, &[73]));
    fields.extend_from_slice(&number_field(2, 1, &[0x02, 0x04])); // 51.6 V
    fields.extend_from_slice(&number_field(4, 1, &[0x00, 0xfa])); // 25.0 C
    fields
}

fn incomplete_status_fields() -> Vec<u8> {
    let mut fields = Vec::new();
    // Battery and voltage arrive without temperature, as with a partial
    // multi-packet device response. The caller must close and retry.
    fields.extend_from_slice(&((35_u16 << 3) | 4).to_be_bytes());
    fields.extend_from_slice(&2_u16.to_be_bytes());
    fields.extend_from_slice(&number_field(1, 0, &[73]));
    fields.extend_from_slice(&number_field(2, 1, &[0x02, 0x04]));
    fields
}

fn number_field(id: u16, decimals: u8, bytes: &[u8]) -> Vec<u8> {
    let tag = ((id << 3) | 2).to_be_bytes();
    let meta = (decimals << 3) | ((bytes.len() - 1) as u8);
    let mut field = Vec::with_capacity(bytes.len() + 3);
    field.extend_from_slice(&tag);
    field.push(meta);
    field.extend_from_slice(bytes);
    field
}

fn encrypted(plain: Vec<u8>) -> Vec<u8> {
    Encryptor::<Aes128>::new((&KEY).into(), (&SESSION_IV).into())
        .encrypt_padded_vec_mut::<Pkcs7>(&plain)
}

async fn send_packet(stream: &mut TcpStream, command: u16, payload: &[u8]) {
    let frame = protocol::build_local_packet(0x1001, command, payload).unwrap();
    stream.write_all(&frame).await.unwrap();
}

async fn read_frame(stream: &mut TcpStream) -> Option<protocol::TtlvPacket> {
    let mut bytes = Vec::new();
    loop {
        let mut byte = [0_u8; 1];
        if stream.read_exact(&mut byte).await.is_err() {
            return None;
        }
        bytes.push(byte[0]);
        if let Ok(mut packets) = protocol::parse_concatenated_frames(&bytes) {
            if !packets.is_empty() {
                return Some(packets.remove(0));
            }
        }
    }
}

async fn assert_peer_eof(stream: &mut TcpStream) {
    let mut bytes = [0_u8; 1024];
    loop {
        let read = timeout(Duration::from_secs(1), stream.read(&mut bytes))
            .await
            .expect("client did not close the fake peer before the deadline")
            .expect("fake peer read failed while waiting for client EOF");
        if read == 0 {
            return;
        }
    }
}
