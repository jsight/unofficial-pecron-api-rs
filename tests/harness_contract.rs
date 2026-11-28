mod support;

use std::time::Duration;

use serde_json::Value;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};
use unofficial_pecron_api_rs::protocol::{
    build_read_request, build_write_bool, build_write_enum, parse_packet,
};

#[tokio::test]
async fn mock_http_server_captures_request_and_returns_scripted_json() {
    let (address, server) = support::mock_http_once(200, r#"{"code":200,"data":[]}"#)
        .await
        .unwrap();
    let response = reqwest::get(format!("http://{address}/probe"))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let request = server.await.unwrap().unwrap();
    assert!(String::from_utf8_lossy(&request).contains("GET /probe HTTP/1.1"));
    let parsed: Value = serde_json::from_str(&response).unwrap();
    assert_eq!(parsed["code"], 200);
}

#[tokio::test]
async fn fake_tcp_peer_transfers_bytes_without_a_device() {
    let (address, server) = support::fake_tcp_peer(b"reply".to_vec()).await.unwrap();
    let mut client = TcpStream::connect(address).await.unwrap();
    client.write_all(b"request").await.unwrap();
    let mut response = Vec::new();
    client.read_to_end(&mut response).await.unwrap();
    assert_eq!(response, b"reply");
    assert_eq!(server.await.unwrap().unwrap(), b"request");
}

#[tokio::test]
async fn ble_mqtt_clock_temp_config_and_fixtures_are_deterministic() {
    let mut ble = support::FakeBleGatt::default();
    ble.enable_indications();
    ble.write(0x0012, &[0xaa, 0xaa]);
    ble.push_indication(&[0xbb]);
    assert!(ble.indication_enabled);
    assert_eq!(ble.writes, vec![(0x0012, vec![0xaa, 0xaa])]);
    assert_eq!(ble.indications, vec![vec![0xbb]]);

    let broker = support::SimulatedMqttBroker::default();
    let mut subscriber = broker.subscribe();
    broker.publish(
        "pecron/device/state",
        br#"{"battery_percentage":88}"#.to_vec(),
    );
    let (topic, payload) = subscriber.recv().await.unwrap();
    assert_eq!(topic, "pecron/device/state");
    assert_eq!(
        serde_json::from_slice::<Value>(&payload).unwrap()["battery_percentage"],
        88
    );

    let clock = support::FakeClock::default();
    clock.advance(Duration::from_secs(5));
    assert_eq!(clock.now(), Duration::from_secs(5));

    let config = support::TempConfigDir::new().unwrap();
    assert!(config.path().is_dir());

    let e300: Value = serde_json::from_slice(
        &support::load_fixture("mqtt_payloads/e300_synthetic.json").unwrap(),
    )
    .unwrap();
    assert_eq!(e300["battery_percentage"], 88);
    let status_frame = support::load_fixture("ttlv_packets/status_request.hex").unwrap();
    assert_eq!(
        String::from_utf8(status_frame).unwrap().trim(),
        "aaaa00051200010011"
    );
    let status_frame = hex::decode(
        String::from_utf8(support::load_fixture("ttlv_packets/status_request.hex").unwrap())
            .unwrap()
            .trim(),
    )
    .unwrap();
    assert_eq!(status_frame, build_read_request(1).unwrap());
    assert_eq!(parse_packet(&status_frame).unwrap().command, 0x0011);

    let write_bool = hex::decode(
        String::from_utf8(support::load_fixture("ttlv_packets/write_bool_on.hex").unwrap())
            .unwrap()
            .trim(),
    )
    .unwrap();
    assert_eq!(write_bool, build_write_bool(1, 40, true).unwrap());
    let write_enum = hex::decode(
        String::from_utf8(support::load_fixture("ttlv_packets/write_enum.hex").unwrap())
            .unwrap()
            .trim(),
    )
    .unwrap();
    assert_eq!(write_enum, build_write_enum(1, 45, 3).unwrap());
}
