use std::{sync::Arc, time::Duration};

use serde_json::{Map, json};
use tokio::sync::{mpsc, watch};
use unofficial_pecron_api_rs::{
    CloudClient, CloudCredentialSource, CloudCredentials, Device, Monitor, MonitorDevice,
    MonitorPolicy, Region, Result, SourceObservation, StatusSource, TransportCoordinator,
    TransportKind, TransportMode, TransportPolicy, async_trait,
};
use url::Url;

#[allow(dead_code)]
mod support;

struct StaticCredentials;

#[async_trait]
impl CloudCredentialSource for StaticCredentials {
    async fn credentials(&self, region: Region) -> Result<CloudCredentials> {
        assert_eq!(region, Region::EU);
        CloudCredentials::new("user@example.test", "private-password")
    }
}

#[tokio::test]
async fn cloud_client_accepts_injected_http_and_host_credentials() {
    let response = r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJlbWJlZGVkLXVzZXIifQ.signature"},"refreshToken":{"token":"synthetic-refresh"}}}"#;
    let (address, server) = support::mock_http_once(200, response).await.unwrap();
    let http = reqwest::Client::builder().build().unwrap();
    let endpoint = Url::parse(&format!("http://{address}/")).unwrap();
    let mut client =
        CloudClient::with_http_client_and_base_url(Region::EU, endpoint, http).unwrap();

    client.login_with(&StaticCredentials).await.unwrap();

    let tokens = client.tokens().unwrap();
    assert_eq!(
        tokens.access_token(),
        "header.eyJ1aWQiOiJlbWJlZGVkLXVzZXIifQ.signature"
    );
    assert_eq!(tokens.refresh_token(), Some("synthetic-refresh"));
    let debug = format!("{client:?}");
    assert!(!debug.contains("private-password"));
    assert!(!debug.contains("user@example.test"));
    assert!(debug.contains("[REDACTED]"));
    let request = server.await.unwrap().unwrap();
    let request = String::from_utf8_lossy(&request);
    assert!(request.starts_with("POST /v2/enduser/enduserapi/emailPwdLogin "));
    assert!(request.contains("user%40example.test"));
    assert!(!request.contains("private-password"));
}

#[test]
fn injected_cloud_endpoint_rejects_remote_cleartext_and_userinfo() {
    let http = reqwest::Client::new();
    for endpoint in [
        "http://example.com",
        "https://user:password@example.com",
        "https://example.com?token=embedded",
        "https://example.com/#credentials",
    ] {
        assert!(
            CloudClient::with_http_client_and_base_url(
                Region::US,
                Url::parse(endpoint).unwrap(),
                http.clone(),
            )
            .is_err()
        );
    }
}

struct FakeStatus;

#[async_trait]
impl StatusSource for FakeStatus {
    fn kind(&self) -> TransportKind {
        TransportKind::Wifi
    }

    async fn read_status(&self, _device_key: &str) -> Result<Option<SourceObservation>> {
        Ok(Some(SourceObservation::now(Map::from_iter([
            ("battery_percentage".into(), json!(77)),
            ("ac_input_power".into(), json!(125)),
        ]))))
    }
}

fn demo_monitor() -> Result<Monitor> {
    let device = Device {
        device_key: "EMBED_DEVICE".into(),
        product_key: "PRODUCT".into(),
        product_name: "E1500LFP".into(),
        ..Device::default()
    };
    let transport = Arc::new(TransportCoordinator::new(
        TransportPolicy::new(TransportMode::WifiOnly, Duration::from_secs(1))?,
        "E1500LFP",
        vec![Arc::new(FakeStatus)],
    )?);
    Monitor::new(
        MonitorPolicy::new(Duration::from_secs(1), TransportMode::WifiOnly)?,
        vec![MonitorDevice::new(device, transport)],
    )
}

#[tokio::test]
async fn monitor_stream_runs_on_the_host_task_and_stops_on_host_signal() {
    let monitor = Arc::new(demo_monitor().unwrap());
    let (stop_sender, stop_receiver) = watch::channel(false);
    let (state_sender, mut state_receiver) = mpsc::channel(1);
    let run_monitor = Arc::clone(&monitor);
    let run_task = tokio::spawn(async move {
        run_monitor
            .run_to_channel(stop_receiver, state_sender)
            .await
    });

    let snapshot = tokio::time::timeout(Duration::from_secs(1), state_receiver.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.devices.len(), 1);
    assert_eq!(snapshot.devices[0].device_key, "EMBED_DEVICE");
    assert_eq!(
        snapshot.devices[0]
            .telemetry
            .as_ref()
            .unwrap()
            .battery_percentage,
        Some(77)
    );

    stop_sender.send(true).unwrap();
    run_task.await.unwrap().unwrap();
}

#[test]
fn credential_debug_redacts_email_and_password() {
    let credentials = CloudCredentials::new("secret@example.test", "private-password").unwrap();
    let debug = format!("{credentials:?}");
    assert!(!debug.contains("secret@example.test"));
    assert!(!debug.contains("private-password"));
}
