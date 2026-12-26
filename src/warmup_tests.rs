use std::sync::Arc;

#[cfg(feature = "cloud-mqtt")]
use std::collections::VecDeque;

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::{Mutex, Notify, mpsc},
    task::JoinHandle,
};
use url::Url;

use crate::{
    CloudClient, Device, PecronError, Region, Result,
    warmup::{
        CloudHighFrequencyReportingControl, HighFrequencyReportingControl,
        HighFrequencyWarmupPolicy, HighFrequencyWarmupSession, HighFrequencyWarmupTarget,
        high_frequency_reporting_effective,
    },
};

#[cfg(feature = "cloud-mqtt")]
type WarmupMqttPublishes = Arc<Mutex<Vec<(String, Vec<u8>, u8)>>>;

#[cfg(feature = "cloud-mqtt")]
#[derive(Clone)]
struct WarmupMqttConnector {
    published: WarmupMqttPublishes,
}

#[cfg(feature = "cloud-mqtt")]
#[async_trait::async_trait]
impl crate::MqttConnector for WarmupMqttConnector {
    async fn connect(
        &self,
        _config: &crate::CloudMqttConfig,
    ) -> Result<Box<dyn crate::MqttConnection>> {
        Ok(Box::new(WarmupMqttConnection {
            events: VecDeque::from([crate::MqttConnectionEvent::Connected]),
            published: self.published.clone(),
        }))
    }
}

#[cfg(feature = "cloud-mqtt")]
struct WarmupMqttConnection {
    events: VecDeque<crate::MqttConnectionEvent>,
    published: WarmupMqttPublishes,
}

#[cfg(feature = "cloud-mqtt")]
#[async_trait::async_trait]
impl crate::MqttConnection for WarmupMqttConnection {
    async fn next_event(&mut self) -> Result<crate::MqttConnectionEvent> {
        match self.events.pop_front() {
            Some(event) => Ok(event),
            None => std::future::pending().await,
        }
    }

    async fn subscribe(&mut self, _topic: &str, _qos: u8) -> Result<()> {
        Ok(())
    }

    async fn publish(&mut self, topic: &str, payload: Vec<u8>, qos: u8) -> Result<()> {
        self.published
            .lock()
            .await
            .push((topic.to_owned(), payload, qos));
        Ok(())
    }

    async fn disconnect(&mut self) -> Result<()> {
        Ok(())
    }
}

struct RecordingControl {
    calls: mpsc::UnboundedSender<i64>,
    reject_enable: bool,
    enable_started: Option<Arc<Notify>>,
    hold_enable: Option<Arc<Notify>>,
}

#[async_trait::async_trait]
impl HighFrequencyReportingControl for RecordingControl {
    async fn set_reporting(&self, _device: &Device, value: i64) -> Result<bool> {
        let _ = self.calls.send(value);
        if value == 3 {
            if let Some(started) = self.enable_started.as_ref() {
                started.notify_one();
            }
            if let Some(hold) = self.hold_enable.as_ref() {
                // This is only used by the cancellation test. The receiver is
                // dropped when that test aborts the enable future.
                hold.notified().await;
            }
        }
        Ok(value != 3 || !self.reject_enable)
    }
}

fn target(model: &str, online: Option<bool>) -> HighFrequencyWarmupTarget {
    HighFrequencyWarmupTarget {
        device: Device {
            device_key: "synthetic-device".into(),
            product_name: model.into(),
            ..Device::default()
        },
        model: model.into(),
        online,
    }
}

fn recording_control(reject_enable: bool) -> (Arc<RecordingControl>, mpsc::UnboundedReceiver<i64>) {
    let (calls, receiver) = mpsc::unbounded_channel();
    (
        Arc::new(RecordingControl {
            calls,
            reject_enable,
            enable_started: None,
            hold_enable: None,
        }),
        receiver,
    )
}

fn policy(duration: std::time::Duration) -> HighFrequencyWarmupPolicy {
    HighFrequencyWarmupPolicy {
        enabled: true,
        duration,
        stagger: std::time::Duration::ZERO,
    }
}

async fn api_server_sequence(responses: Vec<&'static str>) -> (Url, JoinHandle<Vec<Vec<u8>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let mut requests = Vec::new();
        for body in responses {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut chunk = [0_u8; 2048];
            loop {
                let count = stream.read(&mut chunk).await.unwrap();
                if count == 0 {
                    break;
                }
                request.extend_from_slice(&chunk[..count]);
                if let Some(header_end) =
                    request.windows(4).position(|window| window == b"\r\n\r\n")
                {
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
            requests.push(request);
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
            stream.shutdown().await.unwrap();
        }
        requests
    });
    (Url::parse(&format!("http://{address}")).unwrap(), task)
}

fn authenticated_test_client(endpoint: Url) -> CloudClient {
    let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
    client.set_test_access_token("synthetic-token");
    client
}

#[test]
fn high_frequency_reporting_model_policy_matches_upstream_noop_list() {
    assert!(!high_frequency_reporting_effective("E3600"));
    assert!(!high_frequency_reporting_effective("E3600 LFP"));
    assert!(high_frequency_reporting_effective("E1500 LFP"));
    assert!(high_frequency_reporting_effective("future-model"));
}

#[tokio::test]
async fn high_frequency_reporting_enables_then_restores_without_readback() {
    let (control, mut calls) = recording_control(false);
    let session = HighFrequencyWarmupSession::start(
        policy(std::time::Duration::from_secs(60)),
        [target("E1500 LFP", Some(true))],
        control,
    )
    .await
    .unwrap();

    assert_eq!(calls.recv().await, Some(3));
    assert_eq!(session.report().enabled_devices, 1);
    let report = session.finish().await;
    assert_eq!(calls.recv().await, Some(0));
    assert_eq!(report.restored_devices, 1);
    assert_eq!(report.enable_failures, 0);
    assert_eq!(report.restore_failures, 0);
    assert!(calls.try_recv().is_err());
}

#[tokio::test]
async fn high_frequency_reporting_skips_ineffective_offline_and_disabled_targets() {
    let (control, mut calls) = recording_control(false);
    let session = HighFrequencyWarmupSession::start(
        policy(std::time::Duration::from_secs(60)),
        [target("E3600", Some(true)), target("E1500", Some(false))],
        control,
    )
    .await
    .unwrap();
    assert_eq!(session.report().skipped_ineffective_model, 1);
    assert_eq!(session.report().skipped_offline, 1);
    let report = session.finish().await;
    assert_eq!(report.restored_devices, 0);
    assert!(calls.try_recv().is_err());

    let (control, mut calls) = recording_control(false);
    let session = HighFrequencyWarmupSession::start(
        HighFrequencyWarmupPolicy {
            enabled: false,
            ..policy(std::time::Duration::from_secs(60))
        },
        [target("E1500", Some(true))],
        control,
    )
    .await
    .unwrap();
    session.finish().await;
    assert!(calls.try_recv().is_err());
}

#[tokio::test]
async fn high_frequency_reporting_restores_after_rejected_enable_attempt() {
    let (control, mut calls) = recording_control(true);
    let session = HighFrequencyWarmupSession::start(
        policy(std::time::Duration::from_secs(60)),
        [target("E1500", None)],
        control,
    )
    .await
    .unwrap();
    assert_eq!(session.report().enable_failures, 1);
    assert_eq!(calls.recv().await, Some(3));
    let report = session.finish().await;
    assert_eq!(calls.recv().await, Some(0));
    assert_eq!(report.restored_devices, 1);
}

#[tokio::test(start_paused = true)]
async fn reporting_reset_survives_token_renewal_with_bounded_reset() {
    use std::time::Duration;

    struct StalledReset(mpsc::UnboundedSender<i64>);

    #[async_trait::async_trait]
    impl HighFrequencyReportingControl for StalledReset {
        async fn set_reporting(&self, _: &Device, value: i64) -> Result<bool> {
            self.0.send(value).unwrap();
            if value == 0 {
                std::future::pending().await
            } else {
                Ok(true)
            }
        }
    }

    let (calls, mut observed) = mpsc::unbounded_channel();
    let (renewal, lease) = super::WarmupRenewal::coordinate();
    let mut session = HighFrequencyWarmupSession::start_coordinated(
        policy(Duration::from_secs(60)),
        [target("E1500", Some(true))],
        Arc::new(StalledReset(calls)),
        None,
        Some(lease),
    )
    .await
    .unwrap();
    assert_eq!(observed.recv().await, Some(3));
    let allowed = tokio::spawn(renewal.finish_warmup());
    session.renewal_requested().await;
    let reset = tokio::spawn(session.finish());
    assert_eq!(observed.recv().await, Some(0));
    tokio::time::advance(Duration::from_secs(9)).await;
    assert!(!allowed.is_finished());
    tokio::time::advance(Duration::from_secs(1)).await;
    let report = reset.await.unwrap();
    allowed.await.unwrap();
    assert_eq!(report.restored_devices, 0);
    assert_eq!(report.restore_failures, 1);
    assert!(observed.try_recv().is_err());
}

#[tokio::test]
async fn high_frequency_reporting_drop_schedules_restore_after_cancelled_enable() {
    let (calls, mut receiver) = mpsc::unbounded_channel();
    let started = Arc::new(Notify::new());
    let hold = Arc::new(Notify::new());
    let control = Arc::new(RecordingControl {
        calls,
        reject_enable: false,
        enable_started: Some(started),
        hold_enable: Some(hold),
    });
    let task = tokio::spawn(HighFrequencyWarmupSession::start(
        policy(std::time::Duration::from_secs(60)),
        [target("E1500", Some(true))],
        control,
    ));
    assert_eq!(receiver.recv().await, Some(3));
    task.abort();
    let _ = task.await;
    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_secs(1), receiver.recv())
            .await
            .unwrap(),
        Some(0)
    );
}

#[tokio::test(start_paused = true)]
async fn high_frequency_reporting_restores_after_enable_timeout() {
    let (calls, mut receiver) = mpsc::unbounded_channel();
    let control = Arc::new(RecordingControl {
        calls,
        reject_enable: false,
        enable_started: None,
        hold_enable: Some(Arc::new(Notify::new())),
    });
    let task = tokio::spawn(HighFrequencyWarmupSession::start(
        policy(std::time::Duration::from_secs(60)),
        [target("E1500", Some(true))],
        control,
    ));
    assert_eq!(receiver.recv().await, Some(3));
    tokio::time::advance(std::time::Duration::from_secs(10)).await;
    let session = task.await.unwrap().unwrap();
    assert_eq!(session.report().enable_failures, 1);
    let report = session.finish().await;
    assert_eq!(receiver.recv().await, Some(0));
    assert_eq!(report.restored_devices, 1);
}

#[tokio::test]
async fn high_frequency_reporting_bounds_warmup_and_stagger() {
    let (control, _calls) = recording_control(false);
    let error = HighFrequencyWarmupSession::start(
        HighFrequencyWarmupPolicy {
            duration: std::time::Duration::from_secs(3_601),
            ..policy(std::time::Duration::from_secs(3_601))
        },
        [],
        control,
    )
    .await
    .err()
    .unwrap();
    assert!(matches!(error, PecronError::InvalidInput(_)));

    let (control, _calls) = recording_control(false);
    assert!(
        HighFrequencyWarmupSession::start(
            HighFrequencyWarmupPolicy {
                stagger: std::time::Duration::from_secs(31),
                ..policy(std::time::Duration::from_secs(1))
            },
            [],
            control,
        )
        .await
        .is_err()
    );
}

#[tokio::test]
async fn cloud_high_frequency_reporting_checks_tsl_and_uses_only_cloud_rest() {
    let (endpoint, server) = api_server_sequence(vec![
        r#"{"code":200,"data":{"properties":[{"code":"high_frequency_reporting","dataType":"INT","subType":"R"}]}}"#,
    ])
    .await;
    let client = Arc::new(tokio::sync::Mutex::new(authenticated_test_client(endpoint)));
    let control = CloudHighFrequencyReportingControl::new(client);
    let device = Device {
        product_key: "pk".into(),
        device_key: "dk".into(),
        ..Device::default()
    };
    assert!(!control.set_reporting(&device, 3).await.unwrap());
    let requests = server.await.unwrap();
    assert_eq!(requests.len(), 1, "read-only TSL must prevent any write");
    let request = String::from_utf8_lossy(&requests[0]).to_ascii_lowercase();
    assert!(request.starts_with("get /v2/binding/enduserapi/producttsl?"));
    assert!(!request.contains("batchcontroldevice"));

    let (endpoint, server) = api_server_sequence(vec![
        r#"{"code":200,"data":{"properties":[{"code":"high_frequency_reporting","dataType":"INT","subType":"RW"}]}}"#,
        r#"{"code":200,"data":{"successList":[{"data":{"productKey":"pk","deviceKey":"dk"}}]}}"#,
    ])
    .await;
    let client = Arc::new(tokio::sync::Mutex::new(authenticated_test_client(endpoint)));
    let control = CloudHighFrequencyReportingControl::new(client);
    assert!(control.set_reporting(&device, 3).await.unwrap());
    let requests = server.await.unwrap();
    assert_eq!(requests.len(), 2);
    let write_request = String::from_utf8_lossy(&requests[1]).to_ascii_lowercase();
    assert!(write_request.starts_with("post /v2/binding/enduserapi/batchcontroldevice"));
    let body_start = requests[1]
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .unwrap()
        + 4;
    let body: serde_json::Value = serde_json::from_slice(&requests[1][body_start..]).unwrap();
    let property_list: serde_json::Value =
        serde_json::from_str(body["data"].as_str().unwrap()).unwrap();
    assert_eq!(property_list[0]["high_frequency_reporting"], 3);
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
// The production cloud warm-up control routes `router.set(..., verify=false)`;
// the request count below pins the absence of a property readback.
// Source contract: constants.py::MODEL_BEHAVIOR and upstream
// test_model_behavior.py::TestModelBehavior::{test_enable_sends_for_e3800,
// test_disable_sends_for_e3800,test_mixed_fleet_sends_only_for_effective_models}.
async fn model_catalog_e3800_warmup_mixed_fleet_uses_mqtt_without_readback() {
    let (endpoint, server) = api_server_sequence(vec![
        r#"{"code":200,"data":{"properties":[{"code":"high_frequency_reporting","id":100,"dataType":"INT","subType":"RW"}]}}"#,
        r#"{"code":500,"msg":"REST declined enable"}"#,
        r#"{"code":500,"msg":"REST declined restore"}"#,
    ])
    .await;
    let client = Arc::new(tokio::sync::Mutex::new(authenticated_test_client(endpoint)));
    let published = Arc::new(Mutex::new(Vec::new()));
    let connector = Arc::new(WarmupMqttConnector {
        published: published.clone(),
    });
    let config = crate::CloudMqttConfig::new(
        Region::US,
        "synthetic-user",
        "synthetic-token",
        [crate::MqttDevice::new("pk", "dk").unwrap()],
    )
    .unwrap();
    let (mqtt, handle) = crate::CloudMqttSession::with_connector(config, connector);
    let mut events = handle.subscribe();
    let (shutdown, shutdown_rx) = tokio::sync::watch::channel(false);
    let runner = tokio::spawn(mqtt.run(shutdown_rx));
    assert_eq!(
        events.recv().await.unwrap(),
        crate::CloudMqttEvent::Connected
    );

    let device = Device {
        product_key: "pk".into(),
        device_key: "dk".into(),
        ..Device::default()
    };
    let ineffective_device = Device {
        product_key: "pk-ineffective".into(),
        device_key: "dk-ineffective".into(),
        ..Device::default()
    };
    let control = Arc::new(
        CloudHighFrequencyReportingControl::new(client)
            .with_mqtt_session(crate::CloudMqttControlSession::new(Some(handle))),
    );
    let session = HighFrequencyWarmupSession::start(
        policy(std::time::Duration::from_secs(60)),
        [
            HighFrequencyWarmupTarget {
                device: ineffective_device,
                model: "E3600".into(),
                online: Some(true),
            },
            HighFrequencyWarmupTarget {
                device,
                model: "E3800LFP".into(),
                online: Some(true),
            },
        ],
        control,
    )
    .await
    .unwrap();
    let report = session.finish().await;
    assert_eq!(report.enabled_devices, 1);
    assert_eq!(report.skipped_ineffective_model, 1);
    assert_eq!(report.enable_failures, 0);
    assert_eq!(report.restored_devices, 1);
    assert_eq!(report.restore_failures, 0);

    let requests = server.await.unwrap();
    assert_eq!(
        requests.len(),
        3,
        "E3800 TSL lookup, REST enable and REST restore; no verification readback"
    );
    let write_paths = requests
        .iter()
        .skip(1)
        .map(|request| String::from_utf8_lossy(request).to_ascii_lowercase())
        .collect::<Vec<_>>();
    assert!(
        write_paths.iter().all(|request| {
            request.starts_with("post /v2/binding/enduserapi/batchcontroldevice")
        })
    );

    let published = published.lock().await;
    assert_eq!(published.len(), 2);
    assert_eq!(published[0].0, "q/1/d/qdpkdk/bus");
    assert_eq!(published[0].2, 1);
    assert_eq!(published[1].0, "q/1/d/qdpkdk/bus");
    assert_eq!(published[1].2, 1);
    for (index, expected) in [[0x03, 0x22, 0x03], [0x03, 0x22, 0x00]]
        .into_iter()
        .enumerate()
    {
        let packet = crate::protocol::parse_unstuffed_packet(&published[index].1).unwrap();
        assert_eq!(packet.command, 0x0013);
        assert_eq!(packet.payload, expected);
    }
    drop(published);
    let _ = shutdown.send(true);
    runner.await.unwrap().unwrap();
}

#[cfg(feature = "cloud-mqtt")]
#[tokio::test]
async fn cloud_high_frequency_reporting_rejects_ambiguous_tsl_datapoint_ids() {
    let (endpoint, server) = api_server_sequence(vec![
        r#"{"code":200,"data":{"properties":[{"code":"high_frequency_reporting","id":100,"dataType":"INT","subType":"RW"},{"code":"read_only_collision","id":100,"dataType":"INT","subType":"R"}]}}"#,
        r#"{"code":500,"msg":"REST declined"}"#,
    ])
    .await;
    let client = Arc::new(tokio::sync::Mutex::new(authenticated_test_client(endpoint)));
    let published = Arc::new(Mutex::new(Vec::new()));
    let connector = Arc::new(WarmupMqttConnector {
        published: published.clone(),
    });
    let config = crate::CloudMqttConfig::new(
        Region::US,
        "synthetic-user",
        "synthetic-token",
        [crate::MqttDevice::new("pk", "dk").unwrap()],
    )
    .unwrap();
    let (mqtt, handle) = crate::CloudMqttSession::with_connector(config, connector);
    let mut events = handle.subscribe();
    let (shutdown, shutdown_rx) = tokio::sync::watch::channel(false);
    let runner = tokio::spawn(mqtt.run(shutdown_rx));
    assert_eq!(
        events.recv().await.unwrap(),
        crate::CloudMqttEvent::Connected
    );

    let device = Device {
        product_key: "pk".into(),
        device_key: "dk".into(),
        ..Device::default()
    };
    let control = CloudHighFrequencyReportingControl::new(client)
        .with_mqtt_session(crate::CloudMqttControlSession::new(Some(handle)));
    assert!(!control.set_reporting(&device, 3).await.unwrap());
    assert!(published.lock().await.is_empty());
    assert_eq!(
        server.await.unwrap().len(),
        2,
        "TSL lookup and REST attempt"
    );

    drop(control);
    let _ = shutdown.send(true);
    runner.await.unwrap().unwrap();
}
