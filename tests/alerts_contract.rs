use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use unofficial_pecron_api_rs::{
    AlertChannel, AlertConfig, AlertDeliveryError, AlertEndpointConfig, AlertFailureKind,
    AlertKind, AlertManager, AlertNotification, AlertSender, PecronError, ReqwestAlertSender,
    SecretString, TelegramAlertConfig,
};

#[allow(dead_code)]
mod support;

#[derive(Default)]
struct FakeSender {
    calls: Mutex<Vec<(AlertChannel, AlertNotification)>>,
    failures: Mutex<HashSet<AlertChannel>>,
}

#[async_trait]
impl AlertSender for FakeSender {
    async fn send(
        &self,
        _config: &AlertConfig,
        channel: AlertChannel,
        notification: &AlertNotification,
    ) -> std::result::Result<(), AlertDeliveryError> {
        self.calls
            .lock()
            .unwrap()
            .push((channel, notification.clone()));
        if self.failures.lock().unwrap().contains(&channel) {
            return Err(AlertDeliveryError {
                channel,
                kind: AlertFailureKind::Transport,
            });
        }
        Ok(())
    }
}

fn sender() -> Arc<FakeSender> {
    Arc::new(FakeSender::default())
}

fn manager(config: AlertConfig, delivery: Arc<FakeSender>) -> AlertManager {
    AlertManager::with_sender(config, delivery).unwrap()
}

fn config_with_all_channels() -> AlertConfig {
    AlertConfig {
        low_battery_percent: Some(20),
        cooldown_minutes: Some(30),
        telegram: TelegramAlertConfig {
            enabled: true,
            bot_token: Some(SecretString::new("test-token")),
            chat_id: Some("test-chat".into()),
        },
        ntfy: AlertEndpointConfig {
            enabled: true,
            url: Some(SecretString::new("http://ntfy.local/pecron")),
        },
        webhook: AlertEndpointConfig {
            enabled: true,
            url: Some(SecretString::new("https://hooks.example/pecron")),
        },
    }
}

fn webhook_notification() -> AlertNotification {
    AlertNotification {
        kind: AlertKind::LowBattery,
        device_key: "device-a".into(),
        device_name: "Garage Power".into(),
        battery_percent: 7.0,
        voltage: Some(51.26),
        remain_minutes: Some(125),
        message: "⚠️ Pecron Low Battery Alert\nDevice: Garage Power\nBattery: 7%\nVoltage: 51.3V\nRemaining: 2h 5m".into(),
    }
}

#[tokio::test]
async fn concrete_webhook_sender_posts_json_and_maps_non_success_without_leaking_response() {
    let (address, server) = support::mock_http_once(503, "webhook-response-secret")
        .await
        .unwrap();
    let config = AlertConfig {
        webhook: AlertEndpointConfig {
            enabled: true,
            url: Some(SecretString::new(format!(
                "http://{address}/notify?token=url-secret"
            ))),
        },
        ..AlertConfig::default()
    };
    let sender = ReqwestAlertSender::new().unwrap();
    let error = sender
        .send(&config, AlertChannel::Webhook, &webhook_notification())
        .await
        .unwrap_err();
    assert_eq!(error.kind, AlertFailureKind::Rejected);
    assert!(!error.to_string().contains("response-secret"));
    assert!(!error.to_string().contains("url-secret"));

    let request = server.await.unwrap().unwrap();
    let request = String::from_utf8(request).unwrap();
    assert!(request.starts_with("POST /notify?token=url-secret HTTP/1.1\r\n"));
    assert!(
        request
            .to_ascii_lowercase()
            .contains("content-type: application/json")
    );
    assert!(request.contains("\"battery_percent\":7"));
    assert!(request.contains("\"device_key\":\"device-a\""));
}

#[tokio::test]
async fn concrete_webhook_sender_accepts_a_successful_response() {
    let (address, server) = support::mock_http_once(204, "").await.unwrap();
    let config = AlertConfig {
        webhook: AlertEndpointConfig {
            enabled: true,
            url: Some(SecretString::new(format!("http://{address}/notify"))),
        },
        ..AlertConfig::default()
    };
    let sender = ReqwestAlertSender::new().unwrap();
    sender
        .send(&config, AlertChannel::Webhook, &webhook_notification())
        .await
        .unwrap();
    let request = server.await.unwrap().unwrap();
    assert!(request.starts_with(b"POST /notify HTTP/1.1\r\n"));
}

#[tokio::test]
async fn concrete_sender_does_not_follow_redirects_to_a_second_host() {
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target_address = target.local_addr().unwrap();
    let source = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source_address = source.local_addr().unwrap();
    let redirect = tokio::spawn(async move {
        let (mut stream, _) = source.accept().await.unwrap();
        let mut request = [0; 4096];
        let _ = stream.read(&mut request).await.unwrap();
        let response = format!(
            "HTTP/1.1 302 Found\r\nLocation: http://{target_address}/stolen\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
        stream.write_all(response.as_bytes()).await.unwrap();
    });

    let config = AlertConfig {
        ntfy: AlertEndpointConfig {
            enabled: true,
            url: Some(SecretString::new(format!("http://{source_address}/notify"))),
        },
        ..AlertConfig::default()
    };
    let sender = ReqwestAlertSender::new().unwrap();
    let result = sender
        .send(&config, AlertChannel::Ntfy, &webhook_notification())
        .await;
    assert_eq!(
        result,
        Err(AlertDeliveryError {
            channel: AlertChannel::Ntfy,
            kind: AlertFailureKind::Rejected,
        })
    );
    redirect.await.unwrap();
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), target.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn test_low_battery_fires_at_and_below_threshold() {
    for battery_percent in [20.0, 19.0, 0.0] {
        let delivery = sender();
        let mut manager =
            AlertManager::with_sender(AlertConfig::default(), delivery.clone()).unwrap();
        let report = manager
            .observe_at(
                "device-a",
                None,
                battery_percent,
                Some(51.2),
                Some(125),
                10_000.0,
            )
            .await
            .unwrap();
        let notification = report.notification.unwrap();
        assert_eq!(notification.kind, AlertKind::LowBattery);
        assert_eq!(notification.device_name, "device-a");
        assert!(
            notification
                .message
                .contains(&format!("Battery: {battery_percent:.0}%"))
        );
        assert!(delivery.calls.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn test_invalid_battery_values_do_not_change_alert_state() {
    let delivery = sender();
    let mut manager = AlertManager::with_sender(AlertConfig::default(), delivery.clone()).unwrap();
    for value in [-1.0, 100.1, f64::NAN, f64::INFINITY] {
        assert!(matches!(
            manager
                .observe_at("device-a", None, value, Some(50.0), Some(30), 10_000.0)
                .await,
            Err(PecronError::InvalidInput(_))
        ));
    }
    let above_threshold = manager
        .observe_at("device-a", None, 20.1, Some(50.0), Some(30), 10_000.0)
        .await
        .unwrap();
    assert!(above_threshold.notification.is_none());
    let report = manager
        .observe_at("device-a", None, 10.0, Some(50.0), Some(30), 10_000.0)
        .await
        .unwrap();
    assert!(report.notification.is_some());
}

#[tokio::test]
async fn test_cooldown_requires_elapsed_time_strictly_greater_than_boundary() {
    let delivery = sender();
    let mut manager = manager(config_with_all_channels(), delivery.clone());
    let first = manager
        .observe_at("device-a", None, 20.0, Some(51.2), Some(125), 10_000.0)
        .await
        .unwrap();
    assert!(first.notification.is_some());
    let at_boundary = manager
        .observe_at("device-a", None, 19.0, Some(51.2), Some(125), 11_800.0)
        .await
        .unwrap();
    assert!(at_boundary.notification.is_none());
    let after_boundary = manager
        .observe_at("device-a", None, 19.0, Some(51.2), Some(125), 11_800.001)
        .await
        .unwrap();
    assert!(after_boundary.notification.is_some());
    assert_eq!(delivery.calls.lock().unwrap().len(), 6);
}

#[tokio::test]
async fn test_cooldown_isolated_per_device() {
    let delivery = sender();
    let mut manager = manager(config_with_all_channels(), delivery.clone());
    let a = manager
        .observe_at("device-a", Some("A"), 10.0, None, None, 10_000.0)
        .await
        .unwrap();
    let b = manager
        .observe_at("device-b", Some("B"), 10.0, None, None, 10_000.0)
        .await
        .unwrap();
    assert!(a.notification.is_some());
    assert!(b.notification.is_some());
    let same_device = manager
        .observe_at("device-a", Some("A"), 9.0, None, None, 10_001.0)
        .await
        .unwrap();
    assert!(same_device.notification.is_none());
    assert_eq!(delivery.calls.lock().unwrap().len(), 6);
}

#[tokio::test]
async fn test_device_name_lookup_fallback_and_upstream_message_format() {
    let delivery = sender();
    let mut manager = manager(config_with_all_channels(), delivery.clone());
    let report = manager
        .observe_at(
            "device-a",
            Some("Garage Power"),
            7.0,
            Some(51.26),
            Some(125),
            10_000.0,
        )
        .await
        .unwrap();
    let notification = report.notification.unwrap();
    assert_eq!(
        notification.message,
        "⚠️ Pecron Low Battery Alert\nDevice: Garage Power\nBattery: 7%\nVoltage: 51.3V\nRemaining: 2h 5m"
    );
    assert_eq!(report.deliveries.len(), 3);
    assert_eq!(
        report
            .deliveries
            .iter()
            .map(|delivery| delivery.channel)
            .collect::<Vec<_>>(),
        [
            AlertChannel::Telegram,
            AlertChannel::Ntfy,
            AlertChannel::Webhook
        ]
    );
}

#[tokio::test]
async fn test_each_destination_failure_is_isolated_and_failed_delivery_starts_cooldown() {
    for failed_channel in [
        AlertChannel::Telegram,
        AlertChannel::Ntfy,
        AlertChannel::Webhook,
    ] {
        let delivery = sender();
        delivery.failures.lock().unwrap().insert(failed_channel);
        let mut manager = manager(config_with_all_channels(), delivery.clone());
        let first = manager
            .observe_at("device-a", None, 5.0, Some(50.0), Some(30), 4_000.0)
            .await
            .unwrap();
        assert_eq!(first.deliveries.len(), 3);
        for outcome in &first.deliveries {
            if outcome.channel == failed_channel {
                assert_eq!(
                    outcome.result,
                    Err(AlertDeliveryError {
                        channel: failed_channel,
                        kind: AlertFailureKind::Transport,
                    })
                );
            } else {
                assert!(outcome.result.is_ok());
            }
        }
        assert_eq!(delivery.calls.lock().unwrap().len(), 3);

        let suppressed = manager
            .observe_at("device-a", None, 4.0, Some(49.9), Some(25), 4_001.0)
            .await
            .unwrap();
        assert!(suppressed.notification.is_none());
        assert_eq!(delivery.calls.lock().unwrap().len(), 3);
    }
}

#[tokio::test]
async fn recovery_notice_fires_once_after_crossing_above_the_low_threshold() {
    let delivery = sender();
    let mut manager = manager(config_with_all_channels(), delivery.clone());
    let warning = manager
        .observe_at("device-a", None, 20.0, Some(48.0), Some(60), 10_000.0)
        .await
        .unwrap();
    assert_eq!(warning.notification.unwrap().kind, AlertKind::LowBattery);

    let recovery = manager
        .observe_at("device-a", None, 21.0, Some(49.0), Some(90), 10_001.0)
        .await
        .unwrap();
    let recovered = recovery.notification.unwrap();
    assert_eq!(recovered.kind, AlertKind::BatteryRecovered);
    assert!(recovered.message.contains("Pecron Battery Recovered"));
    assert_eq!(recovery.deliveries.len(), 3);

    let repeated = manager
        .observe_at("device-a", None, 22.0, Some(49.1), Some(95), 10_002.0)
        .await
        .unwrap();
    assert!(repeated.notification.is_none());
    assert_eq!(delivery.calls.lock().unwrap().len(), 6);
}

#[test]
fn alert_endpoint_validation_rejects_unsafe_url_forms_without_echoing_secrets() {
    for url in [
        "file:///etc/passwd",
        "https://user:password@example.test/notify",
        "https://example.test/notify#private-secret",
        "not-a-url?api_key=do-not-echo",
    ] {
        let config = AlertConfig {
            webhook: AlertEndpointConfig {
                enabled: true,
                url: Some(SecretString::new(url)),
            },
            ..AlertConfig::default()
        };
        let error = config.validate().unwrap_err().to_string();
        assert!(!error.contains("password"));
        assert!(!error.contains("private-secret"));
        assert!(!error.contains("do-not-echo"));
    }
}
