//! REST fallback, cloud polling, retry, and offline recovery policies.

use std::time::Duration;

use crate::{PecronError, Result};

/// Empirical minimum cloud polling interval used by `pecron-monitor`.
pub const MIN_CLOUD_POLL_INTERVAL: Duration = Duration::from_secs(63);
/// Recommended cloud polling interval; the default stays below Pecron's
/// documented approximate 1,280 requests per day account limit.
pub const DEFAULT_CLOUD_POLL_INTERVAL: Duration = Duration::from_secs(70);
/// Recommended cloud poll interval, kept as a distinct name for callers that
/// allow a lower explicitly configured interval with an operator warning.
pub const RECOMMENDED_CLOUD_POLL_INTERVAL: Duration = DEFAULT_CLOUD_POLL_INTERVAL;
/// Default offline recovery cooldown from upstream monitor behavior.
pub const DEFAULT_CLOUD_RECOVERY_COOLDOWN: Duration = Duration::from_secs(300);

/// Whether a poll interval can consume Pecron cloud requests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloudPollMode {
    /// MQTT/REST cloud access is available, so enforce Pecron's request floor.
    Cloud,
    /// Only local Wi-Fi/BLE access is enabled and cloud rate limits do not apply.
    LocalOnly,
}

/// Validated cloud polling interval and quota estimate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CloudPollPolicy {
    interval: Duration,
    mode: CloudPollMode,
}

impl CloudPollPolicy {
    /// Validate a polling interval for cloud or local-only operation.
    pub fn new(interval: Duration, mode: CloudPollMode) -> Result<Self> {
        if interval.is_zero() {
            return Err(PecronError::InvalidInput(
                "poll interval must be greater than zero".into(),
            ));
        }
        if mode == CloudPollMode::Cloud && interval < MIN_CLOUD_POLL_INTERVAL {
            return Err(PecronError::InvalidInput(format!(
                "cloud poll interval {:?} is below the 63-second Pecron floor; use at least 70 seconds by default",
                interval
            )));
        }
        Ok(Self { interval, mode })
    }

    /// Recommended default, suitable for cloud polling.
    pub fn default_cloud() -> Self {
        Self {
            interval: DEFAULT_CLOUD_POLL_INTERVAL,
            mode: CloudPollMode::Cloud,
        }
    }

    /// Configured interval.
    pub fn interval(&self) -> Duration {
        self.interval
    }

    /// Polling mode used for validation.
    pub fn mode(&self) -> CloudPollMode {
        self.mode
    }

    /// Whether the configured cloud interval is below the recommended 70 seconds.
    pub fn is_below_recommended(&self) -> bool {
        self.mode == CloudPollMode::Cloud && self.interval < RECOMMENDED_CLOUD_POLL_INTERVAL
    }

    /// Conservative maximum number of polls in a rolling 24-hour period.
    pub fn estimated_polls_per_day(&self) -> u64 {
        (Duration::from_secs(86_400).as_nanos() / self.interval.as_nanos()) as u64
    }
}

impl Default for CloudPollPolicy {
    fn default() -> Self {
        Self::default_cloud()
    }
}

/// Bounded exponential retry timing for idempotent cloud reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CloudRetryPolicy {
    max_attempts: u8,
    initial_delay: Duration,
    maximum_delay: Duration,
}

impl CloudRetryPolicy {
    /// Create a retry policy. `max_attempts` includes the initial request.
    pub fn new(max_attempts: u8, initial_delay: Duration, maximum_delay: Duration) -> Result<Self> {
        if max_attempts == 0 || initial_delay.is_zero() || maximum_delay < initial_delay {
            return Err(PecronError::InvalidInput(
                "cloud retries require at least one attempt and positive ordered delays".into(),
            ));
        }
        Ok(Self {
            max_attempts,
            initial_delay,
            maximum_delay,
        })
    }

    /// Number of total attempts, including the first request.
    pub fn max_attempts(&self) -> u8 {
        self.max_attempts
    }

    /// Delay before retry number one, two, and so on, capped at the maximum.
    pub fn delay_before_retry(&self, retry_number: u8) -> Duration {
        let mut delay = self.initial_delay;
        for _ in 1..retry_number {
            delay = delay.saturating_mul(2).min(self.maximum_delay);
        }
        delay.min(self.maximum_delay)
    }
}

impl Default for CloudRetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 3,
            initial_delay: Duration::from_secs(1),
            maximum_delay: Duration::from_secs(5),
        }
    }
}

/// Cooldown for attempting cloud recovery after an unplanned offline fallback.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CloudRecoveryCooldown {
    interval: Duration,
}

/// Recovery state shared by long-running automatic monitor hosts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CloudRecoveryState {
    offline: bool,
    unplanned_fallback: bool,
    last_attempt: Option<Duration>,
}

impl CloudRecoveryState {
    /// Mark an explicit offline run. Explicit offline mode never retries cloud.
    pub fn forced_offline() -> Self {
        Self {
            offline: true,
            unplanned_fallback: false,
            last_attempt: None,
        }
    }

    /// Record an automatic fallback caused by a transient cloud failure.
    pub fn fallback_at(now: Duration) -> Self {
        Self {
            offline: true,
            unplanned_fallback: true,
            last_attempt: Some(now),
        }
    }

    /// Whether an automatic recovery attempt is currently eligible.
    pub fn recovery_ready(&self, now: Duration, cooldown: CloudRecoveryCooldown) -> bool {
        self.offline && self.unplanned_fallback && cooldown.is_ready(now, self.last_attempt)
    }

    /// Record an attempted recovery, including a failed phase-one probe.
    pub fn record_attempt(&mut self, now: Duration) {
        self.last_attempt = Some(now);
    }

    /// Commit a successful recovery after login and device resolution.
    pub fn recovered(&mut self) {
        self.offline = false;
        self.unplanned_fallback = false;
    }

    /// Whether this state is an offline fallback eligible for recovery.
    pub fn is_unplanned_fallback(&self) -> bool {
        self.offline && self.unplanned_fallback
    }
}

impl CloudRecoveryCooldown {
    /// Create a recovery cooldown. A zero duration allows a retry each cycle.
    pub fn new(interval: Duration) -> Self {
        Self { interval }
    }

    /// Whether enough monotonic time has passed since the last attempt.
    pub fn is_ready(&self, now: Duration, last_attempt: Option<Duration>) -> bool {
        last_attempt.is_none_or(|last| now.saturating_sub(last) >= self.interval)
    }
}

impl Default for CloudRecoveryCooldown {
    fn default() -> Self {
        Self::new(DEFAULT_CLOUD_RECOVERY_COOLDOWN)
    }
}

/// Decide whether REST should supply status when MQTT data is missing or stale.
///
/// `now` and `last_mqtt_update` should come from the same monotonic clock. A
/// REST-only caller can set `rest_only` to fetch every polling cycle.
pub fn should_fetch_rest(
    last_mqtt_update: Option<Duration>,
    now: Duration,
    freshness_window: Duration,
    rest_only: bool,
) -> bool {
    rest_only || last_mqtt_update.is_none_or(|last| now.saturating_sub(last) >= freshness_window)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CloudClient, Device, Region};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
        task::JoinHandle,
    };
    use url::Url;

    async fn fake_api(responses: Vec<(u16, &'static str)>) -> (Url, JoinHandle<Vec<Vec<u8>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let mut requests = Vec::new();
            for (status, body) in responses {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut buffer = [0_u8; 1024];
                loop {
                    let count = stream.read(&mut buffer).await.unwrap();
                    if count == 0 {
                        break;
                    }
                    request.extend_from_slice(&buffer[..count]);
                    if let Some(header_end) =
                        request.windows(4).position(|part| part == b"\r\n\r\n")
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
                let reason = match status {
                    200 => "OK",
                    429 => "Too Many Requests",
                    503 => "Service Unavailable",
                    _ => "Error",
                };
                let retry_after = if status == 429 {
                    "retry-after: 7\r\n"
                } else {
                    ""
                };
                let response = format!(
                    "HTTP/1.1 {status} {reason}\r\n{retry_after}content-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
                stream.shutdown().await.unwrap();
                requests.push(request);
            }
            requests
        });
        (Url::parse(&format!("http://{address}")).unwrap(), task)
    }

    fn test_device() -> Device {
        serde_json::from_value(serde_json::json!({
            "productKey":"pk", "deviceKey":"dk", "deviceName":"E300LFP"
        }))
        .unwrap()
    }

    #[test]
    fn default_cloud_polling_respects_the_upstream_quota_budget() {
        let policy = CloudPollPolicy::default();
        assert_eq!(policy.interval(), Duration::from_secs(70));
        assert_eq!(policy.mode(), CloudPollMode::Cloud);
        assert!(!policy.is_below_recommended());
        assert!(policy.estimated_polls_per_day() < 1_280);
    }

    #[test]
    fn cloud_floor_and_local_only_override_match_upstream_policy() {
        assert!(CloudPollPolicy::new(Duration::from_secs(62), CloudPollMode::Cloud).is_err());
        let minimum = CloudPollPolicy::new(Duration::from_secs(63), CloudPollMode::Cloud).unwrap();
        assert!(minimum.is_below_recommended());
        assert!(CloudPollPolicy::new(Duration::from_secs(15), CloudPollMode::LocalOnly).is_ok());
        assert!(CloudPollPolicy::new(Duration::ZERO, CloudPollMode::LocalOnly).is_err());
    }

    #[test]
    fn cloud_retries_are_bounded_and_double_to_the_cap() {
        let policy =
            CloudRetryPolicy::new(5, Duration::from_secs(1), Duration::from_secs(5)).unwrap();
        assert_eq!(
            [1, 2, 3, 4, 5].map(|retry| policy.delay_before_retry(retry)),
            [1, 2, 4, 5, 5].map(Duration::from_secs)
        );
        assert_eq!(CloudRetryPolicy::default().max_attempts(), 3);
        assert!(CloudRetryPolicy::new(0, Duration::from_secs(1), Duration::from_secs(1)).is_err());
    }

    #[test]
    fn recovery_cooldown_uses_a_fake_monotonic_clock_and_exact_boundary() {
        let policy = CloudRecoveryCooldown::default();
        let last_attempt = Duration::from_secs(100);
        assert!(!policy.is_ready(Duration::from_secs(399), Some(last_attempt)));
        assert!(policy.is_ready(Duration::from_secs(400), Some(last_attempt)));
        assert!(policy.is_ready(Duration::ZERO, None));
        assert!(!policy.is_ready(Duration::from_secs(10), Some(Duration::from_secs(20))));
    }

    #[test]
    fn cloud_recovery_cooldown_blocks_until_exact_boundary() {
        let cooldown = CloudRecoveryCooldown::default();
        let mut state = CloudRecoveryState::fallback_at(Duration::from_secs(100));
        assert!(!state.recovery_ready(Duration::from_secs(399), cooldown));
        assert!(state.recovery_ready(Duration::from_secs(400), cooldown));
        state.record_attempt(Duration::from_secs(400));
        assert!(!state.recovery_ready(Duration::from_secs(699), cooldown));
        assert!(state.recovery_ready(Duration::from_secs(700), cooldown));
    }

    #[test]
    fn cloud_recovery_forced_offline_never_retries() {
        let state = CloudRecoveryState::forced_offline();
        assert!(!state.is_unplanned_fallback());
        assert!(!state.recovery_ready(
            Duration::from_secs(10_000),
            CloudRecoveryCooldown::default()
        ));
    }

    #[test]
    fn cloud_recovery_phase_one_failure_preserves_offline_state() {
        let mut state = CloudRecoveryState::fallback_at(Duration::ZERO);
        state.record_attempt(Duration::from_secs(300));
        assert!(state.is_unplanned_fallback());
        assert!(!state.recovery_ready(Duration::from_secs(599), CloudRecoveryCooldown::default()));
        assert!(state.recovery_ready(Duration::from_secs(600), CloudRecoveryCooldown::default()));
    }

    #[test]
    fn cloud_recovery_success_clears_unplanned_fallback_after_phase_one() {
        let mut state = CloudRecoveryState::fallback_at(Duration::ZERO);
        state.recovered();
        assert!(!state.is_unplanned_fallback());
        assert!(!state.recovery_ready(
            Duration::from_secs(10_000),
            CloudRecoveryCooldown::default()
        ));
    }

    #[test]
    fn rest_fallback_uses_missing_stale_and_rest_only_rules() {
        let fresh_for = Duration::from_secs(120);
        assert!(should_fetch_rest(
            None,
            Duration::from_secs(1),
            fresh_for,
            false
        ));
        assert!(!should_fetch_rest(
            Some(Duration::from_secs(1)),
            Duration::from_secs(120),
            fresh_for,
            false
        ));
        assert!(should_fetch_rest(
            Some(Duration::from_secs(1)),
            Duration::from_secs(121),
            fresh_for,
            false
        ));
        assert!(should_fetch_rest(
            Some(Duration::from_secs(119)),
            Duration::from_secs(120),
            fresh_for,
            true
        ));
    }

    #[tokio::test]
    async fn rest_fallback_retries_transient_http_errors_then_returns_properties() {
        let success = r#"{"code":200,"data":{"customizeTslInfo":[{"resourceCode":"battery_percentage","resourceValce":"88"}]}}"#;
        let (endpoint, server) =
            fake_api(vec![(503, "temporarily unavailable"), (200, success)]).await;
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
        client.set_test_access_token("synthetic-token");
        let mut device = test_device();
        let rest_fallback_required = should_fetch_rest(
            Some(Duration::from_secs(1)),
            Duration::from_secs(121),
            Duration::from_secs(120),
            false,
        );
        assert!(rest_fallback_required);
        let properties = client
            .get_device_properties_with_retry(
                &mut device,
                CloudRetryPolicy::new(3, Duration::from_millis(1), Duration::from_millis(5))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(properties.battery_percentage, Some(88));
        // Retry delays are asserted without sockets in
        // cloud_retries_are_bounded_and_double_to_the_cap. Keep the live Tokio
        // clock here because this integration contract coordinates real TCP
        // socket readiness with the retry timer.
        let requests = server.await.unwrap();
        assert_eq!(requests.len(), 2);
        assert!(
            String::from_utf8_lossy(&requests[0])
                .starts_with("GET /v2/binding/enduserapi/getDeviceBusinessAttributes?")
        );
    }

    #[tokio::test]
    async fn account_rate_limit_is_typed_and_not_retried() {
        let (endpoint, server) = fake_api(vec![(
            200,
            r#"{"code":4026,"msg":"account quota exhausted"}"#,
        )])
        .await;
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
        client.set_test_access_token("synthetic-token");
        let error = client
            .get_device_properties_with_retry(&mut test_device(), CloudRetryPolicy::default())
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            PecronError::RateLimited {
                code: Some(4026),
                retry_after: None,
                ..
            }
        ));
        assert_eq!(server.await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn transient_read_retries_stop_at_the_configured_attempt_limit() {
        let (endpoint, server) = fake_api(vec![
            (503, "unavailable"),
            (503, "still unavailable"),
            (503, "still unavailable"),
        ])
        .await;
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
        client.set_test_access_token("synthetic-token");
        let mut device = test_device();
        let error = client
            .get_device_properties_with_retry(
                &mut device,
                CloudRetryPolicy::new(3, Duration::from_millis(1), Duration::from_millis(5))
                    .unwrap(),
            )
            .await
            .unwrap_err();
        assert!(matches!(error, PecronError::Http(_)));
        // Exact retry delays are covered by cloud_retries_are_bounded_and_double_to_the_cap;
        // this live-clock socket test verifies the configured attempt limit.
        assert_eq!(server.await.unwrap().len(), 3);
    }

    #[tokio::test]
    async fn http_rate_limit_preserves_retry_after_and_is_not_retried() {
        let (endpoint, server) = fake_api(vec![(429, "rate limited")]).await;
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
        client.set_test_access_token("synthetic-token");
        let error = client
            .get_device_properties_with_retry(&mut test_device(), CloudRetryPolicy::default())
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            PecronError::RateLimited {
                code: None,
                retry_after: Some(delay),
                ..
            } if delay == Duration::from_secs(7)
        ));
        assert_eq!(server.await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn typed_online_status_accepts_upstream_online_and_value_fields() {
        let (endpoint, server) = fake_api(vec![
            (
                200,
                r#"{"code":200,"data":[{"productKey":"pk","deviceKey":"dk","online":"1"}]}"#,
            ),
            (
                200,
                r#"{"code":200,"data":[{"productKey":"pk","deviceKey":"dk","value":0}]}"#,
            ),
        ])
        .await;
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
        client.set_test_access_token("synthetic-token");
        assert_eq!(
            client.is_device_online(&test_device()).await.unwrap(),
            Some(true)
        );
        assert_eq!(
            client.is_device_online(&test_device()).await.unwrap(),
            Some(false)
        );
        let requests = server.await.unwrap();
        assert_eq!(requests.len(), 2);
        assert!(
            String::from_utf8_lossy(&requests[0])
                .starts_with("GET /v2/binding/enduserapi/userDeviceList?pageNum=1&pageSize=100")
        );
    }
}
