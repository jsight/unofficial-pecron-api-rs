# Low-battery alerts

`AlertManager` ports the low-battery policy from
`../planning/pecron-monitor/monitor_alerts.py`. It evaluates telemetry passed
by the application; it does not read device state, poll, spawn a background
worker, or own the application's Tokio runtime. Keep one manager for the
monitor lifetime and call `observe_at` for each usable battery observation.
The caller supplies epoch seconds so cooldown tests and host clock policy stay
explicit.

## Configuration

Alert settings use the upstream YAML shape through `AppConfig`:

```yaml
alerts:
  low_battery_percent: 20
  cooldown_minutes: 30
  recovery_notifications: false
  telegram:
    enabled: false
    bot_token: null
    chat_id: null
  ntfy:
    enabled: false
    url: null
  webhook:
    enabled: false
    url: null
```

An omitted threshold means 20 percent; an omitted cooldown means 30 minutes.
Threshold must be 0–100. Telegram requires a bot token and chat ID. ntfy and
webhook each require an absolute HTTP(S) URL. Local HTTP endpoints are accepted
for LAN ntfy/webhook deployments. URLs with user info or fragments are
rejected; query parameters are allowed for signed URLs and remain wrapped by
`SecretString` in configuration debug output. Do not put destination
credentials in the URL path. Prefer HTTPS for remote services.

During CLI, TUI, or Supervisor monitoring, an incomplete or unsafe
destination is skipped with a warning that names the channel. Other
destinations and polling continue. Explicit configuration validation and
setup saves still require complete, valid settings for each enabled channel.

The Telegram bot token and channel endpoints are secrets. `ReqwestAlertSender`
uses a 10-second request timeout, disables redirects, does not log response
bodies or request errors, and returns only a sanitized channel/failure class.
The webhook response body is ignored. The application should report the
returned delivery result without adding the request URL or credentials.
Applications with a custom proxy or HTTP policy can implement `AlertSender` and
pass it to `AlertManager::with_sender`.

## Policy and event flow

- Low battery fires when a valid finite battery percentage is at or below the
  threshold. Invalid percentages outside 0–100 and non-finite telemetry are
  rejected without changing cooldown state.
- Cooldown is isolated per device and follows the upstream strict boundary:
  elapsed seconds must be greater than the configured number of minutes.
  Cooldown is recorded before delivery attempts, including failed attempts.
- Telegram, ntfy, and webhook are attempted independently in that order. Each
  failed destination appears in `AlertReport.deliveries`; later destinations
  still run.
- A device observed at or below threshold is considered in a low-battery
  episode. Upstream sends no notification when that episode clears, so
  `recovery_notifications` defaults to `false`. Setting it to `true` enables
  the Rust-only one-time recovery notice. The low episode is held in memory
  and is not persisted.
- Managed notifications default missing remaining time to zero, preserve signed
  minutes, and use `-1` for Wi-Fi or BLE readings of five minutes or less above
  50% battery, matching upstream. The message uses floor-divided hours and
  minutes, and the webhook receives the signed integer. Malformed estimates
  appear as `unknown` and webhook `null`. Explicit embedding calls also use
  `unknown` for an absent estimate.
- Webhook POST JSON retains the upstream fields
  `battery_percent`, `voltage`, `remain_minutes`, `device_key`, and `message`.
  ntfy receives the plain message with a battery title. Telegram receives the
  upstream `chat_id` and `text` form fields.

One host wiring pattern is to retain the manager beside `Monitor`, then pass
normalized telemetry from each `MonitorSnapshot`:

```rust,no_run
use unofficial_pecron_api_rs::{AlertManager, AppConfig};

async fn on_battery_sample(
    alerts: &mut AlertManager,
    device_key: &str,
    device_name: &str,
    battery_percent: f64,
    voltage: Option<f64>,
    remain_minutes: Option<i64>,
    now_unix_seconds: f64,
) -> unofficial_pecron_api_rs::Result<()> {
    let report = alerts
        .observe_at(
            device_key,
            Some(device_name),
            battery_percent,
            voltage,
            remain_minutes,
            now_unix_seconds,
        )
        .await?;
    for delivery in report.deliveries {
        if let Err(error) = delivery.result {
            eprintln!("{error}");
        }
    }
    Ok(())
}

fn make_alert_manager(config: &AppConfig) -> unofficial_pecron_api_rs::Result<AlertManager> {
    AlertManager::new(config.alerts.clone())
}
```

## Upstream regression coverage

`tests/alerts_contract.rs` maps to
`pecron-monitor/tests/unit/test_monitor_alerts.py`:

- `test_low_battery_fires_at_and_below_threshold` and
  `test_invalid_negative_and_above_threshold_values_do_not_alert`;
- `test_cooldown_requires_elapsed_time_strictly_greater_than_boundary` and
  `test_cooldown_isolated_per_device_in_shared_last_alert_map`;
- `test_device_name_lookup_and_fallback` and
  `test_alert_message_and_destination_requests`;
- `test_each_destination_failure_is_logged_and_does_not_block_others` and
  `test_failed_delivery_still_starts_cooldown_and_suppresses_repeat`.

The Rust suite uses an injected sender and inspects request construction without
outbound network access. It checks the silent default recovery behavior and the
explicit recovery extension; invalid destinations and delivery errors do not
reveal URL credentials.
