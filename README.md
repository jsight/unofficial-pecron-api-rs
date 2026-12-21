# unofficial-pecron-api-rs

**Experimental.**

The Rust parity audit used the Python `pecron-monitor` code at
[`284af0534d995bf67d5ece53ca7f203c9d7495e4`](https://github.com/attractify-logan/pecron-monitor/commit/284af0534d995bf67d5ece53ca7f203c9d7495e4).

Rust library and tools for Pecron portable power stations. The project is
designed as a library first, with cloud, Wi-Fi TCP, and BLE transports and
optional monitoring/integration surfaces.

The crate is currently under active development. See
[`docs/parity-and-limitations.md`](docs/parity-and-limitations.md) for current
support boundaries, setup guidance, and upstream behavior references.

Build the default operator binary with `cargo build --release`; the default
features include `cli`, `ble`, and `cloud-mqtt`. The optional TUI is built with
`cargo build --release --features tui`. For links to feature guides, model
coverage, limitations, and release history, see [`docs/parity-and-limitations.md`](docs/parity-and-limitations.md),
[`docs/model-support.md`](docs/model-support.md), and
[`CHANGELOG.md`](CHANGELOG.md).

Cloud MQTT is provided by the default `cloud-mqtt` feature. It uses the
authenticated token and `uid` claim from `CloudClient`, subscribes to each
device's status topics, and exposes telemetry through an event stream. The
embedding application owns Tokio and starts the session with
`CloudMqttSession::run`; the crate does not create a runtime.

## API CLI

The default `cli` feature builds the `pecron` binary. It supports cloud and
configured local operation, monitoring, setup, diagnostics, capability reads,
explicit writes, and shell completions. Global `--json`, `--config`, `--mode`,
`--device`, and verbosity flags are available across commands. Modes are
`auto`, `cloud`, `rest`, `local`, `wifi`, `ble`, and `mqtt`. Automatic mode uses
configured BLE and Wi-Fi sources before cloud MQTT and REST fallback.

Credentials come from `PECRON_EMAIL` and `PECRON_PASSWORD`, explicit flags, a
saved config, or hidden interactive prompts. Prefer the environment or prompt
over `--password`, which can be visible in a process list. `setup` selects
account-bound devices and stores credentials and local auth keys in an
owner-only config file; pressing Enter at the device-selection prompt keeps
all bound devices selected. `config show` redacts secret fields. The default config
path is `~/.config/pecron-monitor/config.yaml` (or the platform config path),
and `--config` or `PECRON_CONFIG` can override it.

All controls require an explicit `set` or `probe` command. A write requires one
unambiguous `--device`; arbitrary TSL writes are checked against the product's
writable property definition. Interactive writes show the device, property,
and value and require typing `yes`. Noninteractive writes require `--yes`.
Control routing tries configured BLE, Wi-Fi, MQTT, then REST in that order and
never falls back after a command may have been sent. Numeric probing is capped
at 256 candidate writes and restores the original value before reporting.

```sh
pecron devices --json
pecron status --device E1500
pecron monitor --mode auto
pecron setup
pecron config validate
pecron diagnose --json
pecron controls --device E1500 --json
pecron tsl --writable --json
pecron set --device E1500 --ac on
pecron set --device E1500 --property ac_switch_hm --value true --json
pecron probe --device E1500 --property ac_charging_power_ios --min 0 --max 8
pecron completion fish
```

`status --watch` and `monitor` keep printing snapshots. In an interactive
terminal, press Enter to request a clean stop; in scripts they continue until
the process receives a stop signal. CLI parse/usage errors exit 2, operational
errors exit 1, and successful commands exit 0. See [`docs/cli.md`](docs/cli.md)
for transport selection, setup, confirmation, and scripting details.

When MQTT connects, `auto` and `cloud` monitoring temporarily request faster
reports through the writable cloud TSL property `high_frequency_reporting`.
The default warm-up window is 60 seconds; the CLI restores the transient value
to zero when one-shot collection ends, the window expires, or monitoring
stops. Known no-op models and devices already known offline are skipped. Set
`high_frequency_warmup_seconds: 0` in the config to disable this behavior
(maximum 3600 seconds).

The optional Ratatui dashboard is enabled with `--features tui`:

```sh
cargo run --features tui --bin pecron -- tui
cargo run --features tui --bin pecron -- tui --refresh-seconds 70
cargo run --features tui --bin pecron -- tui --setup
```

It provides device navigation, battery/power/freshness cards, details, source
diagnostics, and raw telemetry. `p` pauses or resumes actual monitor polling;
`r` requests an immediate poll through the configured sources. On first run,
the TUI opens its setup wizard before the dashboard; press `s` in the dashboard
to reconfigure. All account-bound devices are selected by default, and `Space`
toggles an individual device. Password input is masked. The dashboard is
read-only, shows text labels as well as color, and accepts `?` for its keyboard
guide. `tui` is opt-in; library-only builds can disable default features and
omit the optional terminal dependencies.

## Home Assistant app

The repository root is also a Home Assistant app package. It runs the library
as a long-lived service, supports Supervisor options for cloud/local device
sources, publishes MQTT discovery/state and guarded controls, delivers alert
channels, and stores private runtime state in `/data`. BLE uses the host BlueZ
D-Bus socket; the app metadata also enables host networking for the upstream
local-network deployment model. TLS can be enabled for the Home Assistant MQTT
broker. See [`docs/home-assistant-addon.md`](docs/home-assistant-addon.md) for
Supervisor setup, host access, TLS, local-only TSL cache, and build details.

Build only the library without the binary or CLI dependencies with
`cargo build --no-default-features --lib`.

## Embedding the library

Host applications own Tokio, credential storage, HTTP policy, source adapters,
and the lifetime of long-running loops. `CloudClient::with_http_client` accepts
an application-configured HTTP client, while `CloudCredentialSource` supplies
credentials only for the duration of login. Implement `StatusSource` for a
custom telemetry source, or use the built-in TCP, BLE, MQTT and REST adapters.
`Monitor::run_to_channel` provides a bounded state stream and does not spawn a
task; the host decides where and how to poll its future. The common API types
are available through `unofficial_pecron_api_rs::prelude`.

The example `examples/embedding.rs` compiles with
`cargo check --no-default-features --example embedding`, so an integration can
omit the CLI, system BLE backend, and cloud MQTT dependencies. See
[`docs/library-api.md`](docs/library-api.md) for feature selection, injection,
cancellation, secret ownership, and the crate's pre-1.0 compatibility policy.
This README is also included as crate-level rustdoc; its Rust snippets are
checked with `cargo test --offline --doc --all-features`.

## Shared telemetry

`DeviceTelemetry` normalizes cloud REST properties and property maps from MQTT,
Wi-Fi TCP, or BLE to one typed state. TCP and BLE `read_status()` results and an
MQTT telemetry event's accumulated map can be passed to
`DeviceTelemetry::from_kv`; cloud callers can use `CloudClient::get_device_telemetry` or
`DeviceTelemetry::from_api`. The normalized state includes battery percentage,
positive voltage, temperature/current, charge state and time estimates, AC/DC
power with component fallback, switches, device status, and common/model-specific
sensor values. Unknown fields remain available from `DeviceTelemetry::raw`.

The normalizer accepts the nested host-packet shape used by E1500 models and
the flat shape used by E300/E3800 models. It filters zero/negative voltage as a
placeholder, distinguishes settings-only payloads from telemetry, and can infer
charging/discharge status when a cached `Shut Down` status conflicts with power
measurements. See `cargo test telemetry` for the synthetic REST, MQTT, and TTLV
contract cases. The exact rated-capacity lookup and model caveats are listed in
[`docs/model-support.md`](docs/model-support.md); broader upstream parity and
known limits are in [`docs/parity-and-limitations.md`](docs/parity-and-limitations.md).

## Transport selection

`TransportCoordinator` provides a caller-driven polling path across BLE, Wi-Fi
TCP, cached cloud MQTT, and cloud REST. Its modes include automatic BLE → Wi-Fi
→ MQTT → REST fallback as well as cloud-only, REST-only, local-only, Wi-Fi-only,
BLE-only, and MQTT-only operation. The coordinator owns priority, the 63-second
cloud REST floor, MQTT freshness, local retries for E3600/E3800 multi-packet
models when MQTT is disabled, per-model Wi-Fi inter-packet timing and bounded
whole-read windows, and last-known-good telemetry handling. It does not spawn a
task or create a Tokio runtime.

The built-in `BleStatusSource`, `WifiTcpStatusSource`, `CloudRestStatusSource`,
and `MqttStatusCache` adapt the existing transport clients. Applications can
also implement `StatusSource` for their own connection manager or event cache.
See `cargo test transport::selection` for deterministic, fake-clock coverage of
source order, modes, retries, stale/partial data, and REST suppression.

## Monitoring library

`Monitor` composes one `TransportCoordinator` per configured device and polls
devices concurrently while keeping results in configured order. `status_once()`
retries devices that have not received operating telemetry during the bounded
45-second collection window; local-only and MQTT-cache-only policies may use a
shorter cadence, while cloud REST modes retain the 63-second request floor.
`run()` emits an immediate snapshot and then continues at the configured
interval, skipping catch-up bursts after a slow cycle. A Tokio watch channel
stops the loop between bounded source reads, and the caller owns the runtime.
`run_to_channel()` sends snapshots through a bounded host-owned channel for
stream consumers; it creates no background task and uses the same watch-based
shutdown model.

Snapshots expose stable JSON with normalized and raw telemetry, source and
quality labels, observation age, power channels, model capacity, empty/full
estimates, and attached-pack details. `to_human()` renders the same readings in
the upstream monitor's operator-oriented format. The API is read-only; status
collection does not issue device controls.

```rust,no_run
use std::{sync::Arc, time::Duration};
use unofficial_pecron_api_rs::{
    Monitor, MonitorDevice, MonitorPolicy, TransportCoordinator, TransportMode,
    TransportPolicy,
};

# async fn example(device: unofficial_pecron_api_rs::Device,
#                  sources: Vec<Arc<dyn unofficial_pecron_api_rs::StatusSource>>) -> unofficial_pecron_api_rs::Result<()> {
let model = device.product_name.clone();
let transport_policy = TransportPolicy::new(
    TransportMode::Automatic,
    Duration::from_secs(70),
)?;
let coordinator = Arc::new(TransportCoordinator::new(
    transport_policy,
    model.clone(),
    sources,
)?);
let monitor = Monitor::new(
    MonitorPolicy::default(),
    vec![MonitorDevice::new(device, coordinator).with_model(model)],
)?;
let snapshot = monitor.status_once().await?;
println!("{}", snapshot.to_json()?);
# Ok(())
# }
```

See `cargo test monitor` for the fake-clock collection, cadence, shutdown,
multi-device ordering, JSON, status-rendering, estimates, and pack tests.

### Low-battery alerts

`AlertManager` checks each telemetry sample provided by the host. It sends
Telegram, ntfy, and webhook messages through independent, 10-second HTTP
requests; a failed channel is reported in that channel's delivery result and
does not prevent attempts to the other configured destinations. The default
threshold is 20% and the default per-device cooldown is 30 minutes. Cooldown
starts before sending and follows upstream's strict greater-than boundary.
After an observed low-battery period, the manager sends one recovery notice
when the battery rises above the threshold. State is in memory, so hosts should
keep one manager for their monitoring session and own persistence if they need
cooldowns or recovery state to survive restart.

```rust,no_run
use unofficial_pecron_api_rs::AlertManager;

async fn check_battery(alerts: &mut AlertManager) -> unofficial_pecron_api_rs::Result<()> {
    let report = alerts
        .observe_at("DEVICE_KEY", Some("Garage Power"), 18.0, Some(51.2), Some(125), 1_800_000_000.0)
        .await?;
    if let Some(notification) = report.notification {
        println!("{}", notification.message);
        for delivery in report.deliveries {
            if let Err(error) = delivery.result {
                eprintln!("{error}");
            }
        }
    }
    Ok(())
}
```

The caller wires samples from `MonitorSnapshot` into the manager and supplies
its clock, making the API deterministic and free of hidden polling tasks.
Endpoint URLs accept HTTP(S), including local ntfy instances; embedded user
info and fragments are rejected, URL query secrets remain redacted, and HTTP
redirects are disabled so a Telegram token cannot be forwarded. See
[`docs/alerts.md`](docs/alerts.md) and `cargo test --test alerts_contract` for
the upstream-mapped delivery and cooldown contracts.

## Home Assistant MQTT discovery and state

`HomeAssistantBridge` builds retained MQTT discovery, state, and availability
messages from a selected `Device`, its product TSL, and `MonitorSnapshot`
results. It follows stable device-scoped IDs, Home Assistant device metadata,
measurement state classes and configuration/diagnostic categories. Dynamic
solar/barrel-port entities are created only after that port is observed.
Partial telemetry is merged without replacing missing readings; placeholder
zero voltage is ignored, idle-port zeros remain real readings, disconnected
expansion-pack fields are published as `null`, and SOC follows host percentage
for standalone units. Stale/offline monitor quality sets availability to
`offline`.

The crate does not open or own a local broker connection. Implement
`HaMqttPublisher` around the application's MQTT client and pass it to
`HomeAssistantBridge`. After each broker reconnect call `on_connected()` to
replay retained discovery/state. Subscribe to `command_topics(device_key)` and
send each message through `parse_command`; the returned exact-device TSL
property/value can then be executed with the existing `ControlRouter`. Only
known writable TSL controls receive command topics. `from_app_config` reuses
the configured discovery prefix and retained-config cleanup setting without
exporting broker credentials into this component.

The bridge clears retained discovery only under the exact device-scoped Pecron
entity topics it owns, and its state cache keeps the newest snapshot if a broker
publish fails so reconnect can replay it. The host application owns connection
retry and shutdown. See `cargo test home_assistant` for discovery metadata,
entity categories/state classes, TSL-gated commands, telemetry partial merges,
ghost-pack/port handling, enum labels, offline availability and broker failure
replay using a fake MQTT publisher.

Derived energy sensors are opt-in with `homeassistant.energy_sensors: true`.
For PPS devices, the bridge integrates observed AC input, AC output, and DC
output power into kWh sensors with `device_class: energy` and
`state_class: total_increasing`. Counters persist to
`~/.pecron-monitor-energy.json`; `homeassistant.energy_state_path` or
`PECRON_ENERGY_STATE_PATH` can override the path. The default maximum sample gap
is 1800 seconds and can be changed with `homeassistant.energy_max_gap_seconds`.
The counter uses monotonic elapsed time and trapezoidal integration, skips
gaps/unavailable values and does not estimate energy while the process is
stopped. Totals are approximate because accuracy depends on telemetry cadence.
See `cargo test energy` and `cargo test --test energy_contract` for fake-clock,
restart, gap, discovery, and retained-state coverage.

## Automation and output restoration

`AutomationEngine` supports upstream battery, voltage, input/output power,
schedule, startup, compound, and named-state rules. It only evaluates when the
host calls it with a telemetry snapshot. Actions route through
`RoutedRuleExecutor` and the writable TSL checks in `ControlRouter`; arbitrary
process commands require an explicitly attached `ProcessRuleCommandExecutor`
and run without a shell under a bounded timeout.

`RestoreManager` captures AC/DC state only when restoration is enabled and a
low-SoC or configured low-voltage condition is observed. It persists snapshots,
checks the offline gap and snapshot age, and returns a cancellation-aware plan
that the host can run through its existing control router. The library starts
no background workers. See [automation and restore documentation](docs/automation-and-restore.md)
and `cargo test --test rules_contract` / `cargo test --test output_restore_contract`
for upstream-mapped fake-clock, persistence, action-safety, and recovery cases.

## Diagnostics and raw inspection

`DiagnosticReport::collect` checks local configuration, account device binding,
product catalog membership, product TSL availability, and the last monitor
source outcomes. Pass an already authenticated `CloudClient` to enable cloud
checks, or pass `None` for local-only diagnostics. Diagnostics perform only
cloud reads. Credentials are represented as presence booleans, and transport
error bodies are reduced to safe summaries.

The report includes a sorted `ControlCatalog` for discovered TSL properties;
the writable list describes advertised capabilities and does not send writes.
Raw telemetry and the CLI `raw` command preserve unknown fields while
recursively replacing values below credential-shaped keys with `[REDACTED]`.

```rust,no_run
use unofficial_pecron_api_rs::{
    AppConfig, CloudClient, DiagnosticReport, Region,
};

# async fn example(config: AppConfig) -> unofficial_pecron_api_rs::Result<()> {
let mut cloud = CloudClient::new(Region::US)?;
cloud.login("account@example.invalid", "password supplied by the caller").await?;
let report = DiagnosticReport::collect(&config, Some(&cloud), &[]).await;
println!("{}", report.to_json()?);
# Ok(())
# }
```

For local-only reports, call `DiagnosticReport::collect(&config, None, &snapshot.devices)`
after a monitor poll. `inspect_telemetry` and `inspect_controls` expose the same
safe raw and TSL views directly. See `cargo test diagnostics` and
`cargo test cli::baseline::raw_command_output_redacts_nested_credentials_and_preserves_unknown_fields`
for mock-cloud, binding, TSL, source-health, unknown-field, and redaction
coverage. Tests use fake responses and never contact a Pecron device or cloud
service.

## Explicit controls

`ControlRouter` validates every write against a writable TSL property before
dispatch. Boolean controls can use mapped BLE, Wi-Fi, and MQTT routes before
REST; numeric, enum, float, and text values use REST unless an application
provides another backend. Local datapoint mappings mirror the known upstream
table and can be extended from per-device `controls` configuration. Unknown
controls are not assigned guessed IDs. A local mismatch is reported and does
not trigger another write; fallback is allowed only when a transport is
unavailable before sending. Cloud results distinguish accepted commands from
local status read-back verification.

```rust,no_run
use std::sync::Arc;
use unofficial_pecron_api_rs::{
    CloudClient, CloudRestControlBackend, ControlRouter, Device, PropertyValue,
};

# async fn example(cloud: CloudClient, device: Device) -> unofficial_pecron_api_rs::Result<()> {
let tsl = cloud.get_product_tsl(&device).await?;
let property = tsl.iter().find(|property| property.code == "ac_switch_hm").unwrap();
let router = ControlRouter::new(vec![Arc::new(CloudRestControlBackend::new(Arc::new(cloud)))]);
let result = router
    .set(&device, property, PropertyValue::Bool(true), true)
    .await?;
println!("{result:?}");
# Ok(())
# }
```

`ControlRouter::probe_values` accepts explicit inclusive bounds, a candidate
limit, per-operation timeout, settle delay, and a Tokio watch cancellation
receiver. It requires a readable original value and attempts a fresh read-back
after each candidate. On mismatch, errors, bounds, or cooperative cancellation,
it attempts and confirms restoration before returning; inability to confirm
restoration is an error. Dropping the future or terminating the process cannot
run async restoration, so callers that need restoration must cancel through the
watch channel and await the result. See `cargo test controls::tests` for fake
backend routing, TSL gates, read-back, bounds, cancellation, and restore cases.

## Secure configuration and discovery

`AppConfig` loads the monitor's YAML-shaped account, region, device, polling,
alert, rule, restore-output, and Home Assistant MQTT settings. `ConfigStore`
validates before saving, writes through a same-directory temporary file, and
creates or tightens files to owner-only (`0600`) permissions on Unix. YAML
diagnostics are redacted and secret fields use `SecretString`, whose `Debug`
output is always masked. The
YAML itself necessarily contains the credentials needed by an unattended
monitor; keep it outside version control and protect backups.

`CloudClient::get_device_auth_key` uses the read-only `getAuthKey` endpoint.
Key rotation uses the separate `regenerate_device_auth_key` call; setup asks
before using the upstream `regenerateAuthKey` fallback, and unattended setup
requires `--regenerate-auth-key`. LAN setup uses the host's best-effort detected
IPv4 `/24` or a manually supplied `/24`–`/32` subnet to scan for TCP/6607
candidates, then `discover_lan_devices` verifies candidates with the local
authentication handshake. BLE setup can match Pecron advertisements by the
device-key suffix.
Addresses found with the authenticated handshake are marked for runtime
rediscovery; manually entered IPs remain pinned. Automatic addresses are
rescanned after five consecutive TCP connection failures, no more than once per
60 seconds, and a new address is persisted only after successful
authentication. These setup probes do not request status or send controls. See
`cargo test config::tests` and `cargo test cloud_api::tests::auth_key_read` for
the filesystem, redaction, matching, and mock cloud coverage.

## Upstream references

This implementation tracks behavior from the
[`unofficial-pecron-api` README and tests](https://github.com/jsight/unofficial-pecron-api)
and the [`pecron-monitor` README](https://github.com/attractify-logan/pecron-monitor),
its [`tests/README.md`](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/README.md),
and [`known-pecron-api-quirks.md`](https://github.com/attractify-logan/pecron-monitor/blob/main/docs/known-pecron-api-quirks.md).
The behavioral matrix and current hardware-validation limits are summarized in
[`docs/parity-and-limitations.md`](docs/parity-and-limitations.md); detailed
source/test mappings remain in the [planning document](https://github.com/jsight/unofficial-pecron-api-rs/blob/main/design_docs/planning.md).
