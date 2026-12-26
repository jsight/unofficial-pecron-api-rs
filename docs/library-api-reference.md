# Library API reference

This page collects feature, ownership, cancellation, and compatibility details
for the concise [library getting-started guide](library-api.md).

The crate is library-first. Applications create the Tokio runtime, choose which
features they compile, provide credentials, configure transport adapters, and
decide when to poll or run long-lived sessions. Constructing a client or
monitor does not log in, start a background task, connect to a broker, or issue
a device control.

## Dependency and feature selection

The crate is not currently published to crates.io. Use a Git dependency or a
local path to a checkout. The default feature set includes the CLI, BLE
adapter, and cloud MQTT adapter.
The optional `tui` feature adds the terminal frontend and its Ratatui/Crossterm
dependencies; library-only consumers can disable defaults and omit it.
An embedding application that does not need the command-line program can turn
off default features and opt into only the transports it uses:

```toml
[dependencies]
unofficial-pecron-api-rs = { git = "https://github.com/jsight/unofficial-pecron-api-rs", default-features = false }
```

Enable `ble` for the system BLE adapter and `cloud-mqtt` for Pecron's
MQTT-over-WebSocket adapter. The typed library modules and Wi-Fi TCP client do
not depend on the CLI feature. See [`examples/embedding.rs`](../examples/embedding.rs)
for a compile-checked monitor over an application-provided status source and
runtime.

The crate declares Rust 1.85 as its minimum supported version. CI checks the
library with no default features and checks all features and targets at that
toolchain version.

The Linux BLE build uses BlueZ through D-Bus and requires a C toolchain,
`pkg-config`, and D-Bus development headers at compile time. At runtime it
needs BlueZ, a Bluetooth adapter, and permission to access the system D-Bus.
macOS uses its CoreBluetooth system service and requires the host application
to have Bluetooth permission. CI builds and runs hardware-free checks on Linux
x86_64/aarch64, macOS x86_64/arm64, and Windows x86_64; those checks do not
access a real adapter. Platform notes for the pinned dependency line are in the
[`btleplug 0.11 documentation`](https://docs.rs/crate/btleplug/0.11.8).

## Ownership and injection

- `CloudClient::with_http_client` accepts an application-configured `reqwest`
  client for proxy, certificate and connection policy. For tests, or a local
  gateway, `with_http_client_and_base_url` accepts HTTPS or loopback HTTP only.
  The supplied HTTP client's redirect policy remains the host application's
  responsibility.
- Implement `CloudCredentialSource` to read credentials from the host's vault
  or configuration and use `CloudClient::login_with`. The provider is queried
  for each requested region; the library does not retain the provider,
  password or email. `CloudCredentials` redacts its debug output and zeroizes
  the password when dropped.
- Implement `StatusSource` for custom telemetry sources and pass the adapters
  to `TransportCoordinator`. BLE GATT, MQTT, and control boundaries are also
  fakeable traits. Concrete Wi-Fi, BLE, REST and cloud MQTT source adapters are
  available when their respective features are enabled.
- Implement `EnergyClock` and pass it to `EnergyIntegrator::with_clock` when
  deterministic monotonic time is needed. Token-refresh decisions accept an
  explicit system time. Monitor scheduling uses the Tokio time driver supplied
  by the host runtime.
- `Monitor::run_to_channel` sends state snapshots to a bounded Tokio channel.
  It creates no task itself. The host owns whether to poll that future inline
  or spawn it, the receiver, backpressure handling, runtime, and cancellation
  signal. `Monitor::run` offers a synchronous per-cycle callback instead.
- `CloudMqttSession::run` and `Monitor::run` are explicit async operations and
  stop through caller-owned watch channels. Dropping a one-shot request future
  cancels that operation. Monitor shutdown is observed between completed poll
  cycles after source reads finish; `run_to_channel` also interrupts a blocked
  channel send. MQTT shutdown interrupts connection/event waiting and requests
  a broker disconnect when connected.

`CloudMqttStatusSource` is the active Pecron request path for cloud polling.
Create one per device coordinator with a shared `MqttStatusCache` and cloned
`CloudMqttHandle`; each eligible poll publishes the protocol status-read packet
before consuming that coordinator's MQTT cursor. Cloud reads and MQTT control
writes share the session packet-ID progression. One-shot monitor collection
also drains the cached cursor every five seconds without publishing; it sends
another full device pass only at the retry interval when telemetry remains
incomplete. `MqttStatusSubscription` and the raw cache remain available when an
embedding host wants passive cached telemetry instead.

For session-backed telemetry, create a `MqttStatusSubscription` for each
`TransportCoordinator` that needs incremental packet provenance. The raw
`MqttStatusCache` source remains a non-consuming latest-value view, and its
legacy `read_status` method remains snapshot-only. Through the packet-aware
`StatusSource` interface, the raw cache exposes the current global ingress
generation on each read; it returns its latest delta only when its cache
sequence is newer than the saved gap baseline. A raw read reports the
cumulative dropped-event total since the cache was created because it has no
consumer cursor. `TransportCoordinator` subtracts the last total that it
observed and deduplicates generations per device, so its marker reports the
drop count since that coordinator's prior gap and is surfaced once to both
coordinators that were already polling and ones created after the gap. Each
subscription instead tracks its per-device cache sequence and reports the
dropped-event delta since that subscription last observed a gap. On a
Tokio broadcast `Lagged(n)`, `run_cloud_mqtt_events` records a global ingress
gap, sends sanitized host guidance, and captures the baseline cache sequences;
each device reader, including a quiet
device with no cached telemetry, receives one `MqttIngressResync` marker.
`skipped_events` counts all lost broadcast events, which can include telemetry,
online/offline, connection, acknowledgement and system events from multiple
devices. It is not a telemetry-packet count and cannot identify which device
or field changed. The cache therefore invalidates all known cloud online,
system-error and broker-connectivity claims, while keeping accumulated
telemetry readable. A later per-device delta is fresh only if it arrived after
the saved sequence baseline. The monitor places the marker on `DeviceStatus`;
stateful consumers should clear SOC and pack provenance on that marker and
then accept only the new observations. Account/REST status, MQTT connection
events and explicit device online events can establish availability again.

Controls require an explicit call through `ControlRouter`, a concrete cloud or
local control backend, or a parsed Home Assistant command handed back to the
host application. Status polling, diagnostics and discovery do not issue
device writes.

For an explicitly authorized numeric probe, `ControlRouter::probe_values`
awaits restoration before returning. Dropping the future requests
cancellation and leaves the bounded worker running. Use
`ControlRouter::start_probe` and retain its `completion()` receiver when
the host needs to observe the result after dropping the operation. The
completion identifies a pre-dispatch failure or an unconfirmed
restoration without including transport error details. Await `finish()` for
the original error. Keep the Tokio runtime and control transports alive
until cleanup completes, and wait for completion before writing to the
same property again. Process termination can prevent restoration.

`HomeAssistantBridge` discovery uses both the bridge availability topic and a
per-device availability topic with `availability_mode: all`. The host's MQTT
client should set a retained QoS 1 `offline` Last Will for
`HomeAssistantMqttConfig::bridge_availability_topic()`. After an accepted
CONNACK and command subscriptions, call `on_connected()` to replay
discovery/state and publish retained bridge availability `online`. The managed
runtime uses `publish_connection_discovery()`, queues the command subscriptions,
and calls `on_connected_after_discovery_deferred_state()`. Bridge availability
does not wait for every SUBACK. The runtime seeds cached state from retained
broker messages before replaying it. Call `on_disconnected()` after a
lost broker connection. Call `check_availability()` on a host timer; it uses
monotonic time and the configured `stale_after` window, defaulting to 600
seconds. A fresh telemetry or partial observation marks that device online;
stale/offline snapshots alone do not reset the window. After reconnect, the
check retries failed bridge and known-device availability publications. Before
a planned broker disconnect, await `mark_bridge_offline()` to request the retained offline
publish. The default `HaMqttPublisher::publish_confirmed` returns an error.
Implement it with the broker's QoS 1 PUBACK to support confirmed retained
publishes. The bundled publisher waits up to five seconds for queue dispatch
and five seconds for acknowledgment. Shutdown logs a failure and continues if
confirmation is unavailable. The Last Will covers unexpected client loss.
`EnergyClock` passed
to `HomeAssistantBridge::new_with_energy_clock` also drives these availability
boundaries for deterministic tests.

Managed local TCP, BLE, and Pecron MQTT control backends use the selected
per-device TSL datapoint IDs. `CloudClient::get_product_tsl_catalog` returns a
`ProductTslCatalog`; inspect `is_complete()` before using its `properties()` or
`into_properties()` for writes. The older `get_product_tsl` convenience method
returns decoded rows but does not preserve whether malformed rows were
discarded, so managed write paths use the catalog API.

A complete nonempty live catalog takes precedence over cached metadata, even
when sparse. A valid empty catalog uses a nonempty cache or the standard
defaults, matching upstream; it can release an authoritative empty cache saved
after an earlier malformed response. An unavailable request instead uses the
saved cache, so an authoritative empty cache remains fail-closed while the
cloud cannot provide a valid result. An incomplete live catalog can use a
nonempty valid cache, but without one it selects no writable fallback IDs.
Setup-generated defaults are marked as such and are not treated as verified
cache if a later live response is malformed. These malformed-response rules are
more conservative than upstream's broad parse-error handling, which can
collapse a malformed TSL to empty and subsequently select `DEFAULT_CONTROLS`.

Explicit writable `controls_json` ID overrides take precedence for that device.
The selected TSL's writable/type/range validation remains the write
authorization check, so an ID mapping alone cannot authorize a read-only or
missing property.

## Public API compatibility

The crate is currently `0.x` and does not promise source compatibility across
minor versions. Patch releases should remain source-compatible and preserve
documented behavior. Before `1.0`, breaking changes may be made in a minor
release with migration notes in [`CHANGELOG.md`](../CHANGELOG.md) and updated
examples. Starting
with `1.0`, source-breaking public API changes are reserved for a major version;
deprecated items should remain available for at least one subsequent minor
release when practical. New integrations should use the root `prelude` for
common types and avoid depending on private fields or undocumented module
internals.

`SourceObservation` now carries optional pre-normalized telemetry so REST TSL
boolean types survive transport selection and merging. This adds a field to
the public struct and breaks existing struct literals that only set `values`
and `observed_at`. Use `SourceObservation::now(values)` for raw transport maps
or `SourceObservation::from_telemetry(telemetry)` for already-normalized data;
if a caller needs a particular timestamp, it can assign `observed_at` after
construction. This is an intentional pre-1.0 source change under the policy
above.
