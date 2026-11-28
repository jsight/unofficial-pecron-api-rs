# Embedding the Pecron library

The crate is library-first. Applications create the Tokio runtime, choose which
features they compile, provide credentials, configure transport adapters, and
decide when to poll or run long-lived sessions. Constructing a client or
monitor does not log in, start a background task, connect to a broker, or issue
a device control.

## Dependency and feature selection

The default feature set includes the CLI, BLE adapter, and cloud MQTT adapter.
The optional `tui` feature adds the terminal frontend and its Ratatui/Crossterm
dependencies; library-only consumers can disable defaults and omit it.
An embedding application that does not need the command-line program can turn
off default features and opt into only the transports it uses:

```toml
[dependencies]
unofficial-pecron-api-rs = { version = "0.1", default-features = false }
```

Enable `ble` for the system BLE adapter and `cloud-mqtt` for Pecron's
MQTT-over-WebSocket adapter. The typed library modules and Wi-Fi TCP client do
not depend on the CLI feature. See [`examples/embedding.rs`](../examples/embedding.rs)
for a compile-checked monitor over an application-provided status source and
runtime.

The crate declares Rust 1.85 as its minimum supported version. CI checks the
library with no default features and builds all features/targets at that
toolchain version.

The Linux BLE build uses BlueZ through D-Bus and requires a C toolchain,
`pkg-config`, and D-Bus development headers at compile time. At runtime it
needs BlueZ, a Bluetooth adapter, and permission to access the system D-Bus.
macOS uses its CoreBluetooth system service and requires the host application
to have Bluetooth permission. The included CI builds and runs injected BLE
tests on Linux and macOS; it does not access a real adapter. Platform notes for
the pinned dependency line are in the [`btleplug 0.11 documentation`](https://docs.rs/crate/btleplug/0.11.8).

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
  cancels that operation; long-running monitor/MQTT loops use the shutdown
  channel and finish bounded reads before exiting.

Controls require an explicit call through `ControlRouter`, a concrete cloud or
local control backend, or a parsed Home Assistant command handed back to the
host application. Status polling, diagnostics and discovery do not issue
device writes.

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
