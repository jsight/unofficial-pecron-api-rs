# Rust test suites

The default Rust tests are hardware-free. They cover the cloud auth and REST
contracts, shared models, TTLV frames/fields, and reusable mock transports.

```sh
cargo test
cargo test --all-features
cargo test auth
cargo test cloud::models
cargo test cloud::commands
cargo test protocol
cargo test telemetry
cargo test mqtt
cargo test --test alerts_contract
cargo test --features ble transport::ble
cargo test --offline --all-features tui
cargo test --offline --all-features controlled_monitor_stream_pauses_resumes_and_polls_on_request
cargo check --offline --all-features --examples
cargo doc --offline --all-features --no-deps
```

The cloud client tests use a scripted HTTP server on loopback. The shared
integration harness also includes a local TCP peer and in-memory BLE GATT,
MQTT, clock, config, and fixture helpers. Tests do not contact production
cloud endpoints or require a Pecron device.

The optional Ratatui TUI is not enabled by the default feature set. Use the
explicit `--all-features` command above: a plain `cargo test tui` does not turn
on `tui` and may pass without running any dashboard tests. `TestBackend` tests
render fixed snapshots at wide and narrow terminal sizes; the monitor-control
test uses a fake source to verify pause, resume and immediate poll behavior.

The default `cloud-mqtt` feature uses `rumqttc` over WSS with system root
certificates. MQTT tests inject a scripted broker connection and cover region
configuration, authentication options, ordered QoS 1 subscriptions, reconnect
and resubscribe behavior, event decoding, partial telemetry accumulation, and
binary device-bus publishing. The session runner is explicit and cancellable;
an embedding application runs it on its own Tokio runtime. Tests never connect
to Pecron's broker.

The BLE transport tests use an injected fake GATT backend, so they do not need
a Bluetooth adapter. The default `btleplug` backend does require a supported
system adapter and host Bluetooth permissions at runtime. `btleplug` does not
provide a portable explicit MTU request or getter; its platform stack manages
ATT negotiation and long GATT writes. The transport requests 256 through its
backend contract and validates the negotiated value when a backend can report
it. Linux, macOS, and other adapter-specific behavior still needs opt-in
hardware validation.

Fixtures under `tests/fixtures/` are synthetic examples based on the upstream
`pecron-monitor` unit fixtures and wire vectors. They do not contain credentials,
auth keys, live addresses, or tokens. Any later live-device tests must be
explicitly selected and use local-only sanitized configuration as described by
the upstream `pecron-monitor` hardware-test guide.
