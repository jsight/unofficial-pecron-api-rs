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

## Collection and opt-in boundary

Upstream pytest and Cargo select tests differently. In `pecron-monitor`, the
root `tests/conftest.py` exposes session fixture paths, a safe fake auth key,
config/telemetry factories, and global Paho module mocks. `pyproject.toml`
selects `test_*.py` and registers `network`, `hardware`, and `slow` markers;
registering a marker does not skip a test by itself. Real-capture contract
cases are skipped when `REAL_CAPTURES` is empty. The Python `tests/` and
`tests/hardware/` package initializers make those test helpers importable.

The upstream live-device files are excluded by
`tests/hardware/conftest.py::collect_ignore_glob = ["test_*.py"]`. That
collection hook remains active when `python_files` is overridden, so the
`pytest tests/hardware/ --override-ini="python_files=test_*.py"` example in
the upstream hardware conftest does **not** by itself collect those files.
Upstream documents direct Python execution for its live scripts; direct
execution bypasses pytest collection. Rust has no pytest fixture, marker, or
filename-discovery layer: test helpers are explicit modules, integration
targets are Cargo targets, and live tests require both target opt-in and
`#[ignore]` opt-in.

`scripts/check-hardware-test-boundaries.py` runs in Linux CI and checks resolved
Cargo target metadata, source attributes, the loopback contract, docs, CI
invocations, and the local-config ignore rules. It requires
`hardware-tests` for `pecron_hardware` and `e3800_readonly`, and verifies that
each has exactly one ignored physical test. The E3800 fake-peer contract stays
available without that feature and binds only an ephemeral `127.0.0.1` port.
CI and release workflows may use `--all-features` to compile the hardware
targets, but neither passes `--ignored`; Cargo therefore skips the physical
tests without opening a device, scanning a LAN, or requiring local
configuration. `cargo check --all-targets` compiles targets but never executes
them. The `pecron-validate-hardware` source utility validates config only and
does not use a transport.

Run the static boundary check locally with:

```sh
python3 scripts/check-hardware-test-boundaries.py
```

## Opt-in physical-device validation

The `pecron_hardware` integration test performs read-only status requests over
configured local Wi-Fi TCP and, when available, BLE. It never sends control
writes or uses cloud credentials. The test target requires the explicit
`hardware-tests` feature and is marked ignored, so neither `cargo test` nor
`cargo test --all-features` connects to a device.

Copy `tests/hardware/hardware-devices.example.json` to the gitignored
`tests/hardware/devices.local.json`. Keep each entry disabled until its local
device key, model, Base64 auth key, and Wi-Fi IP and/or BLE address are filled
in. The loader accepts the upstream list form (`PECRON_HARDWARE_JSON` or the
original `hardware-devices.json` file) and the Rust wrapper form shown in the
example. Upstream `auth_key` maps to Rust `auth_key_base64`; Rust also requires
an enabled device model and validates the key as Base64 for exactly 16 bytes,
and restricts LAN targets to private or link-local unicast addresses. The
loader trims required strings before validation and transport use, validates
all enabled entries before connecting, and redacts secret fields in Debug and
errors. A nonempty inline JSON value takes precedence over the file; an empty
inline value falls through to the file. File paths support `~`, `~/`, and
resolvable `~user/` prefixes. A present but empty
`PECRON_HARDWARE_CONFIG` is an error rather than silently selecting the default
file. The live LAN discovery target additionally requires a nonempty explicit
config path or inline JSON value; an empty inline value cannot qualify it to
fall back to a default fixture. Unknown fields in upstream list rows are
ignored for source compatibility; unknown fields in the Rust wrapper are
rejected. Cargo ships only the safe hardware example JSON from this directory;
`.gitignore` and package rules exclude other hardware JSON files. Do not commit
the local file or paste its auth keys into issue reports.

The smoke assertion requires battery percentage, nonzero voltage, and
temperature using upstream `SENSOR_FIELDS` paths; zero battery and temperature
are valid observations. BLE requires a `btleplug` backend that exposes the
peripheral's six-byte address; some platform backends do not provide usable
addresses, so use Wi-Fi TCP there. The BLE session is closed after each read,
including a failed read.

Run the hardware check only on a host that can reach the configured device and
has the required Bluetooth adapter/permissions for BLE entries:

```sh
PECRON_HARDWARE_CONFIG=tests/hardware/devices.local.json \
  cargo test --offline --locked --features hardware-tests \
  --test pecron_hardware -- --ignored --nocapture
```

The non-hardware config contract remains safe in ordinary CI:
`cargo test --offline --locked --all-features --test hardware_config_contract`.
The target may compile under `--all-features`, but its physical-device test
stays ignored unless explicitly selected with `-- --ignored`.

The generic hardware target checks every configured Wi-Fi and BLE transport,
continues through all transports after a failure, and continues through all
enabled devices. Its final failure summary contains masked device-key suffixes
only; transport errors, IP addresses, and auth keys are omitted. A device
passes only when all of its configured local transports return battery,
nonzero voltage, and temperature readings through the same ordered field
paths as upstream `SENSOR_FIELDS`; zero battery and temperature readings are
valid.

The separate `pecron-validate-hardware` source binary mirrors upstream
`tests/hardware/validate_config.py`. Run it from the repository root with
`cargo run --offline --bin pecron-validate-hardware --` to preflight the local
hardware config without connecting to any device; optional positional
arguments select exact `device_key` values. It validates all
enabled entries before filtering, prints the selected count, redacts auth and
product keys, and exits 1 when no requested key matches or config loading
fails. Process-level output/filter/error contracts live in
`tests/cli_operator_contract.rs`; pure positional parsing contracts live in
`tests/hardware/validate_config.rs`.

### E3800/E3800LFP read-only validation

The separate `e3800_readonly` target mirrors the upstream E3800 hardware
check. It selects only `E3800` and `E3800LFP` entries, requires battery
percentage, nonzero nested battery voltage, and temperature, and retries
reconnect/read attempts only within a 45-second window. An opt-in transport
guard permits only handshake commands `0x7032`/`0x7034` and status read
`0x0011`; control command `0x0013` is rejected before any bytes are written.
It is ignored and requires the same local config as `pecron_hardware`:
the local config must contain at least one enabled `E3800` or `E3800LFP`
entry with its Base64 auth key and LAN IP. BLE-only entries (including the
generic example entry) are valid for the shared hardware target but are not
eligible for this TCP-only check. Every enabled E3800/E3800LFP entry is
selected by this target and must have a LAN IP; an enabled BLE-only E3800 row
will make this TCP-only validation fail even if another E3800 row is complete.
The target preflights all enabled E3800/E3800LFP entries before opening any
socket, so a later BLE-only row cannot cause an earlier eligible device to be
contacted first. After preflight, connection, empty-response, or incomplete
reading failures are aggregated across every selected device. Failure output
uses masked device-key suffixes and attempt counts; it omits IPs, auth keys,
telemetry values, and transport error details.

The Rust validator intentionally applies stricter framing checks than the
upstream Python guard: it parses the entire outbound frame and rejects
truncated, malformed, or command-mismatched frames before the write. It also
requires a finite, nonzero voltage; upstream only compares the value with
zero, which would allow non-finite numeric values through. Rust reports
successful validation and attempt counts but intentionally omits upstream's
diagnostic trace of every successful command ID; the allowed command set is
covered by the read-only guard contract instead.

```sh
PECRON_HARDWARE_CONFIG=tests/hardware/devices.local.json \
  cargo test --offline --locked --features hardware-tests \
  --test e3800_readonly -- --ignored --nocapture
```

The `e3800_readonly_contract` target uses only an ephemeral loopback fake
peer, so its model, field, guard, retry, deadline, and cleanup checks remain
hardware-free and are included in ordinary test runs. Neither target uses
cloud credentials or sends local control writes.

### Opt-in LAN auto-discovery check

`lan_auto_discovery` scans only an explicitly named private or link-local
IPv4 subnet and requires an explicit hardware config source. It
does not detect the host route or fall back to a default subnet. The selected
CIDR must be `/24` or narrower and contain at least one scannable host (`/31`
is rejected); every enabled device must have a configured expected LAN IP
inside that CIDR. The scan checks TCP/6607 with at most 30
concurrent probes and a one-second timeout per candidate, sorts open candidate
IPs, then verifies candidates with the authenticated Pecron handshake only.
Handshake attempts are sequential, spaced by 100 ms, and bounded by a
three-second timeout for each TCP connect, handshake packet write, and packet
read, matching upstream's per-socket-operation timeout. No status or control
command is sent.

The contract compares the authenticated result for every configured device to
its exact expected IP. A missing device, wrong IP, duplicate result, or
unexpected key fails the aggregate. Candidate traversal is ascending IP order
in production; each candidate tries configured devices in config order and is
claimed by the first successful key. A device matched on an earlier candidate
is skipped for later candidates, so ambiguous credentials resolve
deterministically and are exposed as an expected-IP mismatch when that choice
does not match the config. The scan does not continue probing already matched
keys to enumerate every possible alternate IP.

Run this target only on the local network containing the configured Pecron
devices. Use a private `/24` or a smaller subnet that you control; narrower
scopes reduce scan time and avoid unrelated hosts. A nonempty explicit config
source and the subnet are both required, so a forgotten invocation cannot
infer a broader scope:

```sh
PECRON_HARDWARE_CONFIG=tests/hardware/devices.local.json \
PECRON_HARDWARE_SUBNET=192.168.1.0/24 \
  cargo test --offline --locked --features hardware-tests \
  --test lan_auto_discovery -- --ignored --nocapture
```

Without an explicit config source and `PECRON_HARDWARE_SUBNET`, the ignored test
fails before scanning. To skip it, omit `-- --ignored`; ordinary Cargo test
runs execute only injected scanner and exact-IP contracts and never send LAN
probes.
