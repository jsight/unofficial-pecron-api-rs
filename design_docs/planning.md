# Pecron Rust parity research and plan

## Implementation progress — 2026-11-27

- Closed GUR foundation task `gur-93e29c55.1` after the feature matrix,
  rustdoc, and unit suite passed. The crate now has typed cloud-facing models,
  redacted secret formatting, and optional BLE dependencies.
- Closed shared harness task `gur-93e29c55.21` after adding local mock HTTP
  and TCP peers, in-memory BLE/MQTT fakes, a fake clock, temporary config
  paths, and synthetic MQTT/TTLV fixtures. Fixture provenance and the
  no-credentials rule are recorded in `tests/fixtures/README.md`.
- Verified upstream auth output directly against the adjacent Python API
  tests: the fixed AES key vector for nonce `Xt9kMpQr2sWvYzAb` is
  `0D7673BAA78620C8`, and encrypted password output matches Python.
- Validation completed: `cargo check --no-default-features`,
  `cargo check --all-features`, `cargo doc --no-deps`, and
  `cargo test --all-features` (15 tests). The mock HTTP/TCP tests require
  loopback permission in this managed sandbox; no real Pecron device or cloud
  endpoint is contacted.
- Cloud authentication is implemented and closed in GUR as
  `gur-93e29c55.2`.
- Cloud authentication now covers US/EU/CN endpoints and MQTT WebSocket URLs,
  app headers, the upstream form login, redacted in-memory access/refresh
  tokens, and the US legacy-domain retry limited to codes 5015, 5031, and
  5420. Login errors use local generic messages so server-echoed form data
  cannot expose credentials. The mock-login tests verify the nonce, ciphertext,
  signature, headers, tokens, and retry boundaries against synthetic responses.
- Auth verification: `cargo test auth --all-features` passes (11 matching
  unit tests); cloud login uses only the local mock server in tests.
- The authenticated cloud read layer now lists devices and product catalog
  entries; fetches device attributes, raw info, binding info, and online
  status; and parses nested-string, nested-object, flat, list, and empty TSL
  payloads. Device models tolerate unknown and malformed optional fields,
  retain unknown properties, and normalize firmware and numeric TSL specs.
- Cloud model/read verification: `cargo test cloud::models`,
  `cargo check --no-default-features`, `cargo check --all-features`,
  `cargo doc --no-deps`, and `cargo test --all-features` pass (30 tests total).
- Cloud controls now implement arbitrary property writes, the AC/DC output and
  charge-speed shortcuts, typed command errors/results, and a TSL-aware helper
  that rejects read-only properties before network I/O. Writes require explicit
  calls and a complete product/device key pair; read/discovery routes remain
  GET-only. The low-level arbitrary write is documented as bypassing TSL
  writability checks so callers can choose the intended guard.
- Cloud control verification: `cargo test cloud::commands`,
  `cargo test cloud_api::tests`, `cargo test --all-features` (36 tests), both
  feature-matrix checks, and `cargo doc --no-deps` pass. All write contract
  tests use local synthetic HTTP responses.
- The shared TTLV codec now validates frame size, declared lengths and additive
  checksums; handles byte stuffing, concatenated frames, bool/number/bytes/
  struct fields, nested battery-pack arrays, numeric scaling, dynamic TSL IDs,
  and unknown IDs; and returns typed errors for malformed frames and fields.
  Synthetic golden fixtures cover status, boolean-write, and enum-write frames.
- Protocol verification: `cargo test protocol` passes (11 protocol tests),
  `cargo test --all-features` passes (44 unit + 3 harness tests), and the
  no-default/all-feature build checks and rustdoc pass. Fixtures remain
  explicitly synthetic pending sanitized device captures.
- Local Wi-Fi TCP transport is implemented in `src/transport/tcp.rs` and is
  tracked by GUR task `gur-93e29c55.6`. It validates and zeroizes the 16-byte
  Base64 auth key, redacts it in debug output, completes challenge/login,
  derives the session IV from the challenge string, and encrypts local payloads
  with AES-CBC/PKCS7. The packet reader resynchronizes on `AA AA`, handles
  byte stuffing and fragmented TCP frames, and bounds garbage/frame sizes.
  Status reads merge `0x0014` data, skip `0x0012` ACKs, preserve fields received
  before disconnect, and make one delayed retry after an empty response.
  Control writes happen only through explicit methods; the default method
  checks read-back when a datapoint-to-TSL mapping exists, and a separate
  method supports caller-requested verification opt-out for transient controls.
- The TCP tests map directly to upstream `pecron-monitor/tests/unit/`
  `test_local_transport_wire.py` (known handshake/hash/AES vectors, framing,
  challenge failures, packet collection), `test_control_readback.py` (matching,
  mismatch, missing field and opt-out), `test_run_local_retry.py`, and
  `test_status_once_local_retry.py` (bounded empty-response retry). The Rust
  fake device uses ephemeral loopback only; the gate does not issue hardware
  writes or contact Pecron cloud services. The upstream read-only
  `tests/hardware/test_e3800_readonly.py` remains an opt-in hardware reference.
- TCP verification: exact GUR command `cargo test transport::tcp` passes all
  11 transport tests. `cargo test --all-features` passes 55 unit and 3 harness
  tests; `cargo check --no-default-features`, `cargo check --all-features`,
  `cargo doc --no-deps`, strict Clippy (`cargo clippy --all-targets
  --all-features -- -D warnings`), and `cargo fmt --all -- --check` pass. Both
  GUR behavior and security gates passed, and task `.6` is closed.
- BLE support is implemented in `src/transport/ble.rs` under the optional
  `ble` feature and is tracked by GUR task `gur-93e29c55.7`. The protocol core
  is injectable through async `BleBackend`/`BleGattConnection` traits; the
  default implementation uses `btleplug`. Discovery filters `QUEC_BLE`,
  deduplicates advertisements, supports explicit addresses and advertised
  device-key suffixes, and rejects ambiguous selection. GATT service selection
  pairs writable and indicated/notified characteristics, preferring a shared
  characteristic/service and CCCD, while allowing explicit UUID overrides.
  The client requests MTU 256, enables indications, performs challenge/login,
  retries a missing challenge once, collects fragmented/concatenated indication
  bytes with a configured bound, merges encrypted and unencrypted TTLV status,
  retries one empty status response, and provides explicit control writes with
  default TSL-backed read-back plus an explicit transient-control opt-out.
- Upstream BLE tests mapped into Rust include
  `pecron-monitor/tests/unit/test_ble_transport.py::TestIndicationCodec`
  (concatenated frames, IV extraction, indication fragments), `TestBleScan`
  (prefix filter/dedup), `TestStatusRead` (retry, merge, unencrypted fallback,
  failure cleanup), `TestControlParity` (verification and opt-out), and
  `TestCleanupAndFailureState` (handshake failure cleanup). The upstream
  hardware test guide remains opt-in. Rust BLE tests use an in-memory fake GATT
  connection; no Bluetooth adapter or device is required for the gate.
- MTU platform note: the `btleplug` public API does not expose a portable
  requested or negotiated ATT MTU. Rust still requests 256 at the backend
  boundary and rejects a reported negotiated MTU below 80 bytes; the
  `btleplug` backend delegates negotiation and long writes to the host BLE
  stack. Actual adapter/OS compatibility, especially whether a 77-byte login
  write succeeds, must be confirmed with opt-in hardware validation.
- BLE focused verification: `cargo test --features ble transport::ble` passes
  13 tests, including login hash, fake MTU/indication setup, selection,
  fragmented packet parsing, retry, cleanup, encrypted/unencrypted status,
  read-back match/mismatch, and transient write opt-out. The full suite passes
  68 unit and 3 harness tests; all-feature/no-default checks, all-feature docs,
  strict Clippy, and rustfmt pass. Both BLE GUR gates passed and task `.7` is
  closed. Transport selection/fallback (`.11`) has its TCP/BLE prerequisites
  closed but still waits for REST fallback (`.9`) and normalized telemetry
  (`.10`).
- Cloud MQTT-over-WebSocket is implemented in `src/cloud/mqtt.rs` under the
  default `cloud-mqtt` feature and is tracked by GUR task
  `gur-93e29c55.8`. Login extracts the `uid` claim used in Pecron's
  `qu_{uid}_{unix_millis}` client ID. The session selects the region's WSS URL,
  sends the access token as the MQTT password over TLS, uses QoS 1, applies a
  configurable publish throttle, subscribes to each device's `bus_`, `ack_`,
  and `onl_` topics after every connection, and retries with bounded
  exponential backoff. It merges partial `bus_` `data.kv` maps per device,
  surfaces online/offline, acknowledgements, system notices, and malformed
  messages as typed events, and can publish binary TTLV packets on the device
  bus. An injected connection trait makes lifecycle tests deterministic. The
  session runner takes a caller-owned Tokio `watch` cancellation channel and
  creates no runtime or task itself.
- Rust MQTT tests map to upstream
  `pecron-monitor/tests/unit/test_monitor_mqtt.py` (region setup, client
  credentials, ordered subscriptions, invalid JSON, accumulated partial bus
  state, online/offline and ACK handling),
  `tests/unit/test_mqtt_recovery.py` (failed connection retry, reconnect and
  resubscribe), and `tests/contract/test_sensor_fields.py`. Synthetic
  `tests/fixtures/mqtt_payloads/e1500_synthetic.json` and
  `e300_synthetic.json` are decoded through the same MQTT boundary. The cloud
  packet writer follows `monitor_controls.py`'s `q/1/d/{cid}/bus` publication.
  `tests/unit/test_command_subscriptions.py` exercises the separate local
  Home Assistant broker bridge; that command discovery/subscription behavior
  belongs to task `.19`, while this task exposes ACKs and a controlled device-
  bus publisher. All tests use a fake connector and never contact Pecron's
  broker.
- MQTT focused verification: `cargo test mqtt` passes all 9 matching unit
  tests (plus the shared fixture harness test). `cargo test --all-features`
  passes 77 unit and 3 integration tests when loopback permission is available;
  `cargo check --no-default-features`, `cargo check --all-features`,
  `cargo doc --all-features --no-deps`, strict all-target Clippy, and rustfmt
  pass. The first sandboxed full-suite attempt was denied loopback binds by the
  sandbox; the same suite passed after allowing local-only fake HTTP/TCP
  sockets. No hardware or production service was used.
- GUR task `.8` and both MQTT gates (`gate-dcbd6d50` and
  `gate-40317fee`) are closed/passed. REST fallback and cloud rate-policy
  task `.9`, telemetry normalization `.10`, and transport selection `.11` are
  closed. Configuration/onboarding `.12` has also closed; `.13` baseline CLI
  is implemented and verified. Its blockers `.4` and `.12` are closed, and
  its downstream edges still point from `.13` to `.24` and `.22`.
- Cloud REST fallback and quota policy are implemented in
  `src/cloud/fallback.rs`, with REST calls in `src/cloud_api.rs` and JWT
  expiry handling in `src/cloud_auth.rs`. The public policy enforces a 63s
  hard minimum for cloud polling, recommends 70s (about 1,234 polls/day),
  estimates daily request counts, permits shorter nonzero intervals for
  local-only operation, decides when MQTT is missing/stale or REST-only mode
  requires a REST read, and supplies bounded retry and 300s recovery cooldown
  policies. REST retries are limited to transient idempotent reads; HTTP 429
  and Pecron quota code 4026 are typed and never retried. `Retry-After` is
  retained for HTTP 429. JWT `exp` supports the upstream strict five-minute
  renewal boundary; the library keeps no login password and callers re-login
  explicitly.
- The `.9` Rust cases map to `pecron-monitor/tests/unit/test_poll_interval_floor.py`
  (floor/default/local exception), `test_monitor_auth.py` (renewal boundary),
  `test_monitor_run.py` (renewal ordering reference), `test_offline_retry.py`
  (cooldown/recovery reference), `test_request_status.py` (MQTT/REST-only
  selection), `test_monitor_data.py` (REST normalization),
  `pecron-monitor/cloud_api.py`, `monitor_cloud.py`, `monitor_polling.py`, and
  `jsight/unofficial-pecron-api/tests/test_client.py`. Task `.11` connects
  these primitives to the transport coordinator and built-in source adapters.
  All HTTP tests use local synthetic servers and fake elapsed time.
- REST fallback verification: the exact GUR gate command
  `cargo test cloud::fallback` passes 10 tests covering stale/missing MQTT
  decisions, REST-only selection, fresh REST properties after a transient
  failure, retry exhaustion/backoff, both cloud rate-limit shapes, typed
  online state, quota estimates, and recovery cooldown. The separate
  `gate-3561813f` verifies token-expiry behavior, while `gate-baa64ce5`
  checks the binding and online REST routes. The
  complete all-feature suite passes 88 unit tests and 3 shared harness tests;
  no-default/all-feature checks, all-feature rustdoc, strict Clippy, and
  rustfmt pass. The first sandbox-only run could not bind loopback sockets;
  the same local-only mock tests passed with loopback enabled. No device or
  Pecron cloud service was contacted.
- GUR task `.9` closed after all three gates passed: `gate-92e060cc` for
  fallback and poll policy, `gate-baa64ce5` for binding/online REST routes,
  and `gate-3561813f` for token renewal. The graph still has 71 correctly
  directed prerequisite edges and no cycles; two additional linked gates
  bring coverage to 38 child-task gates plus the parent gate.
- Cross-transport normalization is implemented and closed in GUR task `.10`
  in `src/telemetry.rs`
  as public `DeviceTelemetry`. `from_kv` consumes the same map shape returned
  by MQTT, Wi-Fi TTLV, and BLE TTLV; `from_api`/`from_raw_properties` handle
  REST TSL; and `CloudClient::get_device_telemetry` bridges REST directly to
  the shared type. The ordered sensor path table mirrors
  `pecron-monitor/constants.py::SENSOR_FIELDS`, including nested E1500 versus
  flat E300/E3800 fields and AC/DC ports. It preserves source JSON, filters
  voltage placeholders, handles total-power component fallback, distinguishes
  settings-only maps, infers activity over stale `Shut Down`, decodes status
  enums, and exposes model-specific values and TSL-code gating.
- Telemetry tests map to `tests/contract/test_sensor_fields.py` and unit
  `test_device_status_inference.py`, `test_telemetry_field_detection.py`,
  `test_total_power_fallback.py`, `test_voltage_filter.py`, and
  `test_tsl_gating.py`. The focused `cargo test telemetry` passes 14 matching
  tests, including synthetic REST, MQTT-shaped, TCP/BLE TTLV, unknown-field,
  and cross-model cases. Task `.10`'s telemetry contract gate passed.
- Transport selection and source adaptation are implemented in
  `src/transport/selection.rs`. `TransportCoordinator` supports automatic
  BLE → Wi-Fi → cached MQTT → rate-limited REST fallback and explicit cloud,
  REST-only, local-only, Wi-Fi-only, BLE-only, and MQTT-only modes. Built-in
  sources reconnect TCP/BLE clients, adapt REST reads, and cache accumulated
  MQTT events. Higher-priority values win conflicts; lower-priority transports
  fill holes; settings-only or stale MQTT data does not suppress REST; partial
  updates do not erase last-known-good telemetry; and old cache is labeled
  stale. Polling is serialized to keep shared client sessions and REST request
  quota accounting consistent.
- The upstream monitor's Wi-Fi values in
  [`constants.py::LOCAL_READ_TIMEOUT_OVERRIDES`](https://github.com/attractify-logan/pecron-monitor/blob/main/constants.py)
  are inter-packet gaps: 3s generally and 5s for E3600, E3600LFP, E3800, and
  E3800LFP. `WifiTcpStatusSource::for_model` configures the correct gap while
  the adapter bounds the complete response using packet-count and empty-read
  retry limits. The upstream
  [`monitor_polling.py`](https://github.com/attractify-logan/pecron-monitor/blob/main/monitor_polling.py)
  retries those four local-only devices for `min(45s, poll interval)` with
  10s spacing, and skips that retry window when MQTT is enabled. Rust follows
  those limits to avoid delayed cloud fallback and repeated cloud requests.
- The selection gate covers behavior referenced by
  `tests/unit/test_run_local_retry.py`,
  `test_status_once_local_retry.py`, `test_ghost_suppression.py`,
  `test_status_output.py`, `test_request_status.py`,
  `test_poll_interval_floor.py`, and `test_monitor_mqtt.py`. The exact command
  `cargo test transport::selection` passes 17 deterministic tests for source
  order, mode restrictions, reconnect-failure fallback, MQTT freshness,
  settings-only suppression, quota cadence, model packet timing, retry
  stopping, and stale/partial cache behavior. The all-feature suite passes 118
  unit tests and 3 harness tests; no-default/all-feature checks, rustdoc, strict
  Clippy, and rustfmt pass. Loopback is used only by local fake HTTP/TCP peers;
  no device or production cloud endpoint is contacted.

- Secure config and setup primitives are implemented in `src/config.rs` and
  tracked by GUR task `.12`. `AppConfig` reads/writes the upstream YAML shape:
  `na/eu/cn` regions, per-device keys/LAN/BLE/TSL cache, nested Telegram/ntfy/
  webhook settings, `homeassistant` MQTT options, rule state/conditions/actions,
  and `restore_outputs_after_shutdown`. Validation checks device identity and
  key format, paired account credentials, alert settings, polling bounds, and
  the 63-second REST floor while permitting faster local-only and MQTT-cache-
  only polling. `ConfigStore` sanitizes parse errors, rejects symlinks, writes
  via same-directory temporary files and uses mode `0600` on Unix; loading
  also tightens an existing permissive file. `SecretString` protects account,
  broker, notification, and device auth keys in debug output.
- Setup can retrieve the existing device key through upstream's read-only
  `POST /v2/binding/enduserapi/getAuthKey` form endpoint. The separate
  `regenerateAuthKey` call may invalidate other clients and is only used by
  `get_device_auth_key_with_optional_regeneration` when its caller explicitly
  opts in. LAN discovery scans a caller-selected `/24` or smaller IPv4 range
  for TCP/6607 candidates with concurrency and per-connect limits, then
  matches them by encrypted auth handshake only. Injectable scanner and
  authenticator traits keep tests hardware-free. BLE advertisements are
  matched by the upstream device-key suffix helper; ambiguous matches fail
  safely. `select_devices_from_account` accepts only keys in the account's
  bound-device list and preserves local keys, addresses, TSL cache and controls
  when the selected device remains the same. `prepare_config_device` fetches
  product TSL and optionally its auth key through the `CloudClient`; key
  regeneration still requires the explicit opt-in. No discovery path reads
  status or sends controls.
- `.12` follows `pecron-monitor/setup_wizard.py` (YAML fields,
  `_secure_config_permissions`, device selection, TSL/auth-key acquisition,
  BLE matching), `lan_scan.py::discover_devices`,
  `tests/unit/test_setup_security.py`, `tests/hardware/validate_config.py`,
  `tests/hardware/test_auto_discovery.py`, and the TCP/BLE wire tests. Source
  references: [upstream setup wizard](https://github.com/attractify-logan/pecron-monitor/blob/main/setup_wizard.py),
  [LAN scanner](https://github.com/attractify-logan/pecron-monitor/blob/main/lan_scan.py),
  and [cloud auth-key helper](https://github.com/attractify-logan/pecron-monitor/blob/main/cloud_api.py).
  `cargo test config` passes 20 matching unit tests and one harness test;
  `cargo test cloud_api::tests::auth_key` passes two local mock HTTP tests for
  the form route, Base64 key validation, redaction, and explicit rotation
  boundary. Full all-feature testing passes 131 unit and 3 harness tests;
  no-default/all-feature checks, rustdoc, strict Clippy and rustfmt pass. Both
  `.12` gates (`gate-ae10b0a9`, `gate-f2be2bcf`) passed. Hardware-only upstream
  validation remains opt-in.

- The baseline API CLI is implemented in `src/cli.rs` with the `pecron` binary
  in `src/bin/pecron.rs`, behind the optional `cli` feature (enabled by
  default). It provides `devices`, `status`, `set`, `tsl`, and `raw` commands,
  shared region/account/device flags, verbosity/version/help, stable JSON
  output, case-insensitive device filters, scalar JSON property values, and
  credentials from `PECRON_*` variables, explicit flags, or a no-echo prompt.
  Library-only consumers can use `--no-default-features --lib`. Password
  wrappers redact Debug output and zeroize their owned buffers; JSON status
  field names follow the Python CLI. `set` requires an explicit action and an
  explicit `--device` selecting exactly one bound device. AC/DC/charge-speed
  shortcuts use typed client methods; arbitrary properties must exist in the
  product TSL and be writable before a cloud write is issued. Read commands
  remain read-only.
- CLI coverage maps to
  [`unofficial-pecron-api` CLI](https://github.com/jsight/unofficial-pecron-api/blob/main/src/unofficial_pecron_api/cli.py),
  its README and `tests/test_client.py` request contracts, plus
  `pecron-monitor/tests/unit/test_cli_device_selection.py` and
  `test_status_output.py`. The focused `cargo test --offline cli::baseline`
  passes all 8 parser/schema/selection/redaction tests. A smoke invocation of
  `cargo run --offline -- --version` prints `pecron 0.1.0`. The full
  `cargo test --offline --all-features` suite passes 140 unit and 3 harness
  tests when loopback is allowed; its fake HTTP/TCP peers are local-only. The
  sandbox denied loopback binds on the initial attempt, and the same command
  passed with loopback permission. No Pecron service or device was contacted.
  No-default library and all-target/all-feature checks, rustdoc, strict Clippy,
  and rustfmt pass. CLI gates `gate-2b22be35` and `gate-26ec52be` passed; GUR
  task `.13` is closed.

- Continuous monitoring and status presentation are implemented in
  `src/monitor.rs`. A `MonitorDevice` binds one account device to its
  model-aware `TransportCoordinator`; the monitor polls devices concurrently
  but returns results in configured order. `MonitorPolicy` enforces the
  63-second cloud REST floor, defaults to the upstream 70-second interval and
  45-second/10-second one-shot collection/retry window, and permits faster
  local-only or MQTT-cache-only schedules. `status_once()` retries missing or
  settings-only telemetry and returns as soon as operating telemetry arrives.
  Continuous `run()` emits an immediate cycle, honors a watch-channel shutdown
  between bounded source operations, and delays one interval after a cycle
  overrun so a slow poll cannot cause a catch-up burst. Reconnection and local
  multi-packet retries remain in the existing source coordinator.
- Each `MonitorSnapshot` has stable pretty JSON and an operator view with
  source labels, telemetry/partial/stale/offline quality, observation age,
  normalized plus raw fields, capacity, reported and estimated charge/discharge
  times, per-channel AC/DC power, switch/UPS states, and attached-pack values.
  Model capacity and status/pack labels follow upstream `constants.py`; display
  time values follow `monitor_status.py`'s minute formatting. A short local
  discharge estimate above 50% battery is marked unreliable like upstream.
  Monitor APIs never log in or send controls, and the caller owns Tokio.
- Monitor test mappings: `monitor.py::_process_data` and `constants.py` provide
  power fallback, model capacities and enum labels;
  `monitor_polling.py::_has_telemetry_fields`, `_request_status`, and
  `_request_status_with_local_retries` provide the partial-data and local retry
  contracts; `monitor_status.py::status_once` and status rendering provide
  collection timing and output. Rust `monitor::tests` cover quota floor/local
  override, one-shot retry/early completion/time bounds, multi-device order,
  continuous cadence/reconnect/shutdown, source and quality labels, stable
  JSON, channel/pack formatting, capacity estimates and local unreliable
  remaining time. The upstream references are
  `tests/unit/test_status_output.py`, `test_status_once_local_retry.py`,
  `test_monitor_run.py`, and `test_poll_interval_floor.py`. The upstream
  `test_state_class.py` is Home Assistant discovery state-class coverage and
  remains under task `.19`, not monitor rendering.
- The exact `cargo test monitor` gate passes 15 monitor tests; all-feature
  testing passes 155 unit and 3 shared harness tests with loopback enabled only
  for existing local fake HTTP/TCP peers. No-default library/all-target checks,
  all-feature rustdoc, strict Clippy, and rustfmt pass. GUR monitor gates
  `gate-d788a3f2` and `gate-25410e9e` are verified; task `.14` is closed.
- Read-only diagnostics, capability discovery, and safe raw inspection are
  implemented in `src/diagnostics.rs` and exported as library APIs. A
  fakeable `CloudDiagnosticApi` checks account binding, product catalog and
  TSL; summaries distinguish authentication failure, unreachable endpoints,
  rate limiting, empty TSL, and checks not run without retaining service error
  text. TSL is cached by case-insensitive product key; the sorted control
  catalog reports access, type, enum, integer range, unit, and writable counts.
  Monitor snapshots contribute selected source, observation age, quality, and
  per-source attempt/timeout/failure outcomes. Raw views preserve unknown
  fields while redacting credential-shaped keys recursively, including JSON
  embedded in strings; the baseline CLI `raw` command now uses the same
  scrubber. These library APIs remain read-only; full interactive diagnostics
  and controls commands remain with task `.24`.
- Diagnostics tests map to `pecron_monitor.py --diagnose/--controls/--raw`,
  `monitor_polling.py::_request_status`, `monitor_status.py`,
  `constants.py::SENSOR_FIELDS`, API CLI `tsl/raw`,
  `tests/test_client.py::TestGetProductTsl`, and
  `pecron-monitor/tests/unit/test_setup_security.py`. The fake API tests cover
  exact/mismatched binding, cloud auth/transport/rate-limit failures, product
  catalog casing, empty/failed TSL, capability ordering, source health and
  age, offline guidance, local-only reports, invalid config, unknown-field
  retention, and nested/embedded-JSON redaction. Exact `cargo test diagnostics`
  passes 9 tests; baseline CLI tests pass 9. Full all-feature tests pass 165
  unit plus 3 harness tests. No-default/all-feature checks, all-feature
  rustdoc, strict Clippy, and rustfmt pass. The full suite uses local fake
  peers only; it makes no Pecron requests. GUR gate `gate-2942eda2` passed and
  task `.15` is closed.
- Generic explicit controls, typed TSL validation, routing and bounded probing
  are implemented in `src/controls.rs`, exported from the library, and
  documented in README. Boolean writes use BLE → Wi-Fi → MQTT → REST priority;
  cloud REST supports TSL scalar writes. TSL writable/type/enum/range/step
  validation occurs before routing. Fallback is permitted only when the
  selected backend confirms no write was sent; ambiguous or post-send failures
  do not trigger duplicate commands. Local routes return read-back verification
  and cloud acknowledgements are labeled accepted-only. Probe candidates,
  delays and I/O timeouts are bounded; a readable original value is restored
  and read-back checked after mismatch, failure, bounds or cooperative
  cancellation. Dropping the future/process cannot guarantee asynchronous
  cleanup, which is documented. Default datapoint mappings follow upstream
  `constants.py::DEFAULT_CONTROLS`; unknown mappings require caller overrides.
- Control tests map to the actual upstream
  `tests/unit/test_monitor_controls.py`, `test_control_readback.py`,
  `test_monitor_probe.py`, `test_tsl_gating.py`, `test_restore_boundaries.py`,
  `test_restore_outputs.py`, and cloud API `tests/test_client.py` write tests.
  The previously cited `test_cli_device_selection.py` does not exist in the
  checked-out monitor source; this was corrected in the task description and
  the Rust baseline CLI/device identity tests are used for selection coverage.
  Exact focused `cargo test controls` (10 matches) and `cargo test control` (16
  matches) passed. The full all-feature suite passed 174 unit and 3 fake-peer
  integration tests; strict Clippy, no-default/all-feature builds, rustdoc,
  and rustfmt passed. All tests use fakes/local loopback peers, not hardware or
  Pecron production endpoints. GUR gates `gate-f13ed26f` and
  `gate-64155ec3` passed and task `.16` is closed.
- Home Assistant MQTT discovery/state is implemented in
  `src/home_assistant.rs` and exported through the embedding library. The bridge
  uses an injected publisher and does not own an MQTT client, runtime or broker
  credentials. It publishes stable device/entity metadata, categories, units,
  state classes, supported TSL-gated switches/selects, retained state and honest
  availability; reconnect replays discovery and cached state. Device-key-scoped
  retained cleanup and removal avoid unrelated HA topics. Commands are parsed
  against the exact discovered writable TSL property and returned for explicit
  execution through the shared `ControlRouter`.
- Upstream discovery parity is compared against the checked-in
  `tests/fixtures/ha_discovery/catalog.json`, covering all-capability/minimal
  catalog payloads, exact stale retained topics, control topic sets, and
  upstream metadata. State parity is compared against
  `tests/fixtures/ha_discovery/state_full.json` for comprehensive and partial
  state output, including numeric/string conversion, zeros, SOC, ports,
  disconnected packs and enum labels. The contract tests are
  `tests/ha_discovery_contract.rs` and `tests/ha_state_contract.rs`.
- These fixtures are derived from upstream
  `tests/unit/test_ha_discovery_catalog.py`,
  `test_ha_discovery_republish.py`, and `test_ha_state_output.py`. Additional
  behavior maps to `test_entity_categories.py`, `test_state_class.py`,
  `test_ghost_suppression.py`, `test_ha_command_dispatch.py`,
  `test_command_subscriptions.py`, `test_tsl_gating.py`,
  `tests/contract/test_sensor_fields.py`, and `test_ha_connection.py`. Python
  Paho connection ownership is intentionally delegated to the embedding/add-on
  service (`.27`); this bridge exposes `on_connected`, `mark_offline`, command
  topic enumeration and command parsing. Persistent opt-in energy counters
  from `test_ha_energy_sensors.py` remain in dependent task `.20`; `.19` covers
  their discovery cleanup boundary only.
- Home Assistant verification passed: focused catalog (2), state (2), and
  bridge unit (14) tests; complete `cargo test --all-features` passed 188 unit,
  2 discovery contract, 2 state contract and 3 shared harness tests. Strict
  all-target/all-feature Clippy, formatting, no-default-feature check and
  all-feature rustdoc also passed. The full fake HTTP/TCP suite needed local
  loopback permission; no live device or cloud service was contacted. GUR task
  `.19` and gates `gate-fa06c289`, `gate-454ea416`, and `gate-763576af` are
  closed/passed. The legacy functional gate command `cargo test
  home_assistant::discovery` matches no Rust test name; its pass record cites
  the three actual focused Rust test targets and a corrected explicit gate was
  added.

- Persistent Home Assistant energy counters are now implemented in
  `src/energy.rs` and wired through `config.rs` and `home_assistant.rs`. Energy
  remains opt-in; PPS devices expose AC input, AC output and DC output kWh
  sensors with Energy Dashboard metadata. A monotonic fake-clock-capable
  trapezoidal integrator uses the upstream 1800-second default gap, preserves
  partial channel samples, breaks continuity on explicit invalid readings,
  persists totals atomically without integrating process downtime, and uses
  `PECRON_ENERGY_STATE_PATH` before the configured/default state path. Unix
  state files are restricted to mode 0600. Invalid/unknown persisted values are
  filtered, and failed saves remain dirty for retry.
- Energy parity maps to upstream
  `tests/unit/test_ha_energy_sensors.py` discovery opt-in, non-PPS exclusion,
  three-channel integration, restart, unavailable values, E3600 20-minute
  cadence, out-of-order/long gaps, and per-device isolation tests;
  `tests/unit/test_ha_state_output.py::test_enabled_energy_integrator_receives_only_observed_power_sources`;
  `tests/unit/test_ha_connection.py` constructor-default/energy-opt-in tests;
  and `energy_state.py` path, validation, integration and persistence behavior.
  Rust coverage is in `src/energy.rs`, the HA/config unit tests, and
  `tests/energy_contract.rs`.
- Energy verification passed the corrected focused gate: 13 energy/config/HA
  unit matches, all 3 energy bridge contracts, and 16 Home Assistant bridge
  tests. The full all-feature suite passed 201 unit, 3 energy contract, 2
  discovery, 2 state and 3 harness tests plus doc tests. Strict Clippy,
  rustfmt, no-default-feature check and all-feature rustdoc passed. The fake
  HTTP/TCP suite used ephemeral loopback access; no hardware or Pecron
  production endpoint was contacted. GUR task `.20` is closed and gates
  `gate-07c24495`, `gate-3f374c1a` and `gate-f8fd6f15` passed. The original
  command `cargo test home_assistant::energy` matched no tests; the corrected
  linked gate ran the actual upstream-derived suites.
- The embeddable API is now explicit and documented. `CloudClient` accepts a
  host-configured HTTP client; an injected base URL accepts HTTPS or loopback
  HTTP only and rejects userinfo/query/fragment. `CloudCredentialSource` and
  short-lived `CloudCredentials` keep credential storage with the host, redact
  email/password debug output, and zeroize passwords on drop. `Monitor` now
  provides `run_to_channel` for bounded state delivery without spawning its
  own task; the host owns the runtime, task, receiver and watch cancellation.
  The common prelude and async-trait re-export support external adapter
  implementations. Energy uses the injectable `EnergyClock`; transport
  observations and token-refresh decisions also accept explicit time inputs,
  while monitor scheduling follows the host Tokio time driver.
- Added `examples/embedding.rs` and `docs/library-api.md` with a no-default-
  features integration, source/credential/HTTP/runtime ownership, cancellation,
  redirect-policy responsibility and a pre-1.0 compatibility policy. Rust
  contracts in `tests/library_embed_contract.rs` cover injected login through
  a local mock, credential redaction, endpoint restrictions, and monitor
  stream/cancellation through a fake status source. They map back to
  `unofficial-pecron-api/tests/test_models.py`, `test_client.py`, and
  `pecron-monitor/tests/contract/test_sensor_fields.py`, plus monitor and HA
  lifecycle references.
- Library verification passed the no-default embedder suite (4), no-default
  example build, all-feature doctests, full suite (201 unit, 14 integration,
  and doc tests), strict Clippy, rustfmt, no-default-feature check, and
  all-feature rustdoc. The local login test uses only an ephemeral loopback
  mock. GUR task `.26` is closed; gates `gate-dc404403`, `gate-d6f8ee9b`, and
  `gate-e2d188c9` passed. The original doctest gate executes successfully but
  there are currently no Rust doctest blocks; the corrected contract gate adds
  actual injected-client, stream, cancellation, and no-default example checks.
- GUR task `.18` is closed with upstream-mapped rule evaluation and opt-in
  output restoration in `src/rules.rs`, `src/output_state.rs`, and
  `src/restore.rs`. Rules preserve compound AND semantics, named and legacy
  state gates, initial-state migration, cooldown equality, strict schedules,
  cross-model voltage/power fallback, fixed action order, target/device
  capability checks, and the invalid telemetry guard. State uses
  `PECRON_RULE_STATE_PATH` > nested config > legacy `rule_state_path` > the
  upstream home path. External commands use argv without implicit shell
  expansion; they require an explicitly installed executor and are bounded by
  input/output limits and a kill-on-timeout worker.
- Restore snapshots are private atomic JSON at `PECRON_STATE_PATH`, configured
  path, or the upstream home path. Offline snapshots are opt-in and require the
  low-SoC or low-voltage threshold. Online recovery checks snapshot age and
  minimum offline time, restores only mismatched captured AC/DC values through
  `ControlRouter`, verifies observed state, isolates AC/DC failures, clears on
  success/timeout, and preserves the snapshot on cancellation. The library
  starts no restore worker; callers own event wiring, task and shutdown.
- Rule tests map to upstream
  `test_rules_voltage.py`, `test_rules_multivar.py`,
  `test_rules_engine_state.py`, `test_rules_compound.py`, and
  `test_rules_boundaries.py`; restore tests map to `test_restore_outputs.py`
  and `test_restore_boundaries.py`. Rust has 16 focused rule contracts and 8
  output-restore contracts in `tests/rules_contract.rs` and
  `tests/output_restore_contract.rs`. The legacy `cargo test rules` gate only
  selects three library tests and four rule contracts, so corrected gate
  `gate-53c9aea1` runs both dedicated targets.
- `.18` verification: full `cargo test --offline --all-features` passed with
  201 unit and 38 integration tests plus doctests; strict all-target/all-feature
  Clippy, no-default-feature check, all-feature rustdoc and rustfmt passed.
  The first sandboxed run denied local mock TCP/HTTP binds; the successful
  rerun permitted ephemeral loopback mocks only and contacted no device or
  production endpoint. Corrected behavioral, documentation and security gates
  `gate-53c9aea1`, `gate-9c09fc6e` and `gate-105dd624` passed, as did legacy
  `gate-5af94666`. Dependencies were rechecked as `.14` and `.16` → `.18` →
  `.22`.

- Alert delivery work for GUR task `.17` is complete in `src/alerts.rs`.
  `AlertManager` accepts host-provided battery samples and epoch timestamps,
  keeps per-device cooldown/recovery state in memory, and starts no monitor or
  worker. The implementation preserves upstream's 20% threshold and 30-minute
  cooldown defaults, fires at the threshold, uses the strict elapsed-greater-
  than boundary, and records cooldown before delivery. It composes the exact
  Telegram form, ntfy title/body, webhook JSON and warning text; destinations
  are attempted independently and return sanitized failures. The configured
  Reqwest sender has a 10-second timeout and disables redirects. URL validation
  rejects unsupported schemes, userinfo and fragments without echoing the
  configured URL. Local HTTP remains allowed for LAN notification services.
- The focused upstream inventory is
  `pecron-monitor/tests/unit/test_monitor_alerts.py`: `test_low_battery_fires_at_and_below_threshold`,
  `test_invalid_negative_and_above_threshold_values_do_not_alert`,
  `test_cooldown_requires_elapsed_time_strictly_greater_than_boundary`,
  `test_cooldown_isolated_per_device_in_shared_last_alert_map`,
  `test_device_name_lookup_and_fallback`,
  `test_alert_message_and_destination_requests`,
  `test_each_destination_failure_is_logged_and_does_not_block_others`, and
  `test_failed_delivery_still_starts_cooldown_and_suppresses_repeat`. Rust
  ports these behaviors in `tests/alerts_contract.rs` and internal request
  construction cases in `src/alerts.rs`. The previous GUR gate command
  `cargo test alerts` selects only a subset of those cases; `gate-08f28c72`
  explicitly runs the dedicated contracts, request tests, doctests and rustdoc.
- Recovery notices are an extension requested by the parity brief; the Python
  reference only sends low-battery warnings. Rust emits one recovery message
  when a device previously observed at/below threshold next rises above it.
  That episode state is currently process-local and documented in
  `docs/alerts.md`. A fake sender verifies isolation for each of the three
  channels and cooldown after failures; an ephemeral loopback HTTP test
  verifies concrete webhook JSON and non-2xx handling. This test needs local
  socket permission in the sandbox and does not connect to Pecron.
- Alert verification passed: all 11 `tests/alerts_contract.rs` cases, both
  request-construction unit tests, all-feature doctests/rustdoc, strict
  all-target/all-feature Clippy, `cargo check --offline
  --no-default-features`, rustfmt, and the full all-feature suite (203 unit,
  49 integration, and doctests). The corrected test gate is
  `gate-08f28c72`; secret/destination review passed `gate-f0476539`. The
  legacy `cargo test alerts` gate also passed, but it runs only two alert unit
  cases and the existing alert-config YAML case, not `alerts_contract.rs`.
  The three linked gates for `.17` are now passed, and dependency direction
  remains `.12`, `.14` → `.17` → `.22`.

- The full operator CLI for task `.24` is implemented in `src/cli.rs`.
  Commands include config/setup, devices/status/watch/monitor, diagnostics,
  cached or cloud TSL/control catalogs, raw data, explicit AC/DC and generic
  TSL writes, bounded probe/restore, and Bash/Zsh/Fish completion. Monitoring
  uses the library's BLE/Wi-Fi/MQTT/REST coordinator; setup only selects
  account-bound devices and fetches the existing auth key without rotation.
  Interactive writes show the exact target/value and require typing `yes`;
  scripts must pass `--yes`. Config and diagnostic output redact cloud,
  account, local-key and alert secrets.
- CLI behavior is documented in `docs/cli.md` and the README. The integration
  target `tests/cli_operator_contract.rs` covers help/completion, non-TTY
  prompt and write behavior, secure config display/validation, offline use of
  cached local TSL, control discovery, diagnostics redaction, and ambiguous
  target rejection. Parser and output contracts remain in `src/cli.rs`;
  monitor cadence, source selection, status formatting, control routing and
  probe restoration are exercised by their library/contract tests.
- The upstream sources checked for the CLI are `pecron-monitor/README.md`
  Usage/Configuration/Offline Mode/Troubleshooting, `pecron_monitor.py`,
  `setup_wizard.py`, `monitor_status.py`, `monitor_controls.py`, and the actual
  `tests/unit/test_status_output.py`, `test_status_once_local_retry.py`,
  `test_setup_security.py`, `test_monitor_controls.py`,
  `test_control_readback.py`, and `test_run_local_retry.py`. The earlier
  planned `tests/unit/test_cli_device_selection.py` does not exist in that
  checkout and is explicitly excluded. Baseline cloud CLI behavior is mapped
  to `unofficial-pecron-api/README.md` and `src/unofficial_pecron_api/cli.py`.
  The corrected executable CLI gate is `gate-b186061f`; the historical
  `cargo test cli` gate is only a unit-filter smoke and is not treated as the
  integration coverage. Final CLI verification passed 204 unit and 54
  integration tests, doctests, all-feature rustdoc, no-default build, and
  strict all-target/all-feature Clippy. Interactive review used a disposable
  config with no transport; confirmation was checked without contacting a
  device or Pecron cloud endpoint.

### Home Assistant app `.27` — 2026-11-28

- Added a Home Assistant app package at the repository root: Supervisor
  metadata/schema in `config.yaml`, English labels in `translations/en.yaml`,
  app-facing instructions in `DOCS.md`, the pinned Alpine multi-architecture
  `Dockerfile`, and an S6 service launcher under `rootfs/`. The Docker build
  uses an explicit Cargo/source allowlist and the final image copies only the
  compiled service and launcher. No image registry or local credentials are
  included.
- The optional `ha-addon` Cargo feature builds `pecron-addon` and exports the
  reusable `AddonOptions` and `AddonHealth` contracts. `src/addon.rs` validates
  Supervisor JSON against supported options, redacts malformed-input details,
  translates optional TSL/control JSON text, writes an owner-only config under
  `/data`, and writes a private health snapshot. Raw options bytes are
  zeroized after parsing. Local-only mode can use a supplied TSL cache for
  discovery and guarded commands without making a cloud request.
- `src/bin/pecron-addon.rs` composes account-bound cloud REST/MQTT with
  configured Wi-Fi TCP and BLE sources, the existing Home Assistant discovery,
  state, energy, and command bridge, the alert manager, and health reporting.
  MQTT supports certificate-verified TLS; with TLS enabled it defaults to port
  8883, otherwise to local plaintext port 1883. Reconnects replay discovery
  and subscriptions; shutdown marks entities offline and sends MQTT DISCONNECT
  through the event loop. Error messages and health output contain only
  sanitized status classes/counts.
- The app requests host networking for explicit local station connections and
  read-only host D-Bus access for BlueZ. It requests no privileged mode,
  full-access mode, USB access, or additional capabilities.
  `docs/home-assistant-addon.md` and `DOCS.md` explain broker addressing, credentials,
  TLS, LAN/BLE requirements, local-only TSL cache, and persistent `/data`.
- The behavior map follows the upstream `pecron-monitor` README Docker,
  systemd, and HA sections; `Dockerfile`, `docker-compose.yml`,
  `monitor_cloud.py`, `monitor_polling.py`, `ha_bridge.py`, `ha_discovery.py`,
  and `ha_state.py`. Contracts refer directly to
  `tests/unit/test_ha_connection.py`, `test_ha_discovery_republish.py`,
  `test_ha_state_output.py`, `test_entity_categories.py`,
  `test_ha_command_dispatch.py`, `test_command_subscriptions.py`,
  `test_ha_energy_sensors.py`, `test_setup_security.py`, and
  `tests/contract/test_sensor_fields.py`. There is no upstream Supervisor app;
  these are service behavior references rather than copied packaging.
- New tests in `tests/addon_contract.rs` validate manifest options through the
  Rust parser, translation YAML, local TSL/control parsing, secret redaction,
  `/data` permissions, health freshness, and build-context exclusions. Binary
  tests use a loopback fake MQTT broker to force a disconnect, verify discovery
  replay, command subscriptions and forwarding, then confirm graceful MQTT
  DISCONNECT. The exact add-on gates `gate-37692480` and `gate-3c03878d` passed;
  security review `gate-ad496647` and the legacy smoke `gate-a97868f2` passed.
- Final verification passed: `cargo test --offline --all-features` (207
  library unit tests, 2 add-on binary tests, 59 integration tests; 268 total),
  strict all-target/all-feature Clippy, rustfmt, no-default and `ha-addon`
  feature checks, all-feature rustdoc, and
  `scripts/check-addon-build-context.sh`, which compiles the release binary
  from a temporary context containing only the Docker builder's copied files.
  The Docker daemon socket is inaccessible and Podman cannot initialize its
  runtime directory, so a full OCI image build/layer inspection could not run.
  No HAOS deployment or physical BLE/Wi-Fi validation was attempted.

### Optional live terminal UI `.25` — 2026-11-28

- Added a read-only Ratatui dashboard behind the optional Cargo `tui` feature.
  `pecron tui` uses the existing multi-device monitor, supports an invocation
  refresh override, and shows device navigation, low-battery/connection labels,
  compact and detailed telemetry, source diagnostics, raw data, alert notices,
  and a keyboard guide. The display adapts between wide card and compact layouts
  and labels status in text as well as color. `p` pauses/resumes actual scheduled
  polling; `r` requests an immediate source poll, which reuses configured
  coordinators and their reconnect/fallback logic. The dashboard has no write
  controls; writes remain in the explicit CLI `set` path.
- TUI dependencies are optional and imply the CLI only when that feature is
  selected. Library-only/no-default builds do not include Ratatui/Crossterm.
  Ratatui 0.29 and Crossterm 0.28 were selected and resolved under the crate's
  Rust 1.85 MSRV; upstream documents Ratatui 0.30.2 as requiring Rust 1.88, so
  that newer line is not used here.
- `src/tui.rs` keeps deterministic view state with an injectable Unix clock,
  renders through Ratatui `TestBackend` at 104×28 and 52×19, and covers
  multi-device navigation, views/help, low-battery/stale/offline states,
  source/freshness text, pause/resume and poll-now actions. A synthetic monitor
  stream contract proves pause stops scheduled cycles, poll-now works while
  paused, resume starts a fresh cycle, and shutdown joins. The feature-gated
  CLI contract checks `tui --help` and its refresh override. The exact feature
  gate is `gate-5c6627df`; the separate monitor-control gate is
  `gate-10c6f961`. The older `gate-48e6679e` command (`cargo test tui`) does not
  enable the optional feature; it is retained for history and superseded by the
  corrected executable gate.
- The upstream mapping follows `pecron-monitor/README.md` status/usage output,
  `monitor_status.py`, `monitor_polling.py`, and `monitor_alerts.py`; focused
  references are `tests/unit/test_status_output.py`, `test_state_class.py`,
  `test_device_status_inference.py`, `test_telemetry_field_detection.py`,
  `test_total_power_fallback.py`, `test_voltage_filter.py`,
  `test_ghost_suppression.py`, and `test_rules_voltage.py`.
- Usage and feature selection are documented in `README.md`, `docs/cli.md`,
  and `docs/library-api.md`. The manual review checked keyboard operation,
  narrow/wide layouts, status labels independent of color, freshness/alerts,
  read-only behavior, raw/detail/diagnostic paths, and RAII terminal cleanup.
  The CLI requires an interactive terminal; no physical device is needed for
  the deterministic gates.
- Final validation passed: `cargo fmt --all -- --check`, `cargo check` with no
  defaults, CLI-only, TUI-only, and all-feature/all-target configurations,
  strict all-target/all-feature Clippy, all-feature rustdoc, the exact TUI and
  monitor-control gates, and `cargo test --offline --all-features` (212 library
  unit tests, 2 add-on binary tests, and 60 integration tests; 274 total).
  Existing fake HTTP/TCP tests needed local loopback permission; they used only
  synthetic peers and did not contact Pecron hardware or cloud services.

### API, operator, model, and release documentation `.22` — 2026-11-28

- Completed the user-facing guide set in `README.md`, `docs/cli.md`,
  `docs/library-api.md`, `docs/parity-and-limitations.md`,
  `docs/model-support.md`, `docs/home-assistant-addon.md`, the existing alert
  and automation pages, and `CHANGELOG.md`. The README is now the crate-level
  rustdoc source, so its public Rust snippets are compiled by doctests; the
  separate `examples/embedding.rs` remains buildable with no default features.
- Cross-checked the default and optional Cargo features, transport ownership,
  CLI mode and control routing, add-on configuration, model capacity lookup,
  TSL boundaries, rate-limit behavior, credential handling, and example
  snippets against the current Rust source. A local Markdown scan checked 26
  intra-repository links. No credentials, device identifiers, or hardware
  verification claims were introduced.
- The review of upstream
  `pecron-monitor/docs/known-pecron-api-quirks.md` found newer model caveats
  worth documenting alongside its test contracts: 4026 quota behavior is
  empirical and region/account dependent; E3600LFP can have slow partial MQTT
  updates and unverified/inconsistent local TCP telemetry; F5000LFP local TCP
  may return no fields or accept writes without applying them; and cloud
  read-back of F5000LFP settings can lag by minutes. Rust docs direct operators
  to explicit REST mode for F5000LFP settings and advise against retrying on an
  immediately stale read. For the Supervisor app, `rest_only` is global to
  that app instance. The source entry also links the upstream TCP, control
  read-back, rate-floor, MQTT partial-map, and model telemetry tests.
- Exact GUR gates passed: `gate-4ed8fb61` rustdoc/manual feature and source
  review, `gate-c00fb10d` all-feature example compilation, and
  `gate-4fea26e1` README doctests. Validation commands were
  `cargo fmt --all -- --check`, `cargo test --offline --doc --all-features`
  (4 doctests), `cargo check --offline --all-features --examples`,
  `cargo doc --offline --all-features --no-deps`, and a Markdown link scan
  (26 local links); all passed offline.
- Upstream cross-check sources include
  `pecron-monitor/docs/known-pecron-api-quirks.md`, `tests/README.md`,
  `tests/unit/test_local_transport.py`, `test_control_readback.py`,
  `test_run_local_retry.py`, `test_poll_interval_floor.py`,
  `test_device_status_inference.py`, `test_telemetry_field_detection.py`,
  `tests/contract/test_sensor_fields.py`, and the HA discovery/state/control/
  energy tests. The API project references remain its README and
  `tests/test_auth.py`, `test_models.py`, and `test_client.py`.

### Packaging and CI implementation `.23` — 2026-11-28

- Added Cargo repository/readme/license metadata, an MIT `LICENSE`, and an
  explicit package allowlist. `cargo package --offline --locked --allow-dirty`
  verified the crate; `cargo package --list --allow-dirty` showed 71 public
  files and excluded workflow files, the internal planning document, add-on
  manifests, local config, and build output. `Cargo.lock` stayed unchanged.
- Added stable and Rust 1.85 quality jobs, a native runner matrix for Linux
  x86_64/aarch64, macOS x86_64/arm64 and Windows x86_64, plus multi-architecture
  add-on image builds. Release tags are checked against `Cargo.toml` and
  `CHANGELOG.md`; the release job packages the TUI-enabled CLI for each target
  and generates `SHA256SUMS`. Only the publish job receives `contents: write`.
  Within that job, cleanup targets only `v0.1.0` and runs only after the
  release-create step succeeds; it then verifies the release API returns 404.
  The source tag remains.
- Added `scripts/package-cli.sh` and its archive contract test. The archive
  contains the executable, license, changelog, README, public docs and examples;
  it deliberately excludes internal `design_docs/planning.md`, local Supervisor
  config and deployment files. The README links to the public source ledger
  instead of a file omitted from release archives. A real
  Linux release binary was packaged and
  extracted; `pecron --help`, `pecron tui --help`, the refresh option, and the
  generated checksum all passed. Synthetic Linux and Windows archive contracts
  preserve the expected executable names and layout. Release run
  [46123839850](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46123839850)
  exposed that Git Bash passes Windows `RUNNER_TEMP` as `D:\\...`, which GNU tar
  interprets as a remote archive host. `package-cli.sh` now converts paths with
  `cygpath -u`; the contract test simulates this drive-letter case.
- Verified the declared Rust 1.85 MSRV with both
  `cargo +1.85.0 check --offline --locked --no-default-features --lib` and
  `cargo +1.85.0 check --offline --locked --all-features --all-targets`.
  Stable validation passed formatting, strict Clippy and all 274 hardware-free
  tests (212 library, 2 add-on binary, 60 integration), plus 4 README doctests.
  The isolated add-on source-context build, all-feature rustdoc, example build,
  and 27-file Markdown link scan also passed.
- Workflow YAML and targeted assertions confirm the configured target matrix,
  locked commands, version checks, artifact names, secret-free fake-only CI,
  and least-privilege permissions. Main CI run `46117817947` passed Linux
  x86_64/aarch64, Windows x86_64, MSRV, and Linux quality checks; both macOS
  test jobs failed with exit code 101, and the add-on image build exposed a
  missing `README.md` in the Docker build context. The Dockerfile now copies the
  embedded README, and platform tests run serially with a failure summary for
  the rerun. CI task `.30` passed. Release task `.28` has run once and exposed
  the Windows drive-letter archive issue; the local fix and regression contract
  pass, and the release workflow needs a retry on the updated commit. Commits
  `cae10a9`, `cec1b1f`, `fac2d0d3`, `81170c6`, `dbac6d4`, and `b23aafc` are on
  `main`.

### Hosted CI validation `.30` — 2026-11-28

- The first hosted matrix run
  [46117817947](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46117817947)
  passed Linux x86_64/aarch64, Windows x86_64, MSRV and Linux quality. It
  exposed a missing `README.md` in the add-on Docker build context and exact
  retry-time assertions failing on macOS. Commit `cec1b1f` added the README to
  the Docker context and serialized platform tests with a failure summary.
- Run
  [46118640800](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46118640800)
  passed Linux x86_64/aarch64, Windows x86_64, Rust 1.85, macOS x86_64, and
  macOS arm64 compilation. The macOS arm64 log isolated two exact virtual
  elapsed-time assertions around real loopback HTTP in `cloud/fallback.rs`:
  observed `4.984s` versus `3s`, and `8s` versus `6s`. Run
  [46119074954](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46119074954)
  reproduced the same failure; its add-on image build was canceled when the
  next commit superseded the run.
- Commit `81170c6` removes those timing assertions while retaining HTTP
  attempt-count checks and the separate exact exponential-delay unit test. The
  focused ten fallback tests, serialized all-feature suite (274 tests plus
  4 doctests), formatting and strict Clippy pass locally with loopback enabled.
  Hosted run
  [46119523253](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46119523253)
  passed the eight Rust/quality jobs but was still building the QEMU-based add-on
  image when commit `dbac6d4` replaced it with native amd64 and arm64 runner jobs.
  The corresponding run
  [46120069065](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46120069065)
  passed every Rust/quality job and the amd64 image build; its native aarch64
  image build failed during Docker's `cargo build`: the arm64 musl linker could
  not resolve `__aarch64_ldadd4_sync` from BlueZ/D-Bus. Commit `26570d9` added
  `-latomic` and a runtime library package, but hosted run
  [46120816658](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46120816658)
  still failed its aarch64 image link while all Rust/quality, Linux/macOS/
  Windows, MSRV, and amd64 image jobs passed. GitHub's failure annotation
  truncated the linker command before its diagnostics. Inspection of the full
  log showed `-nodefaultlibs` followed by `-latomic`; GCC identifies this
  undefined symbol as an outlined atomic helper. Commit `74e9b4a` passed
  `CFLAGS_aarch64_unknown_linux_musl=-mno-outline-atomics` to `cargo build`,
  but inspection of `libdbus-sys`'s `build.rs` showed its default path merely
  uses `pkg-config` to link the precompiled Alpine D-Bus library, so that flag
  cannot affect its C compilation. The replacement builds D-Bus using the
  crate's `vendored` feature and sets the target-specific CFLAGS in the Docker
  build environment; dbus-rs documents that `vendored` builds and statically
  links libdbus ([feature documentation](https://docs.rs/crate/dbus/0.9.12)).
  The add-on contract checks both settings and that system D-Bus dev/runtime
  libraries are not used. GCC documents that this option disables calls to
  out-of-line atomic helpers
  ([AArch64 options](https://gcc.gnu.org/onlinedocs/gcc/AArch64-Options.html)).
  Run
  [46121514524](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46121514524)
  for `74e9b4a` confirmed the same unresolved helper; its Rust/platform/MSRV/
  quality and amd64 image jobs passed. The new vendored path passes all five
  add-on contract tests, formatting, `cargo tree` feature inspection, the
  no-default-features library check, and the locked release build from
  `scripts/check-addon-build-context.sh`. `readelf` confirms the local vendored
  binary has no dynamic `libdbus` dependency. Local Docker access is unavailable,
  so hosted CI must validate this replacement. Commit `b23aafc` is pushed. Run
  [46122503211](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46122503211)
  attempt 1 passed both add-on images, Linux x86_64/aarch64, macOS x86_64/arm64,
  Rust 1.85, and Linux quality. Its only failure was the Windows add-on MQTT
  lifecycle test: the fake broker closed before observing MQTT DISCONNECT.
  Attempt 2 reran the failed Windows job; the same MQTT test passed and the
  workflow concluded successfully. This and the previous Windows pass indicate
  an intermittent test timing failure, though its root cause is unproven. Gate
  `.30` passed and the task is closed.

### Versioned release validation `.28` — 2026-11-28

- Pushed `v0.1.0` at the CI-validated `b23aafc` commit after confirming the
  remote tag and GitHub Release were absent. Run
  [46123839850](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46123839850)
  passed version validation, all five CLI builds and hardware-free test jobs,
  and both amd64/aarch64 add-on images except for the Windows archive-creation
  step. Windows compilation and tests succeeded. GNU tar treated the Git Bash
  `D:\a\_temp` output path as a remote archive specification; the publish job
  was skipped, so no GitHub Release or release assets were created.
- Fixed `scripts/package-cli.sh` to translate Windows drive-letter output paths
  through `cygpath -u`. Extended `scripts/test-cli-package.sh` with a mocked
  `D:\a\_temp\pecron-release` conversion case and added the package contract
  to Linux CI. The local package contract passes. GitHub Actions run
  [46124696816](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46124696816)
  passed all nine CI jobs on `7d60bd3`. Release retry
  [46125027213](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46125027213)
  passed all five CLI target builds/tests, both add-on images, and the Windows
  archive-creation step. Its publish job failed during artifact download after
  discovering two Buildx `.dockerbuild` artifacts alongside the five CLI
  archives; download-artifact tried to fetch all seven and exceeded its retry
  limit. The release-create step did not run, so no GitHub Release was created.
- Restricted `actions/download-artifact` to `pattern: pecron-*` and extended
  `scripts/test-cli-package.sh` to assert the filter, so Buildx records are not
  included in release asset collection. The package and release-artifact
  contract and YAML assertion pass locally. CI run
  [46125672038](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46125672038)
  passed every completed job but was cancelled on macOS arm64. Release run
  [46126171299](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46126171299)
  passed Windows archive creation, the artifact filter prerequisite, both
  add-on images, and the other four CLI targets. Its macOS arm64 job built and
  smoke-tested the binary, then failed in
  `cloud::fallback::tests::rest_fallback_retries_transient_http_errors_then_returns_properties`
  because the loopback mock connection was refused. That test and the
  max-attempt socket test used Tokio's paused clock with real TCP listeners.
  The local fix removes the paused clock and reduces test-only retry delays to
  milliseconds; all ten cloud fallback tests pass locally with loopback access.
  Commit `5a0a64a` removes the paused clock from both socket integration tests
  and reduces their test-only retry delays to milliseconds. It was pushed to
  `main`. CI run
  [46126989252](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46126989252)
  passed all nine jobs, including macOS arm64 tests, Windows, and both add-on
  architectures. Release run
  [46127002133](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46127002133)
  passed version validation, all five CLI platform builds/archives, and both
  add-on image builds, then failed at `gh release create`: the publish job has
  no checkout and the command had no explicit `--repo`, so GitHub CLI could
  not discover a git repository. The release was absent after this failed
  attempt. The
  workflow now supplies `--repo` to release create/view/delete, and
  `scripts/test-cli-package.sh` asserts all three commands are repository
  explicit. The contract, YAML parse, and `git diff --check` pass locally.
  Commit `0fb662a` was pushed and tagged `v0.1.0`. CI run
  [46127541420](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46127541420)
  passed all nine jobs. Release run
  [46127556067](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46127556067)
  completed successfully: all five CLI archives and `SHA256SUMS` were
  published and verified, both add-on images built, and the temporary release
  was deleted with HTTP 404 confirmation. Independently confirmed the release
  is absent and the `v0.1.0` source tag remains on `0fb662a`.
- The documentation-only CI run
  [46128128586](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46128128586)
  failed on Windows attempt 1 in
  `tests::mqtt_lifecycle_replays_discovery_resubscribes_and_shuts_down` at the
  fake broker's graceful `DISCONNECT` assertion (`RecvError(())`). Attempt 2
  passed. Earlier run 46122503211 showed the same Windows-only fail-then-pass
  pattern; both CI and release run 46127556067 passed the same code. Inspection
  found shutdown during `run_ha_mqtt`'s reconnect-error wait could break out
  before reaching its graceful-disconnect code. GUR task `.31` now tracks this
  reliability fix. The service routes every loop exit through one bounded
  disconnect routine, retries transient event-loop errors during cleanup, and
  has a fake-broker regression that signals shutdown only after the reconnect
  error branch is entered and verifies `DISCONNECT` on the new connection.
  Local all-features tests, strict Clippy, rustfmt and whitespace checks pass.
- Commit `1d5fd15` routes every `run_ha_mqtt` exit through bounded graceful
  disconnect cleanup and adds a fake-broker regression for shutdown during
  reconnect-error backoff. The remote `v0.1.0` tag points to
  `1d5fd155d71e88b97643e3ecf83b3c4c1815c38f`. CI run
  [46129738294](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46129738294)
  passed all nine jobs, including Windows, Linux/macOS targets, MSRV, quality
  checks, and both add-on architectures. Release run
  [46129751691](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46129751691)
  attempt 1 hit an `ETIMEDOUT` while uploading the already-built macOS x86_64
  archive. Attempt 2 reran that job successfully; all five CLI platform
  archives and `SHA256SUMS` were attached and verified, both add-on image jobs
  passed, and the workflow deleted the temporary GitHub Release. A follow-up
  API request returned HTTP 404 while the source tag remained at the fix
  commit. This completes the hosted reliability validation tracked by GUR
  task `.31`.

**Research date:** 2026-11-27 (updated 2026-11-28)\
**Workspace:** `unofficial-pecron-api-rs`\
**Status:** The research and GUR work breakdown cover 31 child tasks. Tasks
`.1`–`.31` are closed with their linked gates passed. The final GUR audit found
69/69 child gates passed, 78 prerequisite-to-dependent edges, no dependency
cycles, and no closed task with an open blocker. The added `.31` edges correctly
run from `.27`, `.28`, and `.30` into `.31`. CI run 46129738294 and release run
46129751691 attempt 2 passed on `1d5fd15`; all five CLI archives, checksums,
both add-on images, and temporary-release removal were verified. The full
local all-features suite and strict quality checks pass; the parent acceptance
gate passed after this audit.

Release engineering follow-up is tracked by GUR tasks `.29` (initial commit),
`.30` (cross-platform CI), `.28` (versioned release pipeline), and `.31`
(MQTT graceful shutdown during reconnect). The release task has separate gates
for validating published artifacts and removing the temporary `v0.1.0` GitHub
Release.

## Goal

Build a Rust implementation that combines the cloud API capabilities of
[`jsight/unofficial-pecron-api`](https://github.com/jsight/unofficial-pecron-api)
with the cloud, local Wi-Fi TCP, and BLE transports and monitor features of
[`attractify-logan/pecron-monitor`](https://github.com/attractify-logan/pecron-monitor).
The parity scope includes both reusable library APIs and the monitor/CLI and
Home Assistant features; it is tracked as an umbrella GUR task with scoped child
tasks.

This workspace began as an empty Rust repository; the manifest, implementation,
tests, and docs now exist in the working tree. The adjacent Python API project
remains available for local source and test inspection. No account credentials,
device keys, or auth keys are recorded here.

## Upstream feature inventory

| Area | `unofficial-pecron-api` | `pecron-monitor` |
| --- | --- | --- |
| Cloud access | Login in US/EU/CN regions; device list, live properties, device info, TSL, arbitrary property writes, AC/DC helpers | REST and MQTT-over-WebSocket telemetry, cloud commands, reconnect/recovery, REST-only operation |
| Local access | — | Encrypted Wi-Fi TCP on port 6607; BLE; automatic transport selection and fallback |
| Data model | Device, property, TSL and command result models; raw values retained | Shared telemetry decoding for cloud and local protocols; model-specific fields, status inference, quality/freshness filtering |
| User interface | `devices`, `status`, `set`, `tsl`, and `raw` CLI commands; JSON output; CLI/env/prompt credentials | Setup wizard, status/monitoring, local/online/REST-only modes, controls, diagnostics, raw data, continuous polling; full-featured operator CLI and optional TUI |
| Automation/integrations | Python API for external integrations | Alerts (Telegram, ntfy, webhook), automation rules and output restoration, Home Assistant MQTT discovery/state and persisted energy counters |
| Operations | Python package and CLI; reusable API library | Linux/macOS/Raspberry Pi monitoring, systemd/Docker workflows, multi-device config, polling policy, diagnostics; reusable embedding API and a future Home Assistant add-on service |

The CLI and service features in the second column are included because the
requested scope is full parity with both upstream projects, not only the three
wire transports.

## Cloud protocol findings

### Login

The cloud client implements the login flow used by the Pecron/Quectel mobile
application:

1. Generate a 16-character alphanumeric random string.
2. Uppercase the MD5 hex digest of that string and take characters 8 through 23
   as the AES-128 key.
3. Build the IV by swapping the key's two eight-character halves.
4. AES-CBC encrypt the UTF-8 password with PKCS padding and base64 encode it.
5. SHA-256 the concatenation of email, encrypted password, random string, and
   the region's user-domain secret.
6. Submit the form to `/v2/enduser/enduserapi/emailPwdLogin` and retain the
   access and refresh tokens.

The three cloud API hosts are `iot-api.landecia.com` (US),
`iot-api.acceleronix.io` (EU), and `iot-api.quectelcn.com` (CN). The monitor
implementation handles a US-domain migration by trying its primary domain and
retrying with the older US domain only for domain-related login errors. The Rust
client should retain that narrow retry condition. Static app-domain secrets
are protocol constants and are intentionally omitted from this research note.

### REST endpoints and response shapes

The inspected client uses these calls:

| Operation | Endpoint |
| --- | --- |
| Email/password login | `POST /v2/enduser/enduserapi/emailPwdLogin` |
| Bound device list | `GET /v2/binding/enduserapi/userDeviceList` |
| Device business attributes | `GET /v2/binding/enduserapi/getDeviceBusinessAttributes?pk=…&dk=…` |
| Device metadata | `GET /v2/binding/enduserapi/deviceInfo?pk=…&dk=…` |
| Product TSL | `GET /v2/binding/enduserapi/productTSL?pk=…` |
| Property write | `POST /v2/binding/enduserapi/batchControlDevice` |

`getDeviceBusinessAttributes` returns `customizeTslInfo`; the API's value key
is spelled `resourceValce`. Some TSL responses wrap properties in a JSON string,
some return a flat `properties` field, and some are a list. Parsing should be
tolerant of all of these shapes and preserve unrecognized raw data. Property
writes use `type: 2`, a device list of `{productKey, deviceKey}`, and a `data`
string containing one or more `{property_code: value}` objects. Responses split
into `successList` and `failureList`, with a ticket on success.

The reference models call out model-dependent control codes and property forms:
boolean switches, enum/int/float values, nested struct telemetry, charging
speed, display/eco settings, battery-pack information, and estimated charge /
discharge time. The cloud service may report identical values for
`remain_charging_time` and `remain_time`; that is an upstream API/firmware
limitation, not something Rust should silently reinterpret.

## Local Wi-Fi TCP protocol findings

The monitor connects to the device on TCP port `6607`. Setup obtains and caches
the per-device auth key from cloud data; local operation then needs that key and
the device LAN address. The exchange is encrypted after a challenge/login:

1. Send TTLV command `0x7032`; read `0x7033` and extract field 1 as the random
   IV string.
2. Send `0x7034` with field 2 containing lowercase hex auth key, a semicolon,
   and the challenge string hashed with SHA-256.
3. Accept `0x7035` with a success result, then use the challenge bytes padded
   or truncated to 16 bytes as the AES-CBC IV. The auth-key bytes are the AES
   key.
4. Read with `0x0011`; devices can return a sequence of `0x0014` data packets
   and `0x0012` acknowledgements. Some models split telemetry into multiple
   packets or need a longer gap/one retry.
5. For writes, command `0x0013` carries a typed TSL datapoint. The client should
   only send writes after an explicit caller request and should support
   read-back verification.

The TTLV frame starts with `AA AA`, a big-endian length, an 8-bit sum checksum,
packet ID and command. Payload bytes are escaped by inserting `55` after `AA`
when followed by `55` or `AA`; length is counted before stuffing. Payloads use
typed tags: boolean, number (with sign/decimal metadata), bytes, and struct /
array headers. Encrypted local data is AES-CBC with PKCS padding. Large-model
responses need bounded multi-packet collection and tolerant timeout handling.

Data-point IDs should be loaded from cloud TSL where possible, with known IDs
only as a fallback. Reference mappings include common AC/DC switch IDs, UPS,
screen/eco controls, sensor fields, and nested structs. Avoid treating a single
model's IDs as universal.

## BLE protocol findings

BLE uses the same TTLV framing, challenge/login, AES-CBC, read and control
commands as local TCP. The Python reference scans `QUEC_BLE` advertisements,
can narrow matches by a suffix of the device key, connects, requests MTU 256,
enables indications, and collects fragmented / concatenated indications before
parsing packets. Its Linux implementation currently uses BlueZ `gatttool` and
fixed write/CCCD handles `0x0012` / `0x0013`; a Rust implementation should hide
GATT behind a transport boundary and prefer discovered characteristics where
possible, since fixed handles and platform APIs may vary.

One investigation item remains before calling BLE cross-platform parity done:
confirm service/characteristic UUIDs and handle discovery behavior from the
upstream BLE implementation and real-device traces. BLE control verification
and disconnect/reconnect must have tests that do not require a radio.

## Monitor behavior to preserve

- Three connections: BLE, Wi-Fi TCP, and cloud; explicit offline/local,
  online-only, and REST-only modes; fallback/retry behavior.
- One-shot and continuous multi-device status polling, with a conservative
  polling floor to avoid cloud rate limits. The current monitor README documents
  70 seconds as the default and 63 seconds as the hard minimum; encode these as
  documented policy, not unexplained constants.
- Canonical sensor values from MQTT JSON, cloud TSL attributes, and local TTLV;
  preserve raw/unknown fields and distinguish source, freshness, and partial
  data.
- Dynamic control discovery, typed generic writes, device selection, optional
  read-back, and bounded control probing that restores the original value.
- Setup/config storage, local device scan, diagnostics, human and JSON output.
- Low-battery notification channels, cooldowns, automation rules and stateful
  output restoration.
- Home Assistant MQTT entities (sensors, switches, selects), availability and
  discovery metadata, and persisted kWh counters.

## Upstream test inventory and Rust test approach

### `pecron-monitor`

The current `tests/README.md` describes four layers: unit tests (default),
contract tests over sensor/schema captures, fixtures for MQTT JSON and raw TTLV
frames, and opt-in hardware tests excluded from automatic collection. It names
`tests/unit/test_protocol.py` golden frame tests and
`tests/contract/test_sensor_fields.py`; the fixture folders include
`tests/fixtures/mqtt_payloads` and `tests/fixtures/ttlv_packets`. Useful focused
unit coverage includes:

- `test_auth_key.py`, `test_domain_fallback.py`
- `test_ble_transport.py`, `test_local_transport.py`,
  `test_control_readback.py`, `test_run_local_retry.py`,
  `test_status_once_local_retry.py`
- `test_command_subscriptions.py`, `test_cli_device_selection.py`
- `test_device_status_inference.py`, `test_telemetry_field_detection.py`,
  `test_total_power_fallback.py`, `test_voltage_filter.py`, `test_tsl_gating.py`
- `test_entity_categories.py`, `test_state_class.py`,
  `test_ghost_suppression.py`, `test_status_output.py`,
  `test_setup_security.py`, `test_rules_voltage.py`

Hardware references are `tests/hardware/test_all_devices.py`,
`test_auto_discovery.py`, and `test_e3800_readonly.py`. They load local-only
configuration and should remain opt-in. The separate contributing guide has a
stale statement that no test suite exists; the dedicated test README and
current test tree are the more specific references.

### `unofficial-pecron-api`

The adjacent source checkout contains `tests/test_auth.py`,
`tests/test_models.py`, and `tests/test_client.py`. Preserve their behavioral
coverage:

- Auth: random length/charset, derived-key format/determinism, known AES
  encrypt/decrypt vector, ciphertext changes with random input, SHA-256
  signature format.
- Models: missing/offline devices, typed known fields, switches, time values,
  nested structs, raw-field preservation, malformed values, success/failure
  command parsing, writable/read-only TSL, enum/int/float specs, and variant
  response shapes.
- Client: property-write request shape, multiple properties, API/command
  failures, AC/DC/charge-speed shortcuts, and TSL string/flat/list/empty
  responses.

### Rust quality bar

Port behavioral cases rather than Python implementation details. Keep normal
unit/contract/integration tests hardware-free: mock HTTP, use fixed crypto
vectors, golden TTLV captures, fake TCP peers, fake BLE GATT, and a simulated
MQTT broker. Keep live-device tests behind an explicit feature/ignored target
and load secrets only from local environment/config. Expand a model fixture
corpus as users contribute safe captures. The GUR tasks include the relevant
upstream test paths for each implementation area.

## Proposed Rust module boundaries

```text
src/
  auth.rs                 cloud auth and signatures
  cloud/{client,models}.rs REST client, TSL and business attributes
  mqtt.rs                 cloud WebSocket/MQTT session and subscriptions
  protocol/{frame,ttlv,models}.rs shared local frame/field codec
  transport/{tcp,ble,selection}.rs local transports and fallback policy
  telemetry.rs            common model and sensor normalization
  control.rs              TSL validation, writes, read-back and probing
  config.rs               credentials/device/polling/alert/rule config
  monitor.rs              multi-device polling and state lifecycle
  cli.rs                  library-backed command interface
  tui.rs                  optional interactive terminal dashboard
  alerts.rs               Telegram/ntfy/webhook
  rules.rs                persisted automations and output restoration
  home_assistant.rs       MQTT discovery/state and energy counters
  addon.rs                optional Home Assistant service adapter
tests/
  fixtures/{mqtt,ttlv,cloud}/
```

The core API, cloud methods, TTLV codec, Wi-Fi transport, and BLE transport
should be usable independently. The broader monitoring/integration features
can then compose these layers without mixing transport protocol details with
CLI or Home Assistant code.

## GUR work breakdown

Parent: **`gur-93e29c55`** — Track full Pecron upstream parity in Rust. The GUR MCP is local to this
workspace, so the ID is authoritative if the link is not externally reachable.

| GUR ID | Scope |
| --- | --- |
| `gur-93e29c55.1` | Rust crate foundation and typed public API |
| `gur-93e29c55.2` | Cloud login, regions, US domain fallback, token handling |
| `gur-93e29c55.3` | Device catalog, telemetry, device info and TSL models |
| `gur-93e29c55.4` | Arbitrary cloud property writes and command results |
| `gur-93e29c55.5` | TTLV codec, golden fixtures and malformed-frame bounds |
| `gur-93e29c55.6` | Encrypted Wi-Fi TCP transport and read/control behavior |
| `gur-93e29c55.7` | BLE discovery, indications, transport and control |
| `gur-93e29c55.8` | MQTT/WebSocket telemetry and command subscriptions |
| `gur-93e29c55.9` | REST fallback, retries, token renewal and the documented 70s default / 63s hard polling floor |
| `gur-93e29c55.10` | Cross-model telemetry normalization |
| `gur-93e29c55.11` | Transport selection/fallback, freshness and retries |
| `gur-93e29c55.12` | Secure config, setup, LAN/BLE discovery |
| `gur-93e29c55.13` | Baseline API CLI commands and machine-readable output |
| `gur-93e29c55.14` | Continuous multi-device monitor and status rendering |
| `gur-93e29c55.15` | Diagnostics, raw data and capability discovery |
| `gur-93e29c55.16` | Safe controls, probing and verification |
| `gur-93e29c55.17` | Alerts and notification channels (closed) |
| `gur-93e29c55.18` | Automation rules and output restoration |
| `gur-93e29c55.19` | Home Assistant discovery and entity state |
| `gur-93e29c55.20` | Persistent energy counters and HA compatibility |
| `gur-93e29c55.21` | Shared mock/fake test harness and upstream contract fixture corpus |
| `gur-93e29c55.22` | Rust API, CLI, transport, security and model docs |
| `gur-93e29c55.23` | Packaging, CI and cross-platform release workflow |
| `gur-93e29c55.24` | Full-featured CLI (modes, setup, diagnostics, safe controls, scripting and completion) |
| `gur-93e29c55.25` | Optional live TUI with deterministic rendering tests and manual UX review |
| `gur-93e29c55.26` | Stable embeddable async library API, independent of CLI/runtime globals |
| `gur-93e29c55.27` | Home Assistant add-on/service integration using the library |
| `gur-93e29c55.28` | Versioned all-platform CLI and add-on release pipeline validation |
| `gur-93e29c55.29` | Review and commit the initial project baseline on `main` |
| `gur-93e29c55.30` | GitHub Actions build/test matrix across Linux, macOS and Windows |

### Dependency direction and validation

In GUR, a dependency is recorded as `blocker_id → blocked_id`. The dependency
tool stores the blocker in `parent_id` and the blocked task in `child_id`; this
was checked directly in the saved task records. The saved graph has 75 directed
edges across the 30 child tasks. A topological sort of the retrieved graph
completed, so there are no cycles or self-dependencies.

| Task | Blocked by |
| --- | --- |
| `.1` crate foundation | — |
| `.2` cloud auth | `.1`, `.21` |
| `.3` cloud data and TSL | `.2`, `.21` |
| `.4` cloud writes | `.3` |
| `.5` TTLV codec | `.21` |
| `.6` Wi-Fi TCP | `.5` |
| `.7` BLE | `.5` |
| `.8` MQTT/WebSocket | `.2`, `.3` |
| `.9` REST fallback/rate policy | `.3`, `.8` |
| `.10` telemetry normalization | `.3`, `.5`, `.8`, `.9` |
| `.11` transport selection | `.6`, `.7`, `.9`, `.10` |
| `.12` config/setup/discovery | `.2`, `.11` |
| `.13` baseline CLI | `.4`, `.12` |
| `.14` monitor loop | `.10`, `.11`, `.12` |
| `.15` diagnostics | `.11`, `.12` |
| `.16` generic controls | `.4`, `.11` |
| `.17` alerts | `.12`, `.14` |
| `.18` automation/restoration | `.14`, `.16` |
| `.19` Home Assistant discovery | `.8`, `.14` |
| `.20` energy counters | `.19` |
| `.21` shared test harness | `.1` |
| `.22` docs | `.13`–`.20`, `.24`–`.27` |
| `.23` packaging/release closeout | `.22`, `.24`–`.28`, `.30` |
| `.24` full CLI | `.13`–`.16`, `.26` |
| `.25` TUI | `.14`, `.24`, `.26` |
| `.26` embedding library | `.1`, `.11`, `.14`, `.19` |
| `.27` Home Assistant add-on | `.19`, `.20`, `.26` |
| `.28` versioned release validation | `.30` |
| `.29` initial source commit | — |
| `.30` GitHub Actions matrix validation | `.29` |

This orders protocol/auth and test support before transports, then shared data
and orchestration before user-facing interfaces. Documentation and release work
wait for the CLI, TUI, library and add-on surfaces they describe/package. The
`.30 → .28 → .23` chain places native CI validation before release-pipeline
validation and final packaging closeout; `.29 → .30` ensures CI runs against a
committed baseline. `.23` also directly waits for `.30`, making its native
validation requirement explicit. The optional TUI remains low priority and
does not block the library API or transport work.

### Gate coverage audit

Every child task has at least one linked gate, and every task description
includes upstream source/test references. The stored records contain 67 child
gates plus one parent acceptance gate; 64 child gates are passed, two have
failed, and one is pending. Tasks `.1`–`.22`, `.24`–`.27`, `.29`, and `.30` are
closed with their linked gates passed. `.23` has four gates passed and one
failed; `.28` has one failed release gate and one pending cleanup gate. Both
remain in progress pending the hosted retry. The parent acceptance task remains
open.

| Task | Linked gate IDs | Gate intent |
| --- | --- | --- |
| `.1` | `gate-1c0fb1aa` | Build/API feature matrix |
| `.2` | `gate-03dca263`, `gate-17f82f03` | Auth vectors/fallback; credential security |
| `.3` | `gate-ec96dcf8` | Cloud model/TSL contracts |
| `.4` | `gate-dfe63ab9`, `gate-0aee887b` | Write request contracts; explicit write scope |
| `.5` | `gate-e79fec74` | TTLV golden frames and bounds |
| `.6` | `gate-02d3c2cc`, `gate-231a46ee` | Fake TCP protocol; crypto/write review |
| `.7` | `gate-de95f8a8`, `gate-86c8a4d1` | Fake GATT behavior; BLE security/write review |
| `.8` | `gate-dcbd6d50`, `gate-40317fee` | Simulated WSS auth/session and upstream MQTT event/payload contracts |
| `.9` | `gate-92e060cc`, `gate-baa64ce5`, `gate-3561813f` | REST fallback/rate policy; binding/online routes; token renewal |
| `.10` | `gate-cb9efb9a` | Cross-transport telemetry contract |
| `.11` | `gate-0c89594d` | Transport selection/fallback state machine |
| `.12` | `gate-ae10b0a9`, `gate-f2be2bcf` | Config/onboarding security; cloud auth-key/rotation boundary |
| `.13` | `gate-2b22be35`, `gate-26ec52be` | Baseline CLI contracts; credential and write-scope review |
| `.14` | `gate-d788a3f2`, `gate-25410e9e` | Poll loop/cancellation/reconnect; status rendering and data-quality contracts |
| `.15` | `gate-2942eda2` | Diagnostic usefulness and redaction |
| `.16` | `gate-64155ec3`, `gate-f13ed26f` | Control intent/read-back/restore safety; routing, TSL and probe restoration contracts |
| `.17` | `gate-ce3b45f1`, `gate-f0476539`, `gate-08f28c72` | Legacy alert smoke; notification secret safety; corrected full request/cooldown/recovery contracts and docs |
| `.18` | `gate-5af94666`, `gate-53c9aea1`, `gate-9c09fc6e`, `gate-105dd624` | Legacy safety gate; corrected rule/restore contracts; docs build; explicit-write and cancellation review |
| `.19` | `gate-fa06c289`, `gate-454ea416`, `gate-763576af` | HA discovery/state contracts; MQTT identity/publication security; upstream golden fixture suite |
| `.20` | `gate-07c24495`, `gate-3f374c1a`, `gate-f8fd6f15` | Persistent energy behavior; corrected fake-clock/integration contracts; state-file security review |
| `.21` | `gate-872297e1` | Offline fakes, fixtures and secret-safe tests |
| `.22` | `gate-4ed8fb61`, `gate-c00fb10d`, `gate-4fea26e1` | Documentation/source review; feature-enabled examples; README doctests |
| `.23` | `gate-e740d2b0` (failed, revalidation needed), `gate-5d39d80f`, `gate-1371312d`, `gate-b8cfcbf0`, `gate-54bc169a` | Native CI/release validation; Cargo package; CLI archive; workflow review; MSRV |
| `.24` | `gate-4dddf019`, `gate-b186061f`, `gate-57b5f7e4` | Legacy CLI unit-filter smoke; corrected executable CLI contracts; operator UX review (all passed) |
| `.25` | `gate-48e6679e`, `gate-78abe8a8`, `gate-5c6627df`, `gate-10c6f961` | Legacy filter (superseded); keyboard/accessibility review; feature-enabled rendering/CLI contracts; fake pause/resume/poll-now monitor stream |
| `.26` | `gate-dc404403`, `gate-d6f8ee9b`, `gate-e2d188c9` | Embedded API/docs; injected-client/stream/no-default contracts; credential/endpoint/lifecycle security |
| `.27` | `gate-a97868f2`, `gate-37692480`, `gate-3c03878d`, `gate-ad496647` | Legacy smoke; fake broker reconnect/lifecycle; Supervisor schema and isolated build; package security (all passed) |
| `.28` | `gate-b92eaf54` (failed, revalidation needed), `gate-28192a0d` (pending) | Temporary versioned release artifacts; release removal and 404 verification |
| `.29` | `gate-a7158bd8` | Initial commit includes complete source and leaves a clean worktree |
| `.30` | `gate-7db88c4b` (passed) | GitHub Actions quality/build/test matrix |
| Parent | `gate-5cf7acaa` | Full parity acceptance and child-gate closeout |

The quality gates use fake HTTP/TCP/GATT/MQTT peers, fixed clocks and fixtures
for normal CI. Hardware checks remain opt-in, and control tasks require explicit
write intent. The CLI has both automated command coverage and an operator
review; the TUI has deterministic tests and a separate keyboard/accessibility
review. The add-on has both lifecycle tests and a secret/permission review.

### Task completeness notes

- The baseline CLI task covers the API-client command surface. A separate
  higher-priority full CLI task covers monitor modes, setup, diagnostics,
  controls/probing, scripting, completions and UX.
- The optional TUI is explicitly scoped as a separate lower-priority task, so
  it can be deferred without blocking library or transport delivery.
- The embeddable library is a standalone deliverable with injected clients,
  cancellation and streams. The add-on is a separate consumer of that API, so
  future integrations do not depend on the CLI or hidden process state.
- The monitor project has a layered current test suite described by
  `tests/README.md`; an older contributing guide still says there is no suite.
  The work breakdown points to the current unit, contract, fixture and opt-in
  hardware tests and separately preserves the API package's auth/model/client
  regression cases.

## Connection flow audit — 2026-11-28

The local checkout `/home/jsightler/project/homeassistant/pecron/pecron-monitor`
was used as the primary parity reference for setup and live connection paths.
The audit compared its `cloud_api.py`, `setup_wizard.py`, `lan_scan.py`,
`monitor_polling.py`, `monitor_cloud.py`, and `ble_transport.py` against Rust
cloud requests, setup, local transports, coordinator, and CLI/TUI wiring.

### Cloud login and local auth keys

- North America domain retry already matches: Python retries with the fallback
  `userDomain` only for codes 5015, 5031, and 5420; Rust uses the same
  boundaries. The supplied account listed its bound device, so login-domain
  selection was not the cause of the reported 404.
- Both clients POST `pk` and `dk` to the exact mixed-case route
  `/v2/binding/enduserapi/getAuthKey`. Python `get_auth_key()` then tries
  `/regenerateAuthKey` when the read route returns an API failure or raises an
  HTTP/network exception. Rust correctly formed the first request, but its
  HTTP 404 became `PecronError::Http`; setup also disabled the fallback. This
  directly explains the failure.
- Rust now preserves a cached device-local key, offers the upstream fallback
  only after explicit consent, prompts before rotation in interactive CLI/TUI
  setup, and exposes `setup --regenerate-auth-key` for unattended use. Tests
  assert the exact route casing, HTTP 404→regeneration sequence, opt-in
  boundary, and cached-key retention without a key request.
- Library `prepare_config_device` remains conservative. CLI setup fetches TSL
  separately and fetches a local key only when none is cached. A setup rerun
  must not silently rotate a key cached by another local client.

### Wi-Fi and BLE setup wiring

- Upstream setup obtains auth keys before LAN discovery. It scans TCP/6607
  candidates, identifies devices by completing the local authenticated
  handshake, and asks for a manual IP for unmatched devices. It scans BLE
  advertisements separately and matches the device-key suffix against
  `QUEC_BLE` names/addresses.
- Rust already had bounded subnet scanning, injectable scanner/authenticator
  interfaces, passive handshake verification, and BLE suffix matching, but
  setup did not call any of them. It also did not save global `--mode`, so
  `setup --mode wifi` did not configure Wi-Fi as the selected runtime mode.
- Setup now saves the selected transport mode, uses best-effort host IPv4
  `/24` detection (or asks for a bounded manual `/24`–`/32` subnet),
  authenticates TCP/6607 matches before saving LAN addresses, and offers manual
  IP assignment for unmatched Wi-Fi devices. Interactive CLI setup can scan
  BLE and save suffix matches; first-run TUI setup runs both allowed local
  discovery paths. `--auto` scans Wi-Fi by default; BLE-only mode enables
  dynamic matching even if setup did not observe an address.
- These discovery probes remain passive: they scan a bounded range, open
  TCP/6607 candidates, and complete authentication only. They do not read
  status or issue controls. Host subnet detection uses a UDP route lookup and
  sends no datagram to the route-selection address.

### Runtime parity gaps implemented

- Runtime Wi-Fi now discovers missing LAN addresses through the existing
  bounded TCP/6607 scanner and authenticated handshake, and recovers
  auto-discovered addresses after repeated failures. Explicit pinned addresses
  are preserved. A verified replacement is saved through `ConfigStore`; scans
  are throttled, cancellable, and fall through to other configured transports
  if they fail. The contract mirrors
  `monitor_polling.py::_setup_local_transports` and `_rediscover_device`.
- Cloud availability is rendered independently from telemetry source and
  quality. Account-list status, typed online-status REST, and MQTT online,
  offline, disconnect, and reconnect events update the availability view.
  Local Wi-Fi/BLE readings remain visible with their real source and quality
  when cloud services report the device offline. CLI, TUI, and diagnostics
  provide actionable, sanitized offline context, following
  `monitor_cloud.py`, `monitor.py`, and `monitor_polling.py::_request_status`.
- Reporting warm-up is an explicit, bounded cloud REST lifecycle. Eligible
  models receive `high_frequency_reporting=3` only when cloud MQTT is
  connected; cleanup sends `0` without read-back. Known no-op models, known
  offline devices, local/REST/MQTT-only modes, and zero-duration configuration
  receive no warm-up write. Deadline, monitor shutdown, cancellation, and MQTT
  disconnect trigger cleanup; cleanup failures are summarized without exposing
  vendor response details. The configured duration defaults to 60 seconds, is
  capped at one hour, and can be disabled with `0`. This follows
  `monitor_polling.py::_high_freq_effective`, `_enable_high_freq_reporting`,
  `_disable_high_freq_reporting`, `monitor_controls.py::send_control`, and
  `constants.py::MODEL_BEHAVIOR`.

### Upstream tests and Rust validation

- Auth-key fallback: `pecron-monitor/tests/unit/test_auth_key.py` covers the
  read-only form request, API and exception fallback, and both-endpoints-fail
  handling. Rust mock HTTP tests are `cloud_api::tests::auth_key_*` and
  `cli::setup_workflow_tests::setup_uses_explicit_regeneration_fallback_after_http_404`.
- Setup/local scan: `tests/unit/test_setup_security.py`,
  `tests/hardware/test_auto_discovery.py`,
  `tests/unit/test_ble_transport.py::TestBleScan`, `setup_wizard.py`, and
  `lan_scan.py` define selection, passive verification, and suffix-match
  contracts. Rust tests use synthetic keys/addresses/advertisements and fake
  scanner/authenticator interfaces; hardware scans remain opt-in.
- Runtime recovery and priority: `tests/unit/test_request_status.py` covers
  BLE→TCP→MQTT→REST fallback, local failures, five-failure rediscovery,
  pinned-IP behavior, and reconnection. `tests/unit/test_monitor_auth.py`
  covers offline fallback/cloud recovery; `tests/unit/test_monitor_mqtt.py`
  covers online/offline events and reconnect/subscription order.
- Status/warm-up: `tests/unit/test_status_output.py` covers unknown source,
  local-only suppression of cloud warm-up writes, online warm-up/cleanup, and
  exact status output. `monitor_polling.py::_high_freq_effective`,
  `_enable_high_freq_reporting`, and `_disable_high_freq_reporting` contain
  the model and transient-write behavior.
- Validation on this host: `cargo test --all-features` passed (249 library
  tests, 3 add-on binary tests, 61 integration tests, and 4 doctests). The
  warm-up lifecycle gate passed 12 focused tests and the cloud/Wi-Fi/BLE
  lifecycle gate passed its deterministic integration test. The runtime
  recovery gate passed six tests; offline-state and source-quality tests passed
  with their linked gate. `cargo check --all-features`,
  `cargo check --no-default-features`, `cargo check --no-default-features
  --features cli`, strict all-target Clippy (including the CLI-only feature
  matrix), rustfmt, `git diff --check`, and
  `cargo doc --all-features --no-deps` passed. Mock HTTP/TCP/GATT/MQTT peers
  and synthetic devices are used; no Pecron account, broker, LAN device, or BLE
  adapter was used. Live-device checks remain opt-in. Loopback-bound mock
  server tests were run with the required local permission after the sandbox
  initially denied the bind.

The initial implementation and remaining runtime parity items are tracked in
follow-up GUR epic `gur-b4398efb`. Its graph was re-read after creating the
edges; all arrows below point blocker → dependent, and a topological order
exists:

| Follow-up task | Blocked by | State / gates |
| --- | --- | --- |
| `.2` auth-key 404 fallback and cached-key preservation | old `.3`, `.12` | Closed; `gate-390611f9`, `gate-754a7fd1` passed |
| `.1` CLI/TUI Wi-Fi and BLE setup discovery | `.2`, old `.6`, `.7`, `.12`, `.25` | Closed; `gate-3f128ee2`, `gate-e43124ac` passed |
| `.5` runtime Wi-Fi discovery/recovery | `.1`, old `.11`, `.14` | Closed; `gate-7a15c4e5` passed |
| `.4` cloud-offline diagnostics with local telemetry | old `.8`, `.14`, `.15` | Closed; `gate-6783fe2c` passed |
| `.3` transient cloud reporting warm-up | `.4`, old `.8`, `.14`, `.16` | Closed; `gate-8a0a9ba9` passed |
| `.6` end-to-end cloud/Wi-Fi/BLE lifecycle contract | `.1`, `.3`, `.4`, `.5` | Closed; `gate-a67781fb` passed |
| Epic closeout | every subtask and gate | Closed; `gate-ee09213c` passed |

The final dependency audit found no cycles or incorrectly directed edges:
`.2 → .1 → .5 → .6` and `.4 → .3 → .6`, with `.1` and `.4` also directly
blocking `.6`. The closed original transport, monitor, diagnostics, CLI, and
TUI tasks remain prerequisites where they provide the underlying implementation
contract. All six follow-up children and their linked gates are closed/passed;
the epic acceptance gate passed after the all-feature suite and the epic is
closed. The earlier parity epic was already closed before this live-flow audit
uncovered the follow-up gaps.

## Sources

- [`unofficial-pecron-api` README](https://github.com/jsight/unofficial-pecron-api)
- [`unofficial-pecron-api` client](https://github.com/jsight/unofficial-pecron-api/blob/main/src/unofficial_pecron_api/client.py)
- [`unofficial-pecron-api` auth](https://github.com/jsight/unofficial-pecron-api/blob/main/src/unofficial_pecron_api/auth.py)
- [`unofficial-pecron-api` models and tests](https://github.com/jsight/unofficial-pecron-api/tree/main/tests)
- [`pecron-monitor` README](https://github.com/attractify-logan/pecron-monitor)
- [`pecron-monitor` protocol codec](https://github.com/attractify-logan/pecron-monitor/blob/main/protocol.py)
- [`pecron-monitor` local TCP transport](https://github.com/attractify-logan/pecron-monitor/blob/main/local_transport.py)
- [`pecron-monitor` BLE transport](https://github.com/attractify-logan/pecron-monitor/blob/main/ble_transport.py)
- [`pecron-monitor` cloud API and constants](https://github.com/attractify-logan/pecron-monitor/blob/main/cloud_api.py)
- [`pecron-monitor` test guide](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/README.md)
- [`pecron-monitor` unit tests](https://github.com/attractify-logan/pecron-monitor/tree/main/tests/unit)
- [`pecron-monitor` automation rules](https://github.com/attractify-logan/pecron-monitor/blob/main/monitor_rules.py)
- [`pecron-monitor` output restoration](https://github.com/attractify-logan/pecron-monitor/blob/main/monitor_restore.py)
- [`pecron-monitor` persistent output snapshots](https://github.com/attractify-logan/pecron-monitor/blob/main/output_state.py)
- [`pecron-monitor` voltage rule tests](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_rules_voltage.py)
- [`pecron-monitor` compound rule tests](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_rules_compound.py)
- [`pecron-monitor` named rule-state tests](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_rules_multivar.py)
- [`pecron-monitor` rule-engine state tests](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_rules_engine_state.py)
- [`pecron-monitor` rule boundary tests](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_rules_boundaries.py)
- [`pecron-monitor` restore snapshot and retry tests](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_restore_outputs.py)
- [`pecron-monitor` restore boundary tests](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_restore_boundaries.py)
- [`pecron-monitor` contract and hardware tests](https://github.com/attractify-logan/pecron-monitor/tree/main/tests)
