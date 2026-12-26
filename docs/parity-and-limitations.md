# Parity and support boundaries

This crate combines the cloud API work in
[`unofficial-pecron-api`](https://github.com/jsight/unofficial-pecron-api)
with the local transports and monitor behavior in
[`pecron-monitor`](https://github.com/attractify-logan/pecron-monitor). The
behavioral references below point to the upstream test suites and known-quirks
notes. They are used as compatibility references; the Pecron protocols are
unofficial and can change without notice.

## Implemented surfaces

| Surface | Rust support | Upstream behavior references |
| --- | --- | --- |
| Cloud REST | US, EU and CN login; device lists, product catalog/TSL, info/binding/online status, auth-key reads, property writes and typed command results. | [`unofficial-pecron-api` README](https://github.com/jsight/unofficial-pecron-api), [`test_auth.py`](https://github.com/jsight/unofficial-pecron-api/blob/main/tests/test_auth.py), [`test_models.py`](https://github.com/jsight/unofficial-pecron-api/blob/main/tests/test_models.py), [`test_client.py`](https://github.com/jsight/unofficial-pecron-api/blob/main/tests/test_client.py) |
| Cloud MQTT | Authenticated WebSocket session, status/ack/system and binary bus events, partial-map merge, reconnect and resubscribe. The host owns the session runtime. | [`pecron-monitor` command-subscription tests](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_command_subscriptions.py), [monitor README](https://github.com/attractify-logan/pecron-monitor/blob/main/README.md) |
| Encrypted Wi-Fi TCP | Local port 6607, challenge/login, encrypted TTLV frames, status collection and explicit writes with optional mapped read-back. | [`test_local_transport_wire.py`](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_local_transport_wire.py), [`test_control_readback.py`](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_control_readback.py), [`test_run_local_retry.py`](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_run_local_retry.py) |
| BLE | `QUEC_BLE` discovery, address or device-key suffix selection, GATT login, indications, fragmented status and explicit controls. | [`test_ble_transport.py`](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_ble_transport.py), [`known-pecron-api-quirks.md`](https://github.com/attractify-logan/pecron-monitor/blob/main/docs/known-pecron-api-quirks.md) |
| Telemetry and monitor | Shared REST/MQTT/TCP/BLE normalization, source priority, stale/partial/offline status, 70-second default cadence, 63-second REST floor, retry bounds, capacity estimates and packs. | [`test_status_output.py`](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_status_output.py), [`test_state_class.py`](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_state_class.py), [`test_device_status_inference.py`](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_device_status_inference.py), [`tests/README.md`](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/README.md) |
| CLI and optional TUI | Setup, status/monitor, JSON, diagnostics, TSL/capabilities, safe controls, probing, completions and an optional Ratatui dashboard with no interactive device controls. Cloud status modes may perform the documented temporary reporting warm-up. | Monitor status/polling behavior and the status-output tests above; CLI and TUI details are in [`cli.md`](cli.md). |
| Home Assistant | Discovery/state bridge, retained availability, guarded commands, optional energy counters and a Supervisor app service. | [`test_ha_discovery_republish.py`](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_ha_discovery_republish.py), [`test_ha_state_output.py`](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_ha_state_output.py), [`test_ha_command_dispatch.py`](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_ha_command_dispatch.py), [`test_ha_energy_sensors.py`](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_ha_energy_sensors.py) |
| Alerts, automation and restoration | Managed alerting and rules. Opt-in AC/DC output restore in CLI watch, the TUI, and the Supervisor app uses Pecron cloud MQTT availability events and the configured control routes. | [`monitor_alerts.py`](https://github.com/attractify-logan/pecron-monitor/blob/main/monitor_alerts.py), [`monitor_rules.py`](https://github.com/attractify-logan/pecron-monitor/blob/main/monitor_rules.py), [`monitor_restore.py`](https://github.com/attractify-logan/pecron-monitor/blob/main/monitor_restore.py) |

See [`model-support.md`](model-support.md) for the exact rated-capacity lookup
table. The source-to-test ledger and implementation status live in
[`design_docs/planning.md`](https://github.com/jsight/unofficial-pecron-api-rs/blob/main/design_docs/planning.md)
in the source repository.

## Build features and ownership

The default Cargo features enable `cli`, `ble`, and `cloud-mqtt`. Wi-Fi TCP and
the typed cloud REST/library code do not require a separate feature. `tui` is
optional and enables the CLI frontend plus Ratatui/Crossterm. `ha-addon` builds
the service binary and enables its required transports. An embedding app can
use `default-features = false` and opt into only the adapters it needs.

Library consumers own the Tokio runtime, credentials, transport selection,
MQTT connection lifetime and monitor scheduling. `Monitor::run_to_channel`
does not spawn hidden tasks. `HomeAssistantBridge` formats messages but does
not own a broker connection; the repository's app package supplies that host.
The CLI and add-on provide their own process-level runtime.

## Product TSL and control IDs

Managed TCP, BLE, and Pecron cloud MQTT writes use the datapoint ID selected
from each device's effective TSL metadata. Complete live metadata wins over a
cached catalog; a sparse live catalog stays authoritative and does not borrow
missing IDs from defaults. A valid empty catalog or unavailable lookup may use
cached metadata and then the standard defaults. A valid empty live catalog can
release an authoritative empty cache saved after a prior malformed response;
an unavailable lookup keeps that fail-closed cache in force. If live metadata
is malformed or partly discarded, a valid nonempty cache may be used; otherwise
writes fail closed. Setup-generated defaults are kept distinct from verified
cached TSL rows so a later malformed response cannot authorize static IDs by
accident.
Explicit writable `controls_json` ID overrides are device-specific, while the
TSL writable/type/range checks remain the authorization boundary.

This malformed-response behavior is intentionally safer than upstream's
current broad exception fallback: `pecron-monitor/cloud_api.py::get_product_tsl`
can collapse a malformed product TSL to an empty result, after which
`constants.py::DEFAULT_CONTROLS` may supply standard write IDs. Rust preserves
catalog completeness with `ProductTslCatalog` and does not restore those IDs
from discarded rows. See the [library API reference](library-api-reference.md)
for the caller-facing catalog contract.

## Model and protocol limits

- Telemetry normalization handles the nested host-packet shape common to
  E1500 models and flat device properties found on E300/E3800 families. Unknown
  fields are retained in raw telemetry. The normalization table is not a
  promise that every TSL property or control exists on every firmware.
- Rated capacity estimates are available only for the model names listed in
  [`model-support.md`](model-support.md). Unknown model names still receive
  status and normalized sensors, but capacity-based empty/full estimates are
  omitted.
- Local Boolean writes use known datapoint-to-TSL mappings. Numeric and enum
  writes try REST first and can fall back to the Pecron MQTT route when REST
  cleanly declines or is unavailable. Float and text writes require a backend
  that supports the property type.
- Cloud polling keeps the upstream minimum REST interval of 63 seconds. The
  normal configured interval is 70 seconds. Local-only and MQTT-cache-only
  operation can use shorter intervals; an MQTT cache still depends on a live
  authenticated session to receive new cloud telemetry. The 63-second floor
  is empirical, and the upstream report says quota behavior can vary by
  region or account. Error 4026 is surfaced as rate-limited and is not retried.
- Model and firmware behavior can invalidate a transport that works on another
  unit. The upstream quirks log reports unusually slow/partial E3600LFP cloud
  MQTT updates, inconsistent E3600LFP local TCP telemetry, and F5000LFP local
  TCP reads and writes that may fail silently. For F5000LFP settings writes,
  use the CLI's explicit REST mode and allow time for cloud read-back to catch
  up. See [`model-support.md`](model-support.md) and the linked upstream quirks
  log before selecting a local path for these models.
- BLE requires a supported host adapter and permissions, plus BlueZ D-Bus on
  Linux. BLE behavior is covered by an injected GATT fake in normal tests;
  actual adapter/device validation remains opt-in. GATT service/characteristic
  layouts may need explicit UUID configuration for unusual firmware.
- Passive LAN discovery is limited to an explicitly selected `/24` or smaller
  IPv4 range and verifies candidates with the local authentication handshake.
  It does not scan every interface or make a control call.
- The TUI has no interactive device controls. Eligible cloud status modes can
  perform the temporary reporting warm-up described in the
  [CLI guide](cli.md#read-status-or-monitor); use the CLI `set` command for
  explicit device writes.
  Hosts that embed `AutomationEngine`, `RestoreManager`, or `AlertManager` must
  explicitly feed snapshots and execute returned actions; these APIs do not
  start background workers.
- Home Assistant energy totals are approximate integrations of observed
  power. Sampling gaps and unavailable channels break continuity; energy is not
  estimated while the process is stopped.

## Verification boundary

Normal Rust tests use synthetic HTTP/TCP peers, fake BLE GATT and MQTT sessions,
and fixture telemetry. They do not contact Pecron cloud services or require a
station. The upstream monitor's
[`tests/README.md`](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/README.md)
separates unit, contract, fixture and opt-in hardware suites; this Rust project
keeps hardware checks opt-in as well. No physical device claim should be
inferred from a hardware-free test pass. The app's Docker image build and
Home Assistant deployment should also be verified on the target host before
using its BLE or Wi-Fi path.
