# Model support

This page separates rated-capacity estimates from sensor and transport
behavior. A capacity match enables the monitor's rated-capacity display and
derived time-to-empty/time-to-full estimate; it does not guarantee that a
specific model exposes every sensor, TSL property, port, or control.

## Rated battery capacity

The values below are the current `battery_capacity_wh` lookup in
[`src/monitor.rs`](https://github.com/jsight/unofficial-pecron-api-rs/blob/main/src/monitor.rs).
Matching ignores spaces and punctuation and is case-insensitive.

| Model identifier | Rated capacity |
| --- | ---: |
| `E300LFP` | 288 Wh |
| `E500LFP` | 576 Wh |
| `E600LFP` | 614 Wh |
| `F1000LFP` | 1,004 Wh |
| `E1000LFP` | 1,024 Wh |
| `E1500LFP` | 1,536 Wh |
| `E2000LFP` | 1,920 Wh |
| `E2400LFP` | 2,048 Wh |
| `F3000LFP`, `E3600`, `E3600LFP` | 3,072 Wh |
| `E3800LFP` | 3,840 Wh |
| `F5000LFP` | 5,120 Wh |

The lookup is intentionally finite. An unlisted product still receives any
normalized telemetry it provides, but it shows unknown capacity and omits
capacity-based estimates. Estimates use observed battery percentage and net
battery power; losses, temperature, usable capacity and changing load make
them approximate.

## Telemetry shapes

`DeviceTelemetry` normalizes known fields from cloud REST, cloud MQTT, local
Wi-Fi TCP and BLE. It resolves battery percentage, positive voltage,
temperature/current, charge state, AC/DC input and output power, switches,
remaining times, status and external battery packs. E1500-style nested
host-packet payloads and flatter E300/E3800-style payloads are covered. When a
total power value is absent or zero, AC/DC components can supply the total.
Zero and negative voltage placeholders are ignored. Unrecognized fields remain
available in `DeviceTelemetry::raw` and are not converted into guessed
controls.

This field support follows the upstream monitor's
[`test_device_status_inference.py`](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_device_status_inference.py),
[`test_telemetry_field_detection.py`](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_telemetry_field_detection.py),
[`test_total_power_fallback.py`](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_total_power_fallback.py),
[`test_voltage_filter.py`](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_voltage_filter.py),
and [`tests/contract/test_sensor_fields.py`](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/contract/test_sensor_fields.py).

## Local protocol notes

The Wi-Fi client uses the encrypted Pecron TTLV protocol on TCP/6607. The BLE
client discovers advertisements with the upstream `QUEC_BLE` prefix and uses
the configured device address or a unique device-key suffix. `E3600` and
`E3800` model families use bounded multi-packet collection/retry timing, but
that protocol support does not mean every firmware supplies useful local
telemetry. See [`parity-and-limitations.md`](parity-and-limitations.md) and the
upstream [`known-pecron-api-quirks.md`](https://github.com/attractify-logan/pecron-monitor/blob/main/docs/known-pecron-api-quirks.md)
for hardware-specific transport caveats.

## Known model and firmware quirks

E3600/E3600LFP and E3800LFP cloud MQTT telemetry can arrive in partial,
alternating packet shapes. This library merges partial MQTT maps, but it does
not try to change `high_frequency_reporting`. The upstream monitor reports
that E3600/E3600LFP firmware ignores that setting, while E3800LFP responds to
it; packet cadence varies by firmware and account. Do not infer a guaranteed
refresh rate from the configured poll interval while using an MQTT cache.

Local TCP evidence also differs by model. Upstream hardware testing confirms
multi-packet E3800LFP reads, but its latest quirks note describes normal
E3600LFP local telemetry as inconsistent and not yet verified. Treat E3600LFP
local status as experimental and prefer cloud telemetry when available.
F5000LFP can return full telemetry over local TCP, with intermittent empty
responses even after a successful handshake. The monitor tries one fresh
session after an empty read. For Wi-Fi diagnostics, use
`pecron --mode wifi -v status`. Some F5000LFP units accept local settings
writes without applying them. For F5000LFP settings writes, select
REST explicitly (for example, `pecron set --mode rest ...`) and verify again
after allowing for cloud propagation; do not blindly repeat a write after an
immediate stale read-back. These are upstream hardware observations, not
claims that every unit or firmware behaves identically. See the upstream
[`known-pecron-api-quirks.md`](https://github.com/attractify-logan/pecron-monitor/blob/main/docs/known-pecron-api-quirks.md)
entries for E3600LFP/E3800LFP telemetry, E3600LFP local TCP, F5000LFP local TCP,
and delayed F5000LFP REST setting updates.

## TSL and controls

Product TSL data remains the authority for a property's type, writable flag,
enum values and integer bounds. The library preserves unknown TSL fields and
rejects read-only or invalid values before dispatch. Local datapoint mappings
cover a finite set of known controls. If no mapping exists, use an available
cloud REST route or provide an application-specific backend; do not infer a
local datapoint ID from a sensor name. The upstream
[`test_tsl_gating.py`](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_tsl_gating.py)
and API [`test_models.py`](https://github.com/jsight/unofficial-pecron-api/blob/main/tests/test_models.py)
are reference contracts for TSL behavior.

### E1000LFP AC charging power

Home Assistant maps the E1000LFP charging indexes `0` through `3` to
`25%`, `50%`, `75%`, and `100%`. Discovery offers the steps allowed by
the selected writable TSL, and commands accept a listed percentage or raw
index. The product key or normalized model name identifies the station even
when its display name is customized.

### WB12200 Home Assistant discovery

The bridge publishes the WB12200 charging and discharge limits, heating
mode, fault alarm, and beep state. Beep/Voice Alert uses a read-only MQTT
binary sensor with the upstream unique ID and state template. The bridge
clears the legacy switch discovery topic because Home Assistant requires a
command topic for MQTT switches.
[MQTT binary sensor](https://www.home-assistant.io/integrations/binary_sensor.mqtt/)
· [MQTT Switch schema](https://www.home-assistant.io/integrations/switch.mqtt/#command_topic)
