# Pecron CLI guide

The `pecron` command is built with the default `cli` feature. Run
`pecron --help` or `pecron <command> --help` for the options available in your
build.

## Install or build

Build from a source checkout:

```sh
cargo build --release
```

The binary is `target/release/pecron` (or `pecron.exe` on Windows). Add the
binary to a directory on your `PATH` if you want to run `pecron` directly. On
Linux, the default BLE feature needs a C toolchain, `pkg-config`, and D-Bus
development headers; runtime BLE needs BlueZ and permission to access the
system D-Bus. See the [library platform notes](library-api-reference.md).
GitHub release bundles are built for Linux x86_64 and aarch64, macOS x86_64
and arm64, and Windows x86_64/MSVC. Each archive is named
`pecron-VERSION-TARGET.tar.gz` and contains the CLI executable (`pecron.exe`
on Windows), license, changelog, README, docs, and examples. See
[`releasing.md`](releasing.md) for the full pipeline and platform requirements.

## Set up an account and devices

Run the interactive setup wizard:

```sh
pecron setup
```

Choose North America (`na`), Europe (`eu`), or China (`cn`) before sign-in.
Press Enter to use the saved region, or North America on first setup.
`--region` and `PECRON_REGION` skip the region prompt.
Setup signs in, lists account-bound devices, selects all of them by default, and
fetches available product metadata and local credentials. Press Enter to keep
all bound devices, or enter comma-separated device keys to select a subset.
Include `manual` to enter a known device key. Setup also offers manual
enrollment when the account list is empty or unavailable. It can check the
product catalog or verify a model you select. A device is added only after
Pecron confirms the product and device pair.
When the account has duplicate device keys, use the displayed
`product_key::device_key` selector to choose the intended product; a bare
ambiguous device key is rejected. The runtime indexes devices by device key,
so select only one account row for a duplicated key; `setup --auto` rejects
such a selection instead of saving a configuration the monitor cannot load.
Setup can also scan for Wi-Fi or BLE devices and lets you enter a Wi-Fi address
manually. It saves the resulting configuration under the platform config
directory; on Linux the default is
`~/.config/pecron-monitor/config.yaml`.

Credentials can come from the saved config, `PECRON_EMAIL` and
`PECRON_PASSWORD`, command-line options, or hidden interactive prompts. Avoid
putting a password in a command argument because it may be visible in the
process list. On Unix, the config file is restricted to owner read/write
permissions; `pecron config show` redacts secret values. Use
`pecron config validate` to check a file without connecting to Pecron.

Interactive CLI and TUI setup can configure Telegram alerts and Home Assistant
MQTT. Skip either prompt to keep the saved settings. New configurations leave
both integrations disabled by default. The Telegram bot token and broker
password are entered privately. Setup writes the broker settings into the YAML
`homeassistant` section. The standalone monitor reads that section. The
Supervisor add-on has its own configuration. See the
[Home Assistant app guide](home-assistant-addon.md).

For the opt-in local hardware-test file, run the source utility from the
repository root with Cargo. It reads
`PECRON_HARDWARE_JSON` or `PECRON_HARDWARE_CONFIG` using the same schema and
preflight validation as the physical test targets, but it never opens Wi-Fi,
BLE, cloud, or broker connections. Positional filters match exact
`device_key` values:

```sh
PECRON_HARDWARE_CONFIG=tests/hardware/devices.local.json \
  cargo run --offline --bin pecron-validate-hardware --
PECRON_HARDWARE_CONFIG=tests/hardware/devices.local.json \
  cargo run --offline --bin pecron-validate-hardware -- YOUR_DEVICE_KEY
```

The command prints the selected entries and their count. Auth and product keys
are replaced with `[REDACTED]`; a requested key with no match exits 1. The
validator checks every enabled entry before applying any output filter, so a
malformed unselected entry still fails preflight.

`pecron setup --auto` selects every bound device and skips the interactive
device-selection and local-discovery questions. For unattended use, credentials
must also be available without prompting through the saved config, environment,
or command-line options. If the account has duplicate device keys, automatic
select-all fails safely; run interactive setup and choose one row for that key.
Key regeneration is opt-in because rotating a local
auth key can invalidate copies held by other clients.
Cloud-capable setup saves account-bound devices even when Pecron cannot supply
a local key. Those devices can use the cloud until a local key is available.
Local-only setup requires a key for each selected device.

On Linux with systemd installed, interactive setup can generate
`pecron-monitor.service.generated` beside the saved config. The unit uses
the selected installed `pecron` binary and the absolute config path. You
can keep the generated file for manual installation. Installing it,
enabling it at boot, and starting it now each have a separate confirmation.
Automatic and JSON setup skip this service step.

## Run with Docker Compose

From the repository checkout, create the standalone config and start the
service. The file `config.local.yaml` is the Pecron CLI configuration.

```sh
pecron --config ./config.local.yaml setup
docker compose up -d --build
docker compose logs -f pecron
docker compose run --rm pecron status
```

Compose mounts the config at `/config/config.yaml` read-only. Set
`PECRON_CONFIG_FILE` on the host to use an existing config. Give the file
owner-only permissions before mounting it so the CLI can read it without
changing permissions. The named volume at `/data` stores the rule state,
output-restore state, and optional Home Assistant energy totals.

Compose uses Linux host networking for LAN discovery and MQTT. If the
container cannot discover your station, set its `lan_ip` to an address
reachable from the container. On Docker Desktop, host networking is
optional and does not expose the host's network interfaces to containers.
With Docker bridge networking, use reachable station and broker addresses.
[Docker host network driver](https://docs.docker.com/engine/network/drivers/host/)

BLE requires a Linux host with a working Bluetooth adapter, BlueZ, and
access to the host system D-Bus socket. For BLE, mount
`/run/dbus/system_bus_socket` into the container at the same path and set
`DBUS_SYSTEM_BUS_ADDRESS=unix:path=/run/dbus/system_bus_socket`. The host
D-Bus policy must allow the container's identity to use BlueZ. The default
Compose service mounts only the config and state volume. Add `--no-ble`
when running on a host where BlueZ is unavailable.
[btleplug Linux requirements](https://github.com/deviceplug/btleplug#linux)

## Read status or monitor

```sh
pecron devices
pecron status --device E1500
pecron status --watch
pecron monitor
```

`--device` prefers an exact key, then an exact configured or displayed name,
then a partial match. Matching ignores letter case and surrounding spaces in
the selector. Ambiguous exact matches are rejected. Control commands require
an explicit selector that matches one device.

Use `--json` for machine-readable output. `status` collects one snapshot;
`status --watch` and `monitor` continue polling until stopped. The status
includes normalized readings, source, freshness, and the raw telemetry map.
Status JSON does not redact that map, so review it before sharing. The
`diagnose` and `raw` commands redact known credential fields.

```sh
pecron --mode wifi --device E1500 raw
pecron --mode rest raw --rest-envelope
```

`raw` uses the configured monitoring routes and prints JSON keyed by
`product_key::device_key`. Each record includes its transport source,
telemetry quality, mapped and unmapped fields, and the raw readings. An
empty collection prints `{}`. Use `--rest-envelope` in a mode that allows
cloud REST to inspect the business-attributes response, including its
vendor metadata. Raw collection skips reporting warm-up, control rules,
and alert delivery.

### Publish to Home Assistant

Set `homeassistant.enabled: true` to start the Home Assistant bridge during
`pecron monitor`, `pecron status --watch`, or the TUI. To enable it for a
single monitoring session, run `pecron monitor --homeassistant`. The flag
uses the broker in the saved configuration or `localhost` when no host is
configured. A one-shot `status` or `raw` collects telemetry without starting
the bridge.

```yaml
homeassistant:
  enabled: true
  mqtt_host: broker.example.net
  mqtt_tls: true
  mqtt_user: pecron
  retry_interval: 60
```

Use setup to save the broker password privately. TLS verifies the broker
certificate and uses port 8883 by default. Plain MQTT uses port 1883.
Discovery exposes controls advertised as writable by the registered station
catalog. The Home Assistant broker is independent of the selected Pecron
transport, so local Wi-Fi and BLE monitoring can publish to Home Assistant
without Pecron cloud access.

Ctrl-C stops normal polling and one-shot collection. On Unix, SIGTERM runs
the same cleanup, including reporting reset and MQTT disconnect. The TUI
restores the terminal when it exits. In an interactive plain monitor, Enter
also stops polling.

When an MQTT session connects in `auto` or `cloud` mode, the CLI temporarily
sets the writable `high_frequency_reporting` property to `3` for eligible
online devices and restores it to `0` after the reporting warm-up. The default
window is 60 seconds. Set `high_frequency_warmup_seconds: 0` to disable it.
Existing Python monitor configs can use `high_freq_warmup_seconds`. Use one
spelling per config. The maximum is 3600 seconds. This does not run in local,
REST-only, or MQTT-only modes. One-shot status restores the value when
collection ends; watch mode and the TUI restore it when the window ends or
monitoring stops. Configured control rules may also write device settings when
their match conditions are met. Rules are evaluated during one-shot status,
watch/monitor, and TUI snapshots, and use the configured control backends; see
[`alerts.md`](alerts.md). Review enabled rules before running a monitor where
device writes are not expected.

The default `--mode auto` tries configured local BLE and Wi-Fi sources before
cloud MQTT and REST. Other modes include `cloud`, `rest`, `local`, `wifi`,
`ble`, and `mqtt`; pass `--mode` to override the saved choice. Cloud REST
requests keep a 63-second minimum interval. See
[`parity-and-limitations.md`](parity-and-limitations.md) for source details and
[`model-support.md`](model-support.md) for model-specific behavior.

In the device's YAML configuration, `ble: false` disables BLE and keeps
any saved `ble_address` for later use. Omitting `ble` enables BLE when an
address is saved. `ble: true` also allows BLE discovery by device identity
when no address is saved. Use `--no-ble` to disable BLE for the entire run.

If cloud login or device resolution fails in automatic mode, monitoring can
continue from cached local configuration when every selected device has its
product/device keys, local auth key, and a usable LAN or enabled BLE transport.
The CLI retries cloud recovery every `cloud_retry_interval` seconds (default
`300`; set it to `0` to retry on each monitor cycle). `--no-ble` and builds
without the `ble` feature make BLE-only cached devices ineligible for this
fallback. Explicit cloud-only modes still report cloud startup errors.

`mqtt_reconnect_interval` sets the minimum seconds between Pecron MQTT
attempts after the broker rejects a connection. It defaults to `60`. Set it
to `0` to use the regular reconnect backoff for those failures as well.

## Diagnose a connection

```sh
pecron diagnose --json
pecron config path
pecron controls --device E1500
pecron tsl --device E1500 --json
```

The human-readable `controls` catalog includes option labels for enum fields
when the product TSL supplies them. For known Pecron enum codes with missing
labels, it uses the same built-in label table as the original monitor; unknown
enum codes remain unlabeled. JSON output keeps the raw TSL metadata shape.

Diagnostics report config, cloud access (when credentials are available), and
configured transport readiness. They do not issue device controls. A complete,
nonempty live TSL takes precedence over the configured cache; a nonempty cache
is used as supplied, including when sparse. A valid empty TSL response or an
unavailable lookup can use the cache and then the standard writable-control
catalog. An incomplete or malformed live TSL can use a nonempty cache, but it
fails closed when no valid cached metadata exists; it never restores static
write IDs from rows discarded during parsing. A nonempty malformed cache also
fails closed. Setup records when cached rows were synthesized from defaults so
they cannot be mistaken for verified metadata after a later malformed response.
A fresh valid empty response follows upstream's cache/default fallback and can
release a fail-closed empty cache left by an earlier malformed response; an
unavailable lookup does not release that saved protection.

## Issue an explicit control

Use `pecron set` for a one-off device control. Choose exactly one device and
an explicit property and value.

```sh
pecron set --device E1500 --ac on
pecron set --device E3800 --property ups_start_charge_value_as --value 80
```

Interactive writes display the target and require typing `yes`. Scripts must
pass `--yes`. The CLI checks the product TSL for writable status and range
limits before sending. For numeric controls, a decoded REST command decline
or an unavailable REST route can fall back to cloud MQTT. Rate limits, HTTP
errors and unreadable responses end the attempt and return an error.
An AC or DC alias advertised as a numeric switch follows that route order.
It sends a JSON boolean over REST and `0` or `1` over MQTT using the
selected product's datapoint ID.

After an AC or DC alias write, human-readable output includes one bounded
status observation of both switches. An unobserved switch is shown as
`unavailable`. The observed states can differ from the requested values.
MQTT can wait up to five seconds for fresh switch data after sending its
status request. `--json` continues to emit the control result array.

Numeric probing is an explicit write workflow that reads the original value,
tries a bounded range, then attempts to restore and verify the original value:

```sh
pecron probe --device E3800 --property ups_start_charge_value_as --min 78 --max 80
```

It is capped at 256 candidates and requires the same interactive confirmation
as `set` (scripts need `--yes`). If interruption occurs before a candidate
could reach the device, the report shows `restoration: "not_needed"`.
When a candidate may have reached the device, the CLI awaits restoration.
Allow it to finish: an abrupt process exit or
connection failure can prevent restoration, and an unconfirmed restoration
returns an error. Read the [model-specific control notes](model-support.md)
before changing settings on a model with reported firmware quirks.

## Optional terminal dashboard

The Ratatui dashboard is enabled with `--features tui`. It includes its own
first-run setup wizard and does not offer interactive device controls. In cloud
`auto` and `cloud` modes, it still uses the temporary reporting adjustment
described above. See the [TUI guide](tui.md) for build, setup, navigation,
polling, and keyboard commands.

## Scripts and completions

Pass `--json` for machine-readable output. Successful commands exit `0`,
operational/configuration failures exit `1`, and CLI usage or missing
noninteractive write approval exits `2`; errors go to stderr. Generate shell
completion definitions with `pecron completion bash`, `zsh`, or `fish`; the
command prints the definition to stdout.

## More detail

- [Alerts](alerts.md)
- [Automation and output restore](automation-and-restore.md)
- [Model support](model-support.md)
- [Parity and limitations](parity-and-limitations.md)
- [Home Assistant app](home-assistant-addon.md)
- [Library embedding](library-api.md)
