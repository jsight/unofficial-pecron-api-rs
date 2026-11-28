# Pecron CLI

The `pecron` binary is built by the default `cli` feature. Use `pecron --help`
or a subcommand's `--help` for the available arguments.

## Credentials and configuration

Cloud credentials can be supplied through `PECRON_EMAIL` and
`PECRON_PASSWORD`, `--email` and `--password`, a saved YAML config, or
interactive prompts. Password prompts do not echo. A command that needs cloud
access exits with an error instead of waiting for input when stdin is not a
terminal and credentials are missing.

The config defaults to `~/.config/pecron-monitor/config.yaml`, honoring
`XDG_CONFIG_HOME` on Unix and `APPDATA` on Windows. `--config PATH` and
`PECRON_CONFIG` select another path. `setup` logs in, shows the devices bound
to that account, lets the operator select devices, fetches product TSL and
existing local auth keys, and preserves local address and control mappings from
an earlier config. Leaving the device selection blank selects every
account-bound device; entering keys still selects a subset. Setup preserves an
existing local auth key, fetches product TSL, and discovers local transports
allowed by the selected mode. Wi-Fi discovery probes the detected local `/24`
for TCP/6607 and authenticates candidates before saving an address; unmatched
devices can be assigned a LAN IP manually. Interactive setup can also scan BLE
and match advertisements by device-key suffix. The selected `--mode` is saved
to the config.

Authenticated Wi-Fi addresses found during setup are marked for discovery and
recovery. A manually entered LAN IP stays pinned. If an auto-discovered address
is missing, the monitor scans at startup; after five consecutive TCP connection
failures it may rescan, with at least 60 seconds between scans. A replacement
address is saved only after the Pecron handshake succeeds. If rediscovery
fails, the normal BLE/MQTT/REST fallback order remains available.

If the read-only `getAuthKey` route fails, interactive setup asks before trying
the upstream `regenerateAuthKey` fallback because rotation may invalidate keys
cached by other clients. Noninteractive setup keeps rotation disabled unless
`--regenerate-auth-key` is supplied. `setup --auto` selects every account-bound
device and uses conservative defaults without prompting; it scans Wi-Fi but
does not rotate keys unless explicitly allowed.

The config store restricts files to owner read/write permissions and uses an
atomic replacement. `config show` redacts passwords, local auth keys, alert
tokens and destination URLs. `config validate` checks it without network access
and `config path` prints the resolved location.

## Read and monitor

```sh
pecron devices --json
pecron status --device E1500 --json
pecron status --watch
pecron monitor --mode auto
pecron tsl --device E1500 --writable --json
pecron controls --device E1500
pecron raw --device E1500 --json
pecron diagnose --json
```

`status` gathers one snapshot; `status --watch` and `monitor` poll
continuously. Interactive monitors accept Enter to request a clean shutdown.
For noninteractive use, the process remains active until it receives a process
stop signal. The JSON monitor output includes
normalized telemetry, selected transport, data quality, observation age and
raw fields with sensitive keys removed.

### Optional live dashboard

Build with `cargo build --features tui` to add the `pecron tui` command. It
opens a full-screen Ratatui view over the same multi-device monitor and does
not add terminal dependencies to library-only builds. `--refresh-seconds`
overrides the saved poll interval for this invocation; cloud-enabled modes
still enforce the Pecron REST polling floor.

```sh
cargo run --features tui --bin pecron -- tui
cargo run --features tui --bin pecron -- tui --refresh-seconds 70
cargo run --features tui --bin pecron -- tui --setup
```

The package also defines the `pecron-addon` binary, so Cargo needs the
`--bin pecron` option to choose the CLI when running from this workspace.

If no configured devices are available, `pecron tui` opens an in-TUI account
and device setup flow, then starts the dashboard after saving. Press `s` in
the dashboard to reconfigure. The wizard masks password entry and starts with
all account-bound devices selected; press `Space` to toggle one, `a` to select
all, or `n` to clear the selection. `--setup` opens the wizard before the
dashboard even when a configuration already exists. Canceling reconfiguration
keeps the existing configuration.

The dashboard shows battery, input/output power, temperature, transport,
quality and data age, with separate device detail, source diagnostic and raw
telemetry views. `↑`/`↓` or `j`/`k` changes device focus, `1`–`4` selects a
view, and `Tab` cycles views. Press `p` to pause/resume monitor polling, `r`
to request an immediate poll/retry through configured sources, `?` for the
keyboard guide, and `q` to exit. Low battery, partial, stale and offline
states have text labels so color is never the only cue. This dashboard is
read-only; use the explicit `set` command for device controls.

`diagnose` checks the config, account binding, product catalog and TSL when an
authenticated cloud reader is available. It reports configured Wi-Fi/BLE
readiness and can include monitor source health; it never sends a control.
`controls` lists the properties advertised by product TSL. A local-only config
can use the TSL cache written by `setup`.

## Transport modes

`--mode auto` (the default) enables BLE, Wi-Fi, cloud MQTT and rate-limited REST
fallback according to the configured sources. `--mode cloud` enables MQTT and
REST; `rest` limits cloud reads to REST; `local` uses BLE and Wi-Fi without
cloud requests; `wifi`, `ble`, and `mqtt` select a single source. The command
line mode overrides the config's transport mode. `--no-ble` suppresses BLE for
the current command.

Cloud REST polling retains the library's minimum interval of 63 seconds. A
local-only mode may use a shorter configured interval. The status monitor
keeps the configured device order and reports offline or stale devices rather
than silently substituting an unrelated account device.

When the MQTT session connects, `auto` and `cloud` monitoring temporarily set
the writable cloud TSL property `high_frequency_reporting` to `3` for eligible
online devices, then restore it to `0` after the initial reporting warm-up.
Known no-op E3600 and E3600LFP models and devices already known offline are
skipped. Writes use cloud REST only and do not run in local, REST-only, or
MQTT-only modes. The default warm-up window is 60 seconds; set
`high_frequency_warmup_seconds: 0` in the config to disable it (maximum 3600).
One-shot status restores the setting as soon as collection ends; watch and TUI
restore it when the window expires or monitoring stops.

## Explicit controls

Device control writes are never part of status, setup, diagnostics or control
discovery. In `auto` and `cloud` monitor modes, the transient reporting policy
described above is the only automatic cloud write. Select exactly one device
and specify the desired property/value for a device control:

```sh
pecron set --device E1500 --ac on
pecron set --device E1500 --dc off --json
pecron set --device E1500 --charge-speed 600
pecron set --device E1500 --property charging_current_limit --value 20
```

The CLI loads the device's product TSL and rejects missing, read-only, or
out-of-range properties before routing the write. Interactive use prints the
device identity and exact requested values, then requires the operator to type
`yes`. Scripts must pass `--yes` explicitly. Boolean writes try available BLE,
Wi-Fi and MQTT transports before cloud REST; a backend may only be skipped when
it proves that it sent no command. Numeric controls use a transport that
supports their value type. Results identify the selected transport and whether
the device readback verified the result or the cloud accepted the request.

Model and firmware quirks can override the normal transport preference. In
particular, upstream reports that F5000LFP local TCP settings writes can be
accepted without changing the device and that cloud read-back may take several
minutes to reflect a REST write. Use `--mode rest` for F5000LFP settings
changes, then verify after allowing time for propagation instead of repeating
an apparently stale write. See [`model-support.md`](model-support.md).

`probe` explores a bounded writable integer/enum range and restores the
original value before returning:

```sh
pecron probe --device E1500 --property charging_current_limit \
  --min 0 --max 32 --max-candidates 33
```

The CLI caps probes at 256 candidate writes. TSL range and step metadata are
enforced, every operation has a timeout, and the result is returned only after
the original value has been restored and confirmed. A probe is an explicit
device write workflow and follows the same interactive or `--yes` gate.

## Scripting and completions

Use `--json` for machine-readable responses. Exit codes are stable: 0 for
success, 1 for an operational/configuration failure and 2 for command-line or
noninteractive write-approval errors. Errors are written to stderr. Avoid
passing a password directly in command arguments because other local processes
may be able to inspect a process list.

Generate a completion definition with `pecron completion bash`, `zsh`, or
`fish`; the command prints the script to stdout so it can be saved or sourced
using the shell's normal completion setup.

## Build and platform requirements

From a source checkout, build the default CLI with `cargo build --release`.
Build the CLI with its optional dashboard using `cargo build --release
--features tui`. The GitHub release workflow publishes compressed CLI bundles
for Linux x86_64 and macOS x86_64/arm64 when a matching `vMAJOR.MINOR.PATCH`
tag and versioned changelog entry are prepared. Each bundle contains the
executable, license, changelog, README, examples, and user documentation.

The default `ble` feature uses `btleplug`. On Linux, compile it with a C
toolchain, `pkg-config`, and D-Bus development headers; runtime access requires
a working BlueZ daemon, a Bluetooth adapter, and permission to use the system
D-Bus. On macOS, the operating system provides the CoreBluetooth backend; give
the terminal or app Bluetooth permission in Privacy & Security. Runtime
adapter/device validation is separate from the hardware-free CI tests. The
Home Assistant app image is built through the Supervisor/Docker packaging path
described in [`home-assistant-addon.md`](home-assistant-addon.md).
