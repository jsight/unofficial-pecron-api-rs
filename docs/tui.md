# Pecron TUI guide

The optional full-screen dashboard is included with the `tui` Cargo feature.
It uses the same monitor and setup flow as the CLI, but has no interactive
device-control commands. Cloud-enabled monitoring may still perform the
temporary reporting adjustment described in the [CLI guide](cli.md).

## Build and start

From a source checkout:

```sh
cargo build --release --features tui
./target/release/pecron tui
```

On Windows, run `.\target\release\pecron.exe tui` from PowerShell.

Cargo selects the `pecron` binary by default:

```sh
cargo run --features tui -- tui
```

Use `pecron tui --help` to see refresh and setup options. To launch the setup
wizard before opening the dashboard, run `pecron tui --setup`.

## First-run setup

If no config file exists or the saved config has no devices, the TUI opens its
account and device setup wizard. An invalid config must be corrected before
the wizard can start. Password input is masked, and all account-bound devices
are selected by default. Use `Space` to toggle the focused device, `a` to select
all devices, and `n` to clear the selection. Press `Enter` to continue to the
next screen. Press `m` to add a device key manually. Setup offers manual
entry automatically when the account list is empty or unavailable. Choose a
catalog model or let setup look for verified matches before saving the device.
The poll-interval screen chooses the saved cadence. If the account lists the
same device key under multiple products, deselect all but one row for that key
before continuing. The wizard fetches metadata and offers separate Wi-Fi LAN
and Bluetooth scans when available. Press `Y` to scan or `Enter` to skip.
The LAN screen accepts an IPv4 or IPv6 address for any device that still has
no address. Saved addresses are kept. Press `Esc` to cancel setup without
saving.

Once setup saves the configuration, press `Enter` on the completion screen
to open the dashboard. Press `s` in the dashboard to reconfigure later.
Device selection preserves each row's product and device key together, so
duplicate device keys remain tied to the selected account device.

## Navigate and poll

- `↑`/`↓` or `j`/`k`: change the selected device.
- `1`–`4`: select dashboard, details, source diagnostics, or raw telemetry.
- `Tab`: cycle through dashboard, details, and source diagnostics.
- `p`: pause or resume monitor polling.
- `r`: request an immediate poll through the configured sources.
- `?`: show the keyboard guide.
- `q`: exit.

The dashboard displays battery, power, temperature, connection source,
freshness, and data quality. Offline, stale, and partial states have text
labels as well as colors. The TUI does not offer interactive device controls;
use the explicit `pecron set` command for those writes. In cloud-enabled `auto`
or `cloud` mode,
monitoring may still temporarily adjust `high_frequency_reporting` and restore
it after the warm-up. The default is 60 seconds; set
`high_frequency_warmup_seconds: 0` in the config to disable it. See the
[CLI guide](cli.md) for this behavior and for controls, setup, and diagnostics.
