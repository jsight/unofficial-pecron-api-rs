# Contributing

## Report a bug

Open a GitHub issue with the smallest sequence that reproduces the problem,
what you expected, and what happened. Include:

- The output of `pecron --version` and where you installed it. For a source
  build, include the commit and relevant Cargo features, such as `tui`.
- The station model and firmware version if available, the OS and architecture,
  and the transport. For automatic mode, include the source that worked or
  failed, such as Wi-Fi TCP, BLE, Pecron cloud MQTT, or cloud REST. For a Home
  Assistant issue, say whether the failure was on the Pecron connection or the
  Home Assistant MQTT broker, if known.
- The command or app steps with identifiers and credentials replaced by
  placeholders. Include the first relevant error and say whether it happens
  every time, only after reconnecting, or only after a long run.

[Project issues](https://github.com/jsight/unofficial-pecron-api-rs/issues)

### Collect and redact diagnostics

```sh
pecron --version
pecron diagnose --help
pecron diagnose --json > pecron-diagnostics.json
```

The first two commands work without credentials or hardware. The last command
checks configured transports and can connect to a station or Pecron cloud. It
does not issue output controls. Start with the relevant part of its JSON report
and check it before sharing. Replace device and product keys, device names,
account identifiers, LAN IPs, Bluetooth addresses, and other identifying
values with placeholders such as `DEVICE_1` or `REDACTED`. Remove passwords,
local auth keys, access tokens, broker credentials, and full config files from
attachments. Keep the error type, source, model, and failing field names.

This synthetic excerpt shows which values to replace in a device entry.

```json
{
  "name": "REDACTED",
  "product_key": "PRODUCT_1",
  "device_key": "DEVICE_1",
  "configured_model": "E300LFP",
  "local_auth_key_configured": true,
  "selected_transport": "wifi"
}
```

Use `pecron raw --help` to find a raw inspection command if a telemetry or TSL
field looks wrong. Both `diagnose` and `raw` redact known credential fields.
`status --json` includes the raw telemetry map, so share a small reviewed
excerpt only when the bug depends on that payload. Apply the same review to
verbose logs and app logs. [CLI diagnostics](docs/cli.md#diagnose-a-connection)

For a vulnerability, use private reporting under the repository's **Security**
tab if available. Otherwise, ask the maintainer for a private contact with a
short public request containing no vulnerability details.
[GitHub private reporting guide](https://docs.github.com/en/code-security/how-tos/report-and-fix-vulnerabilities/report-privately)

## Submit a change

1. Create a branch and keep the change focused. For a parity fix, identify the
   upstream code and tests that establish the expected behavior.
2. Run the hardware-free checks for the affected area. Linux builds with BLE
   need D-Bus development headers and `pkg-config`. The automated tests use
   local fixtures and fakes, including peers on loopback.

   ```sh
   cargo fmt --all -- --check
   cargo test --locked --all-features
   cargo check --locked --no-default-features --lib
   ```

3. Note user-visible changes in `CHANGELOG.md`. Open a pull request against
   `main` with the reason for the change, the checks run, and any device or
   platform cases left unverified.

The normal suite skips physical tests. Run those separately only if you have
opted in with a local device configuration. Keep that configuration and its
credentials out of commits, logs, and fixtures. See the
[test guide](tests/README.md#collection-and-opt-in-boundary) and
[release workflow](docs/releasing.md).
