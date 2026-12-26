# Pecron Monitor Home Assistant app

This app publishes Pecron station telemetry through Home Assistant MQTT
discovery, provides TSL-guarded switch/control entities, and can send the
configured low-battery alerts. It uses the same Rust library APIs as the CLI
and embeddable library.

## Required setup

- Enter a reachable MQTT broker hostname or IP. Host networking is enabled for
  direct local Pecron connections, so a container-only hostname may not
  resolve. Set the port explicitly when it differs from 1883 (or 8883 with
  TLS).
- Leave the MQTT username empty for anonymous access. With a username, an
  omitted password is sent as an empty password. Set `mqtt_tls` when the
  broker supports certificate-verified TLS.
- Add every station by its exact Pecron product key and device key. Pecron
  cloud modes require account email and password. Wi-Fi TCP requires a LAN IP
  and existing 16-byte Base64 local auth key. BLE requires that key and a
  working BlueZ adapter; set the address if multiple Pecron advertisements are
  present.
- Keep credentials in Supervisor's password fields or Home Assistant
  !secret values. The app stores its private runtime copy under /data with
  owner-only permissions.

For local-only mode, cloud TSL lookup is disabled. If no cache is configured,
the app uses the standard writable-control catalog. A nonempty configured
`tsl_cache_json` array is used as supplied, including when sparse. An empty
array is treated as unavailable metadata and selects the defaults; a nonempty
malformed array fails closed without granting default write access. Include
`code`, `name`, `data_type`,
`sub_type`, and `writable`; add `enum_values` or `int_spec` for select or
bounded numeric controls. `controls_json` optionally provides custom datapoint
mappings.

The app mounts host D-Bus read-only so the BLE backend can communicate with
BlueZ. It requests no privileged mode, full host access, USB access, or extra
Linux capabilities. /data retains its generated configuration and energy
counters across restarts. The add-on clears the previous process's health
heartbeat at startup and writes a new one after a monitor cycle completes.

See docs/home-assistant-addon.md for build, network, troubleshooting, and
upstream behavior references.

See docs/releasing.md for CI coverage and versioned release instructions.
