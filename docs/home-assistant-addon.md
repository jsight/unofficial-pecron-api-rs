# Home Assistant app

This repository is also a Home Assistant app (formerly called an add-on). Its
Supervisor metadata is in the repository root `config.yaml`; the container is
built from the root `Dockerfile` so the Rust crate can be compiled directly.
The image supports `amd64` and `aarch64` and is built with the `ha-addon`
feature, which includes Wi-Fi TCP, BLE, cloud REST, cloud MQTT, and the Home
Assistant MQTT bridge.

## Configure

1. Add this repository as a local app repository. The Supervisor builds the
   pinned Rust source and Home Assistant base image from the repository root.
2. Set the Home Assistant MQTT broker host and port in `homeassistant`. Because
   this app uses host networking, use an address reachable from the host
   network; a Docker-only alias such as `core-mosquitto` may not resolve there.
   Configure broker credentials as a pair when authentication is enabled. Set
   `mqtt_tls` to enable certificate-verified TLS (default port 8883); without
   TLS, use a trusted local network and the broker's plain MQTT port (default
   1883).
3. Add each station with its exact `product_key` and `device_key`. Cloud modes
   also require the Pecron account email and password. Local Wi-Fi needs the
   station's LAN IP and its existing local auth key. BLE needs an existing
   local auth key and, when discovery is ambiguous, the BLE address.
4. Start the app. It publishes MQTT discovery and state, then accepts only
   commands advertised by the station's writable TSL catalog.

For local-only mode, cloud TSL lookup is intentionally disabled. If you want
HA command entities in that mode, paste a JSON array of TSL properties into
the device's optional `tsl_cache_json` setting. The fields used by command
validation are `code`, `name`, `data_type`, `sub_type`, and `writable`; include
`enum_values` or `int_spec` for selects and bounded numeric controls. The
optional `controls_json` field can supply the same custom control mapping
overrides used by the library.

For F5000LFP settings writes, select `rest_only` in the app's `transport`
option. Upstream reports that F5000LFP local TCP reads may return no fields
and local writes may be accepted without changing the setting; an immediate
cloud read-back may also remain stale for several minutes. `rest_only` applies
to every configured device in this app instance. See
[`model-support.md`](model-support.md) for the source report and model caveats.

## Network and host access

The app uses host networking, matching the upstream monitor's Docker guidance,
for direct station TCP connections and local network visibility. Configure
explicit device addresses; the service does not scan the whole LAN at startup.
The Supervisor app also mounts the host D-Bus system socket read-only so
BlueZ-backed BLE can be used. BLE requires a working host Bluetooth adapter
and BlueZ service. Wi-Fi/cloud/MQTT modes do not use the Bluetooth API, but the
Supervisor metadata must grant the D-Bus mount to support the BLE feature.
No privileged mode, raw USB access, full host access, or extra Linux
capabilities are requested.

The MQTT broker must be reachable at the configured host and port. The app
uses MQTT for Home Assistant discovery/state/commands and opens Pecron's
authenticated cloud MQTT-over-WebSocket session only when the selected
transport uses it.

## Persistent data and health

Supervisor's private `/data` mount stores an owner-only `config.yaml`, energy,
rule, and output state files, plus a secret-free `health.json`. The container
health check succeeds only while the latest monitor cycle is recent and
healthy. Do not put credentials in the image, build arguments, or source tree;
enter them through the Supervisor options form or `!secret` references.

The Rust service logs lifecycle events and sanitized error classes. It does
not log account passwords, MQTT passwords, BLE keys, access tokens, raw
command payloads, or full HTTP errors.

## Build and hardware checks

The Supervisor builds the image from this repository's root context. A plain
multi-architecture build can be checked with:

```sh
docker buildx build --platform linux/amd64 -t pecron-addon:local .
docker buildx build --platform linux/arm64 -t pecron-addon:local-arm64 .
```

Those image checks do not require Pecron credentials or hardware. Verify BLE
and Wi-Fi behavior on the target Home Assistant host with a configured device;
these hardware checks remain opt-in.

## Upstream behavior references

There is no upstream Supervisor app. This packaging follows the behavior and
deployment expectations in `pecron-monitor`'s README Docker/systemd/HA
sections, `Dockerfile`, `docker-compose.yml`, `monitor_cloud.py`,
`monitor_polling.py`, `ha_bridge.py`, `ha_discovery.py`, and `ha_state.py`.
The corresponding no-hardware behavior contracts are covered upstream by
`tests/unit/test_ha_connection.py`, `test_ha_discovery_republish.py`,
`test_ha_state_output.py`, `test_entity_categories.py`,
`test_ha_command_dispatch.py`, `test_command_subscriptions.py`,
`test_ha_energy_sensors.py`, `test_setup_security.py`, and
`tests/contract/test_sensor_fields.py`.

Home Assistant app metadata and options follow the official [app
configuration reference](https://contributors.home-assistant.io/apps/reference/configuration/)
and [options guide](https://contributors.home-assistant.io/apps/guides/options/).
