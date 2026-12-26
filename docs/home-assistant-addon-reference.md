# Home Assistant app reference

This reference keeps the deployment and implementation details out of the
[task-based app guide](home-assistant-addon.md).

## Broker and transport options

The app uses the configured Home Assistant MQTT broker for discovery, state,
commands, and retained availability. Host networking is enabled, so `mqtt_host`
must resolve from the host network. Supply `homeassistant.mqtt_user` for
broker authentication and add `mqtt_password` if required. An omitted or
empty username selects anonymous MQTT and any password is ignored. With a
username and an empty or omitted password, the CONNECT packet contains a
zero-length password. Certificate-verified TLS is controlled by
`homeassistant.mqtt_tls`; it defaults to off. The default broker port is 1883
without TLS and 8883 with TLS.

`homeassistant.retry_interval` defaults to 60 seconds and accepts a
positive whole number of seconds. Until the first successful broker
connection, the app waits at least this long between attempt starts. After
an established session drops, the first retry waits one second and later
failures double the delay up to this same limit. A successful CONNACK
resets that backoff. The app reconnects through a single MQTT event loop
and stays responsive to shutdown during the wait.

`transport` can be `automatic`, `cloud_only`, `local_only`, `wifi_only`,
`ble_only`, `mqtt_only`, or `rest_only`. Cloud modes need Pecron account
credentials. Wi-Fi needs the station's LAN IP and local auth key; BLE needs its
local auth key and may need a Bluetooth address. The cloud REST status poll
floor is 63 seconds even though the configured poll interval accepts shorter
values for local or MQTT-only operation.

In automatic mode, if login or account lookup fails and every configured
station has a local source, the app keeps polling locally and retries Pecron
cloud access. Set `cloud_retry_interval` to change the default 300-second gap
or set it to zero to use the poll interval. Explicit local transport modes
skip cloud recovery.

The app uses Pecron's cloud MQTT session only for modes that select it. This
cloud connection is separate from the Home Assistant MQTT broker connection.

In automatic and cloud-only modes, a Pecron MQTT connection at startup can
temporarily increase reporting for eligible online stations. The reporting
window defaults to 60 seconds. Set `high_frequency_warmup_seconds` to `0` to
disable it or set a duration up to 3600 seconds. The app restores normal
reporting when the window ends or the app shuts down.

## Local-only command catalog

Local-only mode does not fetch TSL metadata from the Pecron cloud. When live
TSL and cache resolution provide no entries, the app supplies the upstream
`DEFAULT_CONTROLS` catalog, including standard AC, DC, UPS, and auto-dim
commands. A nonempty live TSL takes precedence over the configured cache; a
nonempty cache is used as supplied, including when intentionally sparse. An
empty cache array is treated as unavailable metadata and uses defaults. A
nonempty cache whose rows are malformed fails closed and does not grant default
write controls. Set `tsl_cache_json` to a JSON array of property definitions to
supply product-specific or custom metadata. Command validation uses `code`,
`name`, `data_type`, `sub_type`, and `writable`; select and bounded numeric
controls may also need `enum_values` or `int_spec`. `controls_json` can provide
datapoint mappings for custom controls. During cloud operation, a complete
nonempty live catalog wins over this cache even when sparse; a malformed live
catalog can use nonempty valid cache rows, otherwise controls fail closed. A
valid empty live catalog follows the upstream cache/default fallback and can
release an authoritative empty cache saved after an earlier malformed response;
an unavailable lookup keeps that protection in place.

## Energy Dashboard

1. Set `homeassistant.energy_sensors` to `true` in the app options, save, and
   restart the app. This option defaults to `false`.
2. On the station's MQTT device page, find **AC Input Energy**, **AC Output
   Energy**, and **DC Output Energy**. Supported power stations publish these
   cumulative sensors in `kWh` with `device_class: energy` and
   `state_class: total_increasing`.
3. Open **Settings → Dashboards → Energy**. Add the relevant sensors on the
   **Electricity** tab. For example, choose **Individual electrical devices**
   to track a station's AC or DC output and select its energy entity. Choose
   an input category only when it represents the source you actually measure.
   [Home Assistant Energy Dashboard setup](https://www.home-assistant.io/docs/energy/#setting-up-the-energy-dashboard)

The app resumes totals from `/data/energy-state.json` on restart. If you
manage the app process environment, `PECRON_ENERGY_STATE_PATH` takes
precedence. Use a path on persistent storage to keep the totals across
restarts. An unreadable file or invalid JSON logs a warning and starts the
counters empty. Set `homeassistant.energy_max_gap_seconds` if valid readings
normally arrive farther apart than the default 1800 seconds. Integration
starts with a new sample after startup or a source event gap and skips
intervals over the gap limit. Only fresh packets supply power samples. An
omitted field leaves its channel's previous sample in place, while an
explicitly unavailable reading breaks continuity for that channel.
The totals are estimates based on observed power and depend on telemetry
cadence and coverage.

**Total PV Energy**, where available, is a separate device-reported counter.
The app does not derive DC input energy. If you need a counter for another
power channel, or leave the built-in counters disabled, create an **Integral**
helper in **Settings → Devices & services → Helpers**. Select a Pecron power
sensor measured in `W`, set the metric prefix to `k`, and the integration time
to `h`. For step-like loads, select the left method. The YAML equivalent below
uses an example entity ID. Replace it with your sensor's actual entity ID.
[Home Assistant Integral helper](https://www.home-assistant.io/integrations/integration/)

```yaml
sensor:
  - platform: integration
    source: sensor.pecron_ac_output_power
    name: Pecron AC Output Energy
    unit_prefix: k
    unit_time: h
    method: left
```

Add the helper's resulting `kWh` entity in step 3. If the station reports
**Total PV Energy** and it measures your solar production, select that entity
under the solar production settings.

## State, alerts, and health

Supervisor's private `/data` mount stores the app's `config.yaml` and a
secret-free `health.json`; config permissions are restricted on Unix. Configured automation
rules run in the managed add-on lifecycle: `init` rules run during startup and
telemetry rules run on usable observations. A rule `set_state` action writes
state only when a value changes. The add-on stores rule state at
`/data/rule-state.json`; `PECRON_RULE_STATE_PATH` overrides this path. The
app stores snapshots in `/data/output-state.json` when
`restore_outputs_after_shutdown.enabled` is set. Restore needs Pecron cloud
MQTT to observe station offline and recovery events. `PECRON_STATE_PATH`
overrides the default path. [Output restore options](automation-and-restore.md#snapshot-and-restore-behavior)

The container health check looks for a heartbeat from a recently completed
monitor cycle. The app counts unavailable stations separately, and the health
check runs independently of the Home Assistant MQTT connection. The default
freshness limit is the longer of 300 seconds and the configured poll interval
plus 60 seconds. A positive `PECRON_ADDON_HEALTH_MAX_AGE_SECONDS` overrides
that limit. The supported Supervisor poll interval is 5–3600 seconds, so a
healthy cycle remains fresh throughout the configured cadence. On process
startup, the previous heartbeat is removed; health becomes successful again
after the first completed monitor cycle. Missing, malformed, unhealthy,
future-dated, or expired heartbeat data fails the health check. The heartbeat
is runtime liveness state and is not preserved across restarts.

Alert options include a low-battery threshold and per-device cooldown, with
Telegram, ntfy, and webhook channels disabled by default.

The app logs lifecycle events and sanitized error classes. It does not log
account or broker passwords, BLE keys, access tokens, raw command payloads, or
full HTTP errors. Credentials should be entered in Supervisor options or via
`!secret` references rather than committed to source.

## Build and hardware checks

The Supervisor builds from the repository root. Image builds do not need Pecron
credentials or hardware:

```sh
docker buildx build --platform linux/amd64 -t pecron-addon:local .
docker buildx build --platform linux/arm64 -t pecron-addon:local-arm64 .
```

BLE and Wi-Fi validation on the Home Assistant host requires an actual station
and remains opt-in. The app mounts the host D-Bus system socket read-only for
BlueZ-backed BLE. Wi-Fi/cloud/MQTT modes do not call the Bluetooth API; the
metadata grants the mount for BLE-capable deployments. The app does not request
privileged mode, raw USB access, full host access, or extra Linux capabilities.

## Upstream behavior and checks

There is no upstream Supervisor app. Packaging follows the README deployment
guidance, Dockerfile, `monitor_cloud.py`, `monitor_polling.py`, `ha_bridge.py`,
`ha_discovery.py`, and `ha_state.py` in pecron-monitor. Relevant upstream
hardware-free tests include `tests/unit/test_ha_connection.py`,
`test_ha_discovery_republish.py`, `test_ha_state_output.py`,
`test_entity_categories.py`, `test_ha_command_dispatch.py`,
`test_command_subscriptions.py`, `test_ha_energy_sensors.py`,
`test_setup_security.py`, and `tests/contract/test_sensor_fields.py`.

Home Assistant app metadata follows the official [configuration
reference](https://contributors.home-assistant.io/apps/reference/configuration/)
and [options guide](https://contributors.home-assistant.io/apps/guides/options/).
For local installation, use the official [first app tutorial](https://contributors.home-assistant.io/apps/first-app/) and [how apps work](https://contributors.home-assistant.io/apps/how-apps-work/) guide.
