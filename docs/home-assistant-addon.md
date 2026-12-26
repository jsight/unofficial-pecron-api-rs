# Home Assistant app guide

This checkout builds a Home Assistant OS app that monitors Pecron stations and
publishes their state through the Home Assistant MQTT integration. The app
package and configuration schema are in the repository root.

## Install and configure

1. On Home Assistant OS, open the `local_apps` folder using Samba or the
   Terminal & SSH app. Copy or clone this entire checkout into a subfolder,
   such as `/local_apps/pecron-monitor`. This app does not include a
   `repository.yaml` for adding the checkout as a custom Git repository. See
   Home Assistant's [local app tutorial](https://contributors.home-assistant.io/apps/first-app/).
2. In Home Assistant, open **Settings → Apps → Install app**, select **Check
   for updates** from the menu, then find **Pecron Monitor** under **Local
   apps** and install it.
3. In the app's configuration, enter the Home Assistant MQTT broker host.
   Set `mqtt_user` when the broker requires a username and add
   `mqtt_password` if required. Leave the username blank for anonymous access.
4. Add each station with its exact product key and device key. Explicit cloud
   modes require the Pecron account email and password; automatic mode can run
   with configured local sources and no cloud credentials. Wi-Fi needs the
   station's existing local auth key and LAN IP. To use BLE, enable `ble` and
   provide its local auth key; set `ble_address` if discovery needs a pinned
   device address.
5. Review the selected transport and poll interval, save the options, and
   start the app.

Credentials are stored in the app's private data directory at runtime. Do not
put them in the image, build arguments, or source tree.

`mqtt_reconnect_interval` sets the minimum seconds between attempts after
the Pecron cloud broker rejects a connection. It defaults to `60`. `0` uses
the regular reconnect backoff. This setting applies to the Pecron client.

## Confirm state and discovery

The app connects to the configured MQTT broker, publishes discovery and device
state, and listens for supported commands. In Home Assistant, check the MQTT
integration and Pecron device page for discovered sensors and current state.
Each entity requires both the retained bridge and per-device availability
topics. The bridge configures a retained offline Last Will and marks itself
online after connecting. On graceful shutdown it publishes retained offline and
waits up to five seconds for queue dispatch and five seconds for a QoS 1 broker
acknowledgement. If the publish fails or times out, the app logs the failure and
continues shutdown; the retained online state may remain until corrected. The
Last Will applies to unexpected connection loss. On reconnect, the app replays
discovery, queues the command subscriptions, and publishes bridge online
without waiting for every SUBACK. It seeds cached state from retained broker
messages before replaying it. Failed bridge or device availability publishes are
retried by the periodic availability check while the broker connection remains
active.
Devices become unavailable only after `stale_after_seconds` without a fresh
reading (600 seconds by default); a new reading restores them to online.
Adjust that setting under the Home Assistant MQTT options when your polling
cadence needs a longer grace period.
Commands are accepted only for properties marked writable in the active
control catalog. A complete nonempty live TSL takes precedence over the
configured cache, including when that TSL is sparse. A valid empty TSL response
or an unavailable lookup can use a usable cache and then the standard default
catalog. A malformed or partially discarded live TSL uses a nonempty valid
cache when one exists; otherwise commands fail closed without restoring default
write IDs. Setup-generated default rows retain their provenance and do not
count as verified cached metadata for a later malformed response. A fresh valid
empty live response follows the upstream default fallback and can release a
fail-closed empty cache saved after an earlier malformed response; an
unavailable lookup leaves that saved protection in place. The add-on persists
validated live catalogs and fail-closed decisions in the private
`/data/control-catalog-state.json` file, separate from Supervisor options that
are regenerated on each start. A corrupt or incomplete state file disables
default writes for configured devices until trusted metadata or an explicit
usable cache is available. The file contains device keys and control metadata,
not account passwords or MQTT credentials.

## Track energy use

Enable `homeassistant.energy_sensors` in the app options to publish cumulative
AC input, AC output, and DC output energy for supported power stations.
See [Energy Dashboard setup and persistence](home-assistant-addon-reference.md#energy-dashboard)
for the dashboard steps, gap setting, and an optional Home Assistant helper.

## Configure automation rules

The optional `rules_json` setting accepts a JSON array of the same rules used
by the CLI configuration. For example:

```json
[
  {
    "name": "Disable AC below 15%",
    "device_key": "YOUR_DEVICE_KEY",
    "condition": {"battery_below": 15},
    "action": {"set_ac": false},
    "cooldown_minutes": 30
  },
  {
    "name": "Turn DC on at startup",
    "condition": {"init": true},
    "action": {"set_dc": true}
  }
]
```

Enter the array as JSON text in the add-on setting. The app validates it and
stores the resulting configuration in its private data directory. Telemetry
rules run once for each usable device observation; `init` rules run once after
the devices and control routes are ready, before the first poll. Omit the
setting to disable rules.

To restore the previously enabled AC or DC outputs after a low-battery
shutdown, enable `restore_outputs_after_shutdown` in the app options. See
[output restore timing and configuration](automation-and-restore.md#snapshot-and-restore-behavior).

The app uses host networking. Configure a broker address reachable from the
host network; a container-only name such as `core-mosquitto` may not resolve
there. Local Wi-Fi monitoring also needs the station's LAN address. BLE needs
the host Bluetooth service and adapter.

Physical-device validation is opt-in and read-only; ordinary tests never use a
host adapter or contact a configured station. The [add-on reference explains
the build and hardware boundaries](home-assistant-addon-reference.md#build-and-hardware-checks).

## Troubleshoot

- Confirm the broker host, port, credentials, and station device keys.
- Check the app log for connection and discovery errors; credentials and raw
  control payloads are redacted.
- For an offline station, verify it is powered on and that its configured
  cloud or local connection is reachable.
- In local-only mode, the app uses its standard writable-control catalog when
  live TSL and cache resolution provide no entries. To provide product-specific
  metadata or intentionally restrict the controls, set `tsl_cache_json` to a
  nonempty JSON property array; a nonempty sparse cache is used as supplied.
  An empty array uses the defaults, while a nonempty malformed cache fails
  closed without granting default write access. If a cloud TSL response is
  malformed or only partly decodable, a valid nonempty cache is used; without
  one, control writes remain disabled rather than restoring default IDs.

See the [app reference](home-assistant-addon-reference.md) for TLS defaults,
the complete local-only cache fields, persistent state, build commands,
hardware checks, and upstream behavior references. The [CLI guide](cli.md)
and [model notes](model-support.md) cover account setup and model-specific
behavior.
