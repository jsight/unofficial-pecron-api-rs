# Embed the Pecron library

Use the crate when another Rust application needs Pecron clients, status
transports, or a caller-driven monitor. The application owns its Tokio runtime
and decides when cloud sessions, transport reads, or monitor loops run.

## Add the dependency

The crate is not published to crates.io. For a library-only integration, use
the Git repository (or a local `path` for a checkout), disable default
features, and select only what you need:

```toml
[dependencies]
unofficial-pecron-api-rs = { git = "https://github.com/jsight/unofficial-pecron-api-rs", default-features = false }
```

For a reproducible build, pin the Git dependency to a reviewed commit with
Cargo's `rev` option. The default features include the CLI, BLE, and cloud MQTT.
Enable `ble` for the
system BLE adapter or `cloud-mqtt` for Pecron's MQTT-over-WebSocket client. The
optional `tui` feature adds the dashboard and requires the CLI feature. Wi-Fi
TCP and the typed library API do not require the CLI.

## Supply credentials and transports

Create a `CloudClient` and log in when cloud access is needed. For an
application-managed credential store, implement `CloudCredentialSource` and
call `login_with`. For monitoring, provide `StatusSource` adapters to a
`TransportCoordinator`; use the built-in adapters or implement a source for an
existing gateway or cache.

For TTLV frames, pass unstuffed cloud builder output to
`protocol::parse_unstuffed_packet` and local wire frames to
`protocol::parse_stuffed_packet`. `protocol::parse_packet` accepts either
encoding and prefers the stuffed interpretation when both validate.
Both explicit parsers require one complete frame with a valid checksum.

The compile-checked [`embedding example`](../examples/embedding.rs) demonstrates
a fake status source, coordinator, monitor, bounded snapshot channel, and
caller-owned Tokio runtime. Check it without enabling default features:

```sh
cargo check --no-default-features --example embedding
```

## Poll and consume snapshots

Construct a `Monitor` with one coordinator per device, then call
`status_once()` for one snapshot or explicitly run `run()` or
`run_to_channel()` for a stream. Long-running operations accept caller-owned
stop signals; constructing the monitor does not create a task, log in, or
connect to a broker. Snapshots expose normalized telemetry, source and quality
labels, timestamps, and JSON or human-readable output.

For active Pecron cloud polling, create one `CloudMqttStatusSource` per device
coordinator with the shared `MqttStatusCache` and cloned `CloudMqttHandle`:

```rust,ignore
let mqtt_source = CloudMqttStatusSource::new(&mqtt_cache, mqtt_handle.clone());
```

The adapter publishes a TTLV status-read packet at QoS 1 on each eligible
active coordinator poll, after local Wi-Fi attempts and before REST fallback.
It uses the same session packet-ID sequence as MQTT controls. A successful BLE
read short-circuits the cloud request, and local-only transport modes do not
call the MQTT source. Replies continue through the normal MQTT event/cache
path. During `Monitor::status_once()`, the monitor checks that cache every five
seconds and repeats the full device poll only at the configured retry interval
when a device still lacks telemetry. This lets delayed MQTT replies complete a
one-shot without an unnecessary duplicate request.
Use `MqttStatusSubscription` when a host needs an incremental cursor without
active requests, or use the raw `MqttStatusCache` for a latest-state snapshot.
The legacy `MqttStatusCache::read_status` stays a snapshot-only view. When the
raw cache is used through a coordinator's packet-aware read, it
reports the global ingress generation on status polls, filters out its latest
delta if that packet predates the gap baseline, and the coordinator reports
each generation once. This covers new and existing coordinators without adding
cursor state to the shared raw cache. If the session-to-cache broadcast drops
events, status reports `mqtt_ingress_resync`, and `CloudAvailabilitySnapshot`
carries the most recent global gap. Since the dropped broadcast may mix devices
and event types, the cache invalidates cloud online/connectivity claims until
later authoritative events restore them. A quiet device also receives the gap
marker. Deltas received after the gap remain fresh; older accumulated SOC and
pack fields are not reclassified as fresh.

Custom MQTT connectors can report a refused CONNACK as
`MqttConnectionEvent::BrokerRejected`. `CloudMqttSession` applies the delay
configured by `CloudMqttConfig::set_broker_rejection_delay` until a connection
is accepted. Exhaustive matches on `MqttConnectionEvent` must include this
variant. Ordinary `Disconnected` events use the existing reconnect backoff.

Status polling is read-only. Device writes require an explicit call through
`ControlRouter`, a control backend, or another host-controlled command path.
Cloud MQTT command queueing and publish use a five-second default deadline;
hosts can change it with `CloudMqttConfig::set_command_timeout`. If a request
expires before the session starts publishing, the control router may safely
try REST. Once publishing may have begun, the result is reported as
indeterminate and is not replayed through another transport.

When REST is the first cloud route for a numeric control, the router can try
MQTT after a decoded REST decline or when the managed REST session has no
route for the device. HTTP and response decoding failures propagate because
the server may already have processed the command. HTTP 429 and Pecron quota
envelopes return `PecronError::RateLimited` without a second write.

An absent type on a saved control descriptor defaults to `BOOL`. A live
catalog row without a type is unknown. Exact `BOOL` controls can use local
adapters. Unknown types require an explicit `PropertyValue::Bool` and only
use the cloud routes, with REST first. After a definite REST decline or an
unavailable REST route, MQTT can send a Boolean packet using the selected
datapoint ID.

`CloudSessionRenewal::start_managed` lets a long-running host replace cloud
routes when reauthentication finds a different product binding. The host
installs the supplied `CloudRenewalHandoff` while cloud I/O is paused and
acknowledges after updating its sources and control catalogs. The original
monitor device key remains stable. `Monitor::replace_cloud_sources` updates
the cloud adapters and shared status metadata under the device's poll lock.
Call `CloudSessionRenewal::stop` before shutting down the host's transports.

See the [detailed library API reference](library-api-reference.md) for feature
boundaries, platform requirements, ownership and cancellation rules, secret
handling, and the pre-1.0 compatibility policy.

## Home Assistant MQTT bridge

`HomeAssistantBridge` emits dual bridge/device availability in every
discovery config. The default stale window is exposed as
`HomeAssistantMqttConfig::stale_after` (600 seconds). The host owns MQTT
connection policy: configure a retained QoS 1 offline Last Will at
`HomeAssistantMqttConfig::bridge_availability_topic()`, call `on_connected()`
after an accepted CONNACK, and call `check_availability()` periodically. For a
graceful stop, call and await `mark_bridge_offline()` before disconnecting the
broker client. The add-on runtime provides this lifecycle and checks device
staleness every second.

`HaMqttPublisher::publish` only promises local client-queue acceptance.
`HomeAssistantBridge` uses `publish_confirmed` for the first retained discovery
cleanup and requires the broker's QoS 1 PUBACK before replaying active
discovery, state, or availability. The trait's default `publish_confirmed`
returns an error so a queue-only adapter cannot silently claim broker delivery;
implement it with the MQTT client's PUBACK mechanism. With the default
`clear_discovery_on_connect` setting, an adapter that does not support confirmed
publishes leaves cleanup pending and the bridge does not publish active state.
