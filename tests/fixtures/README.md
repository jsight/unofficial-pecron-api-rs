# Test fixtures

These checked-in fixtures are synthetic contract samples, not device captures.
Their shape is based on upstream `pecron-monitor` `tests/conftest.py`,
`tests/unit/test_local_protocol.py`, and `tests/unit/test_local_transport_wire.py`.
They contain no account credentials, auth keys, local IP addresses, or tokens.
The `ttlv_packets/*_synthetic.hex` frames are synthetic golden vectors based on
upstream `tests/unit/test_protocol.py`; actual local TCP/BLE frames apply the
tested AA/55 stuffing rules. The optional upstream-compatible real capture path
`ttlv_packets/status_request.hex` is intentionally absent until a sanitized
device capture is supplied. The contract prints a visible skip and does not
claim real-capture parity while it is absent.

The Rust MQTT real-capture registry is also intentionally empty. The contract
reports missing model/sensor coverage for E1500LFP, E300LFP, E3800LFP, and
WB12200. Synthetic parser fixtures do not count as real hardware coverage.

`ha_discovery/catalog.json` matches the upstream `pecron-monitor` golden at
`284af0534d995bf67d5ece53ca7f203c9d7495e4`. It covers the all-capability and
minimal catalogs, stale retained topics, nine deferred port entities and
20 deferred pack entities in `tests/unit/test_ha_discovery_catalog.py`.
The Rust bypass-positive case supplies the optional TSL property in its own
test. The topics and metadata use synthetic device identifiers.

`ha_discovery/state_full.json` preserves the synthetic comprehensive and
partial state inputs plus normalized outputs from upstream
`tests/unit/test_ha_state_output.py`. It verifies numeric formatting, switch
and enum labels, host and pack behavior, retained state merging, and null
handling without using live-device captures.

Upstream identifies real MQTT and TTLV captures as optional additions and keeps
live-device tests outside the default suite (`tests/README.md`). Keep hardware
tests opt-in and sanitize captures before adding them here.
