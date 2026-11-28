# Test fixtures

These checked-in fixtures are synthetic contract samples, not device captures.
Their shape is based on upstream `pecron-monitor` `tests/conftest.py`,
`tests/unit/test_local_protocol.py`, and `tests/unit/test_local_transport_wire.py`.
They contain no account credentials, auth keys, local IP addresses, or tokens.
The TTLV frames are unstuffed synthetic golden vectors from upstream
`tests/unit/test_protocol.py`; actual local TCP/BLE frames apply the tested
AA/55 stuffing rules.

`ha_discovery/catalog.json` is a sanitized topic and payload catalog captured
from the upstream `pecron-monitor` fixture builder and discovery contract
tests (`tests/fixtures/ha_discovery/catalog.json`,
`tests/unit/test_ha_discovery_catalog.py`). It includes all-capability and
minimal device catalogs plus stale retained topics. Device keys are fixture
placeholders; broker credentials and live device data are absent.

`ha_discovery/state_full.json` preserves the synthetic comprehensive and
partial state inputs plus normalized outputs from upstream
`tests/unit/test_ha_state_output.py`. It verifies numeric formatting, switch
and enum labels, host and pack behavior, retained state merging, and null
handling without using live-device captures.

Upstream identifies real MQTT and TTLV captures as optional additions and keeps
live-device tests outside the default suite (`tests/README.md`). Keep hardware
tests opt-in and sanitize captures before adding them here.
