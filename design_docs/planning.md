# Pecron Rust parity research and plan

## Audit completion plan

Work through the individual GUR audit tasks in order, with one audit marked
`in_progress` at a time. Compare each upstream source branch and test with
the Rust behavior and its coverage. Record the results here and file open bugs
with a reproduction, implementation pointers, acceptance criteria, a focused
test gate, and an independent upstream review gate. Close the audit after its
own gates pass. The audit work ends at recording and verifying the findings.
Older progress notes below describe the project at the time they were written.

### Account devices and product metadata (`gur-1259c292.3`)

| Scenario | Upstream and Rust evidence | Result |
| --- | --- | --- |
| Product catalog | `cloud_api.py::get_product_catalog` requests page 1 with 100 rows and maps product key to name. Rust `CloudClient::get_product_catalog` covers the same path, query and list in `catalog_uses_enduser_endpoint_and_empty_shapes_are_safe`. | Rust skips malformed individual rows and returns typed errors for transport and non-success API replies. Managed display-name fallback belongs to .3.1. |
| Account device list | `cloud_api.py::get_user_devices` accepts an array or an object with a list, requires both keys, and uses productName before deviceName for its condensed display label. Rust `CloudClient::get_devices` accepts the two shapes and retains both names on `Device`. `cli_device_listing_recovers_stale_product_key_from_unique_account_device_key` exercises the actual account lookup. | Rust preserves typed errors and rejects malformed row IDs. Manual enrollment when the setup list has no usable results is already tracked by .40. |
| Product TSL | `cloud_api.py::get_product_tsl` maps code/id, type, display name, and subType before accessMode, then resolution uses defaults when TSL is empty. Rust `TslProperty::from_api`, `get_product_tsl_catalog`, and the CLI catalog tests cover direct, string, nested, absent and malformed shapes, enum/numeric specs, and empty/cached metadata. | Rust additionally tracks malformed provenance and blocks write defaults on malformed metadata. Unknown/absent type routing remains .96. `test_tsl_gating.py` covers present/absent/empty and alternative codes, with E1500/E3800 examples. Compare Rust minimal and full HA catalog fixture contracts and the bypass capability contract. |
| Configured binding resolution | `cloud_api.py::verify_device/resolve_devices` verifies the configured pair first, then uses the account list with case-insensitive device matching to repair a stale product key. Rust `resolve_configured_device_bindings` implements this order for CLI/TUI startup, recovery and the add-on. | .3.1 verifies positive binding with empty or unavailable listing, unique correction, and binding/catalog/config name precedence. Rust requires recognizable binding evidence and permits an exact authenticated account fallback when the binding route is unavailable. Authorization/quota failures propagate. The upstream monitor-auth test mocks the resolver, while Rust's fake HTTP contracts assert the actual GET routes and runtime identity. |
| Cloud online status | The normal verified branch checks current status using online then value. Rust CLI/TUI and the add-on seed bound devices from the account hint and replace that hint with known REST status before MQTT starts. CLI recovery seeds through the same order before attaching MQTT. | .3.2 tests stale positive and negative hints, guest/unverified selection, typed false and unknown, REST refusal, and later MQTT precedence. |
| Hardware references | Upstream `test_hardware_config_loader.py` checks optional fields, each required field and secret redaction. `tests/hardware/test_all_devices.py` uses the resulting LAN identity/auth key to check battery, voltage and temperature. | Rust hardware loader and runner work is tracked by .29.2/.29.7. These fixtures do not verify cloud listing or binding responses. Physical devices remain opt-in. |

### Setup wizard (`gur-1259c292.5`)

| Area | Source and Rust comparison | Disposition |
| --- | --- | --- |
| Credentials, region, cancellation | `setup_wizard.py:54–94` and `tests/unit/test_setup_security.py` cover hidden credentials, automatic environment credentials and login before selection. Rust `run_setup`, `connect_with_credentials`, `run_tui_setup` and `run_setup_credentials` provide secret prompting, config/flag/environment resolution for CLI, and TUI cancellation. | CLI has no interactive region choice before login (.5.4). Rust gives a typed invalid region error for bad explicit CLI values and accepts a configured fallback. |
| Account selection and manual enrollment | `setup_wizard.py:96–207` selects all on Enter or in auto and can verify a manually entered key through explicit catalog choice or automatic candidate search. Rust `setup_device_selection` supports blank/all, explicit identity and ambiguity refusal, with a test for the blank choice; TUI selects account devices through its device screen. | Missing manual enrollment already tracked by .40. Keep the account verification boundary and no unverified writable targets. |
| Metadata and auth keys | `setup_wizard.py:210–246` treats TSL and auth keys as optional and proceeds device by device. Rust `prepare_setup_config` pins empty/default and sparse-cache cases and preserves cached keys. `test_local_fix.py` covers when upstream requests keys; malformed TSL safety is tracked in .3. | Rust aborts even cloud-only setup on missing auth key (.5.1). Explicit consent before key rotation is intentional. |
| LAN and BLE | `setup_wizard.py:247–328` auto-scans LAN in auto; interactive mode offers LAN and BLE independently and allows a manual LAN entry after skip or miss. Rust `configure_setup_local_transports` offers those CLI choices, requires authenticated LAN matches, and avoids choosing an ambiguous BLE suffix. | TUI forces applicable scans and lacks manual LAN input (.5.3). Discovery internals remain scoped to .8/.9/.11. The upstream LAN contract is opt-in hardware. |
| Preferences and serialization | `setup_wizard.py:330–415` prompts for cadence, threshold, Telegram and HA. Rust `prepare_setup_config` preserves existing config and defaults; CLI prompts cadence and threshold, TUI prompts cadence. `save_setup_config` calls the owner-only config store. The CLI cadence validation and setup config storage assertions cover accepted/invalid cadence and persisted data. | Missing interactive integration options and TUI threshold (.5.2). Preserve secrets, existing preferences, and validation. Rust avoids silently enabling the sample output-changing rule. |
| Service generation | `setup_wizard.py::_setup_systemd_service` is interactive after save, checks systemctl, and supports user/path override, install/enable or saving for manual use. Rust setup ends after save. | .37 already tracks the optional Linux service, with no privileged execution in tests. No dedicated upstream systemd unit test. |

The setup findings are recorded with linked test and upstream review gates.
The REST, BLE, LAN and TCP prerequisite audits are closed and their
interaction with setup is mapped above. The setup audit is complete and the
implementation findings remain open.

### Cloud REST telemetry, writes, and auth key fallback (`gur-1259c292.6`)

| Area | Original behavior and Rust evidence | Disposition |
| --- | --- | --- |
| Business attributes wire and envelopes | `cloud_api.py::get_device_properties_rest` sends authenticated GET with pk/dk and a 15-second timeout. It reads `customizeTslInfo`, `resourceCode` and `resourceValce`. Rust `get_device_business_attributes_raw`, `get_device_properties`, `RawProperty::from_api`, and the 15-second client in `src/cloud_auth.rs` cover the same path; the raw and normalized cloud fixtures pin the typo. | Rust accepts alternative value aliases, preserves vendor rows, and exposes typed errors for HTTP/API failure. Empty or unavailable REST data must not become a fresh packet. `test_request_status.py` covers REST-only reads every cycle, fallback after local/MQTT failure, and the non-REST cache rule. Runtime ordering is part of .15. |
| Conversion | Upstream preserves native values, skips empty strings before assignment, parses typed integer/enum with float truncation, parses typed floats and bool literals/numeric fallback, decodes declared JSON shapes, and preserves text or malformed values. Rust evidence includes `device_properties_normalize_numeric_strings_in_cloud_rest_fixture`, `cloud_rest_boolean_aliases_reach_shared_telemetry`, and `typed_rest_numbers_normalize_before_merging_and_text_types_stay_text`. | Rust preserves raw values and source metadata, limits nonfinite/out-of-range values, and validates structure before using it as telemetry. Unknown explicit scalar types lack the upstream integer-then-float fallback (.6.2). |
| Explicit writes and fallback | `set_device_property_rest` sends JSON containing a JSON string of one-property objects, a single pk/dk target and type 2. Rust `set_device_property` uses the same contract; `property_write_matches_batch_payload_and_parses_ticket` checks it. Code 200 means accepted, including absent nested results. `test_monitor_controls.py` covers REST-first non-BOOL, clean decline to MQTT, and exceptions. | Rust rejects empty inputs, sorts map keys for stable serialization, separates accepted from indeterminate requests, and retains rate limit/errors to avoid retrying a write that may already have executed. Control route gaps remain part of .16/.96. |
| Auth key lookup | `test_auth_key.py` covers first success/exact form, API or request failure fallback, and last failure; `test_local_fix.py` covers missing key with a token and skipping without a token. Rust uses the first POST lookup, preserves the exact validated key, and makes the second POST when explicitly allowed and the first fails with an eligible error. Cloud tests pin success, 404 and missing data with and without opt-in. | Rust intentionally requires rotation consent, stops on HTTP 429, validates returned Base64 as 16 bytes, and redacts key material. Invalid nonempty returned strings bypass opted-in fallback (.6.1). Setup behavior when no usable key is available is .5.1. |

Both REST findings have focused test and independent upstream review gates.
This audit used source and existing test assertions.

### Bluetooth transport (`gur-1259c292.8`)

| Area | Original behavior and Rust evidence | Disposition |
| --- | --- | --- |
| Scan, matching, and adapter ownership | `ble_transport.py::scan_ble_devices` uses the QUEC_BLE prefix and first advertisement per address. `TestBleScan` pins this. The setup wizard associates a suffix with a configured key and the transport connects to its address. Rust `filter_pecron_devices` and `select_device` cover normalized addresses, unique/ambiguous suffixes and explicit address selection. | Rust uses btleplug instead of gatttool and avoids resetting hci0. A singleton with the wrong suffix can be selected (.8.1). Scan stop and post-link disconnect can be skipped by cancellation (.8.3). |
| GATT and login | `connect` resets/opens/connects, requests MTU 256 and enables indications before sending the 0x7032 challenge and hashed 0x7034 login. `TestIndicationCodec` pins challenge extraction and `TestCleanupAndFailureState` pins failed-write teardown. Rust `connect_inner` requests MTU and chooses indications through discovered characteristics or explicit UUIDs. The fake tests pin order, login bytes, one unusable challenge retry, no retry on GATT write failure, and rejected login cleanup. | Rust uses platform MTU negotiation when an explicit request is unavailable, validates the challenge and successful login result, and errors when the indication subscription cannot be established. Wrong/malformed challenge retry is fixed in .39. |
| Indication framing and collection | `_collect_indications/_parse_all_packets` join fragmented data and preserve chunks on timeout/EOF. `TestIndicationCodec` tests fragments and concatenated stuffed frames. Rust `collect_indications/parse_indication_packets` has byte and packet limits and keeps complete frames. Protocol parity is in the .4 crosswalk; .4.10 fixed per-frame unstuffing. | Rust's rolling quiet window can exceed its advertised upper bound and empty notifications can stall an embedding caller (.8.2). |
| Status reads and failures | `TestStatusRead` covers one retry for an empty first collection, encrypted merge, plaintext fallback, and disconnected state on unexpected failure. Rust `read_status_fields_inner` and `reads_split_multi_packet_and_unencrypted_status_with_one_empty_retry` cover retry and merged fields; existing management tests cover per-device product TSL and nonempty BLE suppressing the next source (.79/.65). | The retry request starts after a short Rust delay and uses its configured windows. Strict field validation produces typed errors. Current Rust accepts short non-status payloads through plaintext fallback (.8.4). |
| Writes and verification | `_send_control_packet/_verify_control_write` build fixed two-byte BOOL and ENUM tags, collect replies, and optionally delay before readback. `TestControlParity` pins default verification and transient opt-out. Rust `write_control/send_control`, `explicit_control_uses_readback_and_reports_silent_rejection`, and `transient_control_opt_out_sends_no_readback_request` cover those paths with synthetic GATT. | Rust checks the exact selected root field rather than a mapped name, rejects out-of-range IDs, and preserves typed errors. .94 pins selected ID and readback safety. |
| Hardware and model boundary | The original hardware runner and auto-discovery fixtures require local configuration and equipment. Rust keeps physical hardware opt-in; scripted BLE tests use synthetic keys and advertisements. | Test harness scope remains .29. Model-specific local settings are recorded in the model audit. |

Findings .8.1–.8.4 remain open with their regression and upstream review gates.

### Encrypted local TCP (`gur-1259c292.11`)

| Area | Original behavior and Rust evidence | Disposition |
| --- | --- | --- |
| Session handshake and crypto | `local_transport.py::connect/disconnect/_encrypt/_decrypt` connects to TCP/6607, sends 0x7032/0x7034, derives the AES-CBC IV from the challenge UTF-8 bytes, and hashes key hex, semicolon and challenge. `test_local_transport_wire.py` pins the key/IV AES vector, exact handshake and failure cleanup. Rust `LocalTcpTransport::handshake`, `connect_performs_upstream_challenge_login_and_cbc_vector_round_trip`, `failed_handshake_clears_socket_and_encryption_state`, and `rejected_local_login_clears_session_without_echoing_key_material` cover the handshake and cleanup. | Rust validates key size, redacts and zeroizes the key, and requires explicit field 3 success. It misses additional contradictory numeric results rejected by upstream (.11.3). |
| Framing | `_recv_packet` skips stream garbage, assembles fragmented frames, and treats the declared length as unstuffed bytes. The upstream wire tests cover fragmentation, stuffing overhead and encrypted payloads requiring escaping. Rust `read_wire_packet` and the decoder tests cover these, with stricter size/checksum bounds. .4.9 pins one unstuff pass and following-frame alignment. | Outbound status uses the unstuffed writer despite upstream using the stuffed writer for initial and retried 0x0011 (.11.1). |
| Collection, retry and deadlines | `read_status` delays the initial read 500ms, skips ACKs, processes up to ten status packets, preserves prior fields when the peer closes, and waits 1s for a single retry if the socket is still connected. Upstream wire, local-retry and one-shot tests and the E3800 fixture cover these. Rust `read_status_fields/read_status_attempt` matches the startup controls, and tests `reads_merge_status_packets_skip_acks_and_preserve_partial_data_on_close` and `empty_read_retries_once_and_returns_second_attempt_data` cover merging and retry. | Rust counts even empty packets toward its budget. The advertised managed read bound omits request writes (.11.4). Read-only E3800 hardware coverage and guarded outbound commands are .101, with fixture tests separate from physical runs. |
| Status errors and zero frames | Upstream keeps previously decoded fields on EOF and marks the transport disconnected for an exception during final mapping; the monitor's local shutdown zero guard is covered by `test_local_shutdown_zero_frame.py`. | Rust retains partial valid state on EOF and reports typed map errors, but does not clear its session on map failure (.11.2). The managed zero guard is tracked and tested in .74. |
| Controls | `_send_control_packet/_verify_control_write` encode BOOL or byte ENUM, accept receipt at the wire level and optionally verify after a short wait. `test_local_transport_wire.py` pins exact payload bytes and `test_control_readback.py` pins matching/missing/mismatch/error and opt-out. Rust `write_control_packet/verify_control_write` and the synthetic control tests cover those paths. | Exact selected root ID is required in Rust (.94), and the managed write has fresh per-device session ownership (.95). Control routing belongs to .16. |

The four TCP findings are open with focused test and independent review gates.

### Subnet scan and authenticated LAN discovery (`gur-1259c292.9`)

| Area | Original behavior and Rust evidence | Disposition |
| --- | --- | --- |
| Route probe and subnet | `lan_scan.py::_scan_lan_for_pecron/discover_devices` use a UDP route selection, default /24, and 192.168.1.0/24 fallback. Rust `detect_default_lan_subnet/select_discovery_subnet` and `lan_subnet_fallback_reaches_authenticated_scanner_and_rejects_open_tcp_candidate` cover the same fallback. | Rust intentionally bounds explicit scans to /24 through /32. Accepted /31 subnets enumerate zero hosts instead of both endpoints (.9.1). |
| Candidate scan | Upstream production scan uses up to 30 workers, TCP/6607, and at least one second per connection at the standard discovery timeout. Rust `scan_lan_tcp_with_probe` and `lan_discovery_scanner_bounds_open_closed_and_timed_out_candidates` cover skipped refused/timed-out probes, the same port and bounded fan-out. | Rust sorts open IPs for deterministic matching. Dropping the scan drops its JoinSet and outstanding probes. |
| Handshake and association | `discover_devices` walks IPs in observed scan order, tries configured keys in order, spaces attempts 100ms, ignores missing keys and individual failures, closes each attempt and accepts only the first matching IP per device. Rust `discover_lan_devices_with_pacer/verify_lan_device` and `discovery_handshake_pacing`, `lan_discovery_ambiguous_matches_follow_ip_then_config_order`, and synthetic exact-match hardware contract exercise these. | Rust uses sorted IP order in production and one timeout for connect/auth reads/writes. Direct library inputs can still abort a whole discovery on bad key material (.9.2), including an empty key that config validation allows. Normal config validation rejects malformed nonempty keys. |
| Assignment and operator flow | Original `_setup_lan_discovery` fetches a missing auth key, scans, stores authenticated matches, then offers manual addresses and unmatched cloud use. Rust `prepare_setup_config`, `configure_setup_local_transports`, and `ConfigStore::save_discovered_lan_ip` cover caching, CLI manual entry and safe persistence. `test_local_fix.py` tracks upstream missing-key behavior and `test_auto_discovery.py` is physical opt-in. | .5.1/.5.3 track missing-key setup continuation and TUI scan/address choices. .14 owns runtime rediscovery and .29.5 owns the test harness's exact-IP coverage. |

Findings .9.1 and .9.2 have focused test and independent review gates and
remain open. The source audit used existing fixture assertions.

### Telemetry extraction and merge (`gur-1259c292.10`)

| Scenario | Behavioral and test crosswalk | Disposition |
| --- | --- | --- |
| Packet ID and accumulation | `monitor.py::_next_packet_id` increments one monitor-wide counter modulo 65535. Rust `cloud/mqtt.rs` keeps one counter across cloud read and control requests, with the wire progression in `connection_lifecycle_parity.rs`. `_merge_device_data` and `test_merge_device_data.py` pin first values, zero placeholders and false switches. Rust `merge_partial_with_tsl` covers numeric zero and explicit false/TSL BOOL, and arrays replace the previous value including detach. | Wi-Fi and BLE keep their own packet IDs as upstream does. Deeper object replacement differs in the actual MQTT accumulator (.10.1). |
| Extraction and source typing | `helpers.py::_get_kv_single/_get_kv` and `test_helpers.py` exercise nested paths, missing/null/zero, and ordered fallback. `telemetry.rs::from_kv` uses the source field map, preserves raw values and tolerates documented encoded structures. The hardware-independent field mapping and fixtures are tracked in .2/.29.1. `monitor_data.py::extract_soc` deliberately uses float truncation for restore, unlike `_process_data`'s first-path integer conversion. Rust restore and alert logic likewise have separate source selectors. | Display can fall through unusable aliases. Alert first-source parsing, REST type policy and raw local shutdown suppression are tracked in .77. Rust keeps the local raw payload intact and resolves normalized SOC from the nested host so a reported flat zero does not hide it. Switch coercion is consumer-specific: HA helpers (.26), restore (.22), and public telemetry use their own contracts. |
| Voltage and power | `test_voltage_filter.py` covers initial zero, negative, preservation and later real replacement. Rust `non_positive_voltage_is_filtered_and_does_not_replace_cached_real_reading` and `flat_voltage_alias_precedes_nested_voltage_and_nonpositive_values_are_filtered` check display and cache behavior. `monitor_data.py::extract_power` expects both components and distinguishes genuine zero from absence; Rust `total_power` mirrors that policy. HA-specific `test_total_power_fallback.py` assertions belong to .26. | The upstream text emitter separately uses zero for a missing AC/DC component and shows positive lone power. Rust human output loses that case (.10.4). |
| Settings-only input and source attribution | Upstream `monitor_polling.py::_has_telemetry_fields` and `test_telemetry_field_detection.py` distinguish actual telemetry from bare SOC/settings. Rust `has_telemetry_fields`, `telemetry_detection_rejects_settings_only_and_accepts_real_shapes`, and coordinator tests cover settings-only, useful local precedence, and stale data. | Rust currently bases the flat-temperature rule on normalized SOC instead of raw flat SOC (.10.2). Upstream remembers a local label even after late cloud data; Rust reports the source of the current primary reading and tracks fresh/cached provenance independently. `offline_cloud_state_does_not_override_local_source_or_quality` and the late MQTT tests pin the intended data flow. |
| Status, packs and estimates | `test_device_status_inference.py` pins charging precedence and AC/DC/unknown fallback for stale shutdown only. Rust `resolved_device_status` and HA inference preserve that behavior; .69 covers cached state through subsequent observations. `monitor_status.py` derives net power from voltage/current, estimates remaining time using capacity and SOC, and displays connected pack slots in array order. Rust `update_derived_status/parse_charging_packs`, `monitor_report_and_text_include_multi_pack_status`, and `charging_pack_numeric_string_coercion_matches_upstream_and_rejects_invalid_values` cover equivalents. | Rust filters undefined estimates and sentinels and marks short local estimates unreliable (.2.4/.57). Deferred HA pack handling from `test_pack_slots.py` is scoped to .21/.26/.29.3. |
| Output and side effects | Upstream `_process_data` skips repetitive human status text, but invokes alerts and rules on repeated valid packets and publishes eligible HA state. The cloud MQTT callback test covers accumulation before dispatch. Rust CLI watch prints each snapshot, while rules/alerts already receive their own fresh observations. | Human watch output gating is .10.3. Distinct downstream policy is tracked under HA state (.26), rules (.23), and alert ingest (.77). The local shutdown frame behavior is covered by .74 and `test_local_shutdown_zero_frame.py`. |

Findings .10.1–.10.4 have pending implementation test and independent
upstream review gates. Source and existing assertions were inspected for
this audit.

### Pecron cloud MQTT (`gur-1259c292.12`)

| Scenario | Upstream and Rust evidence | Disposition |
| --- | --- | --- |
| Connection and regional settings | `monitor_cloud.py::connect_mqtt` skips offline and REST-only, configures Paho MQTT 3.1.1 over verified WSS with an empty username and token password, a timestamped UID client ID, and 1s–60s reconnect delays. `test_monitor_mqtt.py` pins both mode skips and connection setup order. Rust regional settings in `cloud_auth.rs` and `cloud/mqtt.rs::build_mqtt_options` use the same three brokers, port 8443 and /ws/v2, verified roots, credentials and bounded backoff. `config_uses_region_wss_endpoint_and_upstream_channel_topics` and connection-lifecycle contracts cover configuration and modes. | Rust runs an owned async loop and validates explicit broker replies. Full token-driven session rebuild and offline recovery belong to .7/.34/.60. |
| Subscribe, reconnect, read and write | `_on_connect` counts rejection without subscribing, then subscribes in device order and bus_/ack_/onl_ suffix order at QoS 1 after success. `test_monitor_mqtt.py` verifies rejection and order. Rust subscription tests pin exact topics, queue limits, quiet broker and reconnect resubscribe. Upstream `test_request_status.py` pins the QoS 1 binary read and shared packet ID sequence; Rust covers this in `connection_lifecycle_parity.rs` and .59/.78/.90. | Rust manages admission and cancellation with typed results to prevent duplicate writes. Control .16 and runtime warm-up .13 own written value and cadence policy. Upstream `test_mqtt_recovery.py`'s cooldown and client rebuild also map to .7. |
| Bus parsing and accumulation | Upstream malformed JSON/UTF-8 and empty bus messages produce no state; nonempty bus data merges before processing. Named tests in `test_monitor_mqtt.py` pin all three. Rust `decode_message_with_stamp` and `bus_messages_merge_partial_state_and_empty_payloads_are_ignored` cover these. | Rust drops malformed object shapes safely and emits redacted parse metadata. Cache gaps and source provenance are tracked in .85/.87 and with downstream alerts/rules in .77/.93/.98. The more deeply nested merge difference is .10.1. |
| Online, acknowledgement and device identity | `test_online_message_routes_to_online_or_offline_restore_handler` pins original value 1, 0, 2. `test_ack_message_is_logged_without_dispatch` separates acknowledgements from state handlers. Rust routes through known topic channels and compares a supplied body key before suffix dispatch. The `mqtt_conflicting_body_device_does_not_mutate_either_device` regressions cover the decoder, session, cache and case-equivalent configured keys. | Missing value under valid data, bool true and float 1.0 differ (.12.1). Rust intentionally discards channel/body conflicts instead of routing by the body as the original does. Exact keys, uniquely matching ASCII case variants and omitted keys remain supported. Restore dispatch remains .22/.33. |
| System messages and rate guidance | Upstream `_on_message` handles sys_, emits 4007 guidance once, and pairs repeat 4026 warnings with one remediation message. The two upstream tests pin those effects. Rust decodes delivered configured-device sys_ messages and maps guidance in the managed status cache; `connection_lifecycle_parity.rs` drives a synthetic session and real runtime observer. | .35 covers actionable guidance. Rust does not expose opaque vendor error text in managed guidance. Original and Rust explicit subscription lists omit sys_; tests demonstrate processing when delivered and do not claim a broker routing contract. |

Finding .12.1 remains open. The independent upstream re-review for .12.2
passed after the decoder began rejecting ambiguous case variants.

### Authentication modes, offline fallback and recovery (`gur-1259c292.7`)

| Scenario | Original and Rust evidence | Disposition |
| --- | --- | --- |
| Explicit offline and automatic fallback | Original `monitor_cloud.py::authenticate/_check_offline_capable/_build_devices_from_config` require IDs, usable transport and cached key, skip cloud in forced offline, and suppress local setup in REST-only. `test_monitor_auth.py` covers complete/incomplete cached config, mode and login/setup order. Rust `config_can_run_offline` checks selected devices, the CLI respects explicit transport, and synthetic startup tests cover refusal and no retry in explicit local mode. | Selection-specific Rust validation avoids unrelated devices deciding a filtered operation. The add-on attempts local fallback without a scheduled later recovery (.7.2). |
| Recovery timing and two phases | Original `_try_cloud_recovery` requires unplanned fallback, uses 300s default and accepts equality, proves login and configured resolution before committing, then contains post-commit local/MQTT setup failures. `test_monitor_auth.py` and `test_offline_retry.py` pin boundaries and mutations. Rust `CloudRecoveryState/CloudRecoveryController` and fake-clock/HTTP tests cover cadence, active local monitoring, failed probes, attachment of REST/MQTT and cancellation. | .3.1 and .3.2 cover binding and current availability in recovery. The .60.4 implementation refreshes local reader and coordinator TSL together after verified cloud recovery, including future rediscovery and BOOL zero handling. Post-probe transport details remain .14/.15. |
| Token expiry | Original `_token_needs_refresh` uses strictly past expiry minus 300s, and reauth failure retains the existing token. `test_monitor_auth.py` pins both. Rust `CloudClient::token_needs_refresh` and the strict expiry test cover policy, including the subsecond boundary (.1.3). | The .34 credential lifecycle revalidates existing bindings and renews both live runtimes. Live corrected-product route activation remains .34.1 and blocks .34 and .61. |
| Broker rejection and reconnect | Original `_on_connect/_recover_mqtt_connection` counts rejected CONNACKs and gates a client rebuild at the configured 60s default; `test_mqtt_recovery.py` tests acceptance reset and exact cadence. Rust MQTT session retries through 1s–60s exponential delay and resubscribes. | The rejection-specific configurable cadence is missing (.7.1). General MQTT topic/decoder scope is recorded in .12. |
| Quota guard | Original `test_poll_interval_floor.py` pins the 63s hard floor, 70s advisory and local exemption. Rust `CloudPollPolicy`, `validate_monitor_poll_interval` and CLI cadence tests cover exact boundaries, local override and validation before authentication. | .72/.84/.86 cover warnings, one-shot and TUI entry points. Poll/recovery task .15 owns runtime ordering and REST reads. |

Findings .7.1 and .7.2 remain open with focused test and independent review
gates. The review used local original source and existing test assertions.

### Managed local transport lifecycle (`gur-1259c292.14`)

| Area | Original and Rust evidence | Disposition |
| --- | --- | --- |
| Startup eligibility | `monitor_polling.py::_setup_local_transports` handles existing adapters, cached keys or an online key fetch, pinned/discoverable LAN addresses, BLE enablement and reuse of the TCP key. `test_local_fix.py` covers valid setup, duplicate setup, missing IP, key fetch and absent token. Rust CLI/add-on create per-device status adapters with TSL (.79), source modes, and available cached key. | Missing authenticated read-only key lookup is .14.1. Explicit BLE false with saved address is .14.2. Runtime discovery with a cached key is tested under .9/.14. |
| TCP reconnect and session ownership | Original `_connect_local/_local_session_lock` track real failed attempts, use a failure-only cooldown and open a fresh TCP session per poll or control. `test_request_status.py` covers fresh reconnect, exceptions and session closure even on failed reads. Rust `WifiTcpStatusSource` and `WifiSessionCoordinator` use a per-device lease and fresh socket, and Rust releases the lease before downstream rule processing, so it has no need for Python's reentrant lock. `managed_wifi_control_session_serializes_same_device_and_keeps_devices_independent` and cancellation tests cover contention and cleanup. | The one-second per-connect failure guard remains missing (.14.4). Fresh write session ownership was covered by .95. |
| Rediscovery | Upstream `_request_status/_rediscover_device` use five failed connects, skip pinned routes, keep an old source when no new IP is found, and carry TSL/model timeout into replacement. `test_request_status.py` pins the threshold, pinned fallback and timeout preservation. Rust `RecoveringWifiStatusSource` tests initial/missing address, fifth failure, pinned address, scan cancellation, lock coordination and noncounting read failures. | Rust deliberately distinguishes an explicit pin from `auto_discover` persisted with a LAN IP. Missing-address scan throttling and same-address replacement are .14.5. Authenticated LAN scan internals and live opt-in coverage are .9/.29.5. |
| Collection and continuous retry | `_local_read_timeout` uses the original model table, verified by `TestLocalReadTimeout`; Rust `TcpWifiStatusSourceFactory` applies the matching inter-packet policy, with model cases under .2.1 and the socket budgets under .11. Original `test_run_local_retry.py` pins eligible incomplete models, stop on complete data, no retry for other models or with MQTT, and remaining cycle delay. | Rust already retries a Wi-Fi source within a cycle in `TransportCoordinator::read_source`. Upstream retries the eligible device's full local route, so settings-only BLE can block a retry Rust should make (.14.3). One-shot collection and TCP empty reply retry remain separate. |

Findings .14.1–.14.5 are open with focused test and upstream review gates.

### Poll routing and REST fallback (`gur-1259c292.15`)

| Decision | Original and Rust evidence | Disposition |
| --- | --- | --- |
| Scope and lookup | Original `monitor_polling.py::_find_device/_channel_id/_request_status` finds exact device key, builds qd+pk+dk, and clears local telemetry markers only for touched devices in a targeted retry. `test_request_status.py` checks targeted and full marker reset. Rust `Monitor::poll_once_inner` polls individual keyed coordinators concurrently and rebuilds per-call local markers while keeping source cache/provenance device scoped. | Topic construction is mapped in .12. Concurrent independent polling is a Rust design choice. |
| BLE | Any nonempty BLE result, including settings, processes the payload and stops active fallback. Empty, failed connect or failed read falls through. Test evidence comes from `test_request_status.py` and Rust `nonempty_ble_short_circuits_mqtt_and_rest_fallback`, `settings_only_ble_short_circuits_wifi_mqtt_request_and_rest`, and `empty_or_failed_ble_read_falls_through_to_wifi`. | Rust can inspect passive MQTT cache behind settings-only BLE without creating a read request. A missing later whole-route retry for eligible no-MQTT devices is .14.3. |
| Wi-Fi and MQTT | Original opens and closes a fresh TCP session, distinguishes settings and telemetry, and always requests MQTT after eligible TCP routes. Exceptions continue to MQTT then REST. Rust `WifiTcpStatusSource`, `TransportCoordinator::poll`, `automatic_falls_back_ble_wifi_mqtt_then_rest_when_missing`, and the MQTT request/packet progression tests in `connection_lifecycle_parity.rs` map those branches. | .14 covers pinning, thresholds, replacement, fresh ownership and per-model timeout. Rust tracks a useful local primary separately from returned settings. |
| REST and cache | Original automatic mode reads REST only before any cached device data, while REST-only refreshes every cycle even with cache; both cases are pinned in `test_request_status.py`. Rust `rest_candidate` deliberately allows fallback when cache is settings-only or expired, and suppresses it with usable cache, fresh local telemetry, or a BLE short circuit. Rust tests cover stale cache, fresh settings-only MQTT, and REST-only floor/local exemption. | This intentional freshness policy preserves visibility during MQTT loss instead of keeping indefinitely cached data. REST-only can still skip a scheduled cycle when its request timestamps drift relative to the monitor clock (.15.1). |
| Retry, useful state and cancellation | `test_run_local_retry.py`, `test_status_once_local_retry.py`, `test_telemetry_field_detection.py` and `TestLocalReadTimeout` cover within-cycle and one-shot retries, settings-only, and model timeouts. Rust per-source Wi-Fi retry, one-shot monitor tests for settings-to-telemetry/deadline, and .2.1/.10/.14 pin these contracts. Original `monitor_cloud.py::run` subtracts elapsed cycle time; Rust `next_cycle_after` uses cycle start and skips catch-up bursts. | Confirmed differences are .10.2 (useful state), .14.3 (targeted whole-route retry), and .15.1 (REST timing). |

The REST cadence finding remains open with a focused test and an upstream
review gate. This audit uses the original source and existing test assertions.

### Reporting warm-up and monitor lifecycle (`gur-1259c292.13`)

| Area | Original and Rust evidence | Disposition |
| --- | --- | --- |
| Startup, poll validation and initial rules | `monitor_cloud.py::run` validates the cloud interval before auth, then connects Pecron MQTT, conditionally creates/starts HA, then initializes rules. `test_monitor_run.py` pins validation, order and disabled HA. Rust CLI validates before login, configures transport routes and initializes rules; the add-on starts its HA bridge task before rule initialization. | Rust keeps broker loops asynchronous and shares observation state with rules. Mode and quota boundary coverage is .7. Startup broker/replay behavior remains .30 and rules .23. |
| Eligibility, duration and route | Upstream `run/status_once` enable temporary reporting when using Pecron MQTT, `_high_freq_effective` skips E3600LFP, and the control helpers use integer 3 then 0 with readback disabled. `test_model_behavior.py` and `test_status_output.py` cover model/offline cases. Rust CLI waits for connection, skips known-offline devices, skips E3600 variants, and uses the REST-first typed router with fallback and TSL gates. Warm-up tests cover REST and mixed-fleet MQTT. | Rust's connection/metadata safeguards are deliberate. The original duration key is ignored (.13.1), and the add-on lacks the managed warm-up session (.13.2). Diagnostics are kept read-only by .80. |
| Stagger, failures, restore and cancellation | Original supports staggered enables, contains individual failures, and disables once during the monitoring loop after expiry. Rust `HighFrequencyWarmupSession` records attempted devices, uses bounded per-write time, and restores on deadline or early exit. `warmup_tests.rs` covers rejected, timed-out and cancelled requests, stagger bounds and exact report values. CLI status, watch and TUI drive the cleanup task and await its report. | Rust restores even on early shutdown or uncertain enable, an intentional cleanup improvement. Late cloud recovery does not restart the warm-up, as upstream also keeps no initial warm-up state in that case. |
| Cycle and service lifecycle | Original `test_monitor_run.py` pins modulo wait, refresh/reconnect before poll, recovery and HA retry/check, cleanup on interrupt/exception and lightweight `stop`. Rust `Monitor::run/run_to_channel` uses bounded cycle timing and explicit shutdown; CLI manages MQTT/recovery tasks and add-on HA retries use a dedicated loop. | Token replacement and recovery parity are tracked in .7/.34/.60. REST cycle timing is .15.1. Add-on HA broker cadence and graceful cleanup are separated into .30/.55/.103. |

The two warm-up findings remain open with test and upstream review gates.

### Control validation, routing, and dispatch (`gur-1259c292.16`)

| Area | Original and Rust evidence | Disposition |
| --- | --- | --- |
| Lookup and write authorization | Original `monitor_controls.py::send_control` uses exact per-device descriptors, rejects absent controls, defaults missing access to read-only, and checks access case-insensitively. `test_monitor_controls.py` pins unknown device/control, omitted access and read-only. Rust `select_control_tsl_catalog/validate_control_value` and `read_only_wrong_typed_and_out_of_range_writes_never_reach_a_backend` cover those checks and stricter type/range gates. | .92 keeps whole-catalog fallback separate from sparse live or cached metadata, and .97 tracks malformed fail-closed behavior. Missing versus explicit unknown type and REST→MQTT ordering remain .96. |
| BOOL transport order and failure | Original tries connected BLE, fresh TCP, then MQTT and REST. `test_monitor_controls.py` covers each short circuit, mismatch, local exceptions, no transport, and publish exception. Rust `ControlRouter::set_with_mode` and focused fallthrough contracts cover local mismatch/error and safe MQTT decline before REST. | Rust exposes typed error and verification results, avoids a second cloud write after an indeterminate publish (.89), and scopes explicit on-demand BLE sessions. Managed BLE status/command overlap is .16.3. |
| Numeric cloud routing and wire | Upstream non-BOOL bypasses local, uses REST before MQTT, and selects its TSL ID and a shared modulo-65535 packet ID. `test_monitor_controls.py` covers REST success/decline/exception, packet bytes and wrap. Rust `CloudRestControlBackend/CloudMqttControlBackend`, .46/.94 and MQTT request progression cover typed writes, exact selected ID, REST decline, and no MQTT after an injected router-level error. | The concrete REST backend can flatten an uncertain numeric write into an apparent decline and send it again through MQTT (.106). Alias forwarding uses the typed rule adapter for numeric descriptors, but public `set_alias` rejects the same descriptors (.16.1). |
| Verification and session ownership | Upstream `test_control_readback.py` covers BOOL/ENUM match, mismatch, missing result, errors, unverified best effort when no mapping, and explicit opt-out. `test_monitor_controls.py` covers fresh TCP, shared poll lock and reentry. Rust TCP/BLE unit tests cover exact root ID readback, absence/mismatch and opt-out, and .95 covers shared TCP lease without needing Python thread reentry. | Rust's required root ID is deliberate safety, and BLE overlap remains .16.3. |
| HA dispatch | Original `_ha_command` and `test_ha_command_dispatch.py` cover exact aliases, whitespace/case boolean words, invalid/unknown payloads, charge-power and UPS select conversions, and discovery callback coverage. Rust `parse_command` and `commands_are_parsed_against_exact_writable_tsl_and_values` validate only registered topics and writable payloads. | Known AC charging-power legacy numeric spellings can fail before reaching the TSL allowlist (.16.2). Broker topic ownership, retained echoes and loop ordering belong to .30. |

Three new discrepancies remain open with focused test and independent
upstream review gates. This audit compared existing source and assertions.

### Control probing and restoration (`gur-1259c292.17`)

| Area | Original and Rust evidence | Disposition |
| --- | --- | --- |
| Device/property and safe start | Original `monitor_controls.py::probe_control_values` refuses missing device/control or unknown original, and returns no attempts for reversed bounds. `test_monitor_probe.py` pins these results and no-write behavior. Rust CLI selects the exact device/descriptor; `validate_probe_policy` requires writable bounded integer/enum, and `probe_values` refuses unknown original. | Rust uses typed errors for invalid arguments, limits writes and requires confirmation. Original-value coercion misses safe numeric input forms (.17.1). |
| Inclusive candidate order and pacing | Original tests pin exact ascending set/readback order, both bounds and stop on failure or mismatch. Rust `probe_candidates`, `probe_stops_on_fresh_readback_mismatch_and_restores_original_value`, `probe_tries_off_step_values_and_the_inclusive_maximum` and .56 cover those branches and bounded probes beyond advertised values. | Rust caps candidates at 256 and uses bounded timed reads and configurable settle intervals. It stops with an explicit reason at candidate cap, write failure, mismatch or unavailable readback. |
| Fresh extraction and conversion | Original `_current_control_value` clears the target's old sample then polls for data. `_extract_value_by_key` and `_normalize_probe_readback` tests pin traversal and TYPE conversion. Rust reads the target backend afresh after writing and normalizes candidate comparisons, with exact selected root IDs for transport verification. | Probe-only recursive lookup is missing (.17.3). Direct backend reads avoid clearing unrelated device caches. |
| Restoration and interruption | Original `probed` guard restores in finally after any attempted candidate; original tests cover failure and interrupted restore. Rust tests cover cooperative interruption, waiting for a bounded in-flight write, restoring after mismatches/failures, text encoding and confirmation failures. CLI `await_probe_with_interrupt` waits for cleanup. | Rust can write before dispatch when immediately cancelled or validating textual originals (.17.2). Direct embedding future drop abandons inline restoration after mutation (.17.4). An indeterminate numeric REST write routed again over MQTT is tracked separately in .106. |

Findings .17.1–.17.4 and .106 remain open with focused test and independent
upstream review gates. No probes against a device were run.

### CLI dispatch and one-shot operator output (`gur-1259c292.18`)

| Area | Original and Rust evidence | Disposition |
| --- | --- | --- |
| Entry points and modes | `pecron_monitor.py::_main` routes setup/auto, local/no-local/no-BLE/REST, controls, status, writes, raw and diagnostics. Rust `Cli/dispatch` exposes equivalent subcommands and transport policies; `Setup`, `Config`, TUI and completion handle operator input independently. CLI and resolution tests pin safe mode selection and pre-auth cadence. | Flag names, structured output and config validation are intentional Rust CLI design choices. Standalone HA bridge enablement is missing (.18.4). Setup details remain .5 and probe details .17. |
| Device scoping and authorization | `test_cli_device_selection.py` pins exact key/name case-fold, rejects ambiguous or absent matches and refuses multi-device writes. Rust `cli_devices/select_cli_device/filter_devices` and operator tests preserve explicit single-device writes, approval and read-only all-device behavior. | Substring convenience needs exact identity precedence (.18.2). TLS/TSL and resolved binding are .3/.16. |
| One-shot set | `monitor_status.py::one_shot_command` sets AC then DC after transport setup and reports both fields from a final read. Rust `run_set` uses an explicit approved target and available initialized sources, applies both in order, stops the MQTT runtime and reports route/verification. | Typed numeric aliases are already .16.1, now with CLI integration noted. Final observed AC/DC status is missing for accepted-only cloud writes (.18.5). |
| One-shot status | `test_status_output.py` and `test_status_once_local_retry.py` pin no-data, connected/offline reporting, re-poll, warm-up controls, status/pack/net-power/time rendering and graceful MQTT shutdown. Rust `run_monitor_status_once` and `monitor_tests.rs` cover deadline, passive MQTT between requests, cancellation cutoff, settings-only, source labels, multi-model capacity and pack output. | Rust uses monotonic deadlines and verified readiness instead of fixed startup sleep. Quota/cadence, display totals and warm-up are .7/.10/.13/.15. |
| Diagnostics and raw data | Original diagnostics verify binding/catalog/TSL then request status; original raw collects over enabled sources and displays per-device known, unknown and original fields. Rust `run_diagnostics` uses the fakeable diagnostic contract and redacted status evidence. `safe_raw_output` tests redaction while retaining unknown fields. | .80 preserves diagnostics as read-only. Rust raw currently ignores the selected local or MQTT mode and can collapse duplicate names (.18.1). |
| Signals and cleanup | Original signal handler interrupts sleepers with Ctrl-C or SIGTERM and still runs cleanup. `test_cli_device_selection.py::test_sigterm_interrupts_a_sleeping_monitor_and_exits_cleanly` pins it. Rust forwards Ctrl-C into probe cancellation, but continuous CLI normal signal shutdown is missing. | .18.3 covers CLI monitor, one-shot and TUI cleanup. HA app broker lifecycle remains .30. |

Findings .18.1–.18.5 remain open with focused test and independent review
gates. This audit inspected source and existing assertions.

### Low-battery notifications (`gur-1259c292.19`)

| Area | Original and Rust evidence | Disposition |
| --- | --- | --- |
| Threshold, invalid inputs and cooldown | `monitor_alerts.py::_check_alerts` accepts nonnegative SOC at or below the threshold, tracks each device separately, requires strictly greater elapsed time and sets cooldown before sending. `test_monitor_alerts.py` covers legal/invalid readings, equality and rejected delivery; analogous Rust contracts drive `AlertManager::observe_at`. | Rust also rejects nonfinite/out-of-battery-range samples. Recovery notification is opt-in (.45). Managed source selection, event deduplication, shutdown-zero suppression and observed timestamps are covered by .74/.77. |
| Labels and message | Original `_get_device_name/_send_alert` resolve label then device key, format battery/voltage and integer hours/minutes. Rust `format_message` matches the upstream normal message; `test_device_name_lookup_fallback_and_upstream_message_format` checks common and direct-API fallbacks. | Managed remaining-time defaults differ (.19.1). A cloud row missing a display name can mask the configured label (.19.2). |
| Destination wire and secrets | Upstream `test_alert_message_and_destination_requests` checks 10s Telegram form POST, ntfy title plus UTF-8 body and webhook JSON numerics and content type. Rust `test_alert_message_and_destination_requests_match_upstream_contract` pins the same forms; concrete loopback webhook tests check non-success and success. | Rust deliberately bounds supported URL schemes, rejects credential-bearing authority/fragments, disables redirects, and sanitizes errors. No credential or external endpoint access in this audit. |
| Failure isolation | Original independently catches each destination exception and continues, and a failed delivery still reserves cooldown. Rust `test_each_destination_failure_is_isolated_and_failed_delivery_starts_cooldown` exercises all channel failures with a recording sender. | An incomplete enabled channel can fail managed startup before per-destination isolation (.19.3). Keep safe validation and other channels working. |

Findings .19.1–.19.3 are open with focused test and independent review gates.

### Persisted output state (`gur-1259c292.20`)

| Area | Original and Rust evidence | Disposition |
| --- | --- | --- |
| Path resolution | Original `output_state.py::_state_path` uses nonempty PECRON_STATE_PATH then Path.home()/`.pecron-monitor-state.json`. The original temporary-store tests set the override. Rust `OutputStateStore::new` honors that override, adds a configured fallback, and supports home expansion. | The service/embedding fallback with neither HOME nor USERPROFILE is missing (.20.4). Explicit configured-path support is an intentional Rust extension. |
| Schema, loading and corrupt siblings | Original `TestOutputStatePersistence` covers normal/voltage writes, legacy missing voltage, corrupt/missing file and invalid individual entries. Rust `snapshot_roundtrip_overwrite_clear_corrupt_malformed_and_atomic_temp_cleanup` covers complete shape, nulls, isolation and corruption. It intentionally validates JSON boolean types before data can trigger an output restore. | Read and corrupt handling can silently hide persisted state or allow a destructive rewrite (.20.1). Required nullable SOC is accidentally optional on Rust load (.20.5). |
| UTC, legacy time and expiry | Original `OutputSnapshot.now/age_seconds` use UTC and accept timezone-naive timestamps as UTC, return infinity on malformed values, and compute signed ages. Rust `snapshot_age_matches_python_naive_and_fractional_iso_times` covers normal, naive, date/week forms, offsets, fractional input and malformed values. The output uses canonical UTC. Some permissive noncanonical Python timezone offsets are rejected by Rust. | Runtime output and staleness clock truncate to seconds (.20.6). Restore planning and max/min policy belong to .22. |
| Write, clear, restart and atomicity | Original `save/clear/get/_save_all` insert, overwrite and clear, reopen for restart, and use same-directory exclusive temp, fsync and rename. Rust matches those normal paths and owner-private temp creation. `test_restore_boundaries.py` separately covers a saved snapshot without in-memory timestamp and save error containment. | A failed temp open can delete a file the writer did not create (.20.2). Concurrent read-modify-replace can drop unrelated records (.20.3). Runtime persistence failure handling is scoped to .22. |

Findings .20.1–.20.6 have focused test and independent upstream review
gates and remain open. The audit used repository source and existing assertions.

### Home Assistant discovery catalog (gur-1259c292.21)

| Area | Original and Rust evidence | Disposition |
| --- | --- | --- |
| Inventory and identity | Original ha_discovery.py::_publish_discovery/_pub_config set unique IDs, device metadata, state topic and dual availability. test_ha_discovery_catalog.py pins minimal and all-capability golden maps. Rust entity_specs/discovery_config, verify_catalog and stable identity tests establish corresponding PPS active/stale references and payloads. | Full replay and deferred goldens remain .29.3. WB12200 metadata and state-only beep differences are .21.2. |
| Capabilities and commands | Original _has and TSL tests cover optional exact/alternate codes and sparse models. Rust requires writable compatible types for command bindings, preserves sparse catalogs, and has dedicated bypass (.54) and auto-dim (.76) contracts. | The original read-only UPS entity is missing (.21.1). Legacy numeric select input is .16.2. |
| Templates and metadata | Original _select_template, test_entity_categories.py, test_state_class.py and test_ha_audit.py cover absent selects, config category downgrades, measurements and string label exceptions. Rust category_and_state_class_rules_match_upstream_contract, WB label and select-template tests map these. | Label state is .26/.62, device template metadata for WB is .21.2, and energy is .27. |
| Deferred ports and packs | Original _ensure_port_discovery/_ensure_pack_discovery plus ghost-suppression and catalog tests establish absent-until-observed, metadata, true zero, one-time registration and replay. Rust pending port/pack paths and fake-publisher tests cover zero, initial absence, idempotence and retry. | Full port and pack fixtures remain .29.3. State invalidation and detach belong to .26. |
| Stale ownership and replay | Original _clear_stale_entities, catalog and republish tests cover startup clear, reconnect, and preserving current owned topics. Rust tests cover its acknowledgement barrier, failed and disabled startup cleanup, and ownership on replay. | Existing lifecycle issues remain .52 and its children. The stale-topic regression in .52.3 must use an actually inactive topic. |

Findings .21.1 and .21.2 remain open with focused test and upstream review
gates. The audit used local source and existing assertions.

### Offline-to-online output restoration (gur-1259c292.22)

| Area | Original and Rust evidence | Disposition |
| --- | --- | --- |
| Disabled behavior and healthy state | Original monitor_restore.py::_note_outputs_while_charged is inert when disabled and remembers AC/DC only above the percentage and optional voltage thresholds. test_restore_outputs.py covers intentional off, retaining pre-shutdown state, nested SOC and switch coercion. Rust observe_outputs_while_healthy and output_restore_contract cover those cases, including strict greater-than thresholds. | Rust preserves independently observed switch values across partial samples and clears remembered values at a new online period. |
| Offline capture | Original _on_device_offline tests either low SOC or low voltage, skips incomplete evidence, prefers remembered outputs and defaults unobservable switches off. Rust device_offline and low_soc_or_low_voltage_captures_outputs_and_unknown_switches_default_off pin the same normal path. | Original catches and logs save failures; Rust library returns a typed failure. Managed callers must contain it. Storage/corruption boundaries are .20. |
| Plan eligibility and worker dedup | Original _on_device_online tests optional enablement, missing/stale snapshot, brief outage, duplicate events and restart without memory. Rust device_online and output_restore_contract exercise age threshold, persisted-only plans, enabled/disabled paths, and claims. | Worker entry must validate current issued plan (.22.3). Failed cleanup can leave a claim permanently set (.22.1). Subsecond snapshot expiry is .20.6. |
| Worker writes and terminal paths | Original _restore_outputs_worker compares AC/DC, skips already matching outputs, isolates individual errors, repeats till observed match/deadline, clears on terminal success/timeout, and retains a snapshot on shutdown. Original test_restore_outputs.py and test_restore_boundaries.py pin those paths. Rust run_restore and fake-control tests match the ordinary paths, except an executor call can stall cancellation and exceed the deadline (.22.2). | .22.1–.22.3 block the managed integration task .33. Completion means a fresh observed match, distinct from a transport accepting a write. |
| Integration | Upstream monitor_cloud.py::_on_message routes online/offline MQTT transitions to restoration; test_restore_boundaries.py verifies callbacks. Rust MqttStatusCache records availability, while RestoreManager is currently used as an explicit library component. | Managed CLI/add-on capture, event hookup, restart and route restoration remain .33. Decode semantics for online messages are .12.1. |

Findings .22.1–.22.3 remain open with focused test and upstream review gates.

### Rules and command execution (gur-1259c292.23)

| Area | Original and Rust evidence | Disposition |
| --- | --- | --- |
| Managed eligibility and metrics | Original monitor.py::_process_data and monitor_rules.py::_evaluate_rules have separate completeness and sanity guards. test_rules_voltage.py and test_rules_compound.py cover inclusive thresholds, missing values, genuine zero and AC/DC component sums. Rust AutomationEngine::evaluate_inner, condition_matches and rules_contract.rs cover direct rules, and managed source/provenance contracts distinguish newly observed data from stale MQTT fields. | Managed known-SOC without voltage can still trigger in Rust (.23.2). Preserve the narrowly documented fresh-power-after-gap exception. |
| Compound, state, and schedules | Original uses AND across recognized triggers, state and states as preconditions, exact schedule string, and inclusive-start/exclusive-end window including midnight wrap. Rust test contracts cover compound triggers, state-only refusal, malformed inputs and time windows. | Named state and persistence are .24. Valid unpadded window endpoints are missing (.23.5). Rust intentionally rejects invalid clock numbers before starting. |
| Startup and cooldown | Original _run_init_rules runs a single pass with init enabled and per-device telemetry. test_rules_boundaries.py checks per-rule/per-device cooldowns and equality. Rust init/cancellation, event-time, rule-identity and cooldown tests cover initial pass, no replay, exact boundary and isolation. | Rust uses original event time in managed mode (.99) and validates config before actions. |
| Targets, actions and errors | Original checks target then performs AC, DC, UPS, set-state and command in order. A missing control skips just its action; true exceptions abort only that rule. Rust execute_actions and fixed-order/exception contracts cover the same, including writable TSL and refreshed catalog guards. | Definite declines and local mismatches need separate handling from exceptions and successful writes (.23.3). Numeric aliases are .16.1 and uncertain cloud writes are .106. |
| Command context, execution and output | Original shlex/argv shell-free, default 30s, JSON stdin includes triggering/target device, measurements, telemetry and all state variables. test_rules_boundaries.py and test_rules_multivar.py pin failure, timeout and payload. Rust .23.1 and rule command contracts cover context, direct argv execution, bounded output, nonzero exit and descendant-pipe/deadline cleanup (.88). | Rust command actions require an installed executor, string argv entries and a bounded timeout. Both implementations can resolve executables through PATH. Quoting parity is covered in .23.4. Successful stdout/stderr handling is tracked in .23.6. |

Findings .23.2–.23.6 remain open with focused test and independent review
gates. This pass inspected existing tests and ran no external commands or
hardware controls.

### Home Assistant retained state and availability (gur-1259c292.26)

| Area | Original and Rust evidence | Disposition |
| --- | --- | --- |
| State shape and encoding | Original ha_state.py::publish_state and test_ha_state_output.py pin exact fields, first-present paths and real zero values, integer/decimal formatting, switch words, raw select values and enum labels. Rust update_state_cache and tests/ha_state_contract.rs plus WB/REST switch tests map those shapes. The telemetry field-path table and captured fixtures remain .29.1. | Rust adds quality, source and age metadata and contains invalid data. Decimal ties/tiny rounded voltage are .26.2. |
| Partial state, SOC and power | Original ghost-suppression, voltage, device status inference and total-power tests cover host vs overall SOC, attached-pack preference, preserving positive voltage and recomputing input/output totals from new components. Rust updates SOC from ordered source packets, preserves sparse state and tests MQTT-gap invalidation, local shutdown-zero suppression and cached inference. | Fresh total acceptance still uses the merged display view (.26.1). Source-specific shutdown and alert-only events are .74/.77. |
| Deferred resources and detach | Original test_pack_slots.py/test_ghost_suppression.py pin first-observed port discovery, idle zero, attached slot labels and explicit nulls on detach. Rust pending discovery and update_pack_cache maintain the same distinction, using fresh pack events instead of stale accumulated packs. | Connected pack's missing measurements differ (.26.3). Full discovery goldens remain .21/.29.3. |
| Retained seeding and replay | Original ha_bridge.py::_on_state_message seeds missing keys from retained state only, ignores live echoes and does not overwrite current fields. Rust seed_retained_state and tests/ha_state_contract.rs pin first partial output after seeding, invalid shapes and live echo rejection; the add-on fake broker also covers the seeding path. | Rust registers device identity before seeding and can accumulate state during disconnection for later replay. Topic/connection handling belongs to .30 and cleanup lifecycle to .52. |
| Availability | Original test_ha_state_output.py and test_ha_audit.py cover broker-independent last-seen, no availability before connect, both availability levels, exact stale boundary and never-reporters. Rust has fake-clock tests for each transition, stale cached samples not refreshing last-seen and retryable publish failures. | Rust keeps stale state and availability separate, and retains local state on publish failure for replay. Energy integration's observed samples are .27. |

Findings .26.1–.26.3 remain open with focused test and independent review
gates. Existing source and test assertions were inspected.

## Sequential parity audit — opt-in Home Assistant energy (`gur-1259c292.27`)

| Original behavior and reference | Rust coverage and disposition |
| --- | --- |
| `ha_bridge.py:53–61`, `ha_discovery.py:646–667`, and `test_ha_energy_sensors.py` opt-in/non-PPS discovery cases | `src/home_assistant.rs` constructs the integrator only when enabled and emits the three PPS kWh `total_increasing` entities independently of device-reported `total_energy`. Covered in `tests/energy_contract.rs::energy_discovery_is_opt_in_and_dashboard_compatible_for_pps_models`. |
| `ha_state.py:24–65,527–536` and `test_ha_state_output.py::test_enabled_energy_integrator_receives_only_observed_power_sources` | Rust extracts the same AC input, AC output and DC output raw paths and publishes cached rounded kWh. The managed bridge uses a merged snapshot for sampling. `gur-1259c292.27.1` tracks provenance, per-packet time, explicit unavailability and multiple observations. `.26.2` includes derived-energy rounding at nine decimals and preserving very large finite counters. |
| `energy_state.py:48–103` and `test_ha_energy_sensors.py` integration, missing/unavailable channel, invalid elapsed and device-isolation cases | `src/energy.rs` covers finite nonnegative readings, trapezoids, partial omission, per-channel reset, zero/backward/excessive time, private monotonic samples and device isolation. Default 1800 seconds and configurable slower cadence are covered by `default_gap_accepts_twenty_minute_sampling_and_rejects_long_gaps` and the app-config tests in `src/home_assistant.rs`. |
| `energy_state.py:20–27,95–160` and `test_ha_energy_sensors.py` restart/isolation cases | `src/energy.rs` tests env precedence, `devices` JSON, restart without transferring sample times, bounded known channels, malformed entries and retry after path recovery. Rust also rejects overflowing accumulator updates. `gur-1259c292.27.2` tracks account-home fallback and named tilde expansion, `.27.3` temporary-file ownership, `.27.4` unreadable/malformed state diagnostics, and `.27.5` Python-compatible numeric spellings. The enabled `serde_json` arbitrary-precision feature already isolates an over-range exponent from otherwise-valid siblings. |

Audit verification was source and test assertion review. The five follow-ups are open, each with a focused test gate and an independent original-source review gate.

## Sequential parity audit — Home Assistant MQTT broker (`gur-1259c292.30`)

| Original behavior and reference | Rust coverage and disposition |
| --- | --- |
| `ha_bridge.py:88–217` and `test_ha_connection.py` constructor, old-client teardown, first attempt, exact retry boundary, successful/rejected CONNACK and callback ordering | `pecron-addon` uses one polled rumqttc event loop and cancellable per-connection replay. `rejected_connack_does_not_replay_until_reconnect_is_accepted` and `mqtt_lifecycle_replays_discovery_rejects_retained_commands_and_shuts_down` exercise acceptance and reconnect. Configurable retry cadence remains `.103`. Broker host selection is explicit in Supervisor, TLS is an opt-in extension, and upstream optional username behavior is `.30.1`. |
| `ha_bridge.py:122–146`, `ha_discovery.py` command-topic registration, `test_command_subscriptions.py` per-device, missing-control and duplicate cases, and `test_ha_audit.py` first-connect discovery reset | `HomeAssistantBridge::command_topics` derives bindings from registered writable discovery entities. Add-on queues discovery before command subscriptions, then retained availability and state subscriptions. Fake broker cases cover lost/rejected SUBACK and startup cleanup PUBACK timeouts. `.52` owns discovery cleanup/collision and `.83` owns saturated replay completeness. |
| `ha_bridge.py:155–178,219–242`, `test_ha_connection.py` malformed UTF-8/shape/retained and handler isolation, and `test_ha_audit.py` retained seed and live echo | `run_ha_mqtt` filters retained commands and state echoes, lossily decodes commands, and consumes retained object fields only for registered devices without overwriting live fields. `seed_retained_state` and fake broker lifecycle cases cover core replay. `.52.4` tracks pre-CONNACK buffered deliveries, `.30.2` tracks pre-existing pending unsubscribe work across connections, and `.30.3` tracks invalid topics competing for valid command queue slots. The bounded asynchronous state handoff is a Rust adapter choice. |
| `monitor_controls.py:309–368`, `test_ha_command_dispatch.py` six toggle slugs, spelling, invalid payload/slug, select normalization, numeric transport and discovery coverage | `parse_command` validates exact registered topics and TSL, accepts ON/TRUE/1 and OFF/FALSE/0, and add-on `execute_ha_command` contains routing errors. Numeric routes follow the existing control router. Exact advertised options are tested in `commands_are_parsed_against_exact_writable_tsl_and_values`. Upstream alternate numeric spellings are `.16.2`. |
| `ha_bridge.py:244–280`, `monitor_cloud.py:482–498`, and `test_ha_audit.py` dual availability, stale/never-reporter and graceful shutdown | `.26` covers state/availability semantics and `.55` covers LWT, retained QoS 1 and graceful lifecycle. Rust broker tests observe abrupt LWT, retained offline, full command queue and reconnect shutdown. `.30.4` tracks unbounded outstanding checks under backpressure, and `.30.5` tracks error-path teardown after monitor join failure. |

Audit evidence was original source and test assertions, Rust code and fake-broker test assertions. The five new bugs remain open with focused test and independent original-source review gates. This bridge is separate from Pecron cloud MQTT.

The `.52.4` and `.52.5` fixes reuse the exact clean-CONNACK boundary in pinned
rumqttc. Before polling the new session, the add-on discards buffered incoming
state and command publishes and invalidated QoS 1 collision state. Broker
deliveries from the new session and retransmissions from accepted resumed
sessions retain their existing behavior. Fake-broker regressions cover the
retained-state wait and unsubscribe, fresh commands, stale publish rejection,
startup cleanup PUBACKs, and graceful shutdown. Independent upstream reviews
passed for both fixes.

The `.52.3` discovery pass uses the exact per-device set of tombstones
already confirmed by the startup barrier. The first pass skips duplicates from
that set. Reconnects and startup-clear-disabled passes still sweep inactive
topics once, and a newly owned topic outside the set remains eligible for
cleanup. Retained configs published before a device's first full pass
invalidate their corresponding tombstone evidence. The focused unit tests
count each active and stale topic in both the direct and managed paths.
The `.30.2` unsubscribe retry state now belongs to the event-loop connection.
It resets on loss and accepted CONNACK before a fresh subscription. A fake
broker with a one-slot request queue verifies both old retry rejection and
current retry delivery.

## Sequential parity audit — operator docs and deployment (`gur-1259c292.28`)

| Original behavior and reference | Rust coverage and disposition |
| --- | --- |
| `README.md` Quick Start, Usage, Configuration, Alerts, Automation, Offline, Troubleshooting and Security, plus setup wizard tests | `docs/cli.md`, `docs/tui.md`, `docs/alerts.md`, `docs/automation-and-restore.md` and CLI/setup contracts cover the corresponding operator entry points. Rust names commands and config fields differently and documents private config, config-path selection, transport prerequisites and cached local operation. Runtime option differences are tracked under `.5`, `.18`, `.19`, `.22` and `.23`. |
| `README.md` Home Assistant and Energy Dashboard, `test_ha_connection.py`, `test_ha_energy_sensors.py` | `docs/home-assistant-addon*.md` and `DOCS.md` cover Supervisor install, broker, availability, runtime volume and troubleshooting. Energy setup and dashboard use are `.28.2`, standalone CLI bridge wiring is `.18.4`, and broker retry remains `.103`. The Rust library also exposes an embeddable bridge as documented in `docs/library-api*.md`. |
| `docs/{E1000LFP,E1500LFP,E3800LFP,WB12200,known-pecron-api-quirks}.md`, including raw examples, TSL, firmware observations, and cloud quota guidance | `docs/model-support.md` and `docs/parity-and-limitations.md` describe the implemented subsets and link to the originals. Runtime/model gaps are owned by `.2`, `.4`, `.7`, `.10`, `.11`, `.16` and `.21`. Explicitly preserve uncertain firmware results and the opt-in hardware boundary. Original hardware statements do not establish universal compatibility. |
| `pyproject.toml`, `requirements.txt`, optional `ble` extra, checkout `uv.lock`, original CI install/import and Python 3.9–3.12 matrix | `Cargo.toml` names library/bin/features and declares Rust 1.85; `Cargo.lock` and `--locked` cover Rust dependency selection. The original local `uv.lock` is untracked in that checkout, and published upstream CI installs extras from metadata. Rust tests include no-default library, default CLI, TUI/add-on, MSRV and platform checks. Actual build verification from the packaged crate is `.28.4`. |
| `Dockerfile`, `.dockerignore`, `docker-compose.yml` and README standalone Docker | Rust Dockerfile builds and starts the distinct Home Assistant Supervisor image with s6 and `/data/options.json`. Build matrix jobs cover the two declared image architectures. A general-purpose CLI container with mounted private config, persistent state, and host-network guidance is `.28.1`, downstream of standalone HA wiring `.18.4`. |
| `run.sh`, `pecron-monitor.service`, `setup_wizard.py:419–518` and README systemd instructions | `.37` tracks service generation, explicit installation, stable launcher, user/workdir, symlinks/arguments, restart and network readiness. This audit added stubbed service lifecycle cases to `.37`. There is no focused original systemd test. |
| `CONTRIBUTING.md`, `llms.txt`, `CHANGELOG.md`, and original `tests/README.md` | `README.md`, `tests/README.md`, `docs/releasing.md`, `CHANGELOG.md` and release jobs cover user tasks, offline test selection, changelog and desktop artifacts. `.28.3` tracks missing contributor and diagnostic report guidance. Desktop version/checksum/Windows path contracts are in `scripts/test-cli-package.sh` and the release workflow. |

The checkout and packaged relative Markdown link checks passed. The synthetic Linux and Windows archive contracts passed, including a Windows drive-path simulation, and `cargo package --offline --locked --list --allow-dirty` showed the expected binary sources, lockfile and placeholder hardware config. Native platform and image builds were inspected through workflow definitions for this audit. Four new bugs remain open with their gates.

## Sequential parity audit — fixtures and hardware boundaries (`gur-1259c292.29`)

| Original behavior and reference | Rust coverage and disposition |
| --- | --- |
| `tests/conftest.py`, package marker files, synthetic E1500/E300 sensor samples and mocked Paho, `tests/contract/test_sensor_fields.py`, `test_protocol.py` and fixture directories | `tests/harness_contract.rs` covers synthetic decoding, real-capture registry with explicit absent branches, raw sensor extraction/ranges/model coverage reporting and exact TTLV frame comparison. The real capture registry stays empty pending sanitized samples. Rust substitutes injected async publishers/local fakes for the Python global mock. `.29.1` is closed. |
| `tests/fixtures/ha_discovery/catalog.json` and `test_ha_discovery_catalog.py` full and minimal capabilities, first-clear replay, deferred ports and all pack metadata | `tests/ha_discovery_contract.rs` and fixture catalog cover baseline active/stale entities. Exact full replay and deferred metadata remain gated in open `.29.3`, which depends on `.52`. |
| `tests/hardware/config_loader.py`, `hardware-devices.example.json`, `validate_config.py` and `test_hardware_config_loader.py` | `tests/hardware/config.rs`, `tests/hardware_config_contract.rs` and the offline validator cover env/file precedence, tilde, schemas, invalid inputs, output filtering, exit status and redaction. `.29.2` and `.29.6` are closed. Rust deliberately requires model metadata, validates key/address before contact, and permits a local BLE configuration. |
| `tests/hardware/test_auto_discovery.py` exact LAN IP assertions and injected scan equivalents | `lan_auto_discovery`, `lan_discovery_harness.rs`, `lan_discovery_contract` cover strict identity and expected-IP matches, missing/wrong/duplicate matches and restricted private scan boundaries. `.29.5` is closed. The live target requires an explicit subnet instead of inferring one. |
| `test_all_devices.py` required readings and aggregate errors, and `test_e3800_readonly.py` model preflight, frame allowlist, reconnect/retry/deadline/cleanup | `pecron_hardware`, `runner_harness.rs` and the `e3800_readonly`/`e3800_readonly_contract` pair cover basic and bounded read-only paths, including fake-peer pre-write rejection and reconnect cases, redacted aggregate errors and no-target checks. `.29.7` is closed. Rust intentionally rejects malformed E3800 voltage placeholders and preflights all configured targets before the first connection. |
| `tests/hardware/conftest.py`, package marker and `tests/README.md` explicit-run boundary | `.29.4` covers Cargo required feature plus ignored tests, ordinary fake contracts and CI flags in `scripts/check-hardware-test-boundaries.py`. The checker passed against the actual manifest. `.29.8` checks the exact Cargo metadata source for every fake and physical target before reading it, and rejects altered aliases in the checker self-test. |

The original independent review gate passed. This recheck confirms `.29.1–.29.7` remain covered by their recorded review/implementation disposition, and identified a fake-target source-path gap. The `.29.8` checker now rejects a renamed path, a swapped fake path, a physical source substituted for a fake source, a matching suffix outside the expected path, a relative path, and a wrong target kind. The checker passes against the real Cargo manifest and its synthetic regressions. No physical tests ran.

The initial `.29.3` fixture was copied from upstream and models both original
TSL capability sets. The current Rust fixture also expects the legacy
`binary_sensor/beep` tombstone in both stale topic sets after the state-only
beep and legacy discovery migration work in `gur-1259c292.21.2` and its
follow-up. Bypass uses a distinct positive TSL case.
Managed discovery verifies full retained QoS 1 payloads and exact active/stale
counts on startup and reconnect. The adapter preserves the original command
topic set in stable sorted order. Status-driven tests compare all nine port
and 20 pack configs, including device metadata and both availability topics,
and confirm each appears only after its first observation.

## Final source-to-Rust audit index (`gur-1259c292.25`)

Original-source baseline is the adjacent `pecron-monitor` checkout at
`284af0534d995bf67d5ece53ca7f203c9d7495e4`. The index names each tracked
original file. The cited audit sections and GUR cards contain branch-level
coverage, exact test functions, intentional Rust differences and the open
findings. Upstream unit names below are under `tests/unit/`.

| Domain and audit | Original source and original test inventory | Rust implementation and focused regression surface |
| --- | --- | --- |
| Cloud login and regional fallback `.1`, account catalog `.3`, REST `.6` | `cloud_api.py`, `constants.py`. `test_domain_fallback.py`, `test_auth_key.py`, `test_tsl_gating.py`. | `src/cloud_auth.rs`, `src/auth.rs`, `src/cloud_api.rs`, `src/cloud/models.rs`, CLI cloud selection and `default_control_catalog_contract.rs`. Direct request/typed decode tests, fake API, region fallback and exact refresh boundary. |
| Models, telemetry and display `.2`, `.10`, `.18` | `constants.py`, `helpers.py`, `monitor_data.py`, `monitor_status.py`, `pecron_monitor.py`. `test_helpers.py`, `test_merge_device_data.py`, `test_monitor_data.py`, `test_model_behavior.py`, `test_device_status_inference.py`, `test_telemetry_field_detection.py`, `test_total_power_fallback.py`, `test_voltage_filter.py`, `test_pack_slots.py`, `test_cli_device_selection.py`, `test_status_output.py`, `test_status_once_local_retry.py`. | `src/model.rs`, `src/telemetry.rs`, `src/monitor.rs`, `src/monitor_tests.rs`, `src/cli.rs`. `model_catalog_contract.rs`, `soc_provenance_contract.rs`, `pack_ttlv_contract.rs`, `cli_operator_contract.rs`, and the one-shot interleaving tests. |
| TTLV, local TCP, BLE and LAN `.4`, `.8`, `.9`, `.11` | `protocol.py`, `local_transport.py`, `ble_transport.py`, `lan_scan.py`. `test_protocol.py`, `test_local_protocol.py`, `test_local_transport_wire.py`, `test_ble_transport.py`, `test_control_readback.py`. | `src/protocol.rs`, `src/transport/{tcp,ble,selection}.rs` and their tests. TTLV fixture contracts, local fake-peer cases, `lan_discovery_contract`, `e3800_readonly_contract` and raw packet guards. |
| Managed authentication, Pecron cloud MQTT, warm-up, local setup and polling `.7`, `.12`–`.15` | `monitor.py`, `monitor_cloud.py`, `monitor_polling.py`. `test_monitor_auth.py`, `test_local_fix.py`, `test_monitor_mqtt.py`, `test_monitor_run.py`, `test_mqtt_recovery.py`, `test_offline_retry.py`, `test_poll_interval_floor.py`, `test_request_status.py`, `test_run_local_retry.py`, `test_local_shutdown_zero_frame.py`. | `src/cloud/{fallback,mqtt}.rs`, `src/transport/{selection,selection_tests}.rs`, `src/warmup{,_tests}.rs`, monitor and CLI orchestration. `connection_lifecycle_parity.rs` and fake broker and scheduled-retry contracts. |
| Control routing and probing `.16`, `.17` | `monitor_controls.py`, `protocol.py`, `local_transport.py`, `ble_transport.py`. `test_monitor_controls.py`, `test_control_readback.py`, `test_monitor_probe.py`, `test_tsl_gating.py`. | `src/controls{,_tests}.rs`, `src/diagnostics{,_tests}.rs`, routes in `src/cli.rs` and `src/bin/pecron-addon.rs`. Existing routed writes, verification/differing result and probe restoration fake contracts. |
| First-run setup `.5` | `setup_wizard.py`, `pecron_monitor.py`, `test_setup_security.py`, `test_cli_device_selection.py`. | `src/cli.rs`, `src/tui.rs`, `src/config.rs`, `cli_operator_contract.rs` and setup and config tests. |
| Alerts, persistence, output restoration and rules `.19`, `.20`, `.22`–`.24` | `monitor_alerts.py`, `output_state.py`, `monitor_restore.py`, `monitor_rules.py`. `test_monitor_alerts.py`, `test_restore_boundaries.py`, `test_restore_outputs.py`, `test_rules_boundaries.py`, `test_rules_compound.py`, `test_rules_engine_state.py`, `test_rules_multivar.py`, `test_rules_voltage.py`. | `src/{alerts,output_state,restore,rules}.rs`. `alerts_contract.rs`, `output_restore_contract.rs`, `rules_contract.rs`, `rule_state_persistence_contract.rs`, `rules_mqtt_provenance_contract.rs`, `managed_rule_event_time.rs`. |
| Home Assistant discovery, state, energy and broker `.21`, `.26`, `.27`, `.30` | `ha_bridge.py`, `ha_discovery.py`, `ha_state.py`, `energy_state.py`. `test_command_subscriptions.py`, `test_entity_categories.py`, `test_ghost_suppression.py`, `test_ha_audit.py`, `test_ha_command_dispatch.py`, `test_ha_connection.py`, `test_ha_discovery_catalog.py`, `test_ha_discovery_republish.py`, `test_ha_energy_sensors.py`, `test_ha_state_output.py`, `test_state_class.py`. | `src/home_assistant.rs`, `src/energy.rs`, `src/bin/pecron-addon.rs`. `ha_discovery_contract.rs`, `ha_state_contract.rs`, `energy_contract.rs`, `addon_contract.rs` and add-on fake broker scenarios. This broker is separate from the cloud connection. |
| Hardware and fixtures `.29` | `tests/README.md`, `tests/conftest.py`, `tests/__init__.py`, `tests/unit/__init__.py`, `tests/contract/__init__.py`, `tests/contract/test_sensor_fields.py`, `tests/fixtures/ha_discovery/catalog.json`, `tests/hardware/__init__.py`, `tests/hardware/conftest.py`, `tests/hardware/config_loader.py`, `tests/hardware/hardware-devices.example.json`, `tests/hardware/test_all_devices.py`, `tests/hardware/test_auto_discovery.py`, `tests/hardware/test_e3800_readonly.py`, `tests/hardware/validate_config.py`, and unit `test_hardware_config_loader.py`. | `tests/harness_contract.rs`, `tests/hardware_config_contract.rs`, `tests/hardware/` and corresponding fixtures and boundary checker. Rust module separation has no Python package-marker counterpart. Actual capture gaps and physical opt-in are explicit in the `.29` crosswalk. |
| Docs, packaging, service and CI `.28` | `.dockerignore`, `.gitignore`, `.github/ISSUE_TEMPLATE/bug_report.yml`, `.github/ISSUE_TEMPLATE/feature_request.yml`, `.github/workflows/ci.yml`, `CHANGELOG.md`, `CONTRIBUTING.md`, `Dockerfile`, `README.md`, `docker-compose.yml`, `docs/E1000LFP.md`, `docs/E1500LFP.md`, `docs/E3800LFP.md`, `docs/WB12200.md`, `docs/known-pecron-api-quirks.md`, `llms.txt`, `pecron-monitor.service`, `pyproject.toml`, `requirements.txt`, `run.sh`. Local untracked `uv.lock` also inspected. | Rust `README.md`, `docs/`, `DOCS.md`, manifest/lock, workflows, Supervisor `Dockerfile`/`rootfs`, and packaging scripts. Relative-link, packaging and hardware-scope checks were run. `.28.3` covers the contributor and structured diagnostic-reporting counterpart. `.28.1`, `.28.4` and `.37` cover gaps in deployment and package verification. |

### Findings recorded at the source-audit closeout

- P1 reliability and correctness: cloud fallback, token/session recovery and identity (`.7.2`, `.12.2`, `.34`, `.60`, `.61`), incomplete binding listings (`.3.1`), TTLV parser bounds and pack shape (`.4.11`, `.4.14`), Home Assistant replay/acknowledgement/retained state and deferred catalog (`.52`, `.52.4`, `.52.5`, `.83`, `.29.3`), output restore wiring (`.33`), and alert completeness (`.77`).
- P2 behavior and integration: setup defaults/local keys (`.5`, `.6`, `.14` child findings), local read and discovery behavior (`.8`, `.9`, `.11` child findings), telemetry/cadence (`.10`, `.12`, `.13`, `.15` child findings), routing and operator workflows (`.16`–`.19` child findings, `.96`, `.106`), persisted snapshots and rules (`.20`, `.22`, `.23` child findings), and Home Assistant state, energy, broker and packaging (`.21`, `.26`–`.30` child findings, `.103`).
- P3 includes the Linux systemd service (`.37`), TCP read deadline coverage (`.11.4`), and fractional restore timestamp precision (`.20.6`). GUR remains authoritative for each status, prerequisites and verification gates.

The source audit closed on source coverage, classified differences, and
verified GUR tracking. The implementation work and tests are recorded in
later dated sections. The final implementation verification at the end of
this document records the current evidence.

The file-index check accounted for all 111 tracked original paths, including
53 unit test files. GUR read-back verified 385 directed blocking edges across
306 tasks, with no cycles or duplicate edge pairs. All 29 subsystem audits
had passed review gates and edges to `.25`. The 103 open parity implementation
records, including 98 bugs, each had a focused test and a review gate.
The final checks inspected source and test assertions, exercised the link,
archive and hardware-boundary tooling, and used in-memory Cargo metadata for
the boundary regression. They did not execute physical-device checks or the
deferred implementation suite.

### Alert eligibility implementation follow-up (`gur-1259c292.77`)

Original `monitor_cloud.py::_on_message` merges the explicit MQTT delta into
the shared latest device data before invoking `monitor.py::_process_data`.
In the Rust compatibility path for observations without per-field versions,
using only changes against the preceding MQTT accumulator omitted an explicit
battery value when it matched that accumulator. A more recent local battery
value then incorrectly survived in the shared view. The new regression sends
MQTT 10%, then local 80% with usable voltage, then a fresh MQTT 10%. The last
event sends exactly one low notification to each configured test destination,
using the earlier local voltage. The fallback now applies explicitly observed
fields even when their own MQTT accumulator is unchanged and keeps shape
precedence for inferred values. Production observations with field versions
continue using their ordered callback metadata.

The add-on fixture now gives each real packet a distinct arrival ID while
retaining a common cooldown timestamp. Alert contracts passed 40/40 and the
complete add-on target passed 49/49 with synthetic local services.

## Implementation progress — 2026-11-27

- Closed GUR foundation task `gur-93e29c55.1` after the feature matrix,
  rustdoc, and unit suite passed. The crate now has typed cloud-facing models,
  redacted secret formatting, and optional BLE dependencies.
- Closed shared harness task `gur-93e29c55.21` after adding local mock HTTP
  and TCP peers, in-memory BLE/MQTT fakes, a fake clock, temporary config
  paths, and synthetic MQTT/TTLV fixtures. Fixture provenance and the
  no-credentials rule are recorded in `tests/fixtures/README.md`.
- Verified upstream auth output directly against the adjacent Python API
  tests: the fixed AES key vector for nonce `Xt9kMpQr2sWvYzAb` is
  `0D7673BAA78620C8`, and encrypted password output matches Python.
- Validation completed: `cargo check --no-default-features`,
  `cargo check --all-features`, `cargo doc --no-deps`, and
  `cargo test --all-features` (15 tests). The mock HTTP/TCP tests require
  loopback permission in this managed sandbox; no real Pecron device or cloud
  endpoint is contacted.
- Cloud authentication is implemented and closed in GUR as
  `gur-93e29c55.2`.
- Cloud authentication now covers US/EU/CN endpoints and MQTT WebSocket URLs,
  app headers, the upstream form login, redacted in-memory access/refresh
  tokens, and the US legacy-domain retry limited to codes 5015, 5031, and
  5420. Login errors use local generic messages so server-echoed form data
  cannot expose credentials. The mock-login tests verify the nonce, ciphertext,
  signature, headers, tokens, and retry boundaries against synthetic responses.
- Auth verification: `cargo test auth --all-features` passes (11 matching
  unit tests); cloud login uses only the local mock server in tests.
- The authenticated cloud read layer now lists devices and product catalog
  entries; fetches device attributes, raw info, binding info, and online
  status; and parses nested-string, nested-object, flat, list, and empty TSL
  payloads. Device models tolerate unknown and malformed optional fields,
  retain unknown properties, and normalize firmware and numeric TSL specs.
- Cloud model/read verification: `cargo test cloud::models`,
  `cargo check --no-default-features`, `cargo check --all-features`,
  `cargo doc --no-deps`, and `cargo test --all-features` pass (30 tests total).
- Cloud controls now implement arbitrary property writes, the AC/DC output and
  charge-speed shortcuts, typed command errors/results, and a TSL-aware helper
  that rejects read-only properties before network I/O. Writes require explicit
  calls and a complete product/device key pair; read/discovery routes remain
  GET-only. The low-level arbitrary write is documented as bypassing TSL
  writability checks so callers can choose the intended guard.
- Cloud control verification: `cargo test cloud::commands`,
  `cargo test cloud_api::tests`, `cargo test --all-features` (36 tests), both
  feature-matrix checks, and `cargo doc --no-deps` pass. All write contract
  tests use local synthetic HTTP responses.
- The shared TTLV codec now validates frame size, declared lengths and additive
  checksums; handles byte stuffing, concatenated frames, bool/number/bytes/
  struct fields, nested battery-pack arrays, numeric scaling, dynamic TSL IDs,
  and unknown IDs; and returns typed errors for malformed frames and fields.
  Synthetic golden fixtures cover status, boolean-write, and enum-write frames.
- Protocol verification: `cargo test protocol` passes (11 protocol tests),
  `cargo test --all-features` passes (44 unit + 3 harness tests), and the
  no-default/all-feature build checks and rustdoc pass. Fixtures remain
  explicitly synthetic pending sanitized device captures.
- Local Wi-Fi TCP transport is implemented in `src/transport/tcp.rs` and is
  tracked by GUR task `gur-93e29c55.6`. It validates and zeroizes the 16-byte
  Base64 auth key, redacts it in debug output, completes challenge/login,
  derives the session IV from the challenge string, and encrypts local payloads
  with AES-CBC/PKCS7. The packet reader resynchronizes on `AA AA`, handles
  byte stuffing and fragmented TCP frames, and bounds garbage/frame sizes.
  Status reads merge `0x0014` data, skip `0x0012` ACKs, preserve fields received
  before disconnect, and make one delayed retry after an empty response.
  Control writes happen only through explicit methods; the default method
  checks read-back when a datapoint-to-TSL mapping exists, and a separate
  method supports caller-requested verification opt-out for transient controls.
- The TCP tests map directly to upstream `pecron-monitor/tests/unit/`
  `test_local_transport_wire.py` (known handshake/hash/AES vectors, framing,
  challenge failures, packet collection), `test_control_readback.py` (matching,
  mismatch, missing field and opt-out), `test_run_local_retry.py`, and
  `test_status_once_local_retry.py` (bounded empty-response retry). The Rust
  fake device uses ephemeral loopback only; the gate does not issue hardware
  writes or contact Pecron cloud services. The upstream read-only
  `tests/hardware/test_e3800_readonly.py` remains an opt-in hardware reference.
- TCP verification: exact GUR command `cargo test transport::tcp` passes all
  11 transport tests. `cargo test --all-features` passes 55 unit and 3 harness
  tests; `cargo check --no-default-features`, `cargo check --all-features`,
  `cargo doc --no-deps`, strict Clippy (`cargo clippy --all-targets
  --all-features -- -D warnings`), and `cargo fmt --all -- --check` pass. Both
  GUR behavior and security gates passed, and task `.6` is closed.
- BLE support is implemented in `src/transport/ble.rs` under the optional
  `ble` feature and is tracked by GUR task `gur-93e29c55.7`. The protocol core
  is injectable through async `BleBackend`/`BleGattConnection` traits; the
  default implementation uses `btleplug`. Discovery filters `QUEC_BLE`,
  deduplicates advertisements, supports explicit addresses and advertised
  device-key suffixes, and rejects ambiguous selection. GATT service selection
  pairs writable and indicated/notified characteristics, preferring a shared
  characteristic/service and CCCD, while allowing explicit UUID overrides.
  The client requests MTU 256, enables indications, performs challenge/login,
  retries a missing challenge once, collects fragmented/concatenated indication
  bytes with a configured bound, merges encrypted and unencrypted TTLV status,
  retries one empty status response, and provides explicit control writes with
  default TSL-backed read-back plus an explicit transient-control opt-out.
- Upstream BLE tests mapped into Rust include
  `pecron-monitor/tests/unit/test_ble_transport.py::TestIndicationCodec`
  (concatenated frames, IV extraction, indication fragments), `TestBleScan`
  (prefix filter/dedup), `TestStatusRead` (retry, merge, unencrypted fallback,
  failure cleanup), `TestControlParity` (verification and opt-out), and
  `TestCleanupAndFailureState` (handshake failure cleanup). The upstream
  hardware test guide remains opt-in. Rust BLE tests use an in-memory fake GATT
  connection; no Bluetooth adapter or device is required for the gate.
- MTU platform note: the `btleplug` public API does not expose a portable
  requested or negotiated ATT MTU. Rust still requests 256 at the backend
  boundary and rejects a reported negotiated MTU below 80 bytes; the
  `btleplug` backend delegates negotiation and long writes to the host BLE
  stack. Actual adapter/OS compatibility, especially whether a 77-byte login
  write succeeds, must be confirmed with opt-in hardware validation.
- BLE focused verification: `cargo test --features ble transport::ble` passes
  13 tests, including login hash, fake MTU/indication setup, selection,
  fragmented packet parsing, retry, cleanup, encrypted/unencrypted status,
  read-back match/mismatch, and transient write opt-out. The full suite passes
  68 unit and 3 harness tests; all-feature/no-default checks, all-feature docs,
  strict Clippy, and rustfmt pass. Both BLE GUR gates passed and task `.7` is
  closed. Transport selection/fallback (`.11`) has its TCP/BLE prerequisites
  closed but still waits for REST fallback (`.9`) and normalized telemetry
  (`.10`).
- Cloud MQTT-over-WebSocket is implemented in `src/cloud/mqtt.rs` under the
  default `cloud-mqtt` feature and is tracked by GUR task
  `gur-93e29c55.8`. Login extracts the `uid` claim used in Pecron's
  `qu_{uid}_{unix_millis}` client ID. The session selects the region's WSS URL,
  sends the access token as the MQTT password over TLS, uses QoS 1, applies a
  configurable publish throttle, subscribes to each device's `bus_`, `ack_`,
  and `onl_` topics after every connection, and retries with bounded
  exponential backoff. It merges partial `bus_` `data.kv` maps per device,
  surfaces online/offline, acknowledgements, system notices, and malformed
  messages as typed events, and can publish binary TTLV packets on the device
  bus. An injected connection trait makes lifecycle tests deterministic. The
  session runner takes a caller-owned Tokio `watch` cancellation channel and
  creates no runtime or task itself.
- Rust MQTT tests map to upstream
  `pecron-monitor/tests/unit/test_monitor_mqtt.py` (region setup, client
  credentials, ordered subscriptions, invalid JSON, accumulated partial bus
  state, online/offline and ACK handling),
  `tests/unit/test_mqtt_recovery.py` (failed connection retry, reconnect and
  resubscribe), and `tests/contract/test_sensor_fields.py`. Synthetic
  `tests/fixtures/mqtt_payloads/e1500_synthetic.json` and
  `e300_synthetic.json` are decoded through the same MQTT boundary. The cloud
  packet writer follows `monitor_controls.py`'s `q/1/d/{cid}/bus` publication.
  `tests/unit/test_command_subscriptions.py` exercises the separate local
  Home Assistant broker bridge; that command discovery/subscription behavior
  belongs to task `.19`, while this task exposes ACKs and a controlled device-
  bus publisher. All tests use a fake connector and never contact Pecron's
  broker.
- MQTT focused verification: `cargo test mqtt` passes all 9 matching unit
  tests (plus the shared fixture harness test). `cargo test --all-features`
  passes 77 unit and 3 integration tests when loopback permission is available;
  `cargo check --no-default-features`, `cargo check --all-features`,
  `cargo doc --all-features --no-deps`, strict all-target Clippy, and rustfmt
  pass. The first sandboxed full-suite attempt was denied loopback binds by the
  sandbox; the same suite passed after allowing local-only fake HTTP/TCP
  sockets. No hardware or production service was used.
- GUR task `.8` and both MQTT gates (`gate-dcbd6d50` and
  `gate-40317fee`) are closed/passed. REST fallback and cloud rate-policy
  task `.9`, telemetry normalization `.10`, and transport selection `.11` are
  closed. Configuration/onboarding `.12` has also closed; `.13` baseline CLI
  is implemented and verified. Its blockers `.4` and `.12` are closed, and
  its downstream edges still point from `.13` to `.24` and `.22`.
- Cloud REST fallback and quota policy are implemented in
  `src/cloud/fallback.rs`, with REST calls in `src/cloud_api.rs` and JWT
  expiry handling in `src/cloud_auth.rs`. The public policy enforces a 63s
  hard minimum for cloud polling, recommends 70s (about 1,234 polls/day),
  estimates daily request counts, permits shorter nonzero intervals for
  local-only operation, decides when MQTT is missing/stale or REST-only mode
  requires a REST read, and supplies bounded retry and 300s recovery cooldown
  policies. REST retries are limited to transient idempotent reads; HTTP 429
  and Pecron quota code 4026 are typed and never retried. `Retry-After` is
  retained for HTTP 429. JWT `exp` supports the upstream strict five-minute
  renewal boundary; the library keeps no login password and callers re-login
  explicitly.
- The `.9` Rust cases map to `pecron-monitor/tests/unit/test_poll_interval_floor.py`
  (floor/default/local exception), `test_monitor_auth.py` (renewal boundary),
  `test_monitor_run.py` (renewal ordering reference), `test_offline_retry.py`
  (cooldown/recovery reference), `test_request_status.py` (MQTT/REST-only
  selection), `test_monitor_data.py` (REST normalization),
  `pecron-monitor/cloud_api.py`, `monitor_cloud.py`, `monitor_polling.py`, and
  `jsight/unofficial-pecron-api/tests/test_client.py`. Task `.11` connects
  these primitives to the transport coordinator and built-in source adapters.
  All HTTP tests use local synthetic servers and fake elapsed time.
- REST fallback verification: the exact GUR gate command
  `cargo test cloud::fallback` passes 10 tests covering stale/missing MQTT
  decisions, REST-only selection, fresh REST properties after a transient
  failure, retry exhaustion/backoff, both cloud rate-limit shapes, typed
  online state, quota estimates, and recovery cooldown. The separate
  `gate-3561813f` verifies token-expiry behavior, while `gate-baa64ce5`
  checks the binding and online REST routes. The
  complete all-feature suite passes 88 unit tests and 3 shared harness tests;
  no-default/all-feature checks, all-feature rustdoc, strict Clippy, and
  rustfmt pass. The first sandbox-only run could not bind loopback sockets;
  the same local-only mock tests passed with loopback enabled. No device or
  Pecron cloud service was contacted.
- GUR task `.9` closed after all three gates passed: `gate-92e060cc` for
  fallback and poll policy, `gate-baa64ce5` for binding/online REST routes,
  and `gate-3561813f` for token renewal. The graph still has 71 correctly
  directed prerequisite edges and no cycles; two additional linked gates
  bring coverage to 38 child-task gates plus the parent gate.
- Cross-transport normalization is implemented and closed in GUR task `.10`
  in `src/telemetry.rs`
  as public `DeviceTelemetry`. `from_kv` consumes the same map shape returned
  by MQTT, Wi-Fi TTLV, and BLE TTLV; `from_api`/`from_raw_properties` handle
  REST TSL; and `CloudClient::get_device_telemetry` bridges REST directly to
  the shared type. The ordered sensor path table mirrors
  `pecron-monitor/constants.py::SENSOR_FIELDS`, including nested E1500 versus
  flat E300/E3800 fields and AC/DC ports. It preserves source JSON, filters
  voltage placeholders, handles total-power component fallback, distinguishes
  settings-only maps, infers activity over stale `Shut Down`, decodes status
  enums, and exposes model-specific values and TSL-code gating.
- Telemetry tests map to `tests/contract/test_sensor_fields.py` and unit
  `test_device_status_inference.py`, `test_telemetry_field_detection.py`,
  `test_total_power_fallback.py`, `test_voltage_filter.py`, and
  `test_tsl_gating.py`. The focused `cargo test telemetry` passes 14 matching
  tests, including synthetic REST, MQTT-shaped, TCP/BLE TTLV, unknown-field,
  and cross-model cases. Task `.10`'s telemetry contract gate passed.
- Transport selection and source adaptation are implemented in
  `src/transport/selection.rs`. `TransportCoordinator` supports automatic
  BLE → Wi-Fi → cached MQTT → rate-limited REST fallback and explicit cloud,
  REST-only, local-only, Wi-Fi-only, BLE-only, and MQTT-only modes. Built-in
  sources reconnect TCP/BLE clients, adapt REST reads, and cache accumulated
  MQTT events. Higher-priority values win conflicts; lower-priority transports
  fill holes; settings-only or stale MQTT data does not suppress REST; partial
  updates do not erase last-known-good telemetry; and old cache is labeled
  stale. Polling is serialized to keep shared client sessions and REST request
  quota accounting consistent.
- The upstream monitor's Wi-Fi values in
  [`constants.py::LOCAL_READ_TIMEOUT_OVERRIDES`](https://github.com/attractify-logan/pecron-monitor/blob/main/constants.py)
  are inter-packet gaps: 3s generally and 5s for E3600, E3600LFP, E3800, and
  E3800LFP. `WifiTcpStatusSource::for_model` configures the correct gap while
  the adapter bounds the complete response using packet-count and empty-read
  retry limits. The upstream
  [`monitor_polling.py`](https://github.com/attractify-logan/pecron-monitor/blob/main/monitor_polling.py)
  retries those four local-only devices for `min(45s, poll interval)` with
  10s spacing, and skips that retry window when MQTT is enabled. Rust follows
  those limits to avoid delayed cloud fallback and repeated cloud requests.
- The selection gate covers behavior referenced by
  `tests/unit/test_run_local_retry.py`,
  `test_status_once_local_retry.py`, `test_ghost_suppression.py`,
  `test_status_output.py`, `test_request_status.py`,
  `test_poll_interval_floor.py`, and `test_monitor_mqtt.py`. The exact command
  `cargo test transport::selection` passes 17 deterministic tests for source
  order, mode restrictions, reconnect-failure fallback, MQTT freshness,
  settings-only suppression, quota cadence, model packet timing, retry
  stopping, and stale/partial cache behavior. The all-feature suite passes 118
  unit tests and 3 harness tests; no-default/all-feature checks, rustdoc, strict
  Clippy, and rustfmt pass. Loopback is used only by local fake HTTP/TCP peers;
  no device or production cloud endpoint is contacted.

- Secure config and setup primitives are implemented in `src/config.rs` and
  tracked by GUR task `.12`. `AppConfig` reads/writes the upstream YAML shape:
  `na/eu/cn` regions, per-device keys/LAN/BLE/TSL cache, nested Telegram/ntfy/
  webhook settings, `homeassistant` MQTT options, rule state/conditions/actions,
  and `restore_outputs_after_shutdown`. Validation checks device identity and
  key format, paired account credentials, alert settings, polling bounds, and
  the 63-second REST floor while permitting faster local-only and MQTT-cache-
  only polling. `ConfigStore` sanitizes parse errors, rejects symlinks, writes
  via same-directory temporary files and uses mode `0600` on Unix; loading
  also tightens an existing permissive file. `SecretString` protects account,
  broker, notification, and device auth keys in debug output.
- Setup can retrieve the existing device key through upstream's read-only
  `POST /v2/binding/enduserapi/getAuthKey` form endpoint. The separate
  `regenerateAuthKey` call may invalidate other clients and is only used by
  `get_device_auth_key_with_optional_regeneration` when its caller explicitly
  opts in. LAN discovery scans a caller-selected `/24` or smaller IPv4 range
  for TCP/6607 candidates with concurrency and per-connect limits, then
  matches them by encrypted auth handshake only. Injectable scanner and
  authenticator traits keep tests hardware-free. BLE advertisements are
  matched by the upstream device-key suffix helper; ambiguous matches fail
  safely. `select_devices_from_account` accepts only keys in the account's
  bound-device list and preserves local keys, addresses, TSL cache and controls
  when the selected device remains the same. `prepare_config_device` fetches
  product TSL and optionally its auth key through the `CloudClient`; key
  regeneration still requires the explicit opt-in. No discovery path reads
  status or sends controls.
- `.12` follows `pecron-monitor/setup_wizard.py` (YAML fields,
  `_secure_config_permissions`, device selection, TSL/auth-key acquisition,
  BLE matching), `lan_scan.py::discover_devices`,
  `tests/unit/test_setup_security.py`, `tests/hardware/validate_config.py`,
  `tests/hardware/test_auto_discovery.py`, and the TCP/BLE wire tests. Source
  references: [upstream setup wizard](https://github.com/attractify-logan/pecron-monitor/blob/main/setup_wizard.py),
  [LAN scanner](https://github.com/attractify-logan/pecron-monitor/blob/main/lan_scan.py),
  and [cloud auth-key helper](https://github.com/attractify-logan/pecron-monitor/blob/main/cloud_api.py).
  `cargo test config` passes 20 matching unit tests and one harness test;
  `cargo test cloud_api::tests::auth_key` passes two local mock HTTP tests for
  the form route, Base64 key validation, redaction, and explicit rotation
  boundary. Full all-feature testing passes 131 unit and 3 harness tests;
  no-default/all-feature checks, rustdoc, strict Clippy and rustfmt pass. Both
  `.12` gates (`gate-ae10b0a9`, `gate-f2be2bcf`) passed. Hardware-only upstream
  validation remains opt-in.

- The baseline API CLI is implemented in `src/cli.rs` with the `pecron` binary
  in `src/bin/pecron.rs`, behind the optional `cli` feature (enabled by
  default). It provides `devices`, `status`, `set`, `tsl`, and `raw` commands,
  shared region/account/device flags, verbosity/version/help, stable JSON
  output, case-insensitive device filters, scalar JSON property values, and
  credentials from `PECRON_*` variables, explicit flags, or a no-echo prompt.
  Library-only consumers can use `--no-default-features --lib`. Password
  wrappers redact Debug output and zeroize their owned buffers; JSON status
  field names follow the Python CLI. `set` requires an explicit action and an
  explicit `--device` selecting exactly one bound device. AC/DC/charge-speed
  shortcuts use typed client methods; arbitrary properties must exist in the
  product TSL and be writable before a cloud write is issued. Read commands
  remain read-only.
- CLI coverage maps to
  [`unofficial-pecron-api` CLI](https://github.com/jsight/unofficial-pecron-api/blob/main/src/unofficial_pecron_api/cli.py),
  its README and `tests/test_client.py` request contracts, plus
  `pecron-monitor/tests/unit/test_cli_device_selection.py` and
  `test_status_output.py`. The focused `cargo test --offline cli::baseline`
  passes all 8 parser/schema/selection/redaction tests. A smoke invocation of
  `cargo run --offline -- --version` prints `pecron 0.1.0`. The full
  `cargo test --offline --all-features` suite passes 140 unit and 3 harness
  tests when loopback is allowed; its fake HTTP/TCP peers are local-only. The
  sandbox denied loopback binds on the initial attempt, and the same command
  passed with loopback permission. No Pecron service or device was contacted.
  No-default library and all-target/all-feature checks, rustdoc, strict Clippy,
  and rustfmt pass. CLI gates `gate-2b22be35` and `gate-26ec52be` passed; GUR
  task `.13` is closed.

- Continuous monitoring and status presentation are implemented in
  `src/monitor.rs`. A `MonitorDevice` binds one account device to its
  model-aware `TransportCoordinator`; the monitor polls devices concurrently
  but returns results in configured order. `MonitorPolicy` enforces the
  63-second cloud REST floor, defaults to the upstream 70-second interval and
  45-second/10-second one-shot collection/retry window, and permits faster
  local-only or MQTT-cache-only schedules. `status_once()` retries missing or
  settings-only telemetry and returns as soon as operating telemetry arrives.
  Continuous `run()` emits an immediate cycle, honors a watch-channel shutdown
  between bounded source operations, and delays one interval after a cycle
  overrun so a slow poll cannot cause a catch-up burst. Reconnection and local
  multi-packet retries remain in the existing source coordinator.
- Each `MonitorSnapshot` has stable pretty JSON and an operator view with
  source labels, telemetry/partial/stale/offline quality, observation age,
  normalized plus raw fields, capacity, reported and estimated charge/discharge
  times, per-channel AC/DC power, switch/UPS states, and attached-pack values.
  Model capacity and status/pack labels follow upstream `constants.py`; display
  time values follow `monitor_status.py`'s minute formatting. A short local
  discharge estimate above 50% battery is marked unreliable like upstream.
  Monitor APIs never log in or send controls, and the caller owns Tokio.
- Monitor test mappings: `monitor.py::_process_data` and `constants.py` provide
  power fallback, model capacities and enum labels;
  `monitor_polling.py::_has_telemetry_fields`, `_request_status`, and
  `_request_status_with_local_retries` provide the partial-data and local retry
  contracts; `monitor_status.py::status_once` and status rendering provide
  collection timing and output. Rust `monitor::tests` cover quota floor/local
  override, one-shot retry/early completion/time bounds, multi-device order,
  continuous cadence/reconnect/shutdown, source and quality labels, stable
  JSON, channel/pack formatting, capacity estimates and local unreliable
  remaining time. The upstream references are
  `tests/unit/test_status_output.py`, `test_status_once_local_retry.py`,
  `test_monitor_run.py`, and `test_poll_interval_floor.py`. The upstream
  `test_state_class.py` is Home Assistant discovery state-class coverage and
  remains under task `.19`, not monitor rendering.
- The exact `cargo test monitor` gate passes 15 monitor tests; all-feature
  testing passes 155 unit and 3 shared harness tests with loopback enabled only
  for existing local fake HTTP/TCP peers. No-default library/all-target checks,
  all-feature rustdoc, strict Clippy, and rustfmt pass. GUR monitor gates
  `gate-d788a3f2` and `gate-25410e9e` are verified; task `.14` is closed.
- Read-only diagnostics, capability discovery, and safe raw inspection are
  implemented in `src/diagnostics.rs` and exported as library APIs. A
  fakeable `CloudDiagnosticApi` checks account binding, product catalog and
  TSL; summaries distinguish authentication failure, unreachable endpoints,
  rate limiting, empty TSL, and checks not run without retaining service error
  text. TSL is cached by case-insensitive product key; the sorted control
  catalog reports access, type, enum, integer range, unit, and writable counts.
  Monitor snapshots contribute selected source, observation age, quality, and
  per-source attempt/timeout/failure outcomes. Raw views preserve unknown
  fields while redacting credential-shaped keys recursively, including JSON
  embedded in strings; the baseline CLI `raw` command now uses the same
  scrubber. These library APIs remain read-only; full interactive diagnostics
  and controls commands remain with task `.24`.
- Diagnostics tests map to `pecron_monitor.py --diagnose/--controls/--raw`,
  `monitor_polling.py::_request_status`, `monitor_status.py`,
  `constants.py::SENSOR_FIELDS`, API CLI `tsl/raw`,
  `tests/test_client.py::TestGetProductTsl`, and
  `pecron-monitor/tests/unit/test_setup_security.py`. The fake API tests cover
  exact/mismatched binding, cloud auth/transport/rate-limit failures, product
  catalog casing, empty/failed TSL, capability ordering, source health and
  age, offline guidance, local-only reports, invalid config, unknown-field
  retention, and nested/embedded-JSON redaction. Exact `cargo test diagnostics`
  passes 9 tests; baseline CLI tests pass 9. Full all-feature tests pass 165
  unit plus 3 harness tests. No-default/all-feature checks, all-feature
  rustdoc, strict Clippy, and rustfmt pass. The full suite uses local fake
  peers only; it makes no Pecron requests. GUR gate `gate-2942eda2` passed and
  task `.15` is closed.
- Generic explicit controls, typed TSL validation, routing and bounded probing
  are implemented in `src/controls.rs`, exported from the library, and
  documented in README. Boolean writes use BLE → Wi-Fi → MQTT → REST priority;
  cloud REST supports TSL scalar writes. TSL writable/type/enum/range/step
  validation occurs before routing. Fallback is permitted only when the
  selected backend confirms no write was sent; ambiguous or post-send failures
  do not trigger duplicate commands. Local routes return read-back verification
  and cloud acknowledgements are labeled accepted-only. Probe candidates,
  delays and I/O timeouts are bounded; a readable original value is restored
  and read-back checked after mismatch, failure, bounds or cooperative
  cancellation. Dropping the future/process cannot guarantee asynchronous
  cleanup, which is documented. Default datapoint mappings follow upstream
  `constants.py::DEFAULT_CONTROLS`; unknown mappings require caller overrides.
- Control tests map to the actual upstream
  `tests/unit/test_monitor_controls.py`, `test_control_readback.py`,
  `test_monitor_probe.py`, `test_tsl_gating.py`, `test_restore_boundaries.py`,
  `test_restore_outputs.py`, and cloud API `tests/test_client.py` write tests.
  The previously cited `test_cli_device_selection.py` does not exist in the
  checked-out monitor source; this was corrected in the task description and
  the Rust baseline CLI/device identity tests are used for selection coverage.
  Exact focused `cargo test controls` (10 matches) and `cargo test control` (16
  matches) passed. The full all-feature suite passed 174 unit and 3 fake-peer
  integration tests; strict Clippy, no-default/all-feature builds, rustdoc,
  and rustfmt passed. All tests use fakes/local loopback peers, not hardware or
  Pecron production endpoints. GUR gates `gate-f13ed26f` and
  `gate-64155ec3` passed and task `.16` is closed.
- Home Assistant MQTT discovery/state is implemented in
  `src/home_assistant.rs` and exported through the embedding library. The bridge
  uses an injected publisher and does not own an MQTT client, runtime or broker
  credentials. It publishes stable device/entity metadata, categories, units,
  state classes, supported TSL-gated switches/selects, retained state and honest
  availability; reconnect replays discovery and cached state. Device-key-scoped
  retained cleanup and removal avoid unrelated HA topics. Commands are parsed
  against the exact discovered writable TSL property and returned for explicit
  execution through the shared `ControlRouter`.
- Upstream discovery parity is compared against the checked-in
  `tests/fixtures/ha_discovery/catalog.json`, covering all-capability/minimal
  catalog payloads, exact stale retained topics, control topic sets, and
  upstream metadata. State parity is compared against
  `tests/fixtures/ha_discovery/state_full.json` for comprehensive and partial
  state output, including numeric/string conversion, zeros, SOC, ports,
  disconnected packs and enum labels. The contract tests are
  `tests/ha_discovery_contract.rs` and `tests/ha_state_contract.rs`.
- These fixtures are derived from upstream
  `tests/unit/test_ha_discovery_catalog.py`,
  `test_ha_discovery_republish.py`, and `test_ha_state_output.py`. Additional
  behavior maps to `test_entity_categories.py`, `test_state_class.py`,
  `test_ghost_suppression.py`, `test_ha_command_dispatch.py`,
  `test_command_subscriptions.py`, `test_tsl_gating.py`,
  `tests/contract/test_sensor_fields.py`, and `test_ha_connection.py`. Python
  Paho connection ownership is intentionally delegated to the embedding/add-on
  service (`.27`); this bridge exposes `on_connected`, `mark_offline`, command
  topic enumeration and command parsing. Persistent opt-in energy counters
  from `test_ha_energy_sensors.py` remain in dependent task `.20`; `.19` covers
  their discovery cleanup boundary only.
- Home Assistant verification passed: focused catalog (2), state (2), and
  bridge unit (14) tests; complete `cargo test --all-features` passed 188 unit,
  2 discovery contract, 2 state contract and 3 shared harness tests. Strict
  all-target/all-feature Clippy, formatting, no-default-feature check and
  all-feature rustdoc also passed. The full fake HTTP/TCP suite needed local
  loopback permission; no live device or cloud service was contacted. GUR task
  `.19` and gates `gate-fa06c289`, `gate-454ea416`, and `gate-763576af` are
  closed/passed. The legacy functional gate command `cargo test
  home_assistant::discovery` matches no Rust test name; its pass record cites
  the three actual focused Rust test targets and a corrected explicit gate was
  added.

- Persistent Home Assistant energy counters are now implemented in
  `src/energy.rs` and wired through `config.rs` and `home_assistant.rs`. Energy
  remains opt-in; PPS devices expose AC input, AC output and DC output kWh
  sensors with Energy Dashboard metadata. A monotonic fake-clock-capable
  trapezoidal integrator uses the upstream 1800-second default gap, preserves
  partial channel samples, breaks continuity on explicit invalid readings,
  persists totals atomically without integrating process downtime, and uses
  `PECRON_ENERGY_STATE_PATH` before the configured/default state path. Unix
  state files are restricted to mode 0600. Invalid/unknown persisted values are
  filtered, and failed saves remain dirty for retry.
- Energy parity maps to upstream
  `tests/unit/test_ha_energy_sensors.py` discovery opt-in, non-PPS exclusion,
  three-channel integration, restart, unavailable values, E3600 20-minute
  cadence, out-of-order/long gaps, and per-device isolation tests;
  `tests/unit/test_ha_state_output.py::test_enabled_energy_integrator_receives_only_observed_power_sources`;
  `tests/unit/test_ha_connection.py` constructor-default/energy-opt-in tests;
  and `energy_state.py` path, validation, integration and persistence behavior.
  Rust coverage is in `src/energy.rs`, the HA/config unit tests, and
  `tests/energy_contract.rs`.
- Energy verification passed the corrected focused gate: 13 energy/config/HA
  unit matches, all 3 energy bridge contracts, and 16 Home Assistant bridge
  tests. The full all-feature suite passed 201 unit, 3 energy contract, 2
  discovery, 2 state and 3 harness tests plus doc tests. Strict Clippy,
  rustfmt, no-default-feature check and all-feature rustdoc passed. The fake
  HTTP/TCP suite used ephemeral loopback access; no hardware or Pecron
  production endpoint was contacted. GUR task `.20` is closed and gates
  `gate-07c24495`, `gate-3f374c1a` and `gate-f8fd6f15` passed. The original
  command `cargo test home_assistant::energy` matched no tests; the corrected
  linked gate ran the actual upstream-derived suites.
- The embeddable API is now explicit and documented. `CloudClient` accepts a
  host-configured HTTP client; an injected base URL accepts HTTPS or loopback
  HTTP only and rejects userinfo/query/fragment. `CloudCredentialSource` and
  short-lived `CloudCredentials` keep credential storage with the host, redact
  email/password debug output, and zeroize passwords on drop. `Monitor` now
  provides `run_to_channel` for bounded state delivery without spawning its
  own task; the host owns the runtime, task, receiver and watch cancellation.
  The common prelude and async-trait re-export support external adapter
  implementations. Energy uses the injectable `EnergyClock`; transport
  observations and token-refresh decisions also accept explicit time inputs,
  while monitor scheduling follows the host Tokio time driver.
- Added `examples/embedding.rs` and `docs/library-api.md` with a no-default-
  features integration, source/credential/HTTP/runtime ownership, cancellation,
  redirect-policy responsibility and a pre-1.0 compatibility policy. Rust
  contracts in `tests/library_embed_contract.rs` cover injected login through
  a local mock, credential redaction, endpoint restrictions, and monitor
  stream/cancellation through a fake status source. They map back to
  `unofficial-pecron-api/tests/test_models.py`, `test_client.py`, and
  `pecron-monitor/tests/contract/test_sensor_fields.py`, plus monitor and HA
  lifecycle references.
- Library verification passed the no-default embedder suite (4), no-default
  example build, all-feature doctests, full suite (201 unit, 14 integration,
  and doc tests), strict Clippy, rustfmt, no-default-feature check, and
  all-feature rustdoc. The local login test uses only an ephemeral loopback
  mock. GUR task `.26` is closed; gates `gate-dc404403`, `gate-d6f8ee9b`, and
  `gate-e2d188c9` passed. The original doctest gate executes successfully but
  there are currently no Rust doctest blocks; the corrected contract gate adds
  actual injected-client, stream, cancellation, and no-default example checks.
- GUR task `.18` is closed with upstream-mapped rule evaluation and opt-in
  output restoration in `src/rules.rs`, `src/output_state.rs`, and
  `src/restore.rs`. Rules preserve compound AND semantics, named and legacy
  state gates, initial-state migration, cooldown equality, strict schedules,
  cross-model voltage/power fallback, fixed action order, target/device
  capability checks, and the invalid telemetry guard. State uses
  `PECRON_RULE_STATE_PATH` > nested config > legacy `rule_state_path` > the
  upstream home path. External commands use argv without implicit shell
  expansion; they require an explicitly installed executor and are bounded by
  input/output limits and a kill-on-timeout worker.
- Restore snapshots are private atomic JSON at `PECRON_STATE_PATH`, configured
  path, or the upstream home path. Offline snapshots are opt-in and require the
  low-SoC or low-voltage threshold. Online recovery checks snapshot age and
  minimum offline time, restores only mismatched captured AC/DC values through
  `ControlRouter`, verifies observed state, isolates AC/DC failures, clears on
  success/timeout, and preserves the snapshot on cancellation. The library
  starts no restore worker; callers own event wiring, task and shutdown.
- Rule tests map to upstream
  `test_rules_voltage.py`, `test_rules_multivar.py`,
  `test_rules_engine_state.py`, `test_rules_compound.py`, and
  `test_rules_boundaries.py`; restore tests map to `test_restore_outputs.py`
  and `test_restore_boundaries.py`. Rust has 16 focused rule contracts and 8
  output-restore contracts in `tests/rules_contract.rs` and
  `tests/output_restore_contract.rs`. The legacy `cargo test rules` gate only
  selects three library tests and four rule contracts, so corrected gate
  `gate-53c9aea1` runs both dedicated targets.
- `.18` verification: full `cargo test --offline --all-features` passed with
  201 unit and 38 integration tests plus doctests; strict all-target/all-feature
  Clippy, no-default-feature check, all-feature rustdoc and rustfmt passed.
  The first sandboxed run denied local mock TCP/HTTP binds; the successful
  rerun permitted ephemeral loopback mocks only and contacted no device or
  production endpoint. Corrected behavioral, documentation and security gates
  `gate-53c9aea1`, `gate-9c09fc6e` and `gate-105dd624` passed, as did legacy
  `gate-5af94666`. Dependencies were rechecked as `.14` and `.16` → `.18` →
  `.22`.

- Alert delivery work for GUR task `.17` is complete in `src/alerts.rs`.
  `AlertManager` accepts host-provided battery samples and epoch timestamps,
  keeps per-device cooldown/recovery state in memory, and starts no monitor or
  worker. The implementation preserves upstream's 20% threshold and 30-minute
  cooldown defaults, fires at the threshold, uses the strict elapsed-greater-
  than boundary, and records cooldown before delivery. It composes the exact
  Telegram form, ntfy title/body, webhook JSON and warning text; destinations
  are attempted independently and return sanitized failures. The configured
  Reqwest sender has a 10-second timeout and disables redirects. URL validation
  rejects unsupported schemes, userinfo and fragments without echoing the
  configured URL. Local HTTP remains allowed for LAN notification services.
- The focused upstream inventory is
  `pecron-monitor/tests/unit/test_monitor_alerts.py`: `test_low_battery_fires_at_and_below_threshold`,
  `test_invalid_negative_and_above_threshold_values_do_not_alert`,
  `test_cooldown_requires_elapsed_time_strictly_greater_than_boundary`,
  `test_cooldown_isolated_per_device_in_shared_last_alert_map`,
  `test_device_name_lookup_and_fallback`,
  `test_alert_message_and_destination_requests`,
  `test_each_destination_failure_is_logged_and_does_not_block_others`, and
  `test_failed_delivery_still_starts_cooldown_and_suppresses_repeat`. Rust
  ports these behaviors in `tests/alerts_contract.rs` and internal request
  construction cases in `src/alerts.rs`. The previous GUR gate command
  `cargo test alerts` selects only a subset of those cases; `gate-08f28c72`
  explicitly runs the dedicated contracts, request tests, doctests and rustdoc.
- Recovery notices are an extension requested by the parity brief; the Python
  reference only sends low-battery warnings. Rust emits one recovery message
  when a device previously observed at/below threshold next rises above it.
  That episode state is currently process-local and documented in
  `docs/alerts.md`. A fake sender verifies isolation for each of the three
  channels and cooldown after failures; an ephemeral loopback HTTP test
  verifies concrete webhook JSON and non-2xx handling. This test needs local
  socket permission in the sandbox and does not connect to Pecron.
- Alert verification passed: all 11 `tests/alerts_contract.rs` cases, both
  request-construction unit tests, all-feature doctests/rustdoc, strict
  all-target/all-feature Clippy, `cargo check --offline
  --no-default-features`, rustfmt, and the full all-feature suite (203 unit,
  49 integration, and doctests). The corrected test gate is
  `gate-08f28c72`; secret/destination review passed `gate-f0476539`. The
  legacy `cargo test alerts` gate also passed, but it runs only two alert unit
  cases and the existing alert-config YAML case, not `alerts_contract.rs`.
  The three linked gates for `.17` are now passed, and dependency direction
  remains `.12`, `.14` → `.17` → `.22`.

- The full operator CLI for task `.24` is implemented in `src/cli.rs`.
  Commands include config/setup, devices/status/watch/monitor, diagnostics,
  cached or cloud TSL/control catalogs, raw data, explicit AC/DC and generic
  TSL writes, bounded probe/restore, and Bash/Zsh/Fish completion. Monitoring
  uses the library's BLE/Wi-Fi/MQTT/REST coordinator; setup only selects
  account-bound devices and fetches the existing auth key without rotation.
  Interactive writes show the exact target/value and require typing `yes`;
  scripts must pass `--yes`. Config and diagnostic output redact cloud,
  account, local-key and alert secrets.
- CLI behavior is documented in `docs/cli.md` and the README. The integration
  target `tests/cli_operator_contract.rs` covers help/completion, non-TTY
  prompt and write behavior, secure config display/validation, offline use of
  cached local TSL, control discovery, diagnostics redaction, and ambiguous
  target rejection. Parser and output contracts remain in `src/cli.rs`;
  monitor cadence, source selection, status formatting, control routing and
  probe restoration are exercised by their library/contract tests.
- The upstream sources checked for the CLI are `pecron-monitor/README.md`
  Usage/Configuration/Offline Mode/Troubleshooting, `pecron_monitor.py`,
  `setup_wizard.py`, `monitor_status.py`, `monitor_controls.py`, and the actual
  `tests/unit/test_status_output.py`, `test_status_once_local_retry.py`,
  `test_setup_security.py`, `test_monitor_controls.py`,
  `test_control_readback.py`, and `test_run_local_retry.py`. The earlier
  planned `tests/unit/test_cli_device_selection.py` does not exist in that
  checkout and is explicitly excluded. Baseline cloud CLI behavior is mapped
  to `unofficial-pecron-api/README.md` and `src/unofficial_pecron_api/cli.py`.
  The corrected executable CLI gate is `gate-b186061f`; the historical
  `cargo test cli` gate is only a unit-filter smoke and is not treated as the
  integration coverage. Final CLI verification passed 204 unit and 54
  integration tests, doctests, all-feature rustdoc, no-default build, and
  strict all-target/all-feature Clippy. Interactive review used a disposable
  config with no transport; confirmation was checked without contacting a
  device or Pecron cloud endpoint.

### Home Assistant app `.27` — 2026-11-28

- Added a Home Assistant app package at the repository root: Supervisor
  metadata/schema in `config.yaml`, English labels in `translations/en.yaml`,
  app-facing instructions in `DOCS.md`, the pinned Alpine multi-architecture
  `Dockerfile`, and an S6 service launcher under `rootfs/`. The Docker build
  uses an explicit Cargo/source allowlist and the final image copies only the
  compiled service and launcher. No image registry or local credentials are
  included.
- The optional `ha-addon` Cargo feature builds `pecron-addon` and exports the
  reusable `AddonOptions` and `AddonHealth` contracts. `src/addon.rs` validates
  Supervisor JSON against supported options, redacts malformed-input details,
  translates optional TSL/control JSON text, writes an owner-only config under
  `/data`, and writes a private health snapshot. Raw options bytes are
  zeroized after parsing. Local-only mode can use a supplied TSL cache for
  discovery and guarded commands without making a cloud request.
- `src/bin/pecron-addon.rs` composes account-bound cloud REST/MQTT with
  configured Wi-Fi TCP and BLE sources, the existing Home Assistant discovery,
  state, energy, and command bridge, the alert manager, and health reporting.
  MQTT supports certificate-verified TLS; with TLS enabled it defaults to port
  8883, otherwise to local plaintext port 1883. Reconnects replay discovery
  and subscriptions; shutdown marks entities offline and sends MQTT DISCONNECT
  through the event loop. Error messages and health output contain only
  sanitized status classes/counts.
- The app requests host networking for explicit local station connections and
  read-only host D-Bus access for BlueZ. It requests no privileged mode,
  full-access mode, USB access, or additional capabilities.
  `docs/home-assistant-addon.md` and `DOCS.md` explain broker addressing, credentials,
  TLS, LAN/BLE requirements, local-only TSL cache, and persistent `/data`.
- The behavior map follows the upstream `pecron-monitor` README Docker,
  systemd, and HA sections; `Dockerfile`, `docker-compose.yml`,
  `monitor_cloud.py`, `monitor_polling.py`, `ha_bridge.py`, `ha_discovery.py`,
  and `ha_state.py`. Contracts refer directly to
  `tests/unit/test_ha_connection.py`, `test_ha_discovery_republish.py`,
  `test_ha_state_output.py`, `test_entity_categories.py`,
  `test_ha_command_dispatch.py`, `test_command_subscriptions.py`,
  `test_ha_energy_sensors.py`, `test_setup_security.py`, and
  `tests/contract/test_sensor_fields.py`. There is no upstream Supervisor app;
  these are service behavior references rather than copied packaging.
- New tests in `tests/addon_contract.rs` validate manifest options through the
  Rust parser, translation YAML, local TSL/control parsing, secret redaction,
  `/data` permissions, health freshness, and build-context exclusions. Binary
  tests use a loopback fake MQTT broker to force a disconnect, verify discovery
  replay, command subscriptions and forwarding, then confirm graceful MQTT
  DISCONNECT. The exact add-on gates `gate-37692480` and `gate-3c03878d` passed;
  security review `gate-ad496647` and the legacy smoke `gate-a97868f2` passed.
- Final verification passed: `cargo test --offline --all-features` (207
  library unit tests, 2 add-on binary tests, 59 integration tests; 268 total),
  strict all-target/all-feature Clippy, rustfmt, no-default and `ha-addon`
  feature checks, all-feature rustdoc, and
  `scripts/check-addon-build-context.sh`, which compiles the release binary
  from a temporary context containing only the Docker builder's copied files.
  The Docker daemon socket is inaccessible and Podman cannot initialize its
  runtime directory, so a full OCI image build/layer inspection could not run.
  No HAOS deployment or physical BLE/Wi-Fi validation was attempted.

### Optional live terminal UI `.25` — 2026-11-28

- Added a read-only Ratatui dashboard behind the optional Cargo `tui` feature.
  `pecron tui` uses the existing multi-device monitor, supports an invocation
  refresh override, and shows device navigation, low-battery/connection labels,
  compact and detailed telemetry, source diagnostics, raw data, alert notices,
  and a keyboard guide. The display adapts between wide card and compact layouts
  and labels status in text as well as color. `p` pauses/resumes actual scheduled
  polling; `r` requests an immediate source poll, which reuses configured
  coordinators and their reconnect/fallback logic. The dashboard has no write
  controls; writes remain in the explicit CLI `set` path.
- TUI dependencies are optional and imply the CLI only when that feature is
  selected. Library-only/no-default builds do not include Ratatui/Crossterm.
  Ratatui 0.29 and Crossterm 0.28 were selected and resolved under the crate's
  Rust 1.85 MSRV; upstream documents Ratatui 0.30.2 as requiring Rust 1.88, so
  that newer line is not used here.
- `src/tui.rs` keeps deterministic view state with an injectable Unix clock,
  renders through Ratatui `TestBackend` at 104×28 and 52×19, and covers
  multi-device navigation, views/help, low-battery/stale/offline states,
  source/freshness text, pause/resume and poll-now actions. A synthetic monitor
  stream contract proves pause stops scheduled cycles, poll-now works while
  paused, resume starts a fresh cycle, and shutdown joins. The feature-gated
  CLI contract checks `tui --help` and its refresh override. The exact feature
  gate is `gate-5c6627df`; the separate monitor-control gate is
  `gate-10c6f961`. The older `gate-48e6679e` command (`cargo test tui`) does not
  enable the optional feature; it is retained for history and superseded by the
  corrected executable gate.
- The upstream mapping follows `pecron-monitor/README.md` status/usage output,
  `monitor_status.py`, `monitor_polling.py`, and `monitor_alerts.py`; focused
  references are `tests/unit/test_status_output.py`, `test_state_class.py`,
  `test_device_status_inference.py`, `test_telemetry_field_detection.py`,
  `test_total_power_fallback.py`, `test_voltage_filter.py`,
  `test_ghost_suppression.py`, and `test_rules_voltage.py`.
- Usage and feature selection are documented in `README.md`, `docs/cli.md`,
  and `docs/library-api.md`. The manual review checked keyboard operation,
  narrow/wide layouts, status labels independent of color, freshness/alerts,
  read-only behavior, raw/detail/diagnostic paths, and RAII terminal cleanup.
  The CLI requires an interactive terminal; no physical device is needed for
  the deterministic gates.
- Final validation passed: `cargo fmt --all -- --check`, `cargo check` with no
  defaults, CLI-only, TUI-only, and all-feature/all-target configurations,
  strict all-target/all-feature Clippy, all-feature rustdoc, the exact TUI and
  monitor-control gates, and `cargo test --offline --all-features` (212 library
  unit tests, 2 add-on binary tests, and 60 integration tests; 274 total).
  Existing fake HTTP/TCP tests needed local loopback permission; they used only
  synthetic peers and did not contact Pecron hardware or cloud services.

### API, operator, model, and release documentation `.22` — 2026-11-28

- Completed the user-facing guide set in `README.md`, `docs/cli.md`,
  `docs/library-api.md`, `docs/parity-and-limitations.md`,
  `docs/model-support.md`, `docs/home-assistant-addon.md`, the existing alert
  and automation pages, and `CHANGELOG.md`. The README is now the crate-level
  rustdoc source, so its public Rust snippets are compiled by doctests; the
  separate `examples/embedding.rs` remains buildable with no default features.
- Cross-checked the default and optional Cargo features, transport ownership,
  CLI mode and control routing, add-on configuration, model capacity lookup,
  TSL boundaries, rate-limit behavior, credential handling, and example
  snippets against the current Rust source. A local Markdown scan checked 26
  intra-repository links. No credentials, device identifiers, or hardware
  verification claims were introduced.
- The review of upstream
  `pecron-monitor/docs/known-pecron-api-quirks.md` found newer model caveats
  worth documenting alongside its test contracts: 4026 quota behavior is
  empirical and region/account dependent; E3600LFP can have slow partial MQTT
  updates and unverified/inconsistent local TCP telemetry; F5000LFP local TCP
  may return no fields or accept writes without applying them; and cloud
  read-back of F5000LFP settings can lag by minutes. Rust docs direct operators
  to explicit REST mode for F5000LFP settings and advise against retrying on an
  immediately stale read. For the Supervisor app, `rest_only` is global to
  that app instance. The source entry also links the upstream TCP, control
  read-back, rate-floor, MQTT partial-map, and model telemetry tests.
- Exact GUR gates passed: `gate-4ed8fb61` rustdoc/manual feature and source
  review, `gate-c00fb10d` all-feature example compilation, and
  `gate-4fea26e1` README doctests. Validation commands were
  `cargo fmt --all -- --check`, `cargo test --offline --doc --all-features`
  (4 doctests), `cargo check --offline --all-features --examples`,
  `cargo doc --offline --all-features --no-deps`, and a Markdown link scan
  (26 local links); all passed offline.
- Upstream cross-check sources include
  `pecron-monitor/docs/known-pecron-api-quirks.md`, `tests/README.md`,
  `tests/unit/test_local_transport.py`, `test_control_readback.py`,
  `test_run_local_retry.py`, `test_poll_interval_floor.py`,
  `test_device_status_inference.py`, `test_telemetry_field_detection.py`,
  `tests/contract/test_sensor_fields.py`, and the HA discovery/state/control/
  energy tests. The API project references remain its README and
  `tests/test_auth.py`, `test_models.py`, and `test_client.py`.

### Packaging and CI implementation `.23` — 2026-11-28

- Added Cargo repository/readme/license metadata, an MIT `LICENSE`, and an
  explicit package allowlist. `cargo package --offline --locked --allow-dirty`
  verified the crate; `cargo package --list --allow-dirty` showed 71 public
  files and excluded workflow files, the internal planning document, add-on
  manifests, local config, and build output. `Cargo.lock` stayed unchanged.
- Added stable and Rust 1.85 quality jobs, a native runner matrix for Linux
  x86_64/aarch64, macOS x86_64/arm64 and Windows x86_64, plus multi-architecture
  add-on image builds. Release tags are checked against `Cargo.toml` and
  `CHANGELOG.md`; the release job packages the TUI-enabled CLI for each target
  and generates `SHA256SUMS`. Only the publish job receives `contents: write`.
  Within that job, cleanup targets only `v0.1.0` and runs only after the
  release-create step succeeds; it then verifies the release API returns 404.
  The source tag remains.
- Added `scripts/package-cli.sh` and its archive contract test. The archive
  contains the executable, license, changelog, README, public docs and examples;
  it deliberately excludes internal `design_docs/planning.md`, local Supervisor
  config and deployment files. The README links to the public source ledger
  instead of a file omitted from release archives. A real
  Linux release binary was packaged and
  extracted; `pecron --help`, `pecron tui --help`, the refresh option, and the
  generated checksum all passed. Synthetic Linux and Windows archive contracts
  preserve the expected executable names and layout. Release run
  [46123839850](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46123839850)
  exposed that Git Bash passes Windows `RUNNER_TEMP` as `D:\\...`, which GNU tar
  interprets as a remote archive host. `package-cli.sh` now converts paths with
  `cygpath -u`; the contract test simulates this drive-letter case.
- Verified the declared Rust 1.85 MSRV with both
  `cargo +1.85.0 check --offline --locked --no-default-features --lib` and
  `cargo +1.85.0 check --offline --locked --all-features --all-targets`.
  Stable validation passed formatting, strict Clippy and all 274 hardware-free
  tests (212 library, 2 add-on binary, 60 integration), plus 4 README doctests.
  The isolated add-on source-context build, all-feature rustdoc, example build,
  and 27-file Markdown link scan also passed.
- Workflow YAML and targeted assertions confirm the configured target matrix,
  locked commands, version checks, artifact names, secret-free fake-only CI,
  and least-privilege permissions. Main CI run `46117817947` passed Linux
  x86_64/aarch64, Windows x86_64, MSRV, and Linux quality checks; both macOS
  test jobs failed with exit code 101, and the add-on image build exposed a
  missing `README.md` in the Docker build context. The Dockerfile now copies the
  embedded README, and platform tests run serially with a failure summary for
  the rerun. CI task `.30` passed. Release task `.28` has run once and exposed
  the Windows drive-letter archive issue; the local fix and regression contract
  pass, and the release workflow needs a retry on the updated commit. Commits
  `cae10a9`, `cec1b1f`, `fac2d0d3`, `81170c6`, `dbac6d4`, and `b23aafc` are on
  `main`.

### Hosted CI validation `.30` — 2026-11-28

- The first hosted matrix run
  [46117817947](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46117817947)
  passed Linux x86_64/aarch64, Windows x86_64, MSRV and Linux quality. It
  exposed a missing `README.md` in the add-on Docker build context and exact
  retry-time assertions failing on macOS. Commit `cec1b1f` added the README to
  the Docker context and serialized platform tests with a failure summary.
- Run
  [46118640800](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46118640800)
  passed Linux x86_64/aarch64, Windows x86_64, Rust 1.85, macOS x86_64, and
  macOS arm64 compilation. The macOS arm64 log isolated two exact virtual
  elapsed-time assertions around real loopback HTTP in `cloud/fallback.rs`:
  observed `4.984s` versus `3s`, and `8s` versus `6s`. Run
  [46119074954](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46119074954)
  reproduced the same failure; its add-on image build was canceled when the
  next commit superseded the run.
- Commit `81170c6` removes those timing assertions while retaining HTTP
  attempt-count checks and the separate exact exponential-delay unit test. The
  focused ten fallback tests, serialized all-feature suite (274 tests plus
  4 doctests), formatting and strict Clippy pass locally with loopback enabled.
  Hosted run
  [46119523253](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46119523253)
  passed the eight Rust/quality jobs but was still building the QEMU-based add-on
  image when commit `dbac6d4` replaced it with native amd64 and arm64 runner jobs.
  The corresponding run
  [46120069065](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46120069065)
  passed every Rust/quality job and the amd64 image build; its native aarch64
  image build failed during Docker's `cargo build`: the arm64 musl linker could
  not resolve `__aarch64_ldadd4_sync` from BlueZ/D-Bus. Commit `26570d9` added
  `-latomic` and a runtime library package, but hosted run
  [46120816658](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46120816658)
  still failed its aarch64 image link while all Rust/quality, Linux/macOS/
  Windows, MSRV, and amd64 image jobs passed. GitHub's failure annotation
  truncated the linker command before its diagnostics. Inspection of the full
  log showed `-nodefaultlibs` followed by `-latomic`; GCC identifies this
  undefined symbol as an outlined atomic helper. Commit `74e9b4a` passed
  `CFLAGS_aarch64_unknown_linux_musl=-mno-outline-atomics` to `cargo build`,
  but inspection of `libdbus-sys`'s `build.rs` showed its default path merely
  uses `pkg-config` to link the precompiled Alpine D-Bus library, so that flag
  cannot affect its C compilation. The replacement builds D-Bus using the
  crate's `vendored` feature and sets the target-specific CFLAGS in the Docker
  build environment; dbus-rs documents that `vendored` builds and statically
  links libdbus ([feature documentation](https://docs.rs/crate/dbus/0.9.12)).
  The add-on contract checks both settings and that system D-Bus dev/runtime
  libraries are not used. GCC documents that this option disables calls to
  out-of-line atomic helpers
  ([AArch64 options](https://gcc.gnu.org/onlinedocs/gcc/AArch64-Options.html)).
  Run
  [46121514524](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46121514524)
  for `74e9b4a` confirmed the same unresolved helper; its Rust/platform/MSRV/
  quality and amd64 image jobs passed. The new vendored path passes all five
  add-on contract tests, formatting, `cargo tree` feature inspection, the
  no-default-features library check, and the locked release build from
  `scripts/check-addon-build-context.sh`. `readelf` confirms the local vendored
  binary has no dynamic `libdbus` dependency. Local Docker access is unavailable,
  so hosted CI must validate this replacement. Commit `b23aafc` is pushed. Run
  [46122503211](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46122503211)
  attempt 1 passed both add-on images, Linux x86_64/aarch64, macOS x86_64/arm64,
  Rust 1.85, and Linux quality. Its only failure was the Windows add-on MQTT
  lifecycle test: the fake broker closed before observing MQTT DISCONNECT.
  Attempt 2 reran the failed Windows job; the same MQTT test passed and the
  workflow concluded successfully. This and the previous Windows pass indicate
  an intermittent test timing failure, though its root cause is unproven. Gate
  `.30` passed and the task is closed.

### Versioned release validation `.28` — 2026-11-28

- Pushed `v0.1.0` at the CI-validated `b23aafc` commit after confirming the
  remote tag and GitHub Release were absent. Run
  [46123839850](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46123839850)
  passed version validation, all five CLI builds and hardware-free test jobs,
  and both amd64/aarch64 add-on images except for the Windows archive-creation
  step. Windows compilation and tests succeeded. GNU tar treated the Git Bash
  `D:\a\_temp` output path as a remote archive specification; the publish job
  was skipped, so no GitHub Release or release assets were created.
- Fixed `scripts/package-cli.sh` to translate Windows drive-letter output paths
  through `cygpath -u`. Extended `scripts/test-cli-package.sh` with a mocked
  `D:\a\_temp\pecron-release` conversion case and added the package contract
  to Linux CI. The local package contract passes. GitHub Actions run
  [46124696816](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46124696816)
  passed all nine CI jobs on `7d60bd3`. Release retry
  [46125027213](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46125027213)
  passed all five CLI target builds/tests, both add-on images, and the Windows
  archive-creation step. Its publish job failed during artifact download after
  discovering two Buildx `.dockerbuild` artifacts alongside the five CLI
  archives; download-artifact tried to fetch all seven and exceeded its retry
  limit. The release-create step did not run, so no GitHub Release was created.
- Restricted `actions/download-artifact` to `pattern: pecron-*` and extended
  `scripts/test-cli-package.sh` to assert the filter, so Buildx records are not
  included in release asset collection. The package and release-artifact
  contract and YAML assertion pass locally. CI run
  [46125672038](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46125672038)
  passed every completed job but was cancelled on macOS arm64. Release run
  [46126171299](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46126171299)
  passed Windows archive creation, the artifact filter prerequisite, both
  add-on images, and the other four CLI targets. Its macOS arm64 job built and
  smoke-tested the binary, then failed in
  `cloud::fallback::tests::rest_fallback_retries_transient_http_errors_then_returns_properties`
  because the loopback mock connection was refused. That test and the
  max-attempt socket test used Tokio's paused clock with real TCP listeners.
  The local fix removes the paused clock and reduces test-only retry delays to
  milliseconds; all ten cloud fallback tests pass locally with loopback access.
  Commit `5a0a64a` removes the paused clock from both socket integration tests
  and reduces their test-only retry delays to milliseconds. It was pushed to
  `main`. CI run
  [46126989252](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46126989252)
  passed all nine jobs, including macOS arm64 tests, Windows, and both add-on
  architectures. Release run
  [46127002133](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46127002133)
  passed version validation, all five CLI platform builds/archives, and both
  add-on image builds, then failed at `gh release create`: the publish job has
  no checkout and the command had no explicit `--repo`, so GitHub CLI could
  not discover a git repository. The release was absent after this failed
  attempt. The
  workflow now supplies `--repo` to release create/view/delete, and
  `scripts/test-cli-package.sh` asserts all three commands are repository
  explicit. The contract, YAML parse, and `git diff --check` pass locally.
  Commit `0fb662a` was pushed and tagged `v0.1.0`. CI run
  [46127541420](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46127541420)
  passed all nine jobs. Release run
  [46127556067](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46127556067)
  completed successfully: all five CLI archives and `SHA256SUMS` were
  published and verified, both add-on images built, and the temporary release
  was deleted with HTTP 404 confirmation. Independently confirmed the release
  is absent and the `v0.1.0` source tag remains on `0fb662a`.
- The documentation-only CI run
  [46128128586](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46128128586)
  failed on Windows attempt 1 in
  `tests::mqtt_lifecycle_replays_discovery_resubscribes_and_shuts_down` at the
  fake broker's graceful `DISCONNECT` assertion (`RecvError(())`). Attempt 2
  passed. Earlier run 46122503211 showed the same Windows-only fail-then-pass
  pattern; both CI and release run 46127556067 passed the same code. Inspection
  found shutdown during `run_ha_mqtt`'s reconnect-error wait could break out
  before reaching its graceful-disconnect code. GUR task `.31` now tracks this
  reliability fix. The service routes every loop exit through one bounded
  disconnect routine, retries transient event-loop errors during cleanup, and
  has a fake-broker regression that signals shutdown only after the reconnect
  error branch is entered and verifies `DISCONNECT` on the new connection.
  Local all-features tests, strict Clippy, rustfmt and whitespace checks pass.
- Commit `1d5fd15` routes every `run_ha_mqtt` exit through bounded graceful
  disconnect cleanup and adds a fake-broker regression for shutdown during
  reconnect-error backoff. The remote `v0.1.0` tag points to
  `1d5fd155d71e88b97643e3ecf83b3c4c1815c38f`. CI run
  [46129738294](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46129738294)
  passed all nine jobs, including Windows, Linux/macOS targets, MSRV, quality
  checks, and both add-on architectures. Release run
  [46129751691](https://github.com/jsight/unofficial-pecron-api-rs/actions/runs/46129751691)
  attempt 1 hit an `ETIMEDOUT` while uploading the already-built macOS x86_64
  archive. Attempt 2 reran that job successfully; all five CLI platform
  archives and `SHA256SUMS` were attached and verified, both add-on image jobs
  passed, and the workflow deleted the temporary GitHub Release. A follow-up
  API request returned HTTP 404 while the source tag remained at the fix
  commit. This completes the hosted reliability validation tracked by GUR
  task `.31`.

**Research date:** 2026-11-27 (updated 2026-11-28)\
**Workspace:** `unofficial-pecron-api-rs`\
**Status:** The research and GUR work breakdown cover 31 child tasks. Tasks
`.1`–`.31` are closed with their linked gates passed. The final GUR audit found
69/69 child gates passed, 78 prerequisite-to-dependent edges, no dependency
cycles, and no closed task with an open blocker. The added `.31` edges correctly
run from `.27`, `.28`, and `.30` into `.31`. CI run 46129738294 and release run
46129751691 attempt 2 passed on `1d5fd15`; all five CLI archives, checksums,
both add-on images, and temporary-release removal were verified. The full
local all-features suite and strict quality checks pass; the parent acceptance
gate passed after this audit.

Release engineering follow-up is tracked by GUR tasks `.29` (initial commit),
`.30` (cross-platform CI), `.28` (versioned release pipeline), and `.31`
(MQTT graceful shutdown during reconnect). The release task has separate gates
for validating published artifacts and removing the temporary `v0.1.0` GitHub
Release.

## Goal

Build a Rust implementation that combines the cloud API capabilities of
[`jsight/unofficial-pecron-api`](https://github.com/jsight/unofficial-pecron-api)
with the cloud, local Wi-Fi TCP, and BLE transports and monitor features of
[`attractify-logan/pecron-monitor`](https://github.com/attractify-logan/pecron-monitor).
The parity scope includes both reusable library APIs and the monitor/CLI and
Home Assistant features; it is tracked as an umbrella GUR task with scoped child
tasks.

This workspace began as an empty Rust repository; the manifest, implementation,
tests, and docs now exist in the working tree. The adjacent Python API project
remains available for local source and test inspection. No account credentials,
device keys, or auth keys are recorded here.

## Upstream feature inventory

| Area | `unofficial-pecron-api` | `pecron-monitor` |
| --- | --- | --- |
| Cloud access | Login in US/EU/CN regions; device list, live properties, device info, TSL, arbitrary property writes, AC/DC helpers | REST and MQTT-over-WebSocket telemetry, cloud commands, reconnect/recovery, REST-only operation |
| Local access | — | Encrypted Wi-Fi TCP on port 6607; BLE; automatic transport selection and fallback |
| Data model | Device, property, TSL and command result models; raw values retained | Shared telemetry decoding for cloud and local protocols; model-specific fields, status inference, quality/freshness filtering |
| User interface | `devices`, `status`, `set`, `tsl`, and `raw` CLI commands; JSON output; CLI/env/prompt credentials | Setup wizard, status/monitoring, local/online/REST-only modes, controls, diagnostics, raw data, continuous polling; full-featured operator CLI and optional TUI |
| Automation/integrations | Python API for external integrations | Alerts (Telegram, ntfy, webhook), automation rules and output restoration, Home Assistant MQTT discovery/state and persisted energy counters |
| Operations | Python package and CLI; reusable API library | Linux/macOS/Raspberry Pi monitoring, systemd/Docker workflows, multi-device config, polling policy, diagnostics; reusable embedding API and a future Home Assistant add-on service |

The CLI and service features in the second column are included because the
requested scope is full parity with both upstream projects, not only the three
wire transports.

## Cloud protocol findings

### Login

The cloud client implements the login flow used by the Pecron/Quectel mobile
application:

1. Generate a 16-character alphanumeric random string.
2. Uppercase the MD5 hex digest of that string and take characters 8 through 23
   as the AES-128 key.
3. Build the IV by swapping the key's two eight-character halves.
4. AES-CBC encrypt the UTF-8 password with PKCS padding and base64 encode it.
5. SHA-256 the concatenation of email, encrypted password, random string, and
   the region's user-domain secret.
6. Submit the form to `/v2/enduser/enduserapi/emailPwdLogin` and retain the
   access and refresh tokens.

The three cloud API hosts are `iot-api.landecia.com` (US),
`iot-api.acceleronix.io` (EU), and `iot-api.quectelcn.com` (CN). The monitor
implementation handles a US-domain migration by trying its primary domain and
retrying with the older US domain only for domain-related login errors. The Rust
client should retain that narrow retry condition. Static app-domain secrets
are protocol constants and are intentionally omitted from this research note.

### Cloud login source audit `.1` — 2026-12-06

| Upstream branch and evidence | Rust implementation and focused evidence | Result |
| --- | --- | --- |
| `cloud_api.py::_make_auth_params` builds a 16-character alphanumeric nonce, derives AES-128 key from uppercase MD5 hex slice `[8:24]`, swaps IV halves, applies AES-CBC + PKCS padding, Base64-encodes the password, and SHA-256 signs `email + pwd + random + user_domain_secret` (`cloud_api.py:30–45`). Upstream named login tests mock `_do_login`; they do not pin the crypto vector directly. | `src/auth.rs::{generate_random,derive_aes_key,encrypt_password,compute_signature}`; unit tests `key_derivation_matches_the_upstream_vector`, `password_encryption_matches_the_upstream_vector`, nonce shape/difference, lowercase SHA-256 form. `src/cloud_auth.rs::login_posts_upstream_form_and_keeps_tokens_redacted` checks the request nonce, ciphertext, signature, and wire fields against the Rust crypto helpers. | Crypto source mapping matches. The fixed vector and request contract make the source-derived behavior independently reviewable; no live credentials are used. |
| `_do_login` POSTs form data to `/v2/enduser/enduserapi/emailPwdLogin`, uses form content type and a 15-second timeout, requires response code 200, extracts access token/JWT claims, and defaults missing `exp` to zero (`cloud_api.py:48–68`). `TestLoginResponseParsing` covers API error code and valid UID/expiry token. | `CloudClient::login_domain` in `src/cloud_auth.rs` posts the same route/form with a 15-second client timeout. Scripted HTTP tests inspect exact method/path/content type and fields; request tests also verify domain secret signature and redaction. | Request shape and timeout map. Rust uses typed `InvalidResponse` and sanitized authentication messages instead of Python `RuntimeError`/`KeyError` text; this preserves success/failure while preventing server or credential data from leaking. |
| Region constants and NA fallback live in `constants.py::REGIONS`; `test_domain_fallback.py` pins NA fallback presence, EU fallback absence, and known retry codes. | `src/cloud_auth.rs::{US_SETTINGS,EU_SETTINGS,CN_SETTINGS,region_settings}`; `supported_regions_match_upstream_endpoints_and_hide_login_constants` checks REST hosts and fallback availability, while `src/cloud/mqtt.rs` checks all secure MQTT endpoints. | US↔NA, EU, and CN endpoints/domain settings match. Domain secrets remain redacted from `Debug`. |
| `cloud_api.py::login` retries exactly once with fallback domain and secret for codes 5015/5031/5420, and never retries wrong-password errors or regions without both fallback values (`cloud_api.py:71–107`). Upstream cases are `TestDomainFallback::{test_primary_succeeds_no_fallback_attempted,test_fallback_on_domain_not_exist,test_fallback_on_email_not_registered,test_fallback_on_signature_failed,test_no_fallback_on_wrong_password,test_no_fallback_when_not_configured,test_both_domains_fail_raises_fallback_error}`. | `CloudClient::login` in `src/cloud_auth.rs`; contracts `wrong_password_does_not_retry_fallback`, `eu_domain_error_does_not_retry_an_unconfigured_fallback`, `us_primary_success_does_not_attempt_fallback`, `fallback_retry_codes_use_fallback_secret_and_fresh_nonce`, and `us_second_domain_failure_propagates_without_a_third_request`. | All retry/no-retry branches now have local scripted HTTP contracts. `.1.2` adds actual requests for all three retry codes, fallback-secret signature checks, fresh nonce, primary success, and second-domain failure. Rust matches exact numeric response codes from a typed envelope; upstream retries by matching code text in the raised exception. This avoids accidental retries on unrelated numeric/message substrings and is an intentional error-model boundary. |
| `_do_login` decodes the JWT payload with Python `base64.b64decode`, JSON-loads it, and directly indexes `jwt_payload["uid"]`; malformed/missing JWT data or missing UID fails login. `exp` is optional (`cloud_api.py:59–68`). Downstream `monitor_cloud.py` logs UID and embeds it into the cloud MQTT client ID (`monitor_cloud.py:100,119,381–383`). `TestLoginResponseParsing::test_login_success_parses_jwt_payload` covers string UID only. | `CloudClient::login_domain` validates `jwt_claim` and requires a scalar `jwt_string_claim` before constructing/committing `CloudTokens`. `jwt_string_claim` preserves strings, Python-rendered JSON numbers, and Python-style bool/null text; tests cover negative integer UID, float normalization (`1.00 → 1.0`, `0.10000000000000001 → 0.1`), booleans, null, and rejection of arrays/objects, plus absent exp, malformed/missing claims, redaction, and preserving prior tokens. Cross-runtime login fixtures use UID-bearing synthetic JWTs. | `.1.1` closes the delayed-MQTT-failure gap by validating identity during login. Rust intentionally uses strict URL-safe JWT decoding and rejects array/object UIDs because the public MQTT identity is a string; Python's standard Base64 decoder and direct indexing accept some inputs the typed Rust API will reject. These decoder/container differences are recorded rather than presented as exact parity. |
| `monitor_cloud.py::_token_needs_refresh` and `test_monitor_auth.py::test_token_refresh_uses_strict_300_second_boundary` refresh only when `now + 300 > exp`, using fractional `time.time()` precision; missing `exp` defaults to immediate refresh. Python retains fractional numeric JWT expiries, and the monitor suppresses refresh while offline. | `CloudTokens::needs_refresh_at` and `CloudClient::token_needs_refresh` compare `SystemTime` directly. For finite numeric expiry values, `jwt_expiration_claim` retains fractional seconds as a seconds/nanoseconds pair; `token_expiry_uses_upstream_strict_five_minute_refresh_boundary` pins exact equality and just-after timing, and `jwt_float_expiration_retains_python_json_numeric_semantics` pins `exp=10000.5` through refresh comparison. The public `expires_at()` accessor returns whole seconds; the refresh decision retains the fraction. | `.1.3` restores strict clock and finite-numeric token-expiration precision. Missing exp refreshes immediately. Nonnumeric exp handling remains a typed Rust boundary; the original can raise a comparison `TypeError` on such a claim. The Rust token helper has no network/offline state, so the reusable API leaves that policy to its host; the managed monitor owns it. |

GUR `.1.1` blocks `.1` while required scalar JWT UID parsing is implemented
and reviewed. GUR `.1.2` blocks `.1` while every domain retry/no-retry branch
is exercised. GUR `.1.3` blocks `.1` until the strict fractional refresh
boundary is tested and reviewed. These changes use synthetic local HTTP or
clock-only tests; no live account, cloud endpoint, or hardware is involved.

### REST endpoints and response shapes

The inspected client uses these calls:

| Operation | Endpoint |
| --- | --- |
| Email/password login | `POST /v2/enduser/enduserapi/emailPwdLogin` |
| Bound device list | `GET /v2/binding/enduserapi/userDeviceList` |
| Device business attributes | `GET /v2/binding/enduserapi/getDeviceBusinessAttributes?pk=…&dk=…` |
| Device metadata | `GET /v2/binding/enduserapi/deviceInfo?pk=…&dk=…` |
| Product TSL | `GET /v2/binding/enduserapi/productTSL?pk=…` |
| Property write | `POST /v2/binding/enduserapi/batchControlDevice` |

`getDeviceBusinessAttributes` returns `customizeTslInfo`; the API's value key
is spelled `resourceValce`. Some TSL responses wrap properties in a JSON string,
some return a flat `properties` field, and some are a list. Parsing should be
tolerant of all of these shapes and preserve unrecognized raw data. Property
writes use `type: 2`, a device list of `{productKey, deviceKey}`, and a `data`
string containing one or more `{property_code: value}` objects. Responses split
into `successList` and `failureList`, with a ticket on success.

The product-catalog audit (`.2.3`) found that `cloud_api.py::get_product_catalog`
constructs the literal query `pageNum=1&pageSize=100` and converts a non-200
application envelope to `{}`. Rust previously supplied numeric JSON `Value`s
to reqwest's query serializer, which failed before sending a request. Rust now
serializes these values as strings and a local contract checks the exact-case
GET path, decoded query keys/values, product mapping, and empty/missing/null
list shapes. Upstream has no focused catalog unit test. Intentional response
boundaries are recorded: Rust keeps typed API/missing-code/HTTP errors instead
of collapsing non-200 envelopes to `{}`; Rust returns an empty map for a null
list and skips malformed product rows, while Python raises on `list: null` or
missing row keys. The focused mock contract now covers typed API error
propagation and skipping an incomplete row; it needs no live cloud account.

The reference models call out model-dependent control codes and property forms:
boolean switches, enum/int/float values, nested struct telemetry, charging
speed, display/eco settings, battery-pack information, and estimated charge /
discharge time. The cloud service may report identical values for
`remain_charging_time` and `remain_time`; that is an upstream API/firmware
limitation, not something Rust should silently reinterpret.

### Model constants audit `.2.1` — 2026-12-06

The table-driven Rust contract `tests/model_catalog_contract.rs` now pins every
`constants.py::BATTERY_CAPACITY_WH` row (including the E3600 3072 Wh correction
from `tests/unit/test_model_behavior.py::TestE3600Capacity::test_e3600_is_3072`),
normalization aliases, and unknown-model behavior. The same contract checks the
full `MODEL_BEHAVIOR` no-op set (E3600/E3600LFP), effective E3800/E1500 and
unknown-model default, plus all `LOCAL_READ_TIMEOUT_OVERRIDES` (5 seconds for
E3600/E3600LFP/E3800/E3800LFP, 3 seconds otherwise). It constructs
`WifiTcpStatusSource::for_model` without connecting and checks the calculated
whole-read bound, proving that the selected model delay reaches actual status
read policy. Upstream references are
`tests/unit/test_model_behavior.py::TestModelBehavior` and
`::TestLocalReadTimeout`; those suites sample only selected table rows.

The all-features `model_catalog` filter passes the 3 table-driven integration
contracts and the cloud-MQTT warm-up lifecycle regression. That regression
uses an E3600+E3800LFP fleet: E3600 is skipped, E3800LFP sends enable and
restore writes using the production `verify=false` cloud-control path, and
exactly one TSL plus two REST attempts are observed with no readback. It maps
upstream `TestModelBehavior::test_enable_sends_for_e3800`,
`test_disable_sends_for_e3800`, and
`test_mixed_fleet_sends_only_for_effective_models`.

The controls-display audit (`.2.2`) maps `pecron_monitor.py --controls`
(`pecron_monitor.py:207–216`) to `run_controls` and its pure text formatter in
`src/cli.rs`. Rust now prints live TSL enum values and falls back to each
known code in `constants.py::ENUM_LABELS` (`constants.py:372–419`) only when
the property type is ENUM and the TSL has no usable option names. Unknown enum
codes stay unlabeled, and static display labels do not modify the serialized
TSL or JSON controls output. `cli::tests::controls_catalog_enum_options_render_dynamic_and_upstream_labels`
checks dynamic options, exact fallback pairs for `machine_screen_light_as`
and `ac_output_voltage_io`, unknown-code no-options, and the non-ENUM guard.
The upstream suite has no focused test for this presentation; its
`tests/unit/test_tsl_gating.py` covers TSL capability rather than enum display.

### Remaining model-specific behaviors reviewed under `.2`

| Upstream evidence and behavior | Rust mapping and coverage |
| --- | --- |
| `monitor_cloud.py::MIN_POLL_INTERVAL`, `monitor.py` cadence, `tests/unit/test_poll_interval_floor.py`, and `docs/known-pecron-api-quirks.md`: default cloud cadence is 70s, the empirical continuous REST floor is 63s, and error 4026 signals exhausted account quota. The same quirks document says the two remaining-time properties can be identical due to firmware/cloud behavior. | `MonitorPolicy` enforces the cloud floor in `src/monitor.rs`; `src/monitor_tests.rs::cloud_poll_interval_floor_applies_but_local_only_can_poll_faster` and CLI boundary tests pin cloud/local policy. `src/cloud_api.rs` classifies 4026 as rate-limited; `tests/connection_lifecycle_parity.rs` covers one-shot diagnostic guidance and suppression. Rust preserves `remain_time` and `remain_charging_time` independently rather than trying to infer or rewrite the upstream duplicate; that firmware observation has no model-specific equal-values unit test. |
| E3600/E3600LFP and E3800LFP partial, alternating cloud MQTT shapes and the E3600 reporting no-op are documented in `docs/known-pecron-api-quirks.md`; `tests/unit/test_monitor_mqtt.py::test_bus_message_merges_then_processes_accumulated_device_state` covers upstream accumulation. E3600/E3800 local reads may contain settings-only or incomplete data, with E3600LFP normal operation still explicitly unverified. | `DeviceTelemetry::merge_partial` and monitor merging in `src/telemetry.rs`/`src/monitor.rs` retain partial fields; `tests/connection_lifecycle_parity.rs::mqtt_status_once_merges_local_partial_data_with_late_cloud_data`, `tests/ha_state_contract.rs::partial_state_updates_match_upstream_cache_merge_contract`, and `tests/model_catalog_contract.rs` cover partial merge, local/cloud composition, and high-frequency policy. `docs/model-support.md` labels E3600LFP local data experimental and records the MQTT cadence limitation. Actual E3600 local completeness remains a hardware observation, not a routine test claim. |
| `docs/known-pecron-api-quirks.md` and model guides describe F5000LFP local reads with no data, silently ineffective local writes, and minutes-long REST read-back propagation; these are reported device/firmware observations rather than deterministic API guarantees. | `docs/model-support.md` and `docs/parity-and-limitations.md` direct F5000LFP settings to explicit REST mode and advise waiting before retrying a stale read. Rust does not pretend a local result is reliable or impose an unverified fixed delay. The existing opt-in E3800 harness is separate and does not claim F5000 support. No synthetic test can establish those F5000 hardware observations. |
| `docs/WB12200.md` records 65535 sentinels for both remaining-time values. The generic upstream `monitor.py` formatter rejects negative or `>=65535` values, and `tests/unit/test_helpers.py::TestFmtDhm::test_invalid_returns_none` covers -1, 65535, and 65536; upstream has no WB12200 monitor integration test. | `src/monitor.rs::to_device_status` filters both estimate fields at the same boundary. Child `.2.4` is closed: `monitor::tests::wb12200_remaining_time_sentinels_are_not_reported` checks both fields at 65534/65535/65536/−1 through normalization and human-readable output; its test and independent source-review gates passed. |
| `tests/unit/test_tsl_gating.py::{TestHasHelper,TestE1500VsE3800Coverage}` checks support-code gating and model capability differences; `constants.py::DEFAULT_CONTROLS` supplies fallback datapoint IDs/types/access for known writable properties. | HA capability filtering is in `src/home_assistant.rs::entity_specs`; fallback metadata is in `src/controls.rs::default_control_tsl`. `tests/ha_discovery_contract.rs::{all_capability_discovery_matches_upstream_golden_catalog,minimal_discovery_matches_upstream_golden_catalog}` and `tests/default_control_catalog_contract.rs::default_control_catalog_fallback` pin discovery and fallback behavior. GUR `.92` covers the full default TSL resolution/wiring; `.2.2` adds the text enum presentation behavior and its source review. |
| `tests/unit/test_total_power_fallback.py::{test_top_level_totals_absent_components_sum,test_top_level_totals_present_overrides_fallback,test_zero_components_cache_zero_total,test_no_components_at_all_stays_unknown}` covers component sums, explicit-total precedence, idle zero, and unknown when components are absent. | `src/telemetry.rs::total_power` implements that branch; `telemetry::tests::totals_fall_back_to_ac_plus_dc_only_when_both_components_exist` pins the four cases. HA state consumers use the resulting normalized telemetry. This is also mapped in the `.10` telemetry audit and its focused contract. |
| `tests/unit/test_pack_slots.py` covers local pack struct IDs, attached-pack field preservation, startup cleanup, first-observed slot registration, reconnect replay, and INFO logging on `test_pack_discovery_logs_first_observation`. | Pack mapping is in `.41`/`tests/pack_ttlv_contract.rs`; deferred publication and replay are in `.53`, `tests/ha_discovery_contract.rs::deferred_pack_discovery_matches_upstream_for_each_attached_slot`, and `tests/ha_state_contract.rs::{expansion_pack_presence_follows_packet_order_and_replays_failed_discovery,initial_pack_slots_survive_a_failed_reconnect_cleanup}`. The parent review found first-registration INFO logging missing; child `.2.5` now emits the host-filterable `log::info!` after a full slot registration succeeds, both through deferred publication and the discovery retry path. `tests/ha_state_contract.rs::pack_discovery_logs_only_after_first_successful_registration` uses unique synthetic device keys to isolate captured INFO and verifies both registration paths, persistent failure/no log, later success/exactly one log, and no duplicate for ordinary telemetry or reconnect replay. The expanded focused test and independent source review passed. |
| Upstream `constants.py::SENSOR_FIELDS`, `BATTERY_CAPACITY_WH`, `MODEL_BEHAVIOR`, `LOCAL_READ_TIMEOUT_OVERRIDES`, and `tests/contract/test_sensor_fields.py` cover aliases, nested/legacy paths, capacities, reporting policy, read gaps, and cloud/local sensor shapes. | Full capacity/alias/reporting/timeout coverage is in `tests/model_catalog_contract.rs`; nested TTLV AC/DC mappings are source-derived under `.4.1`; broader cloud/local field normalization is exercised by `src/telemetry.rs` sensor mapping table and its E1500/E300 fixture tests (around lines 1141–1165), plus `tests/harness_contract.rs` and telemetry integration contracts. `docs/model-support.md` gives the Rust-facing model caveats. Live model capture coverage remains opt-in and is reported separately from synthetic tests. |

## Local Wi-Fi TCP protocol findings

The monitor connects to the device on TCP port `6607`. Setup obtains and caches
the per-device auth key from cloud data; local operation then needs that key and
the device LAN address. The exchange is encrypted after a challenge/login:

1. Send TTLV command `0x7032`; read `0x7033` and extract field 1 as the random
   IV string.
2. Send `0x7034` with field 2 containing lowercase hex auth key, a semicolon,
   and the challenge string hashed with SHA-256.
3. Accept `0x7035` with a success result, then use the challenge bytes padded
   or truncated to 16 bytes as the AES-CBC IV. The auth-key bytes are the AES
   key.
4. Read with `0x0011`; devices can return a sequence of `0x0014` data packets
   and `0x0012` acknowledgements. Some models split telemetry into multiple
   packets or need a longer gap/one retry.
5. For writes, command `0x0013` carries a typed TSL datapoint. The client should
   only send writes after an explicit caller request and should support
   read-back verification.

The TTLV frame starts with `AA AA`, a big-endian length, an 8-bit sum checksum,
packet ID and command. Payload bytes are escaped by inserting `55` after `AA`
when followed by `55` or `AA`; length is counted before stuffing. Payloads use
typed tags: boolean, number (with sign/decimal metadata), bytes, and struct /
array headers. Encrypted local data is AES-CBC with PKCS padding. Large-model
responses need bounded multi-packet collection and tolerant timeout handling.

Data-point IDs should be loaded from cloud TSL where possible, with known IDs
only as a fallback. Reference mappings include common AC/DC switch IDs, UPS,
screen/eco controls, sensor fields, and nested structs. Avoid treating a single
model's IDs as universal.

The `.4.1` source-derived TTLV contract now builds a synthetic `0x0011` status
frame and sends its bytes through `parse_packet`, `parse_fields`, and
`fields_to_map`. It pins the upstream `protocol.py::TSL_TOP` parent IDs 31
(`ac_data_output_hm`), 30 (`dc_data_output_hm`), 29 (`ac_data_input_hm`), and 28
(`dc_data_input_hm`), then checks every child mapping from
`protocol.py::TSL_STRUCT`: AC output IDs 1–4 map to Hz, voltage, power factor,
and power; each other parent maps child 1 to its corresponding power code. An
unknown AC output child remains `field_99`, matching the original
`_fields_to_kv` fallback as well as Rust's unknown-field retention. Upstream
`tests/unit/test_local_protocol.py` has named
translation tests for host packet structs and charging-pack arrays, but no
direct test for these four AC/DC mappings; those expected names come directly
from the original `TSL_STRUCT` table. Rust coverage is
`protocol::tests::local_power_structs_match_upstream_tsl_struct_mapping`, run
with `cargo test --offline --locked --all-features protocol::tests::local_power_structs_match_upstream_tsl_struct_mapping --lib`.

The `.4.2` integer-precision contract follows upstream
`protocol.py::_ttlv_parse_fields`: number values are read with Python's
arbitrary-precision `int.from_bytes`, the sign is applied as an integer, and
conversion to `float` occurs only when the decimal scale is nonzero. The
upstream `tests/unit/test_local_protocol.py::test_field_parser_decodes_bool_number_bytes_and_struct_values`
checks integer-valued `-258` and scaled `123.45`, but does not check values
above binary64's exact-integer limit. Rust now represents scale-zero values as
`TtlvValue::Integer(i128)` (large enough for both signs of every eight-byte
wire magnitude) and scaled values as `Number(f64)`. `fields_to_map` uses
serde_json's `arbitrary_precision` support so large exact integers remain
numeric and lossless in JSON; both TCP and BLE authentication accept the new
integer zero result. `protocol::tests::unscaled_integer_fields_preserve_full_u64_precision`
uses synthetic wire values for `2^53 + 1`, `u64::MAX`, negative `u64::MAX`,
and scaled `123.45`, and verifies parse, map and serialized JSON precision.
This test is Rust-added coverage for an upstream behavior whose existing
reference test only samples the small integer boundary. The focused `.4.2`
gate passed on 2026-12-06 (1/1), all 126 local `transport::` tests passed,
format/diff checks passed, and independent gpt-6.2-sol review passed; GUR
`.4.2` is closed.

The `.4.3` read-back correction follows
`protocol.py::_control_values_equal`, which uses Python `int(actual) ==
int(expected)` for non-BOOL controls. Upstream
`tests/unit/test_control_readback.py::TestControlValuesEqual::{test_int_match,test_int_mismatch,test_unparseable_returns_false}`
covers integer matching, mismatch, and invalid text, but not bool coercion,
float truncation, or the distinction between integer and decimal strings.
Rust's shared `ControlValue::matches` matcher (`src/transport/tcp.rs`) is used
by both TCP and BLE. Its source-derived regression now requires booleans to map
to 0/1, numeric 2.4 to truncate to 2, integer string `"2"` to match, and
decimal string `"2.4"` to be rejected; it also covers Python's underscore
separator (`"0_2"`) and Unicode decimal digits (`"٢"`), while rejecting
misplaced underscores and non-decimal superscript digits. The parser uses the
existing Unicode general-category dependency to identify decimal-digit
characters, and BOOL matching remains unchanged. The focused Rust test is
`transport::tcp::tests::control_value_matching_accepts_bool_number_and_rejects_invalid_values`.
The first independent `.4.3` review found that Python also accepts Unicode
decimal digits and underscores between digits; the shared parser and tests
were expanded to cover those cases. The updated test gate passed on
2026-12-06 (1/1). Its stored command had a stale `protocol::tests` prefix and
initially selected zero tests; the passing run used the actual
`transport::tcp::tests` path. Formatting and diff checks passed; fresh
independent gpt-6.2-sol source review then passed after confirming Python
integer-text grammar and both transport call sites. GUR `.4.3` is closed.

### Parent `.4` source-to-Rust TTLV scenario crosswalk

| Original source/scenarios | Rust implementation and evidence | Audit result |
| --- | --- | --- |
| `protocol.py::_encode_varint`, `_build_packet`, `build_ttlv_read`, `build_ttlv_write_bool`, and `build_ttlv_write_enum`; upstream `tests/unit/test_protocol.py::TestEncodeVarint`, `TestBuildPacket`, `TestBuildTtlvRead`, `TestBuildTtlvWriteBool`, `TestBuildTtlvWriteEnum`, and `TestRoundTrip` pin big-endian bytes, zero values, type bits, checksum/length, and multiple packet/control IDs. | `src/protocol.rs::{encode_varint,build_packet,build_read_request,build_write_bool,build_write_enum}`; existing vectors are `varint_matches_upstream_big_endian_vectors` and `read_bool_and_enum_requests_match_upstream_wire_vectors`. The upstream test matrix and ID boundary cases are now pinned in child `.4.6` by `packet_writers_cover_upstream_roundtrip_matrix_and_boundaries`; this is source-derived expansion because upstream uses synthetic vectors, not live captures. | Writer behavior matches on supported wire inputs; child `.4.6` closes the matrix coverage gap. Rust intentionally validates datapoint bounds and uses typed unsigned inputs. Cloud MQTT's minimal tag width is separately pinned; local TCP/BLE BOOL writers keep their upstream fixed two-byte tags in `.94` transport tests. |
| `protocol.py::_ttlv_byte_stuff`, `_ttlv_byte_unstuff`, `_ttlv_stuffed_frame_end`, and `_ttlv_build_packet`; `test_local_protocol.py::test_byte_stuffing_and_unstuffing_preserve_aa_aa_aa55_payload`, `test_stuffed_packet_parses_back_to_original_fields`, `test_protocol_packet_builder_remains_unstuffed_in_contrast_to_local_codec`, and `tests/unit/test_local_transport_wire.py::test_receive_packet_discards_garbage_and_reassembles_fragmented_wire_packet` plus `test_receive_packet_does_not_count_stuffing_bytes_towards_frame_length` (literal `AA AA`/`AA 55`, stuffed-length handling, and consecutive frames). `tests/unit/test_ble_transport.py::TestIndicationCodec::{test_splits_concatenated_indications_into_complete_packets,test_splits_packets_whose_payload_needs_byte_stuffing}` directly pins indication splitting and per-frame stuffing. | `src/protocol.rs::{byte_stuff,byte_unstuff,parse_unstuffed_packet,parse_stuffed_frame_at,build_local_packet,parse_concatenated_frames}`, `src/transport/tcp.rs::{read_wire_packet,complete_frame}`, and `src/transport/ble.rs::parse_indication_packets`. Tests `byte_stuffing_matches_upstream_and_is_reversible`, `packet_builder_and_parser_round_trip_exact_golden_bytes`, `concatenated_ble_frames_parse_independently_and_skip_leading_noise`, `ble_indication_unstuffing_preserves_magic_before_0x55_length`, TCP `decoder_discards_prefix_reassembles_chunks_and_rejects_bounds`, and child `.4.9`'s loopback cases `decoder_unstuffs_each_frame_exactly_once*` cover escaping, stream boundaries, sync recovery, and packet limits. | TCP stream framing removes escapes while collecting a frame, so its completion paths validate those bytes without a second unstuffing pass; `.4.9` closes the literal `AA 55` regression in ordinary and trailing-`AA` completion and verifies next-frame alignment. BLE now locates raw magic then calls `parse_stuffed_frame_at` per candidate, preserving a following length byte `0x55` after a prior frame; child `.4.10` adds the 0x55xx-boundary contract, with independent source review pending. Child `.4.13` defines the stuffed and unstuffed single-frame APIs. The upstream `test_local_status_packet_has_exact_wire_bytes`, `test_bytes_field_has_exact_tag_length_and_binary_data`, and `test_protocol_packet_builder_remains_unstuffed_in_contrast_to_local_codec` map to `ttlv_frame_representation_preserves_literal_escape_pairs`. It includes paired frames containing AA 55 in packet ID and payload, and `ttlv_frame_representation_rejects_corrupt_or_non_exact_frames` pins exact-size and checksum validation. The compatibility API tries the existing stuffed interpretation first and then unstuffed validation. Local wire paths and the outbound read-only guard use only the local representation. Cloud builder tests use the unstuffed parser. |
| `protocol.py::_ttlv_parse_packet` extracts command, packet ID, and the declared payload after unstuffing. `test_stuffed_packet_parses_back_to_original_fields` checks a valid stuffed frame; the upstream `test_protocol.py::decode_packet` helper checks CRC/length for builder tests, but production `_ttlv_parse_packet` itself does not validate checksum or exact frame length. | `parse_packet`/`parse_unstuffed_packet` validate magic, minimum and maximum size, exact declared length, truncation, and additive checksum. `malformed_packets_are_rejected_for_magic_length_checksum_and_size` covers the invalid cases; stream parsing separately tests truncated concatenated input. | Deliberate Rust hardening: invalid or trailing bytes that upstream tolerates/ignores are rejected. The framing contracts are synthetic; the upstream golden-capture test is skipped when the optional real capture is absent, and no captured device fixture is claimed here. |
| `protocol.py::_ttlv_parse_fields` handles BOOL, number metadata/sign/decimal scale, bytes tags 3/5, and struct counts; `test_field_parser_decodes_bool_number_bytes_and_struct_values` and parameterized `test_field_parser_truncation_behavior` are the named reference tests. | `parse_fields` implements those field types. `parser_decodes_bool_scaled_signed_bytes_and_struct_fields` covers normal decoding; `.4.2` covers exact unscaled eight-byte integer magnitudes through JSON mapping; `.4.8` covers correctly rounded scaled numbers; `parser_rejects_truncated_fields_and_unknown_types_safely` covers invalid values. | No-scale integers stay exact; scaled values are parsed from exact decimal scientific text so Rust rounds once like Python's integer division. Parent review discovered the prior f64-before-division double rounding; `.4.8` adds positive/negative vectors and signed-zero behavior. Rust returns typed errors for truncated fields and unknown tags where the Python parser can stop and return partial results; deliberate fail-closed behavior. |
| `protocol.py::TSL_TOP`, `TSL_STRUCT`, and `_fields_to_kv`; `test_local_protocol.py` covers dynamic ID overrides, nested host values, charging-pack arrays, unknown IDs, and UTF-8/binary bytes; `test_pack_slots.py::test_local_pack_struct_matches_cloud_tsl_ids` and `.41` cover pack field IDs; no upstream test covers every `TSL_TOP` pair, the AC/DC nested parents, or repeated pack-array parents directly. | `fields_to_map`, `field_code`, `struct_code`, `parse_scope`, and `parse_struct_array`; Rust tests cover dynamic override/stale-ID suppression, `.4.1` AC/DC mapping, `.4.4` full top-level table, `.4.5` byte-to-text mapping, and `.4.7` repeated array aggregation. | Upstream skips unknown top-level IDs; Rust retains `field_<id>` as an intentional forward-compatible extension. Child `.4.11` covers empty/flat pack structures and prior-array handling. For `.4.12`, `nested_ttlv_mapping_matches_upstream_host_and_pack_fixtures` decodes the six-field host example and both pack rows from synthetic TTLV. The Python pack child retains `b"\x01\x02"`. Rust `parse_fields` preserves those exact bytes, and `fields_to_map` represents them as a JSON string. `nested_ttlv_mapping_preserves_utf8_or_hex_in_pack_and_ordinary_struct` pins valid UTF-8 and lowercase hex fallback at both depths. This extends the top-level byte policy in `.4.5` to JSON-compatible nested fields. |
| `protocol.py::_control_values_equal` uses `int(actual) == int(expected)` except BOOL; `tests/unit/test_control_readback.py::TestControlValuesEqual` checks integer match/mismatch and invalid input, while `test_control_readback.py` also covers missing fields, write failure, and verification opt-out. `monitor_controls.py::send_control` and `test_monitor_controls.py` pin selected writable IDs. | Shared `ControlValue::matches`/`actual_integer` in `src/transport/tcp.rs` powers both TCP and BLE; `control_value_matching_accepts_bool_number_and_rejects_invalid_values`, TCP `writes_are_explicit_and_readback_confirms_or_reports_mismatch`, and BLE `explicit_control_uses_readback_and_reports_silent_rejection` cover conversion, writes, and verification. `.4.3` adds Python bool/float/text grammar cases; `.94` pins selected IDs and exact readback for TCP/BLE. | Shared coercion is source-reviewed against Python and both transports. Numeric text cases not directly present upstream are source-derived. Intentional API/safety differences remain: Rust requires the exact selected datapoint ID for readback and suppresses a stale built-in ID after a TSL override, avoiding false verification against a different property; upstream can fall back to code-name matching. Rust also returns typed write errors where upstream `send_control` returns `False`, preserving failure detail for library callers. These differences are covered by `.94`'s `wifi_control_readback_requires_exact_id_when_code_matches_generated_field_name` and `ble_readback_requires_exact_id_when_code_matches_generated_field_name` contracts. |

The `.4.4`–`.4.7` contracts are individually tracked as blockers of parent
`.4`, each with a focused test gate and independent gpt-6.2-sol review. The
`.4.4`–`.4.6` tests passed on 2026-12-06:
`all_upstream_top_level_ids_translate_to_tsl_codes`
(all source ID/code pairs and documented unknown-ID extension),
`byte_fields_map_utf8_and_binary_as_upstream` (actual parse/map path for text
and binary bytes), and
`packet_writers_cover_upstream_roundtrip_matrix_and_boundaries` (upstream
parameter matrix, direct literal enum vectors, and edge IDs). Their first
independent reviews passed `.4.4` and `.4.5`; `.4.6`'s first review found
missing literal source vectors, which were added and re-reviewed successfully.
`.4.7` now tracks the confirmed split-array mismatch: upstream TCP/BLE
aggregate fields before `_fields_to_kv`, which appends each pack array, while
the Rust map previously replaced prior arrays. `.4.7` now appends repeated
pack arrays in wire order and preserves scalar last-value behavior; its
synthetic regression and independent review passed. The parent review then
found scaled numeric double-rounding for large values: Python divides the
exact integer by `10**decimals`, whereas the prior Rust code first rounded the
integer to f64. Child `.4.8` parses the exact decimal scientific value once and
tests positive/negative `2^53 + 1` at scale 2 plus negative integer zero. The
test compares the zero sign bit, mapped f64 bits, and JSON output; its focused
rerun passed after the sign-bit assertion was added. The combined protocol
suite passed 21/21 and the combined TCP/BLE/selection suite passed 126/126
after the conversion change; formatting and diff checks passed. Independent
`.4.8` review passed. Children `.4.1`–`.4.9` are closed with test and
independent review gates passed. A later full-scope review confirmed five more
gaps, so the two parent `.4` review gates remain failed and require another
full-scope pass after the new children close:

| New child | Source-backed gap and validation gates |
| --- | --- |
| `.4.10` | BLE stream decoding unstuffed a whole indication buffer before locating each frame's magic, which can change a valid frame length after noise or a preceding frame. It has focused gate `gate-fa17d9ec`, independent review `gate-dce906e9`, and child-to-parent dependency edge 361. |
| `.4.11` | Empty and flat charging-pack struct shapes can be treated as arrays or reject the whole status map; upstream also has a flat-then-array exception/precedence case. It has test gate `gate-311681f8`, review `gate-94345f42`, and edge 362. |
| `.4.12` | Nested BYTES values and complete host packet mapping are not pinned to upstream expectations; the upstream pack test checks raw bytes. It has test gate `gate-565bf7da`, review `gate-6f162fbb`, and edge 363. |
| `.4.13` | The public parser's “stuffed or unstuffed” contract cannot preserve a literal `AA 55` in an already-unstuffed frame; callers need an explicit parser contract. It has test gate `gate-0fb63587`, review `gate-53d6f865`, and edge 364. |
| `.4.14` | Recursive struct mapping needs an explicit nesting bound; parser field counts alone do not bound recursive mapping depth. It has test gate `gate-e51f3d86`, review `gate-d0d91c71`, and edge 365. |

Audit disposition under the current audit-only goal: `.4.10` is closed
with its focused BLE verification and review. `.4.11`–`.4.14` remain open
with separate test and upstream-review gates. The source comparison above
and the prior independent reviews cover the writer, framing, field, mapping
and readback scope. The remaining four findings are implementation work.

The `.4.14` implementation limits mapped TTLV to 16 nested containers below
the root. A charging-pack array and its element each consume one level.
Upstream `protocol.py::_fields_to_kv` uses loops for known host/power and pack
shapes. The Rust limit retains its unknown nested-field extension while keeping
stack and mapped JSON depth bounded. Both local status readers propagate the
first excess as `PecronError::Ttlv(TtlvError::StructDepthExceeded { .. })`.
`ttlv_nesting_limit` tests accepted and rejected ordinary and pack depths.

The `.4.11` mapper treats an empty or scalar-only charging-pack parent as an
object, as in original `protocol.py::_fields_to_kv`, and continues reading
later unrelated telemetry. If the parent contains nested items, those items
form the array and parent-level scalars do not become fake packs. Across the
frames aggregated for one TCP/BLE status response, later flat/empty objects
preserve an earlier array, and later arrays append to it in wire order. For a
flat occurrence followed by the first array, Rust keeps the array and continues.
The original attempts to append to a dictionary in this order. This is a mapping
choice within one status response. Separate observations keep the existing
telemetry merge policy. `local_ttlv_pack_struct_forms` verifies the different
wire shapes, malformed counts and retained pack telemetry.
The second reviewer also confirmed the current `.4.9` tests and crosswalk.

The fresh source pass found a local TCP-specific double-unstuff path: Rust's
stream decoder already removes `AA 55` escapes, then called `parse_packet`,
which removed them a second time. Both ordinary frame completion and the
trailing-`AA` completion now call `parse_unstuffed_packet`. Child `.4.9` adds
loopback regressions for a literal payload `AA 55` followed by another frame,
and a frame containing literal `AA 55` that ends with an unescaped `AA`, also
followed by another frame. These mirror the upstream fragmented/back-to-back
and stuffed-length scenarios in `test_local_transport_wire.py`. The focused
all-features run passed 2/2; the isolated `/tmp` target could not allocate
build artifacts under the filesystem quota, so verification used the existing
workspace Cargo cache. The first independent review caught the missing literal
pair in the trailing-`AA` fixture; after adding it and citing the upstream
fragmented/back-to-back-frame tests, a fresh independent gpt-6.2-sol review
passed and `.4.9` was closed.

## BLE protocol findings

BLE uses the same TTLV framing, challenge/login, AES-CBC, read and control
commands as local TCP. The Python reference scans `QUEC_BLE` advertisements,
can narrow matches by a suffix of the device key, connects, requests MTU 256,
enables indications, and collects fragmented / concatenated indications before
parsing packets. Its Linux implementation currently uses BlueZ `gatttool` and
fixed write/CCCD handles `0x0012` / `0x0013`; a Rust implementation should hide
GATT behind a transport boundary and prefer discovered characteristics where
possible, since fixed handles and platform APIs may vary.

One investigation item remains before calling BLE cross-platform parity done:
confirm service/characteristic UUIDs and handle discovery behavior from the
upstream BLE implementation and real-device traces. BLE control verification
and disconnect/reconnect must have tests that do not require a radio.

## Monitor behavior to preserve

- Three connections: BLE, Wi-Fi TCP, and cloud; explicit offline/local,
  online-only, and REST-only modes; fallback/retry behavior.
- One-shot and continuous multi-device status polling, with a conservative
  polling floor to avoid cloud rate limits. The current monitor README documents
  70 seconds as the default and 63 seconds as the hard minimum; encode these as
  documented policy, not unexplained constants.
- Canonical sensor values from MQTT JSON, cloud TSL attributes, and local TTLV;
  preserve raw/unknown fields and distinguish source, freshness, and partial
  data.
- Dynamic control discovery, typed generic writes, device selection, optional
  read-back, and bounded control probing that restores the original value.
- Setup/config storage, local device scan, diagnostics, human and JSON output.
- Low-battery notification channels, cooldowns, automation rules and stateful
  output restoration.
- Home Assistant MQTT entities (sensors, switches, selects), availability and
  discovery metadata, and persisted kWh counters.

## Upstream test inventory and Rust test approach

### `pecron-monitor`

The current `tests/README.md` describes four layers: unit tests (default),
contract tests over sensor/schema captures, fixtures for MQTT JSON and raw TTLV
frames, and opt-in hardware tests excluded from automatic collection. It names
`tests/unit/test_protocol.py` golden frame tests and
`tests/contract/test_sensor_fields.py`; the fixture folders include
`tests/fixtures/mqtt_payloads` and `tests/fixtures/ttlv_packets`. Useful focused
unit coverage includes:

- `test_auth_key.py`, `test_domain_fallback.py`
- `test_ble_transport.py`, `test_local_transport.py`,
  `test_control_readback.py`, `test_run_local_retry.py`,
  `test_status_once_local_retry.py`
- `test_command_subscriptions.py`, `test_cli_device_selection.py`
- `test_device_status_inference.py`, `test_telemetry_field_detection.py`,
  `test_total_power_fallback.py`, `test_voltage_filter.py`, `test_tsl_gating.py`
- `test_entity_categories.py`, `test_state_class.py`,
  `test_ghost_suppression.py`, `test_status_output.py`,
  `test_setup_security.py`, `test_rules_voltage.py`

Hardware references are `tests/hardware/test_all_devices.py`,
`test_auto_discovery.py`, and `test_e3800_readonly.py`. They load local-only
configuration and should remain opt-in. The separate contributing guide has a
stale statement that no test suite exists; the dedicated test README and
current test tree are the more specific references.

### `unofficial-pecron-api`

The adjacent source checkout contains `tests/test_auth.py`,
`tests/test_models.py`, and `tests/test_client.py`. Preserve their behavioral
coverage:

- Auth: random length/charset, derived-key format/determinism, known AES
  encrypt/decrypt vector, ciphertext changes with random input, SHA-256
  signature format.
- Models: missing/offline devices, typed known fields, switches, time values,
  nested structs, raw-field preservation, malformed values, success/failure
  command parsing, writable/read-only TSL, enum/int/float specs, and variant
  response shapes.
- Client: property-write request shape, multiple properties, API/command
  failures, AC/DC/charge-speed shortcuts, and TSL string/flat/list/empty
  responses.

### Rust quality bar

Port behavioral cases rather than Python implementation details. Keep normal
unit/contract/integration tests hardware-free: mock HTTP, use fixed crypto
vectors, golden TTLV captures, fake TCP peers, fake BLE GATT, and a simulated
MQTT broker. Keep live-device tests behind an explicit feature/ignored target
and load secrets only from local environment/config. Expand a model fixture
corpus as users contribute safe captures. The GUR tasks include the relevant
upstream test paths for each implementation area.

## Proposed Rust module boundaries

```text
src/
  auth.rs                 cloud auth and signatures
  cloud/{client,models}.rs REST client, TSL and business attributes
  mqtt.rs                 cloud WebSocket/MQTT session and subscriptions
  protocol/{frame,ttlv,models}.rs shared local frame/field codec
  transport/{tcp,ble,selection}.rs local transports and fallback policy
  telemetry.rs            common model and sensor normalization
  control.rs              TSL validation, writes, read-back and probing
  config.rs               credentials/device/polling/alert/rule config
  monitor.rs              multi-device polling and state lifecycle
  cli.rs                  library-backed command interface
  tui.rs                  optional interactive terminal dashboard
  alerts.rs               Telegram/ntfy/webhook
  rules.rs                persisted automations and output restoration
  home_assistant.rs       MQTT discovery/state and energy counters
  addon.rs                optional Home Assistant service adapter
tests/
  fixtures/{mqtt,ttlv,cloud}/
```

The core API, cloud methods, TTLV codec, Wi-Fi transport, and BLE transport
should be usable independently. The broader monitoring/integration features
can then compose these layers without mixing transport protocol details with
CLI or Home Assistant code.

## GUR work breakdown

Parent: **`gur-93e29c55`** — Track full Pecron upstream parity in Rust. The GUR MCP is local to this
workspace, so the ID is authoritative if the link is not externally reachable.

| GUR ID | Scope |
| --- | --- |
| `gur-93e29c55.1` | Rust crate foundation and typed public API |
| `gur-93e29c55.2` | Cloud login, regions, US domain fallback, token handling |
| `gur-93e29c55.3` | Device catalog, telemetry, device info and TSL models |
| `gur-93e29c55.4` | Arbitrary cloud property writes and command results |
| `gur-93e29c55.5` | TTLV codec, golden fixtures and malformed-frame bounds |
| `gur-93e29c55.6` | Encrypted Wi-Fi TCP transport and read/control behavior |
| `gur-93e29c55.7` | BLE discovery, indications, transport and control |
| `gur-93e29c55.8` | MQTT/WebSocket telemetry and command subscriptions |
| `gur-93e29c55.9` | REST fallback, retries, token renewal and the documented 70s default / 63s hard polling floor |
| `gur-93e29c55.10` | Cross-model telemetry normalization |
| `gur-93e29c55.11` | Transport selection/fallback, freshness and retries |
| `gur-93e29c55.12` | Secure config, setup, LAN/BLE discovery |
| `gur-93e29c55.13` | Baseline API CLI commands and machine-readable output |
| `gur-93e29c55.14` | Continuous multi-device monitor and status rendering |
| `gur-93e29c55.15` | Diagnostics, raw data and capability discovery |
| `gur-93e29c55.16` | Safe controls, probing and verification |
| `gur-93e29c55.17` | Alerts and notification channels (closed) |
| `gur-93e29c55.18` | Automation rules and output restoration |
| `gur-93e29c55.19` | Home Assistant discovery and entity state |
| `gur-93e29c55.20` | Persistent energy counters and HA compatibility |
| `gur-93e29c55.21` | Shared mock/fake test harness and upstream contract fixture corpus |
| `gur-93e29c55.22` | Rust API, CLI, transport, security and model docs |
| `gur-93e29c55.23` | Packaging, CI and cross-platform release workflow |
| `gur-93e29c55.24` | Full-featured CLI (modes, setup, diagnostics, safe controls, scripting and completion) |
| `gur-93e29c55.25` | Optional live TUI with deterministic rendering tests and manual UX review |
| `gur-93e29c55.26` | Stable embeddable async library API, independent of CLI/runtime globals |
| `gur-93e29c55.27` | Home Assistant add-on/service integration using the library |
| `gur-93e29c55.28` | Versioned all-platform CLI and add-on release pipeline validation |
| `gur-93e29c55.29` | Review and commit the initial project baseline on `main` |
| `gur-93e29c55.30` | GitHub Actions build/test matrix across Linux, macOS and Windows |

### Dependency direction and validation

In GUR, a dependency is recorded as `blocker_id → blocked_id`. The dependency
tool stores the blocker in `parent_id` and the blocked task in `child_id`; this
was checked directly in the saved task records. The saved graph has 75 directed
edges across the 30 child tasks. A topological sort of the retrieved graph
completed, so there are no cycles or self-dependencies.

| Task | Blocked by |
| --- | --- |
| `.1` crate foundation | — |
| `.2` cloud auth | `.1`, `.21` |
| `.3` cloud data and TSL | `.2`, `.21` |
| `.4` cloud writes | `.3` |
| `.5` TTLV codec | `.21` |
| `.6` Wi-Fi TCP | `.5` |
| `.7` BLE | `.5` |
| `.8` MQTT/WebSocket | `.2`, `.3` |
| `.9` REST fallback/rate policy | `.3`, `.8` |
| `.10` telemetry normalization | `.3`, `.5`, `.8`, `.9` |
| `.11` transport selection | `.6`, `.7`, `.9`, `.10` |
| `.12` config/setup/discovery | `.2`, `.11` |
| `.13` baseline CLI | `.4`, `.12` |
| `.14` monitor loop | `.10`, `.11`, `.12` |
| `.15` diagnostics | `.11`, `.12` |
| `.16` generic controls | `.4`, `.11` |
| `.17` alerts | `.12`, `.14` |
| `.18` automation/restoration | `.14`, `.16` |
| `.19` Home Assistant discovery | `.8`, `.14` |
| `.20` energy counters | `.19` |
| `.21` shared test harness | `.1` |
| `.22` docs | `.13`–`.20`, `.24`–`.27` |
| `.23` packaging/release closeout | `.22`, `.24`–`.28`, `.30` |
| `.24` full CLI | `.13`–`.16`, `.26` |
| `.25` TUI | `.14`, `.24`, `.26` |
| `.26` embedding library | `.1`, `.11`, `.14`, `.19` |
| `.27` Home Assistant add-on | `.19`, `.20`, `.26` |
| `.28` versioned release validation | `.30` |
| `.29` initial source commit | — |
| `.30` GitHub Actions matrix validation | `.29` |

This orders protocol/auth and test support before transports, then shared data
and orchestration before user-facing interfaces. Documentation and release work
wait for the CLI, TUI, library and add-on surfaces they describe/package. The
`.30 → .28 → .23` chain places native CI validation before release-pipeline
validation and final packaging closeout; `.29 → .30` ensures CI runs against a
committed baseline. `.23` also directly waits for `.30`, making its native
validation requirement explicit. The optional TUI remains low priority and
does not block the library API or transport work.

### Gate coverage audit

Every child task has at least one linked gate, and every task description
includes upstream source/test references. The stored records contain 67 child
gates plus one parent acceptance gate; 64 child gates are passed, two have
failed, and one is pending. Tasks `.1`–`.22`, `.24`–`.27`, `.29`, and `.30` are
closed with their linked gates passed. `.23` has four gates passed and one
failed; `.28` has one failed release gate and one pending cleanup gate. Both
remain in progress pending the hosted retry. The parent acceptance task remains
open.

| Task | Linked gate IDs | Gate intent |
| --- | --- | --- |
| `.1` | `gate-1c0fb1aa` | Build/API feature matrix |
| `.2` | `gate-03dca263`, `gate-17f82f03` | Auth vectors/fallback; credential security |
| `.3` | `gate-ec96dcf8` | Cloud model/TSL contracts |
| `.4` | `gate-dfe63ab9`, `gate-0aee887b` | Write request contracts; explicit write scope |
| `.5` | `gate-e79fec74` | TTLV golden frames and bounds |
| `.6` | `gate-02d3c2cc`, `gate-231a46ee` | Fake TCP protocol; crypto/write review |
| `.7` | `gate-de95f8a8`, `gate-86c8a4d1` | Fake GATT behavior; BLE security/write review |
| `.8` | `gate-dcbd6d50`, `gate-40317fee` | Simulated WSS auth/session and upstream MQTT event/payload contracts |
| `.9` | `gate-92e060cc`, `gate-baa64ce5`, `gate-3561813f` | REST fallback/rate policy; binding/online routes; token renewal |
| `.10` | `gate-cb9efb9a` | Cross-transport telemetry contract |
| `.11` | `gate-0c89594d` | Transport selection/fallback state machine |
| `.12` | `gate-ae10b0a9`, `gate-f2be2bcf` | Config/onboarding security; cloud auth-key/rotation boundary |
| `.13` | `gate-2b22be35`, `gate-26ec52be` | Baseline CLI contracts; credential and write-scope review |
| `.14` | `gate-d788a3f2`, `gate-25410e9e` | Poll loop/cancellation/reconnect; status rendering and data-quality contracts |
| `.15` | `gate-2942eda2` | Diagnostic usefulness and redaction |
| `.16` | `gate-64155ec3`, `gate-f13ed26f` | Control intent/read-back/restore safety; routing, TSL and probe restoration contracts |
| `.17` | `gate-ce3b45f1`, `gate-f0476539`, `gate-08f28c72` | Legacy alert smoke; notification secret safety; corrected full request/cooldown/recovery contracts and docs |
| `.18` | `gate-5af94666`, `gate-53c9aea1`, `gate-9c09fc6e`, `gate-105dd624` | Legacy safety gate; corrected rule/restore contracts; docs build; explicit-write and cancellation review |
| `.19` | `gate-fa06c289`, `gate-454ea416`, `gate-763576af` | HA discovery/state contracts; MQTT identity/publication security; upstream golden fixture suite |
| `.20` | `gate-07c24495`, `gate-3f374c1a`, `gate-f8fd6f15` | Persistent energy behavior; corrected fake-clock/integration contracts; state-file security review |
| `.21` | `gate-872297e1` | Offline fakes, fixtures and secret-safe tests |
| `.22` | `gate-4ed8fb61`, `gate-c00fb10d`, `gate-4fea26e1` | Documentation/source review; feature-enabled examples; README doctests |
| `.23` | `gate-e740d2b0` (failed, revalidation needed), `gate-5d39d80f`, `gate-1371312d`, `gate-b8cfcbf0`, `gate-54bc169a` | Native CI/release validation; Cargo package; CLI archive; workflow review; MSRV |
| `.24` | `gate-4dddf019`, `gate-b186061f`, `gate-57b5f7e4` | Legacy CLI unit-filter smoke; corrected executable CLI contracts; operator UX review (all passed) |
| `.25` | `gate-48e6679e`, `gate-78abe8a8`, `gate-5c6627df`, `gate-10c6f961` | Legacy filter (superseded); keyboard/accessibility review; feature-enabled rendering/CLI contracts; fake pause/resume/poll-now monitor stream |
| `.26` | `gate-dc404403`, `gate-d6f8ee9b`, `gate-e2d188c9` | Embedded API/docs; injected-client/stream/no-default contracts; credential/endpoint/lifecycle security |
| `.27` | `gate-a97868f2`, `gate-37692480`, `gate-3c03878d`, `gate-ad496647` | Legacy smoke; fake broker reconnect/lifecycle; Supervisor schema and isolated build; package security (all passed) |
| `.28` | `gate-b92eaf54` (failed, revalidation needed), `gate-28192a0d` (pending) | Temporary versioned release artifacts; release removal and 404 verification |
| `.29` | `gate-a7158bd8` | Initial commit includes complete source and leaves a clean worktree |
| `.30` | `gate-7db88c4b` (passed) | GitHub Actions quality/build/test matrix |
| Parent | `gate-5cf7acaa` | Full parity acceptance and child-gate closeout |

The quality gates use fake HTTP/TCP/GATT/MQTT peers, fixed clocks and fixtures
for normal CI. Hardware checks remain opt-in, and control tasks require explicit
write intent. The CLI has both automated command coverage and an operator
review; the TUI has deterministic tests and a separate keyboard/accessibility
review. The add-on has both lifecycle tests and a secret/permission review.

### Task completeness notes

- The baseline CLI task covers the API-client command surface. A separate
  higher-priority full CLI task covers monitor modes, setup, diagnostics,
  controls/probing, scripting, completions and UX.
- The optional TUI is explicitly scoped as a separate lower-priority task, so
  it can be deferred without blocking library or transport delivery.
- The embeddable library is a standalone deliverable with injected clients,
  cancellation and streams. The add-on is a separate consumer of that API, so
  future integrations do not depend on the CLI or hidden process state.
- The monitor project has a layered current test suite described by
  `tests/README.md`; an older contributing guide still says there is no suite.
  The work breakdown points to the current unit, contract, fixture and opt-in
  hardware tests and separately preserves the API package's auth/model/client
  regression cases.

## Connection flow audit — 2026-11-28

The local checkout `/home/jsightler/project/homeassistant/pecron/pecron-monitor`
was used as the primary parity reference for setup and live connection paths.
The audit compared its `cloud_api.py`, `setup_wizard.py`, `lan_scan.py`,
`monitor_polling.py`, `monitor_cloud.py`, and `ble_transport.py` against Rust
cloud requests, setup, local transports, coordinator, and CLI/TUI wiring.

### Cloud login and local auth keys

- North America domain retry already matches: Python retries with the fallback
  `userDomain` only for codes 5015, 5031, and 5420; Rust uses the same
  boundaries. The supplied account listed its bound device, so login-domain
  selection was not the cause of the reported 404.
- Both clients POST `pk` and `dk` to the exact mixed-case route
  `/v2/binding/enduserapi/getAuthKey`. Python `get_auth_key()` then tries
  `/regenerateAuthKey` when the read route returns an API failure or raises an
  HTTP/network exception. Rust correctly formed the first request, but its
  HTTP 404 became `PecronError::Http`; setup also disabled the fallback. This
  directly explains the failure.
- Rust now preserves a cached device-local key, offers the upstream fallback
  only after explicit consent, prompts before rotation in interactive CLI/TUI
  setup, and exposes `setup --regenerate-auth-key` for unattended use. Tests
  assert the exact route casing, HTTP 404→regeneration sequence, opt-in
  boundary, and cached-key retention without a key request.
- Library `prepare_config_device` remains conservative. CLI setup fetches TSL
  separately and fetches a local key only when none is cached. A setup rerun
  must not silently rotate a key cached by another local client.

### Wi-Fi and BLE setup wiring

- Upstream setup obtains auth keys before LAN discovery. It scans TCP/6607
  candidates, identifies devices by completing the local authenticated
  handshake, and asks for a manual IP for unmatched devices. It scans BLE
  advertisements separately and matches the device-key suffix against
  `QUEC_BLE` names/addresses.
- Rust already had bounded subnet scanning, injectable scanner/authenticator
  interfaces, passive handshake verification, and BLE suffix matching, but
  setup did not call any of them. It also did not save global `--mode`, so
  `setup --mode wifi` did not configure Wi-Fi as the selected runtime mode.
- Setup now saves the selected transport mode, uses best-effort host IPv4
  `/24` detection (or asks for a bounded manual `/24`–`/32` subnet),
  authenticates TCP/6607 matches before saving LAN addresses, and offers manual
  IP assignment for unmatched Wi-Fi devices. Interactive CLI setup can scan
  BLE and save suffix matches; first-run TUI setup runs both allowed local
  discovery paths. `--auto` scans Wi-Fi by default; BLE-only mode enables
  dynamic matching even if setup did not observe an address.
- These discovery probes remain passive: they scan a bounded range, open
  TCP/6607 candidates, and complete authentication only. They do not read
  status or issue controls. Host subnet detection uses a UDP route lookup and
  sends no datagram to the route-selection address.

### Runtime parity gaps implemented

- Runtime Wi-Fi now discovers missing LAN addresses through the existing
  bounded TCP/6607 scanner and authenticated handshake, and recovers
  auto-discovered addresses after repeated failures. Explicit pinned addresses
  are preserved. A verified replacement is saved through `ConfigStore`; scans
  are throttled, cancellable, and fall through to other configured transports
  if they fail. The contract mirrors
  `monitor_polling.py::_setup_local_transports` and `_rediscover_device`.
- Cloud availability is rendered independently from telemetry source and
  quality. Account-list status, typed online-status REST, and MQTT online,
  offline, disconnect, and reconnect events update the availability view.
  Local Wi-Fi/BLE readings remain visible with their real source and quality
  when cloud services report the device offline. CLI, TUI, and diagnostics
  provide actionable, sanitized offline context, following
  `monitor_cloud.py`, `monitor.py`, and `monitor_polling.py::_request_status`.
- Reporting warm-up is an explicit, bounded cloud REST lifecycle. Eligible
  models receive `high_frequency_reporting=3` only when cloud MQTT is
  connected; cleanup sends `0` without read-back. Known no-op models, known
  offline devices, local/REST/MQTT-only modes, and zero-duration configuration
  receive no warm-up write. Deadline, monitor shutdown, cancellation, and MQTT
  disconnect trigger cleanup; cleanup failures are summarized without exposing
  vendor response details. The configured duration defaults to 60 seconds, is
  capped at one hour, and can be disabled with `0`. This follows
  `monitor_polling.py::_high_freq_effective`, `_enable_high_freq_reporting`,
  `_disable_high_freq_reporting`, `monitor_controls.py::send_control`, and
  `constants.py::MODEL_BEHAVIOR`.

### Upstream tests and Rust validation

- Auth-key fallback: `pecron-monitor/tests/unit/test_auth_key.py` covers the
  read-only form request, API and exception fallback, and both-endpoints-fail
  handling. Rust mock HTTP tests are `cloud_api::tests::auth_key_*` and
  `cli::setup_workflow_tests::setup_uses_explicit_regeneration_fallback_after_http_404`.
- Setup/local scan: `tests/unit/test_setup_security.py`,
  `tests/hardware/test_auto_discovery.py`,
  `tests/unit/test_ble_transport.py::TestBleScan`, `setup_wizard.py`, and
  `lan_scan.py` define selection, passive verification, and suffix-match
  contracts. Rust tests use synthetic keys/addresses/advertisements and fake
  scanner/authenticator interfaces; hardware scans remain opt-in.
- Runtime recovery and priority: `tests/unit/test_request_status.py` covers
  BLE→TCP→MQTT→REST fallback, local failures, five-failure rediscovery,
  pinned-IP behavior, and reconnection. `tests/unit/test_monitor_auth.py`
  covers offline fallback/cloud recovery; `tests/unit/test_monitor_mqtt.py`
  covers online/offline events and reconnect/subscription order.
- Status/warm-up: `tests/unit/test_status_output.py` covers unknown source,
  local-only suppression of cloud warm-up writes, online warm-up/cleanup, and
  exact status output. `monitor_polling.py::_high_freq_effective`,
  `_enable_high_freq_reporting`, and `_disable_high_freq_reporting` contain
  the model and transient-write behavior.
- Validation on this host: `cargo test --all-features` passed (249 library
  tests, 3 add-on binary tests, 61 integration tests, and 4 doctests). The
  warm-up lifecycle gate passed 12 focused tests and the cloud/Wi-Fi/BLE
  lifecycle gate passed its deterministic integration test. The runtime
  recovery gate passed six tests; offline-state and source-quality tests passed
  with their linked gate. `cargo check --all-features`,
  `cargo check --no-default-features`, `cargo check --no-default-features
  --features cli`, strict all-target Clippy (including the CLI-only feature
  matrix), rustfmt, `git diff --check`, and
  `cargo doc --all-features --no-deps` passed. Mock HTTP/TCP/GATT/MQTT peers
  and synthetic devices are used; no Pecron account, broker, LAN device, or BLE
  adapter was used. Live-device checks remain opt-in. Loopback-bound mock
  server tests were run with the required local permission after the sandbox
  initially denied the bind.

The initial implementation and remaining runtime parity items are tracked in
follow-up GUR epic `gur-b4398efb`. Its graph was re-read after creating the
edges; all arrows below point blocker → dependent, and a topological order
exists:

| Follow-up task | Blocked by | State / gates |
| --- | --- | --- |
| `.2` auth-key 404 fallback and cached-key preservation | old `.3`, `.12` | Closed; `gate-390611f9`, `gate-754a7fd1` passed |
| `.1` CLI/TUI Wi-Fi and BLE setup discovery | `.2`, old `.6`, `.7`, `.12`, `.25` | Closed; `gate-3f128ee2`, `gate-e43124ac` passed |
| `.5` runtime Wi-Fi discovery/recovery | `.1`, old `.11`, `.14` | Closed; `gate-7a15c4e5` passed |
| `.4` cloud-offline diagnostics with local telemetry | old `.8`, `.14`, `.15` | Closed; `gate-6783fe2c` passed |
| `.3` transient cloud reporting warm-up | `.4`, old `.8`, `.14`, `.16` | Closed; `gate-8a0a9ba9` passed |
| `.6` end-to-end cloud/Wi-Fi/BLE lifecycle contract | `.1`, `.3`, `.4`, `.5` | Closed; `gate-a67781fb` passed |
| Epic closeout | every subtask and gate | Closed; `gate-ee09213c` passed |

The final dependency audit found no cycles or incorrectly directed edges:
`.2 → .1 → .5 → .6` and `.4 → .3 → .6`, with `.1` and `.4` also directly
blocking `.6`. The closed original transport, monitor, diagnostics, CLI, and
TUI tasks remain prerequisites where they provide the underlying implementation
contract. All six follow-up children and their linked gates are closed/passed;
the epic acceptance gate passed after the all-feature suite and the epic is
closed. The earlier parity epic was already closed before this live-flow audit
uncovered the follow-up gaps.

## Sources

- [`unofficial-pecron-api` README](https://github.com/jsight/unofficial-pecron-api)
- [`unofficial-pecron-api` client](https://github.com/jsight/unofficial-pecron-api/blob/main/src/unofficial_pecron_api/client.py)
- [`unofficial-pecron-api` auth](https://github.com/jsight/unofficial-pecron-api/blob/main/src/unofficial_pecron_api/auth.py)
- [`unofficial-pecron-api` models and tests](https://github.com/jsight/unofficial-pecron-api/tree/main/tests)
- [`pecron-monitor` README](https://github.com/attractify-logan/pecron-monitor)
- [`pecron-monitor` protocol codec](https://github.com/attractify-logan/pecron-monitor/blob/main/protocol.py)
- [`pecron-monitor` local TCP transport](https://github.com/attractify-logan/pecron-monitor/blob/main/local_transport.py)
- [`pecron-monitor` BLE transport](https://github.com/attractify-logan/pecron-monitor/blob/main/ble_transport.py)
- [`pecron-monitor` cloud API and constants](https://github.com/attractify-logan/pecron-monitor/blob/main/cloud_api.py)
- [`pecron-monitor` test guide](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/README.md)
- [`pecron-monitor` unit tests](https://github.com/attractify-logan/pecron-monitor/tree/main/tests/unit)
- [`pecron-monitor` automation rules](https://github.com/attractify-logan/pecron-monitor/blob/main/monitor_rules.py)
- [`pecron-monitor` output restoration](https://github.com/attractify-logan/pecron-monitor/blob/main/monitor_restore.py)
- [`pecron-monitor` persistent output snapshots](https://github.com/attractify-logan/pecron-monitor/blob/main/output_state.py)
- [`pecron-monitor` voltage rule tests](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_rules_voltage.py)
- [`pecron-monitor` compound rule tests](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_rules_compound.py)
- [`pecron-monitor` named rule-state tests](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_rules_multivar.py)
- [`pecron-monitor` rule-engine state tests](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_rules_engine_state.py)
- [`pecron-monitor` rule boundary tests](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_rules_boundaries.py)
- [`pecron-monitor` restore snapshot and retry tests](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_restore_outputs.py)
- [`pecron-monitor` restore boundary tests](https://github.com/attractify-logan/pecron-monitor/blob/main/tests/unit/test_restore_boundaries.py)
- [`pecron-monitor` contract and hardware tests](https://github.com/attractify-logan/pecron-monitor/tree/main/tests)

## Full upstream behavior audit — 2026-11-28

The source-only audit plan is tracked in GUR epic `gur-1259c292`. Its source of truth for this phase is the local upstream checkout at `/home/jsightler/project/homeassistant/pecron/pecron-monitor`. I inventoried its production modules, model documentation, CLI/setup and deployment files, unit/contract/hardware tests, fixtures, and test guidance. I have not compared or edited the Rust implementation as part of this phase; each GUR audit task asks the later parity pass to map upstream scenarios to Rust source and tests and file follow-up tasks for any difference or missing critical coverage.

The epic has 30 children: 29 domain audits and a final reconciliation task (`gur-1259c292.25`). The domain scopes cover cloud authentication and device/TSL metadata, REST and auth-key behavior, setup, TTLV, encrypted TCP, BLE, LAN discovery, telemetry merging, Pecron-cloud MQTT, cloud/local recovery, polling and warm-up, controls and probes, CLI/status, alerts, persisted output state and restoration, rules, Home Assistant discovery/state/energy/MQTT, test-harness boundaries, and operator docs/package/deployment claims. The two MQTT paths remain separate: Pecron-cloud MQTT is task `.12`; the Home Assistant broker and commands are task `.30`. Hardware-only contracts stay opt-in.

The final inventory check also added explicit coverage for `CONTRIBUTING.md`, `llms.txt`, `uv.lock`, test package initializers, `tests/hardware/hardware-devices.example.json`, and `tests/hardware/validate_config.py` to tasks `.28` and `.29`. The upstream `tests/README.md` describes MQTT payload and TTLV capture fixture directories, but the checked-in fixture inventory contains only `tests/fixtures/ha_discovery/catalog.json`; its tests therefore use synthetic inputs or skip missing golden captures. Preserve that as an upstream coverage limitation, not as evidence of real-device capture coverage.

### GUR structure validation

- Every child has a pending source-to-Rust scenario review gate; the epic has a separate acceptance gate. GUR currently has duplicate, identical gate links on children `.2` through `.15` (two each). The available GUR tools do not expose unlink/delete, so both links remain pending; neither was marked passed. The other children have one gate each.
- The dependency graph has 96 unique edges across the 31 audit tasks. The direction is blocker → dependent: subsystem prerequisites feed their consumers, every domain audit blocks final reconciliation `.25`, and `.25` blocks the epic. The graph was read back from GUR and checked for edge orientation, missing child gates, duplicate edges, and cycles; no cycles or missing final-matrix blockers were found.
- No upstream tests or hardware tests were run for this planning pass. Later Rust parity tasks should use the upstream unit and contract tests as references and add deterministic local tests; live-device checks remain opt-in.

## Parallel Rust parity review findings — 2026-11-28

Three reviewers completed comparisons for the domain scopes: cloud/protocol/setup/transports (`.1–.9`, `.11`), runtime and controls (`.10`, `.12–.20`, `.22–.24`), and Home Assistant/state/test/package surfaces (`.21`, `.26–.30`). The final reconciliation task `.25` remains open; the domain tasks remain in progress with their review gates pending so the scenario matrices and eventual fixes can be reviewed before closure.

The reviewers filed 47 follow-up GUR records under the epic (`.31–.77`). These represent 46 distinct findings plus one duplicate token-refresh task: `.61` duplicates the broader canonical task `.34`. GUR has no delete/unlink operation, so `.61` remains open with a note instructing implementers to track the work through `.34`. Each follow-up has its own pending gate; none was marked passed or closed. The follow-ups cover telemetry/REST/TTLV normalization, account-device resolution and setup, MQTT polling/recovery/routing, BLE/TCP/LAN behavior, control probes, Home Assistant discovery/state/commands/availability, alert and restore behavior, runtime wiring for rules and outputs, and docs/hardware validation.

The review found no confirmed gaps in the audited cloud regional-login fallback, normal BLE session behavior, TCP encryption/cleanup, LAN device identity matching, or opt-in Home Assistant energy integration. The findings are tracked as implementation or documentation tasks rather than applied here. One documentation finding (`.51`) reconciles Rust release docs with the checked-in Windows release workflow; it is a project-doc consistency issue in the packaging audit.

The 96-edge DAG documented above remains the original audit-plan graph across the epic and its 30 audit children: domain audits block final reconciliation, which blocks the epic. The newly filed follow-up issues were not given artificial dependencies on `.25`, because its acceptance condition is that discrepancies are individually tracked, not that their fixes are already complete. The issue tasks are all children of the same epic and have no dependency edges, so they add no cycles. No Rust source/docs were changed and no tests were run during this review-only pass.

### Reviewer model and source-review gates

Every follow-up task `.31–.77` now has a separate pending review gate that requires an explicit comparison of original source/tests with Rust source/tests and records expected versus observed behavior, evidence, and a source-backed outcome. Task `.51` has an additional review gate because its finding is specifically a Rust docs/workflow consistency issue; that gate checks the original Python documentation boundary and avoids inferring Rust release targets from Python. Existing test/manual gates remain in place.

The review-gate instructions request `gpt-6.2-sol` for reviewers, independently of the fixer's model. GUR does not expose a model field, so this preference is documented in each review gate and must be applied when launching the reviewer; it does not constrain the fixer. Gate readback found all 47 follow-up tasks covered, all review gates pending, and no task without a source-review gate. The duplicate `.61` review checks its relationship to canonical `.34` rather than requesting duplicate implementation.

## Parity implementation continuation — 2026-11-29

- Closed `.31`, `.36`, `.69`, `.73`, `.74`, and `.78` after their source-review and implementation gates passed. The `.31` zero-placeholder merge contract, `.36` malformed account-row filtering, `.73` rejected-CONNACK fake-broker regression, `.74` local shutdown-alert suppression, and `.78` MQTT-only cache selection now have independent source/test evidence recorded in GUR. Hardware and live Pecron services were not used.
- `.69` now preserves the subtle upstream update order: status inference runs after explicit packet fields but before the later AC/DC-to-total fallback. The contract verifies the sequence `(Shut Down, 0 W) → (Shut Down, 20 W) → (Charging, 20 W)` across an overall packet and two component-only host packets. This matches the actual `ha_state.py::publish_state` order as well as the upstream isolated inference cases.
- `.78` uses a paused clock and the real in-memory MQTT cache, verifies fresh, stale, settings-only, and absent cache behavior, and proves MqttOnly never reads BLE/Wi-Fi/REST or applies the REST poll floor. The full selector suite passed 30 tests. `.36` covers missing/null/empty product and device keys in both list envelopes. `.74` exercises the shared CLI/TUI alert manager with all three configured destinations, cooldown preservation, component power fallbacks, and cloud/local counterexamples.
- `.79` is closed after the independent `gpt-6.2-sol` source review and implementation gate passed. The verified path preserves typed live TSL IDs through setup/cache reload, handles older typed cache and malformed blank/duplicate rows safely, installs per-device mappings in managed TCP/BLE, retains them through Wi-Fi replacement, and keeps embedding constructor behavior compatible. The unfiltered all-feature suite passed 346 tests in an isolated loopback-only namespace; the original five upstream TSL translation cases also passed. Status decoding remains read-only.
- `.45` is now source-reviewed and its test/review gates passed. Recovery notifications remain disabled by default, including when legacy YAML/JSON omits the field; the explicit option is exposed in Supervisor defaults/schema/translations and opt-in delivery remains tested. `.77` was expanded after finding that the add-on called `observe_at` directly, bypassing the shared snapshot alert filters; a correctly directed `.74 → .77` dependency and additional cross-runtime test/review gates now track the fix.
- `.77` now applies alert eligibility through shared `AlertManager::observe_snapshot`, and add-on `deliver_alerts` delegates to the same policy as CLI/TUI. Independent review confirmed upstream `SENSOR_FIELDS["voltage"]` reads only `host_packet_data_jdb.host_packet_voltage`; the flat `voltage` alias remains useful for Rust display/embedding but cannot make a managed upstream alert eligible. `.77.1` tests flat-only, conflicting, nested-positive and numeric-string voltage cases, while `.77.2` preserves the effective nested finite-negative source value through managed partial merges without changing positive-only normalized display/cache behavior. Missing/exact-zero voltage and negative SOC placeholders skip before alert/cooldown state changes; complete idle low-SOC samples with nested nonzero voltage remain eligible, and `.74` local shutdown-zero filtering remains shared. The upstream source is `monitor.py::_process_data` (early returns precede normal `_check_alerts` calls); `test_monitor_mqtt.py::test_bus_message_merges_then_processes_accumulated_device_state` covers merge/dispatch with `_process_data` mocked, and `test_voltage_filter.py` covers HA cache filtering, not alert ingestion. Full `alerts_contract` passed 17/17, add-on ingest passed 1/1, and the generic non-positive voltage cache test passed. The parent `.77` review gates failed on the two source issues; children `.77.1` and `.77.2` have their test gates passed and independent review pending before a fresh parent review.
- The docs epic `gur-a6ab774b` remains open pending the final audit `.5`. The mini-guide tasks `.1–.4` and `.6` are closed with their review gates passed. The final audit's automated gate passed; its independent review remains pending while the add-on health contract is corrected. The README now uses repository links that render in rustdoc; the link checker accepts an explicit Markdown root and `scripts/test-cli-package.sh` checks all relative links inside the extracted release archive. CLI, TUI, Home Assistant and library guides were corrected for actual setup prompts, Windows executable invocation, probing restoration limits, valid E3800 controls, host-runner probe context and monitor-versus-MQTT shutdown. The docs epic now has an explicit `.5 → epic` dependency and `gate-5112ba24` acceptance gate. The README/archive link checks, package contracts, `cargo doc --offline --locked --all-features --no-deps`, TUI/CLI help and the no-default embedding example passed; final independent docs review waits on `.81`.
- `.80` is closed after its deterministic tests and `gpt-6.2-sol` source review confirmed that diagnostics never trigger the automatic high-frequency-reporting write while ordinary monitoring preserves warm-up/cleanup. `.82` is closed after moving the CLI redaction subprocess off the Wi-Fi discovery path and proving, on a routed host with a socket/connect guard, that it makes no network calls. Six injected discovery tests and the full 346-test all-feature suite passed. `.81` is newly filed and remains open: the add-on health probe defaults to 300-second freshness even though Supervisor accepts up to 3600-second polling, so a healthy process can appear unhealthy between supported polls. Its tests distinguish the completed monitor heartbeat from unavailable stations and broker readiness.
- `.35` is closed after the managed fake-MQTT integration and repeated-event tests passed and three independent `gpt-6.2-sol` review rounds verified the upstream 4007/4026 behavior. The fix sets accurate poll context before MQTT starts; preserves one-time TUI guidance independently of repeated warnings and before the first snapshot; retains scrolling; directs Supervisor users to the actual `Poll interval` option and TUI users to remove an active refresh override; and checks a fresh runtime resets both per-session one-time flags. A final TUI regression also pins the unusual but valid 4007-second interval so quota guidance cannot be mistaken for system code 4007.
- `.39` is closed after 21 fake-GATT BLE tests passed and independent `gpt-6.2-sol` review compared the one-retry rule with the original parser/login path. Coverage includes malformed/short/invalid-UTF-8 challenges, exact request counts, valid recovery, failed GATT writes and cleanup. No physical adapter was used.
- `.68` has its implementation gate passed, but independent review found a source-ownership blocker: a local source kind does not prove that a merged `battery_percentage` came from the local packet, and a packet containing `host_packet_data_jdb` treats top-level battery percentage as host-shaped under upstream semantics. Review is holding the source gate while the local host, local power-only plus cached MQTT SOC, and local overall-packet paths are distinguished and tested through the actual selector merge.
- `.81` implementation is complete and independent review is running. Health snapshots persist the validated poll cadence (legacy files decode to 70 seconds); default freshness is `max(300 seconds, cadence + 60 seconds)`, with the positive override preserved. Focused executable/module/add-on contract tests and the `ha-addon` feature check passed. The reference docs now describe the cadence-aware limit.
- Began `.41` locally: corrected the nested charging-pack TTLV IDs to upstream (`2 = status`, `6 = battery`), expanded the unit fixture to cover two packs and unknown nested fields, and added a higher-level telemetry contract proving status/battery reach `charging_packs`. Focused verification and independent source review are still required; no GUR gate is passed yet.
- `.38` has its implementation test gate passed (6 auth-key tests), including HTTP 200 with missing `data.authKey`, explicit-opt-in regeneration, and one-request no-opt-in behavior. Its independent `gpt-6.2-sol` source review is in progress; rotation remains strictly opt-in.
- `.38` is now closed: independent `gpt-6.2-sol` review passed after comparing the original `get_auth_key` endpoint loop and tests with Rust's opt-in malformed-envelope fallback. The reviewer exercised all four parameterized upstream auth-key tests plus two malformed-success/malformed-JSON reproductions and seven existing Rust auth-key tests; fresh compilation was briefly blocked by concurrent `.81` fixture editing, but both task gates passed.
- Full-goal dependency correction — 2026-11-29: the earlier planning snapshot said the `.31–.77` follow-up tasks did not block `.25`. The active goal is now full task completion, so I re-read GUR and added a blocker → dependent edge from each still-open follow-up `.31–.77` and `.81` to `.25`; `.78–.80` and `.82` already block `.25` and are now closed. The duplicate `.61` is sequenced after canonical `.34` and also blocks `.25`. The docs final audit `.5` blocks its own epic and is blocked by `.81` while the health claim it must verify is being corrected. This prevents final audit tasks from closing while relevant work remains. These new edges point into final reconciliation/epic nodes; no cycle is introduced by the existing subsystem DAG.
- Added a separate `.25` all-feature automated gate `gate-b1b6d4f6` (`cargo test --offline --locked --all-features`) in addition to its scenario/source review gate. The parity parent epic remains blocked by `.25`; it retains its distinct overall acceptance review.
- The parity epic and final reconciliation remain open. The 30 domain source audits `.1–.30` still require their scenario-review gate closures, and all remaining open follow-up tasks (including the runtime rules/output restoration/token/MQTT/HA/setup/BLE/controls/health/hardware items listed in GUR) must be completed with their linked gates. Before closing either parent epic, read back the full task and gate graph, verify blocker-to-dependent direction and acyclicity, and record an explicit disposition for every discrepancy. Hardware/live-device checks stay opt-in.

## Continued parity implementation — 2026-11-29 (supersedes stale statuses above)

- `.41` charging-pack TTLV, `.68` SOC provenance, `.72` continuous poll advisory, and `.81` add-on health cadence are closed with their test and independent source-review gates passed. The SOC change preserves ordered fresh deltas and pack attach/detach provenance in managed polling. Its separate multi-consumer/overflow limitation remains tracked in `.85`.
- `.84` and `.86` are closed after upstream review with `gpt-6.2-sol`. One-shot status at a generally valid cadence below the continuous cloud floor now reaches one bounded collection; monitor/watch/dashboard cadence is validated before credential and cloud work. TUI setup can open with an old numeric cadence, edit and persist an explicit value, and does not copy a transient refresh override. A focused all-feature run passed 11 tests. The reviewer also verified successful synthetic one-shot output and a PTY matrix covering warning boundaries and byte-preserving setup cancellation.
- The independent cadence review initially found that config-loader-only tests missed later `TransportPolicy` and `MonitorPolicy` floor checks and that TUI preflight could occur before setup or after authentication. Those gaps were fixed by a single continuous preflight at managed monitor startup and an internal policy-only minimum for one-shot construction; library continuous policy validation remains unchanged.
- `.44` is closed after the final re-review below: CLI and HA pack parsing share bounded Python-compatible `int(float(value))` conversion, including decimal strings with digit separators and Unicode decimal digits; malformed/non-finite and unrepresentable positive values remain rejected.
- `.63` was broadened to cover the same unsupported status-to-battery fallback in CLI pack summaries after an independent `gpt-6.2-sol` source review found it in `monitor.rs::parse_charging_packs` as well as HA state. The CLI formatter now uses only `charging_pack_battery`; zero/missing values render `?%`, and an unknown status remains separate. New CLI and HA contract cases and a separate CLI test/review gate were added; `.63` is in progress.
- `.75` (managed CLI/add-on rules) and `.85` (multi-reader MQTT provenance/overflow) are in implementation, each with a separate fixer. Their source-review gates remain reserved for independent `gpt-6.2-sol` reviewers. `.83` saturated HA MQTT reconnect replay remains open.
- The earlier snapshot above contains historical statements that `.68`, `.81`, and `.41` gates were pending, plus a pre-full-completion dependency note. Those statements are superseded by the current GUR state. Continue to block `.25` on every unresolved implementation and audit child, and rerun the all-feature suite after the active code edits before passing its gate.

## Continued parity implementation — 2026-11-30

- `.85` now uses per-consumer MQTT cache cursors in managed CLI/add-on sources and exposes a non-consuming raw-cache read as latest-state plus latest-delta. `MqttStatusRead` carries sequence identity and aligned per-event accumulated state; the coordinator uses sequence identity instead of timestamp/payload dedupe for MQTT and preserves a typed `mqtt_resync` through `CoordinatedStatus` and `DeviceStatus`.
- On MQTT queue resync, the HA bridge clears SOC, host SOC, pack fields, and expansion presence whose updates may have been skipped. It will not repopulate those fields from an accumulated snapshot when fresh packet provenance is absent, including after a `DeviceStatus` serde round trip. Fresh local observations in the same mixed-source cycle can still restore verified fields. The split-SOC monitor contract now uses `MqttStatusSubscription`.
- `.85` test gates passed: 7 focused multi-consumer/cache tests, the monitor split-SOC replay contract, a focused HA overflow/serde/local-recovery contract, and the paused-time two-device one-shot retry regression. Its independent `gpt-6.2-sol` re-review passed after it found and the implementation fixed serialized provenance and cross-device retry loss. All `.85` gates passed and the task is closed.
- The `.85` re-review then found that `Monitor::status_once` and the CLI one-shot collector replaced all devices' snapshots on every retry. If device B needed another poll after device A had already consumed an MQTT overflow, A's resync marker and packet history disappeared before serialization/HA publication. `Monitor::preserve_retry_provenance` now accumulates per-device observations across retries, carries resync counts forward, and discards earlier MQTT observations when a newer gap invalidates them while retaining independent local/REST packets. The CLI rule collector uses the same helper while continuing to evaluate each intermediate snapshot once. New paused-clock, two-device `status_once_keeps_mqtt_resync_across_another_devices_retry` round-trips the resulting `DeviceStatus` through serde and proves HA does not restore prior 60% SOC or an attached pack after an overflow-hidden detach. The focused `.85` and HA state contracts, all-feature test compilation, no-default-feature check, rustfmt, and diff checks passed; final independent review remains pending.
- `.87` session-to-cache broadcast ingress lag is now explicitly blocked by `.85`; `.85` still blocks final reconciliation `.25`. The distinct `.87` task retains its own fake-broadcast test and review gates.
- `.88` tracks inherited-pipe deadline overruns in rule command execution; `.89` tracks bounded MQTT control waits and discarding expired queued publishes. Both have test/review gates and each blocks `.25`; both now block closure of `.75` because managed rule runtime executes those actions.
- `.89` source review found a cloud-command wait can stall init/action processing when disconnected; it also requires that timed-out commands not be sent later after reconnect. `.88` independently measured a 100 ms process timeout taking 1.52 s when a harmless child inherited the pipes.
- `.44` covers both CLI and HA charging-pack decimal strings: upstream `monitor_status.py` and `ha_state.py` each use `int(float(...))`. CLI parser tests and the HA state integration test pass; malformed-but-present HA battery input preserves the prior cached pack battery, while a missing field follows upstream's zero default. The HA contract suite now passes 16/16. Final independent review and exact gate results are recorded in the 2026-12-02 follow-up below.
- `.76` now constructs `switch/auto_dim` unconditionally as the upstream catalog does. Synthetic minimal/all-capability TSL omit `auto_light_flag_as`; the discovery contract matches the upstream golden fixture, verifies the command topic remains registered, and verifies `parse_command` rejects that unsupported write before routing. The all-feature discovery/state/SOC contract run passed both discovery cases; test gate `gate-d2659302` passed and the independent gpt-6.2-sol source review remains pending.
- `.75` has partial managed runtime wiring for CLI/add-on, fresh-observation rule evaluation, an init-only startup path for watch/TUI, a diagnostics side-effect guard, and MQTT cursor subscriptions. It is not ready to close: the independent review found lifecycle and configuration gaps, and the fixer hit its usage limit before completing Supervisor rule configuration, tests, docs, and a final review. `.75` is blocked by `.85`, `.88`, and `.89`; those dependency edges point blocker → dependent. Do not mark its gates passed until those criteria and end-to-end tests are complete.
- Current focused checks: `cargo check --offline --locked --all-features --tests` passed before the last `.85` review refinements; the exact paused-time duplicate-event test, 7-test MQTT filter, HA resync test, and split-SOC replay test passed after the refinements. Re-run all of them, plus the complete all-feature suite, before final reconciliation.
- `.88` now starts one deadline before scheduling the blocking worker and carries it through process spawn, child exit, JSON stdin writing, and capped stdout/stderr collection. Unix children run in an isolated process group so timeout cleanup kills descendants that inherited pipes; Windows uses bounded `taskkill /T` cleanup with direct-child termination as fallback. Reader/writer completion is received over a channel rather than joined before the deadline, and cleanup waits only a bounded grace period. The shell-free argv path and capped output remain intact. Added Unix contracts for an immediately exiting shell with a pipe-holding descendant and for a later configured rule running after the timed-out command. The focused regressions and complete `rules_contract` suite passed (18 tests), as did rustfmt and `git diff --check`. Added exact GUR test gate `gate-64eab24e`; independent `gpt-6.2-sol` source review is still required. A concurrent all-feature test compilation is currently blocked by unrelated `.89` test edits in `src/cloud/mqtt.rs` (`handle` borrowed into `tokio::spawn`); the issue was reported to the parent agent.
- `.89` now puts one deadline on queue admission and the MQTT publish call, tags every queued request with that deadline, and uses an atomic pending/publishing/cancelled boundary plus a future-drop guard so cancellation before publish prevents a reconnect from replaying the command. Deadline construction rejects overflow; publish errors are reported generically without reflecting connector error text. A pre-publish expiry returns typed `MqttPublishNotSent`, which `CloudMqttControlBackend` maps to safe `BackendWrite::Unavailable`; a timeout or error after the publish boundary returns `MqttPublishIndeterminate`, which stops control routing to avoid a duplicate REST write. `CloudMqttConfig::set_command_timeout` configures the positive per-session bound (five seconds by default). The exact GUR gate command `cargo test --offline --locked --all-features mqtt_control_publish -- --test-threads=1` passes all 6 fake tests: expiry/no reconnect replay, caller cancellation/no replay, safe REST fallback, ambiguous publish/no REST fallback, connected QoS 1, and later-rule continuation. All-feature and no-default test checks, rustfmt, and diff checks passed. The remaining `.89` gate is the independent `gpt-6.2-sol` source review.
- `.87` now handles Tokio broadcast `Lagged(n)` in the managed cloud-MQTT cache observer as a distinct ingress discontinuity, separate from `.85`'s per-device 256-packet history overflow. Telemetry, ingress generations/baselines, and cloud availability share one state lock: the lag marker, per-device sequence baselines, and invalidated connection/online/system-error state commit atomically; subscriptions clone ingress and telemetry under one read guard; availability snapshots read marker, connectivity, and device state together. This prevents a read from pairing pre-gap ingress state with retained post-gap packets. `MqttIngressResync` counts dropped mixed events (telemetry, connection, online, system, or control events across devices), and each subscription/device observes it once, including quiet devices. The supported raw `MqttStatusCache` packet-aware read exposes the current generation, cumulative dropped-event total, and per-device baseline from one coherent snapshot; it filters its latest event when it predates the baseline and returns a marker for an uncached quiet device. `TransportCoordinator` deduplicates generations per device and subtracts each coordinator's prior cumulative total; the compatibility `read_status` latest-state method is unchanged. `mqtt_session_cache_ingress_lag_raw_coordinator_accumulates_multiple_gaps` compares a subscription with raw reads across two gaps (3+5), asserts both report 8, proves repeated raw generation reads are deduplicated by the coordinator, then proves a following 2-event gap reports delta 2. The raw-cache integration covers existing and newly created coordinators after a gap with no retained target-device event, no stale fresh provenance, HA invalidation, an uncached quiet device, and post-gap recovery. The 131-event synthetic burst drops 3 events from the 128-event broadcast channel while keeping per-device cache history below 256 packets. It proves dropped SOC 72 and pack detach remain in the upstream-style accumulated map but are not treated as fresh HA provenance, the dropped disconnect leaves connectivity unknown, a quiet device sees the gap, a later `Connected` restores connectivity, and new SOC/pack deltas recover. An additional blocked-reader interleaving test holds the shared state write guard while subscription and availability readers wait, commits the gap and the first retained packet, then verifies the subscriber receives the marker plus only the post-gap delta and availability receives one coherent invalidated snapshot. The independent reviewer found the subscription race, accumulated-map mismatch, raw-cache path, and raw multi-gap accounting gap; these are corrected and tested. `cargo test --offline --locked --features cloud-mqtt mqtt_session_cache_ingress_lag -- --nocapture`, all-feature and no-default test checks, rustfmt, and `git diff --check` pass. Fresh independent `gpt-6.2-sol` source review is pending; `.87` stays open and blocks `.25`.

### 2026-11-30 — follow-up review findings

- The independent `gpt-6.2-sol` review of `.89` failed after tracing the production `rumqttc` adapter. `RumqttConnection::publish` awaited bounded `AsyncClient::publish` while `CloudMqttSession::run` was the only EventLoop poller; if its 64-slot request channel filled, the publish request might never be admitted, yet the implementation reported it as indeterminate and prevented safe REST fallback. The adapter now uses `AsyncClient::try_publish`, whose synchronous queue-admission failure is carried as `MqttPublishNotSent`; the session preserves that typed result across the possible-send boundary, allowing `ControlRouter` to use REST only when admission definitely failed. Added a deterministic production-adapter test with a deliberately full one-slot rumqttc queue and a routed fallback regression. `cargo test --offline --locked --all-features mqtt_control_publish -- --test-threads=1` passed all 8 matching tests, including both new regressions. Feature-matrix checks were attempted but are temporarily blocked by concurrent `.88` edits in `src/rules.rs` (missing `ProcessTreeGuard`/`completion_is_before_deadline` during checks); the `.89` source files pass standalone rustfmt and `git diff --check`. Gate `gate-29dde1b8` remains failed pending fresh independent review; `.89` is not complete.
- A fresh `.89` review then found two races at the deadline boundary. The session now separates `PENDING → ADMITTING → ADMITTED/NOT_SENT` for synchronous bounded queue admission, while legacy async adapters use `PUBLISHING`. A caller deadline cancels only a still-pending command; if it meets synchronous admission in progress, it waits for the bounded result so a queue-full rejection is still reported definitely-unsent and can safely fall back to REST, while accepted admission becomes indeterminate after timeout. A second deadline check after the claim prevents a command from being admitted when it expired in the dequeue/check-to-claim gap. Added paused-time regressions for expiry during a barrier before claim (zero adapter admission attempts), deadline racing a queue-full result (REST fallback after the result resolves), and deadline racing successful queue admission (indeterminate, no REST fallback). Existing disconnected cancellation/no-replay, actual possible-send/no-fallback, QoS 1, and later-rule progress coverage remains. Focused GUR command `cargo test --offline --locked --all-features mqtt_control_publish -- --test-threads=1` passed all 11 matching tests; all-feature and no-default test compilation passed. Standalone rustfmt for the `.89` files and `git diff --check` passed. Workspace `cargo fmt --all -- --check` currently reports a concurrent formatting difference in `.87`'s `tests/soc_provenance_contract.rs`. The GUR test gate is refreshed; review gate `gate-29dde1b8` remains failed pending fresh independent `gpt-6.2-sol` review. Keep `.89` open until that review passes.
- The same review exposed a separate startup deadlock, filed as `gur-1259c292.90`: 22 devices produce 66 ordered `bus_`, `ack_`, and `onl_` subscription requests, exceeding the production adapter's 64-slot queue while subscription setup blocks the only EventLoop poller. `.90` depends on `.89` and blocks managed runtime completion `.75` and final parity reconciliation `.25`. Test gate `gate-c9594228` requires deterministic bounded-queue saturation, event-loop progress, reconnect resubscription, and shutdown; independent upstream review gate `gate-a2ada892` compares against `monitor_cloud.py::_on_connect` and `test_on_connect_subscribes_each_device_topic_in_device_and_suffix_order`. Both gates are pending.
- `.88` independent review rejected the earlier blocking-worker implementation: caller-side deadline enforcement was not proven under a saturated Tokio blocking pool, a deadline-boundary result could be accepted late, and descendants escaping a Unix process group could keep pipe readers alive; Windows tree cleanup after root exit was also unproven. The task is being reworked around async process/stdio handling with saturated-pool and escaped-descendant regressions. Earlier focused gate `gate-64eab24e` passed its narrower tests, but review gate `gate-a44d6871` failed and `.88` remains open until fresh complete review.
- `.87` independent review found a race in addition to the covered burst case: subscription reads could pair old packets with post-gap telemetry while omitting the newly published ingress marker, then expose the marker only after the authoritative post-gap values were already consumed. The availability marker/connectivity/online state could also be sampled under incoherent guards. Review gate `gate-fb8dc2bb` failed; the fixer is adding coherent snapshots and deterministic interleaving coverage before re-review.
- `.91` now tracks the add-on configuration prerequisite for `.75`: Supervisor options reject top-level `rules`, and `config.yaml` offers no rule input, so add-on operators cannot provide the `AppConfig.rules` that the managed runtime is intended to execute. The task requires an optional lossless JSON-text rule setting, AppConfig validation, private persistence, sanitized failures, and docs/tests compared against upstream `config.yaml`, `monitor_rules.py`, and startup/rule tests. Its test and independent review gates (`gate-9cb33b16`, `gate-ab012a6c`) are pending; dependency `.91 → .75` was added and read back successfully.
- Independent `gpt-6.2-sol` source review passed `.63` HA/CLI pack status-versus-battery provenance (`gate-9476a7ef`, `gate-2f7ff55e`). It confirms upstream and Rust derive battery only from `charging_pack_battery`, preserve unknown status independently, and render zero/missing battery as `?%` in the CLI. The review suggested distinguishing missing-after-positive HA state; `.44` now adds that regression alongside checked overflow cases.
- `.76` independent source review passed for unconditional auto-dim discovery with explicit sparse TSL (`ha_discovery.py::_publish_discovery`, upstream bridge/control routing, Rust `entity_specs`/`parse_command`). The discovery contract now pins the specific missing-property rejection and validates `ON`/`OFF` mapping when a writable property exists. Full-TSl fallback/control loading remains a separate behavior and is not claimed by `.76`.
- `.44` re-review found that the CLI parser checked float bounds but HA `value_as_i64` used Rust's saturating cast for finite overflow. HA now uses checked finite/range conversion for signed and unsigned values; its integration regression covers out-of-range status omission, out-of-range battery retention, and missing battery defaulting to zero after a positive prior value. The final separator/Unicode follow-up and fresh review are recorded below.

### 2026-11-30 — `.88` bounded process-executor rework after review failure

- Replaced `src/rules.rs::ProcessRuleCommandExecutor::execute`'s `spawn_blocking` call and thread-based `run_process` with Tokio async child I/O. Source evidence: `execute` creates and wraps the absolute deadline at `src/rules.rs:203-219`; `run_process` checks expiry and spawns the child at `:238-304`, then runs child wait, JSON stdin, and capped stdout/stderr under the same deadline at `:306-330`; `completion_is_before_deadline` enforces strict-before semantics at `:375-377`; capped async readers are at `:603-618`. Completed status and all I/O are accepted only when the completion timestamp is strictly before the deadline. Reader futures drain stdout/stderr while retaining at most `MAX_RULE_COMMAND_OUTPUT_BYTES` each; JSON stdin, argv boundaries, and nonzero status reporting stay on the existing path (`:220-234`, `:356-366`).
- On Unix, `configure_process_tree` puts the child in a new process group and `ProcessTreeGuard` sends SIGKILL to that group on timeout/cancellation. Dropping async pipe futures does not leave Rust reader threads waiting if a descendant escaped with `setsid`; the Linux `process_timeout_does_not_wait_for_setsid_descendant_inherited_pipes` regression validates return timing and explicitly kills its escaped synthetic child. On Windows, commands start suspended, are assigned to a Windows Job Object before the primary thread resumes, and timeout/cancellation calls `TerminateJobObject`, including when the root process exited before its descendant. Assignment/resume failures fail closed. Tokio 1.54.1's local `src/process/windows.rs` confirms Windows `ChildStdio` uses `Blocking<ArcFile>`; job termination closes inherited writer handles so outstanding reads can finish. The Windows FFI path was not cross-compiled on this host and still requires independent source review; no Windows validation is claimed.
- Exact local test evidence: `tests/rules_contract.rs:812-832` keeps the JSON stdin/argv/direct-timeout regression; `:834-854` tests a normal shell exit with descendant-held pipes; `:856-905` saturates the only Tokio blocking worker and proves no late marker is written; Linux-only `:907-940` tests a `setsid` descendant; `:942-996` covers later-rule continuation. `src/rules.rs:1715-1733` rejects exact-deadline and late completion while accepting one nanosecond before the deadline. The upstream comparison is `/home/jsightler/project/homeassistant/pecron/pecron-monitor/monitor_rules.py::_run_rule_command` and `tests/unit/test_rules_boundaries.py::test_run_command_timeout_propagates_without_retry_or_control_side_effects`; that upstream mock test checks failure isolation but does not exercise inherited descendants.
- Verification on 2026-11-30: `cargo test --offline --locked --all-features --test rules_contract` passed 20/20; `cargo test --offline --locked --all-features --lib process_deadline` passed 1/1; `cargo check --offline --locked --all-features --tests` passed; `cargo check --offline --locked --no-default-features --tests` passed; `rustfmt --check --edition 2024 src/rules.rs tests/rules_contract.rs` and `git diff --check -- src/rules.rs tests/rules_contract.rs design_docs/planning.md` passed. There was no external service or hardware use.
- This supersedes the earlier `.88` planning entry that described blocking workers and Windows `taskkill`. The first independent review gate `gate-a44d6871` remains failed and must be rerun by the separate `gpt-6.2-sol` reviewer; `.88` remains open and must not be closed by the fixer. The previously passed `gate-64eab24e` only covers the older two regression cases; add/run a gate for the blocking-pool, escaped-session, and deadline-boundary regressions before review. Upstream behavioral references remain `pecron-monitor/monitor_rules.py::_run_rule_command` and `pecron-monitor/tests/unit/test_rules_boundaries.py::test_run_command_timeout_propagates_without_retry_or_control_side_effects` (the upstream mock test does not exercise descendants).
- `.92` tracks the separate whole-TSL-unavailable fallback found during `.76` review: upstream selects `DEFAULT_CONTROLS` when both live TSL and cache are missing, while Rust leaves `SelectedDevice.tsl` empty, blocking known writable controls such as auto-dim despite the unconditional HA entity. The task preserves explicit sparse TSL precedence and requires typed default metadata, no-write validation tests, and upstream comparison. Gates `gate-ee02d7cf` and `gate-0b9a5f47` are pending; directed edges `.92 → .75` and `.92 → .25` were added.
- `.91` implementation started: add-on options now accept optional `rules_json` text, normalize it losslessly into `AppConfig.rules`, validate rule shape/fields with sanitized invalid-rule errors, and retain the existing private config persistence boundary. The add-on schema/translations and guide now document JSON telemetry/init rules. `tests/addon_contract.rs::addon_rules_json_is_validated_and_persisted_privately` covers omission, valid round-trip/private permissions, malformed input, unknown fields, invalid secret-bearing rule names, and redaction. Its first compile was blocked by a concurrent `.89` test edit referring to an unexported `MqttPublishAdmission`; after that fix, rerun the exact test gate and source review.

### 2026-11-30 — `.88` stdin flush follow-up after independent review

- Fresh `gpt-6.2-sol` review found a second completion edge in Windows stdin. Tokio 1.54.1 `src/process/windows.rs:200-202,230-245` aliases `ChildStdin` to `ChildStdio` and delegates `poll_write`/`poll_flush` to `Blocking<ArcFile>`. In `src/io/blocking.rs:152-198`, `poll_write` returns `Ready(Ok(n))` after submitting a blocking write job; `:200-236` shows `poll_flush` waits for the in-flight worker result before completing. Without an explicit flush, a root command that exits zero while a descendant holds only stdin open can let the join appear complete while the final worker write remains blocked, after which successful completion would disarm the Windows Job Object.
- `src/rules.rs::write_rule_command_input` now calls `write_all` and awaits `flush` (`:358-370`), and this future remains one of the children in `run_process`'s absolute-deadline `timeout_at` join (`:306-317`). The generic `AsyncWrite` helper allows deterministic testing without Windows runtime support. `src/rules.rs::process_deadline_tests::stdin_write_waits_for_async_flush_to_complete` (`:1772-1790`) uses an async writer that accepts bytes but leaves flush pending; the deadline cancels it only after flush has been polled.
- The first stdin-only shell fixture was rejected in fresh review: Dash implicitly changes fd 0 for background jobs, so `(exec ... ) <&0 &` did not prove the descendant retained the caller's pipe. Replaced it with `exec 3<&0; sleep 5 <&3 3<&- >/dev/null 2>&1 & ...`: the parent duplicates stdin to fd 3 before launching the background child, then the child explicitly copies fd 3 to stdin and closes fd 3. Verified the exact pattern using `/bin/sh`; `/proc/<child-pid>/fd/0` resolved to a pipe while fds 1 and 2 resolved to `/dev/null`. The revised contract is `tests/rules_contract.rs::process_timeout_bounds_stdin_write_when_descendant_inherits_only_stdin` (`:856-896`); it cleans up the synthetic child. The generic pending-flush unit test separately pins the Windows buffering contract deterministically.
- Re-ran after the Dash fixture correction on 2026-11-30: the stdin-only descendant contract passed 1/1; full `cargo test --offline --locked --all-features --test rules_contract` passed 21/21; `cargo check --offline --locked --all-features --tests` and `cargo check --offline --locked --no-default-features --tests` passed; standalone rustfmt and task-file diff checks passed. No Windows build or runtime validation is claimed. Exact GUR test gate `gate-d12538ac` records these checks; the earlier review gate remains failed until a fresh independent review.
- `.91` add-on rule configuration contract now passes: `cargo test --offline --locked --all-features --test addon_contract -- --test-threads=1` passed all six contracts, including lossless `RuleConfig` persistence/reload at Unix mode 0600, empty default, malformed/unknown/invalid secret-bearing input rejection, and redaction. `rustfmt --check` and scoped `git diff --check` passed; gate `gate-9cb33b16` is passed and independent source review `gate-ab012a6c` remains pending.
- The fresh `.87` review confirmed the shared-lock subscription/broadcast bridge and its new races tests, but found the existing public raw-cache `StatusSource` still bypasses ingress recovery. `MqttStatusCache::read_status_with_packets` can return a pre-gap delta as fresh to a new `TransportCoordinator`, or omit a resync marker needed by an existing HA consumer. Review gate `gate-fb8dc2bb` failed again; the fixer is extending the packet-aware raw read with an atomic baseline/generation snapshot while preserving plain `read_status` compatibility and per-coordinator deduplication.
- Fresh `.88` review confirmed the Linux and general async deadline tests but found a Tokio 1.54.1 Windows-specific gap: `Blocking<ArcFile>` child stdin can report `write_all` complete when a write is merely queued; without flushing inside the deadline, a descendant holding stdin can outlive a successful root exit and prevent Job cleanup. Review gate `gate-a44d6871` remains failed; the fixer is adding an awaited flush plus an inherited-stdin-only regression. Windows cross-build/runtime are still unverified here.
- A fresh `.89` re-review confirmed the saturated-queue `try_publish` change and all eight focused cases, but found two deadline races: the worker can be preempted between checking expiry and claiming PUBLISHING then admit after deadline; and a caller can time out in PUBLISHING before a synchronous queue-full result arrives, incorrectly suppressing safe REST fallback. Gate `gate-29dde1b8` remains failed. The fixer is adding an explicit admission-result state boundary and deterministic paused-clock/barrier tests for both races before re-review.

### 2026-11-30 — Fresh ingress and process-deadline review findings

- Independent `.87` review confirmed the raw-cache recovery changes and filtered tests, then found a second issue: `MqttIngressResync::skipped_events` promises the number dropped since the consumer last observed a gap. `MqttStatusCache::read_status_with_packets` currently reads only the latest `availability` gap count, and `TransportCoordinator` deduplicates only by generation. If two gaps of 3 and 5 happen between raw polls, raw reports generation 2 with 5 skipped while the managed subscription path reports 8. Keep `.87` open; resolve the contract consistently (or make an explicit, tested/documented latest-only raw contract only if API semantics permit it), then obtain a new independent review. The same reviewer found that rules consume accumulated telemetry across gaps; that separate, confirmed issue is tracked by `.93`, with gates `gate-b83c4f18` and `gate-e88e842a`, blocking `.75` and `.25`.
- `.89` fresh independent review still fails after the admission-state changes. First, a legacy adapter that returns `Unsupported` from `try_publish` is moved to `PUBLISHING` and its async `publish` future is passed to `timeout_at`; the capability probe or scheduling can cross the deadline first, and Tokio polls the wrapped future before an elapsed timer, permitting a first-poll enqueue strictly after expiry. Second, a success already in the result oneshot can be returned as accepted even if synchronous admission completed after the deadline; the same outcome is indeterminate if the caller's timeout is polled first. Publish outcome must be terminal and deadline-stamped at the session/admission side, independent of caller polling order. The current preclaim test is insufficient because it waits for the caller timeout/cancellation before unpausing the worker, so it does not prove the post-claim check. Add deterministic paused-time tests that keep the caller future unpolled, resume the session after expiry, and test both task polling orders for `Unsupported` and late acceptance. Upstream references remain `monitor_controls.py::send_control`, `monitor_cloud.py::run`, and `tests/unit/test_monitor_controls.py` / `test_monitor_run.py`; do not use REST after a possible MQTT send. Review gate `gate-29dde1b8` remains failed.
- `.88` fresh review confirmed Dash portability of the fd-3 stdin-only descendant fixture using a locally cached real Dash binary and the Linux deadline contracts. It found a public-API overflow: `ProcessRuleCommandExecutor::new` accepts `maximum_timeout = Duration::MAX`, and a request at that accepted maximum reaches `Instant::now() + timeout`, which panics because the monotonic instant cannot represent that duration. Managed YAML's 300-second bound does not protect library callers. Change deadline construction to checked arithmetic and return a typed invalid-input/executor error rather than panic; add a deterministic boundary test. The `.88` review gate remains failed until this is fixed and independently reviewed. Windows build/runtime validation remains unclaimed.

### 2026-11-30 — `.88` process-group identity and Windows resume deadline follow-up

- The fresh independent review also found that Unix `tokio::join!(child.wait(), pipe_io...)` could reap the direct process-group leader while an escaped `setsid` descendant still held a captured pipe. If the empty group ID were reused before timeout cleanup, the later negative-PGID signal could target an unrelated process group. `src/rules.rs::run_process` now drains and flushes stdin/stdout/stderr first, then awaits `child.wait()` inside the same absolute `timeout_at` deadline. During inherited-pipe timeout the leader stays unreaped, preserving its PID/PGID as an identity anchor until `terminate_process_tree` signals the group and reaps it.
- The Linux contract `tests/rules_contract.rs::process_timeout_does_not_wait_for_setsid_descendant_inherited_pipes` now records the direct shell PID and escaped descendant PID, observes the root in `/proc/<pid>/stat` as an unreaped zombie while the descendant owns the output pipes, and verifies bounded timeout plus descendant cleanup. This pins the process-group reuse invariant rather than only checking elapsed time.
- On Windows, process creation remains suspended through Job Object assignment. `WindowsJob::resume_suspended_process` now accepts the absolute deadline and checks it after thread discovery immediately before `ResumeThread`; if setup consumed the deadline it closes the thread handle, returns the expired outcome, terminates the job/child, waits boundedly, and reports a timeout without running user code. Resume/thread setup errors remain distinct command errors and still terminate the suspended process/job.
- Upstream behavior references remain `/home/jsightler/project/homeassistant/pecron/pecron-monitor/monitor_rules.py::_run_rule_command` and `tests/unit/test_rules_boundaries.py::test_run_command_timeout_propagates_without_retry_or_control_side_effects`; upstream's mock timeout test checks failure propagation but does not exercise process-group identity or inherited descendants.
- Verification on 2026-11-30: `cargo test --offline --locked --all-features --test rules_contract` passed 21/21, including the enhanced zombie-anchor test; `cargo test --offline --locked --all-features --lib process_deadline` passed 3/3; `cargo check --offline --locked --all-features --tests` and `cargo check --offline --locked --no-default-features --tests` passed; scoped rustfmt and diff checks passed. Windows cross-compilation/runtime remains unverified (`rustup` is unavailable on this host); the GUR independent review gate remains failed until a fresh reviewer confirms these changes.

### 2026-11-30 — `.88` checked deadline-range follow-up

- The executor accepts a public `maximum_timeout` and request duration independently of the managed YAML default. A library caller can set both to `Duration::MAX`, pass the existing `request.timeout <= maximum_timeout` validation, and panic when constructing `Instant::now() + request.timeout`. `src/rules.rs::ProcessRuleCommandExecutor::execute` now uses `Instant::checked_add` (`:203-223`) and returns typed `PecronError::InvalidInput` when the monotonic clock cannot represent the accepted duration; no command is spawned.
- `src/rules.rs::process_deadline_tests::maximum_timeout_overflow_returns_invalid_input_without_spawning` (`:1799-1817`) sets both executor maximum and request timeout to `Duration::MAX`, uses a deliberately nonexistent executable, and checks for the typed range error. The test proves public validation accepts the equal maximum up to deadline construction, then rejects the unrepresentable deadline without panic/spawn.
- Verification on 2026-11-30: the initial `.87`/`.53`/`.89` shared-tree compile blockers were resolved, and regression gate `gate-56c01f00` then passed. The exact max-timeout unit passed 1/1; `cargo test --offline --locked --all-features --lib process_deadline` passed 3/3; full all-feature `rules_contract` passed 21/21; all-feature and no-default `--tests` checks, rustfmt, and scoped diff checks passed. The independent review gate remains failed pending another fresh `gpt-6.2-sol` review. Windows cross-build/runtime remain unverified.
- `.53` implementation is underway after direct comparison with upstream `ha_state.py::publish_state`, `ha_discovery.py::_ensure_pack_discovery`, `tests/unit/test_ha_discovery_catalog.py::test_expansion_packs_are_omitted_until_each_slot_is_registered_once`, and `tests/unit/test_ha_audit.py::test_expansion_pack_state_derived_from_slots_when_device_omits_it`. Rust now omits the 20 per-pack discovery configs until a fresh attached slot is observed, tracks published slots for idempotence/replay, preserves original array positions for null/malformed entries, clears disconnected slot cache values, and derives add-battery state only when no explicit packet flag exists. Added a state contract for `[null, {status: 1}]`, attach/repeat/disconnect, and explicit false; discovery test will compare all four slot configs to the deferred fixture. Rustfmt and scoped diff check pass; task gates remain pending because concurrent MQTT changes currently block the cargo build.

### 2026-11-30 — `.88` one-shot process-group termination after review

- A fresh review found that `terminate_process_tree` previously sent `SIGKILL`, awaited `child.wait()`, then dropped an armed `ProcessTreeGuard`; its destructor could send a second `kill(-PGID, SIGKILL)` after the leader had been reaped. The same unsafe late signal was possible after a normal wait followed by deadline or I/O error handling. `src/rules.rs::terminate_process_tree` now sends the group/job termination once and disarms synchronously before the bounded wait. After the ordinary Unix `child.wait()` resolves, `run_process` disarms the guard before returning from that future, so later branches cannot signal a potentially reused PGID.
- Cancellation remains bounded and safe: there is no suspension point between the first group signal and disarming; cancellation during the cleanup wait cannot trigger a destructor re-signal, and `Child::start_kill` runs before that bounded wait. Cancellation before a wait resolves still drops an armed guard while the leader is unreaped, so its first group signal targets the original group.
- Added `src/rules.rs::process_deadline_tests::process_group_cleanup_disarms_guard_before_wait_finishes` (`:1822`) to assert the timeout cleanup leaves the guard disarmed. The Linux zombie-anchor regression in `tests/rules_contract.rs::process_timeout_does_not_wait_for_setsid_descendant_inherited_pipes` (`:951`) continues to prove the leader remains unreaped while an escaped descendant owns the pipes. Upstream references remain `monitor_rules.py::_run_rule_command` and `tests/unit/test_rules_boundaries.py::test_run_command_timeout_propagates_without_retry_or_control_side_effects`; upstream does not cover descendant process-group identity.
- Verification on 2026-11-30: all-feature `rules_contract` passed 21/21; all-feature `process_deadline` library tests passed 4/4; all-feature and no-default-feature `cargo check --tests`, scoped rustfmt, and diff checks passed. Windows cross-build/runtime remain unverified because `rustup` is unavailable here; the independent GUR review gate remains failed pending fresh review. No GUR gate or task status was changed.

### 2026-11-30 — `.89` handle-level MQTT completion poll-order regression

- Replaced the synthetic oneshot-only late-result check with a four-case matrix driven through `CloudMqttHandle::publish_device_packet_with_timeout` and the real `CloudMqttSession::run` command path. It covers admission stamped before or after the deadline and caller timeout polling before or after session result delivery.
- The early-admission cases pause after the real synchronous adapter admission and timestamp but before oneshot delivery. One leaves the handle future unpolled across expiry until the session has sent its result; the other polls the expired caller first, asserts it stays pending because send was possible, then releases the session result. Both resolve to success from the early session stamp.
- The late-admission cases pause after real adapter acceptance but before the session records its timestamp, advance the paused clock beyond the command deadline, then resume. Both caller/result polling orders resolve to `MqttPublishIndeterminate`; no hand-constructed `PublishCompletion` or standalone receiver is used by the ordering regression.
- Test-only gates in `src/cloud/mqtt.rs::CloudMqttSession` bracket the native sync-admission stamp and result send. The fake adapter increments an admission count; the regression checks one actual handle command admission in each matrix case. Existing legacy `Unsupported` tests still prove deadline rechecks before the first adapter poll and before every re-poll.
- Upstream parity references: `pecron-monitor/monitor_controls.py::send_control` submits QoS 1; `tests/unit/test_monitor_controls.py` covers MQTT error propagation; `monitor_cloud.py::run` and `tests/unit/test_monitor_run.py` cover init-rule startup order. Rust paths: `src/cloud/mqtt.rs::CloudMqttHandle::publish_device_packet_with_timeout`, `CloudMqttSession::run`, and `mqtt_control_publish_handle_completion_is_stable_in_both_poll_orders`.
- Verification on 2026-11-30: the new real-handle matrix passed; `cargo test --offline --locked --all-features mqtt_control_publish -- --test-threads=1` passed 17/17. All-feature and no-default test checks passed. Workspace formatting check was blocked by concurrent `.53` edits in `tests/ha_state_contract.rs`; scoped `rustfmt --edition 2024 src/cloud/mqtt.rs` passed. The independent review gate remains pending a fresh review of this final matrix.

### 2026-11-30 — final review and recovery follow-ups for `.53`, `.88`, and `.89`

- `.89` final verification supersedes the earlier note that its source review and workspace formatting were pending. The real-handle four-way early/late stamp × caller/session poll-order matrix passes with the full `mqtt_control_publish` filter (17/17), all-feature and no-default `cargo check --tests`, workspace format, and diff checks. A fresh independent `gpt-6.2-sol` source review passed `gate-29dde1b8`; the test gate `gate-ff712905` is also passed. The review confirmed upstream `monitor_controls.py::send_control`, QoS 1 submission, error propagation, and init-rule startup order. It additionally found that `RumqttConnection::disconnect` awaits bounded request-queue admission before polling the sole EventLoop; `.90` now explicitly tracks that shutdown/reconnect deadlock alongside subscription bootstrap saturation.
- `.88` final verification supersedes the prior pending-review note. The Unix process-group leader remains unreaped while inherited pipes are open; cleanup sends its one group signal and disarms `ProcessTreeGuard` before waiting, and normal child wait disarms it before late timeout or I/O-error paths. The new cleanup-guard regression and Linux zombie-anchor contract pass. `rules_contract` passed 21/21, `process_deadline` passed 4/4, both feature-matrix test checks, workspace formatting, and diff checks pass. A fresh independent `gpt-6.2-sol` review passed `gate-a44d6871`, and the full suite supersedes the narrow `command_executor` filter in `gate-557e7b39`. Windows FFI was source-reviewed for pre-ResumeThread expiry handling; cross-build and runtime validation remain unverified on this host.
- `.53` fresh review findings led to additional recovery state in `src/home_assistant.rs`. `remember_observed_packs` now saves all attached physical slots before initial auto-discovery, cleanup tombstones, deferred port configs, or pack configs can await the publisher. `DeviceRecord::discovery_pending` preserves normal base-discovery retry after failed first registration/cleanup; `published_deferred_packs` is cleared before reconnect cleanup and set only after successful config publication, so ordinary later telemetry retries incomplete slots. `publish_status` stores latest state and continues later operations while returning the first publisher error. The per-packet explicit `add_bat_status_hm`/derived slot result remains ordered like upstream.
- `.53` regressions now cover explicit OFF followed by an attached pack packet (ON), explicit ON followed by detach (OFF), two observed slots despite failure on the first pack config, recovery on a following power-only packet without repeating pack data, failure of a deferred port config in a mixed port+pack packet, and unknown-device cleanup failure followed by power-only discovery retry and reconnect replay. The discovery contract compares each slot against its own exact object in `tests/fixtures/ha_discovery/catalog.json::deferred_packs` rather than synthesizing slot variants. Upstream references: `ha_state.py::publish_state`, `ha_discovery.py::_ensure_pack_discovery`, `tests/unit/test_pack_slots.py`, `tests/unit/test_ha_state_output.py`, and `tests/unit/test_ha_discovery_catalog.py`. Current tests pass 3/3 discovery and 15/15 HA-state contracts; all-feature/no-default test checks, workspace format, and `git diff --check` pass. Independent review is being rerun against this latest `discovery_pending` patch; do not close `.53` until it passes.
- The final `.53` review then caught that a pending-discovery retry passed an empty TSL, which would replace a previously configured device's TSL-gated entities and writable command bindings. `publish_status` now clones the `DeviceRecord.tsl` and uses it for retries; genuinely unknown devices retain an empty TSL until supplied through discovery. Added `failed_reconnect_discovery_retry_preserves_saved_tsl_controls`: after a TSL-enabled AC switch config, a reconnect cleanup failure, and a power-only status, the retried retained switch config still has its command topic. The complete focused suites now pass 3/3 discovery and 16/16 HA state, and all-feature/no-default checks, workspace formatting and `git diff --check` pass. Fresh independent `.53` review must be rerun on this TSL-preserving retry change before the GUR review gate can pass.
- Final independent `gpt-6.2-sol` `.53` review PASS: all pack-slot ordering, failure recovery, reconnect replay, saved-TSL retry, malformed-index behavior, and exact per-slot upstream fixture comparisons were confirmed. Review reran and passed 3 discovery + 16 HA-state tests. This supersedes the preceding pending-review sentence; both `.53` GUR gates are ready to pass.
- The independent `.91` review confirmed that validated Supervisor rules reach the managed runtime, but failed the review gate on two review-quality gaps: the add-on reference still claimed automation was unwired, and the omission assertion actually supplied the manifest's empty-string default. The reference now describes init/telemetry evaluation and corrects rule-state storage to `/data/rule-state.json` (`PECRON_RULE_STATE_PATH` override); output restore remains unwired. The contract removes `rules_json` for a true omission case, tests whitespace-only default separately, and compares parsed rule values to the JSON fixture before private persistence. The fresh independent review caught and corrected an initial mistaken HOME-path description by tracing `AddonOptions::persist_private_config` and reload. Final `.91` review result is pending.
- `.91` follow-up supersedes the preceding pending note: `gate-9cb33b16` passed again with the stricter omission/whitespace/fixture-equality assertions, and a fresh independent `gpt-6.2-sol` review passed `gate-ab012a6c`. Reviewer verified all six add-on contracts and the private data-dir state-path test. GUR task `.91` is closed.
- `.67` REST boolean normalization now shares one case-insensitive string parser across REST `DeviceProperties` and telemetry summaries: upstream aliases and its `int(float(text))` fallback resolve as expected, unknown/non-finite text stays unresolved, and original values remain in raw properties. Native booleans/numbers retain native truthiness. A real synthetic `CloudClient` business-attributes response now proves `enabled` reaches telemetry as true while `future-state` remains raw and unresolved. The focused library contract passed 3/3 with `--all-features`; its HTTP fixture needed an escalated offline test run because the sandbox denied localhost binding. Full test gate and independent source review remain pending.
- `.67` full test filter now passes through the compiled workspace: `cargo test --offline --locked --all-features rest_boolean_aliases -- --test-threads=1` ran all three matching tests successfully. Its test gate `gate-4874b8fc` is passed. Independent `gpt-6.2-sol` source review gate `gate-8edede4c` remains pending.
- `.67` source evidence: upstream `pecron-monitor/cloud_api.py::get_device_properties_rest` branches on BOOL/BOOLEAN, strips and lowercases strings, recognizes the five ON and five OFF spellings, then tries `bool(int(float(s)))` and finally returns the original string. Upstream `tests/unit/test_ha_state_output.py::test_bool_sensor_reflects_state` checks known boolean state but does not enumerate all REST aliases, so the conversion source is the direct contract for new edge cases. Rust preserves `RawProperty.value`; model and telemetry tests now separately verify aliases, numeric fallback, unknown/non-finite text, native values, and raw-value retention. `src/cloud_api.rs::tests::cloud_rest_boolean_aliases_reach_shared_telemetry` adds an end-to-end synthetic business-attributes fixture. Independent review remains pending.
- `.90` independent review found two test/state-machine issues after the initial queue fix: the saturation fake accepted a publish even while its shared bounded queue was full, and selecting a command could cancel rumqttc's in-progress poll while a subscription frame was buffered. The latter is source-backed in rumqttc 0.25.1 `eventloop.rs`/`framed.rs`: request dequeue and Outgoing bookkeeping happen before awaited socket flush, so cancellation can lose a subscription. The fix retains the `&mut self` adapter API and pins the same event-poll future across bootstrap command arrivals; commands are returned as definitely-not-sent without accessing the adapter. The fake shares publish and subscription capacity, rejects publishes while full, then proves retry succeeds after drain. Adapter-only EventLoop progress remains internal, avoiding a new public event enum variant. The focused saturation filter now passes 3/3; independent review is pending.
- `.92` review identified a separate write-path issue that `.79` does not cover: upstream `monitor_controls.py::send_control` uses selected `ctrl['id']` for the TTLV packet and TCP/BLE/MQTT routes, while Rust command backends still use static/default ID maps plus `controls_json`; selected per-device TSL IDs do not reach write packets. A distinct GUR `.94` task now tracks custom live/cache IDs through TCP, BLE, and cloud MQTT with read-only safety, per-device isolation, and explicit override precedence. `.94` depends on `.92` (typed effective catalog) and blocks managed rule lifecycle `.75` and final reconciliation `.25`; it has separate packet contract and independent upstream review gates.

### 2026-11-30 — `.92` default writable TSL parity

- Upstream fallback definition: `/home/jsightler/project/homeassistant/pecron/pecron-monitor/constants.py:104-160` documents `DEFAULT_CONTROLS` as fallback metadata and assigns IDs, types, descriptions, and `RW` access for 15 controls. IDs are 40/38/27/43/45/44/46/50/42/51 and 91–95; the Rust catalog pins each code, numeric ID, type, and writable access in `src/controls.rs::default_control_tsl`.
- For the fallback ENUM control, `constants.py::ENUM_LABELS` (`:388-395`) defines the screen brightness values `0..4` as 5%, 20%, 50%, 80%, and 100%. Rust carries only those explicit values for `machine_screen_light_as`, so fallback metadata enables a valid typed write while continuing to reject values outside the upstream set.
- Upstream cloud resolution: `cloud_api.py::resolve_devices` (`:350-422`) applies `tsl or DEFAULT_CONTROLS` both after a normal device verification and after product-key correction. Offline config loading in `monitor_cloud.py::_build_devices_from_config` (`:144-160`) uses cached `tsl_cache` and falls back to `DEFAULT_CONTROLS` when no key exists. Setup's optional metadata behavior is in `setup_wizard.py` (`:210-225`): empty TSL reports “Using defaults”; a TSL exception is reported but does not abort setup.
- Upstream write safety and dispatch: `monitor_controls.py::send_control` (`:26-53`) looks up the selected code, defaults missing access to read-only, rejects access without `W` before packet IDs or writes, and chooses BOOL versus ENUM/INT/LONG TTLV packet builders by type. Its local/cloud route follows at `:54-110`. `tests/unit/test_monitor_controls.py` (`:79-105`) asserts case-insensitive read-only denial and zero packet/REST/MQTT writes; `:108-126` asserts fallback AC/DC IDs and exact MQTT packet topic. HA slug mapping lives in `monitor_controls.py::_ha_command` (`:309-335`); `tests/unit/test_ha_command_dispatch.py` (`:64-107`, `:135-220`) checks discovery-command parity, on/off routing, unknown-slug rejection, numeric conversion, and local-transport bypass for numeric controls. `ha_discovery.py` (`:373-410`) specifically keeps UPS discovery aligned with its TSL access mode.
- Rust resolution now uses `tsl_or_default_controls(live, cached)`: nonempty live TSL wins; otherwise a nonempty cached catalog wins. An absent cache or an explicitly empty raw cache is unavailable metadata and allows synthesized defaults; a nonempty raw cache whose rows all fail validation is preserved as `Some(empty)` and remains fail-closed. This keeps malformed explicit write metadata from granting controls while preserving the expected default fallback when no cache rows exist. Defaults are never merged into sparse live/cache metadata. CLI single-device control and monitor metadata, setup cache generation, and add-on device preparation all use this policy. The CLI's MQTT control session receives the same resolved TSL used to authorize the write; managed CLI/add-on rule catalogs and Home Assistant discovery/command parsing receive that per-device resolved catalog. Existing `ControlRouter::set` and HA `parse_command` writable/type/spec checks remain the final pre-transport gate.
- Synthetic Rust contracts added for the 15 fallback IDs/types/access values and their local datapoint-map consistency; live/cache/default precedence; sparse read-only cache precedence; router rejection before any backend call; CLI monitor and single-device fallback, including explicit empty-cache fallback; setup caching defaults on an empty live TSL and preservation of sparse/malformed caches when the TSL request fails; offline add-on rule authorization and explicit empty-cache fallback; and HA command parsing from fallback metadata. `tests/default_control_catalog_contract.rs::default_control_catalog_fallback` also pins the resolver rule that `Some(empty)` is fail-closed after a nonempty malformed cache has been parsed. The specific upstream comparison set is `test_monitor_controls.py::test_read_only_control_is_rejected_case_insensitively`, `::test_default_controls_build_bool_packets_with_incrementing_ids_and_exact_mqtt_wire`, `test_ha_command_dispatch.py::test_each_slug_dispatches_on`, `::test_unknown_slug_is_dropped_and_warns`, and `::test_every_discovery_command_topic_has_a_dispatch_entry`.
- Verification on 2026-11-30: `cargo test --offline --locked --all-features controls::tests:: -- --nocapture` passed 19/19; `cargo test --offline --locked --all-features cli::baseline:: -- --nocapture` passed 15/15; `cargo test --offline --locked --all-features setup_workflow_tests:: -- --nocapture` passed 9/9; `cargo test --offline --locked --all-features offline_addon_fallback_authorizes_upstream_default_rule_controls -- --nocapture` passed 1/1; `cargo test --offline --locked --all-features upstream_default_tsl -- --nocapture` passed 1/1; all-feature and no-default `cargo check --tests`, `cargo fmt --all -- --check`, and `git diff --check` passed. The setup workflow uses only a synthetic loopback HTTP server and passed when run with localhost permission. No GUR gate or task status was changed by this implementation.
- Final `.92` follow-up — 2026-11-30: independent `gpt-6.2-sol` review passed after correcting the contradictory add-on guide sentence. Reviewer verified all 15 IDs/types/RW flags, live/nonempty-cache/default precedence, raw-empty fallback versus malformed-only fail-closed persistence, CLI/add-on/HA wiring, fake no-write controls, and upstream tests. The reviewer reran the exact filter 3/3, six additional library tests, two add-on tests, and three HA discovery contracts. `gate-ee02d7cf` and `gate-0b9a5f47` passed; GUR task `.92` is closed. Custom write datapoint ID propagation remains isolated in `.94`.

### 2026-11-30 — `.93` managed-rule MQTT field provenance

- Upstream `pecron-monitor/monitor_cloud.py::_on_message` (`:196-239`) handles each delivered `bus_` event in order: it calls `_merge_device_data(device_key, kv)`, reads `latest_data[device_key]`, then synchronously calls `_process_data(..., source="CLOUD MQTT")`. The corresponding upstream behavioral contract is `tests/unit/test_monitor_mqtt.py::test_bus_message_merges_then_processes_accumulated_device_state` (`:194-213`), which checks both the merged state and exactly one immediate accumulated-state processing call. Upstream `monitor_rules.py::_eval_condition_clause` (`:214-242`) reads `battery_pct` for SOC threshold clauses and the current `kv` for voltage/power clauses; `_evaluate_rules` (`:250-296`) rejects invalid snapshots, ANDs configured trigger clauses, and dispatches only qualifying rules. Related rule references are `tests/unit/test_rules_compound.py::test_output_power_above_triggers`, `::test_output_power_above_from_ac_dc_component_fallback`, `test_rules_engine_state.py::test_rule_state_action_persists_and_new_monitor_loads_it`, and `test_rules_engine_state.py::test_init_rule_fires_once`. The upstream rule schema has no charging-pack trigger clause, so pack coverage here verifies that a stale pack array or `add_bat_status_hm` does not leak into managed rule command context while the array remains unavailable.
- Rust's coordinator carries per-device queue `mqtt_resync` and session-ingress `mqtt_ingress_resync.generation` on `DeviceStatus`, and `FreshTelemetryObservation` keeps the raw packet separate from its event-time accumulated MQTT telemetry. `ManagedRuleRuntime::observe_snapshot` previously consumed each accumulated packet as ordinary rule input without using the discontinuity marker. It now remembers field trust per device: a new ingress generation or per-device queue resync invalidates SOC, `charging_pack_data_jdb`, and `add_bat_status_hm` independently; a fresh observation restores only the fields it actually contains. After a gap, every MQTT rule input overlays the last specifically observed field value onto accumulated telemetry and omits still-untrusted fields. Reconnect/empty/repeated power-only packets therefore keep triggering power rules without treating stale accumulated SOC or pack state as current. A later SOC-only packet restores SOC without restoring packs, and a later pack array restores pack data without requiring another SOC packet.
- `AutomationEngine::evaluate` retains its upstream-compatible invalid-data guard for direct public callers. The managed runtime uses a private evaluator path that bypasses the no-SOC/no-voltage guard only when the current MQTT delta explicitly contains normalized power, including a genuine `0 W` reading; battery conditions still receive `-1` and cannot match. Cached `Some(0)` without a power field in the current delta does not qualify. This narrow case reconciles the upstream global sanity guard in `monitor_rules.py::_evaluate_rules` with the genuine-zero power behavior pinned by `tests/unit/test_rules_compound.py::test_output_power_below_fires_on_genuine_zero`.
- Synthetic transport contract: `tests/rules_mqtt_provenance_contract.rs::mqtt_ingress_gap_gates_only_stale_soc_and_pack_rule_inputs_until_each_recovers` uses `MqttStatusCache`, a capacity-128 fake broadcast stream, a managed MQTT-only monitor, and a recording rule executor. It verifies initial startup/normal accumulated processing, a dropped disconnect and SOC-low/pack-detach transition, a retained reconnect plus power-only events, one-shot quiet replay, serialized snapshot replay in a fresh runtime, exact SOC-only recovery, independent pack detach/attach recovery, and continued unrelated power rules. Host packet data is JSON-string encoded in the regression; rule input removes stale embedded SOC while preserving unrelated host fields. A separate rejected local TCP shutdown-zero frame regression proves that discarded observations do not re-arm stale SOC before a later accumulated MQTT rule evaluation. A second end-to-end contract forces broadcast overflow, then feeds a zero-power placeholder whose accumulated power remains 42 W; a below-50W rule sees 42 while stale SOC and pack fields remain absent. This complements existing `.87` cache-gap contracts in `tests/soc_provenance_contract.rs`.
- Verification on 2026-11-30: the focused all-feature `rules_mqtt_provenance_contract` suite passes 2/2, and `cargo test --offline --locked --all-features cloud_zero_power_placeholder -- --test-threads=1` passes the production MQTT decoder merge regression. `cargo fmt --all`, `git diff --check`, and the `.90` bounded-queue filter pass. Earlier `.93` rule-contract and feature-matrix checks predate these final follow-ups and need a fresh independent run before closure. Independent upstream review and GUR gate updates remain pending.

### 2026-11-30 — `.90` bounded MQTT subscription bootstrap

- Upstream `pecron-monitor/monitor_cloud.py::_on_connect` admits `bus_`, `ack_`, and `onl_` subscriptions for each device in device/suffix order at QoS 1. `tests/unit/test_monitor_mqtt.py::test_on_connect_subscribes_each_device_topic_in_device_and_suffix_order` pins exact order for two devices. Rust previously awaited all `AsyncClient::subscribe` calls inside the only task polling rumqttc's EventLoop. With its 64-request queue, 22 devices produce 66 requests and can stall startup before the session can drain the queue.
- Rust now uses synchronous `try_subscribe` admission for the production adapter, fills only the bounded client queue, then enters a dedicated saturated-bootstrap `tokio::select!` when the queue reports full. EventLoop outgoing/incoming activity is exposed as `MqttConnectionEvent::Progress` when it has no user-facing message, so the session retries admission after polling while preserving original topic order and QoS 1. The existing public `MqttConnection` `&mut self` API is unchanged. During bootstrap saturation, the session pins one `next_event` future across command arrivals; commands are completed as definitely-not-sent without touching the adapter, then polling resumes the same future. Shutdown drops the connection and pending poll future so it remains bounded. After all subscriptions are admitted, the session returns to its existing command/event loop; queue-full publish admission is definitely-not-sent and callers can retry. Legacy fake/custom adapters keep the async subscribe fallback.
- Regressions: `mqtt_subscription_queue_capacity_drains_all_topics_and_resubscribes_after_reconnect` uses 22 devices (66 topics) with an injected 3-slot queue and verifies exact ordered QoS 1 topics on initial connect and reconnect, telemetry during bootstrap, and queue depth never exceeds three. `mqtt_subscription_queue_capacity_keeps_commands_and_shutdown_live` holds the poll at saturation, proves an early command returns not-sent, resumes/drains, holds the full post-bootstrap request queue and proves another command returns not-sent, then retries successfully after capacity returns and verifies shutdown is prompt. The fake queue shares capacity between subscriptions and control publishes. `mqtt_subscription_queue_capacity_rumqtt_admission_and_disconnect_are_nonblocking` uses the real rumqttc adapter with a full bounded request queue and verifies `try_subscribe` reports full and `try_disconnect` returns promptly.
- Verification on 2026-11-30: `cargo fmt --all` and `cargo test --offline --locked --all-features mqtt_subscription_queue_capacity -- --test-threads=1` passed (3/3) after the cancellation-safety/shared-capacity follow-up. The independent upstream review gate and the task test gate remain pending; no GUR gate/task status was changed by this implementation.

### 2026-11-30 — Final parity gate follow-up: `.67`, `.90`, `.93`

- `.67` REST BOOL parity now preserves source-specific conversion through
  transport selection and mixed-source merges. Cloud REST empty strings are
  dropped before they can replace cached values, while a declared BOOL MQTT
  empty string remains an accepted update and Home Assistant renders it OFF.
  Metadata follows the accepted update decision (not raw-value equality), so a
  rejected identical numeric zero/null keeps the old REST marker; a same-text
  accepted MQTT or REST STRING update clears it. Typed REST conversion is
  applied after ordinary `from_kv` alias resolution, preserving nested AC/DC/
  UPS aliases. Regressions are in
  `telemetry::tests::rest_boolean_normalization_uses_data_type_and_tracks_empty_values`
  and `home_assistant::tests::rest_bool_state_normalization_covers_every_switch_and_keeps_source_semantics`.
  The public `SourceObservation` addition is an intentional pre-1.0 source
  change; `docs/library-api-reference.md` documents the struct-literal break
  and directs consumers to `now` / `from_telemetry` constructors.
- `.67` verification on 2026-11-30: the exact alias gate passed 3/3 with
  `cargo test --offline --locked --all-features rest_boolean_aliases --
  --test-threads=1`; the wider REST boolean filter passed 4/4, the HA state
  filter passed 1/1, SourceObservation metadata retention passed 1/1, and
  `cargo check --offline --locked --all-features --tests`, rustfmt, and diff
  checks passed. A fresh independent gpt-6.2-sol review passed after checking
  nested alias preservation, same-text source changes, rejected identical
  zero, and all seven focused cases. Both `.67` gates passed and the task is
  closed. The HTTP fixture required local loopback permission only.
- `.90` verification on 2026-11-30: the exact bounded-queue filter passed 4/4,
  including 22 devices/66 ordered QoS 1 subscriptions, reconnect, command
  saturation, nonblocking disconnect admission, and a quiet native broker that
  must receive MQTT DISCONNECT. Independent gpt-6.2-sol review passed against
  upstream `monitor_cloud.py::_on_connect` and its order/QoS test. Both gates
  passed and the task is closed. These results supersede the earlier `.90`
  pending-gate note above.
- `.93` verification on 2026-11-30: the focused runtime suite passed 3/3 and
  the numeric-zero SOC recovery regression passed 1/1; all-feature test
  compilation, formatting, and diff checks passed. Independent gpt-6.2-sol
  review passed after rechecking upstream MQTT event processing, stale
  accumulated SOC/pack masking, unrelated power-rule continuity, per-field
  recovery, snapshot replay, cancellation, and repeated queue gaps. Both gates
  passed and the task is closed. These results supersede the earlier `.93`
  pending-gate note above.

### 2026-11-30 — `.94` selected control IDs and `.97` malformed live TSL provenance

- Upstream `pecron-monitor/monitor_controls.py::send_control` selects each
  writable control's `ctrl["id"]` for local TCP, BLE and cloud MQTT packets;
  `tests/unit/test_monitor_controls.py::test_custom_control_without_type_defaults_to_bool_and_propagates_verify`,
  `::test_unknown_type_uses_bool_packet_but_skips_local_transports`,
  `::test_bool_ble_success_short_circuits_every_later_route_and_forwards_verify`,
  `::test_bool_ble_failure_reconnects_tcp_then_tcp_success_short_circuits_cloud`,
  `::test_default_controls_build_bool_packets_with_incrementing_ids_and_exact_mqtt_wire`,
  `::test_read_only_control_is_rejected_case_insensitively`, and
  `::test_missing_custom_control_is_rejected_without_using_defaults` pin
  selected IDs, routing, MQTT wire output, and write authorization. Local BOOL
  packet framing is fixed-width `struct.pack(">H", tag)` in
  `local_transport.py` and `ble_transport.py`; Pecron cloud MQTT's
  `protocol.py` writer uses minimal-width integer encoding.
- Rust now builds per-device write datapoint maps from the effective selected
  TSL plus explicit `controls_json` overrides. Duplicate codes/IDs and readonly
  ID collisions are excluded, lowercase `rw` access is parsed case-insensitively,
  sparse authoritative metadata does not silently restore static IDs, and a
  cloud MQTT control backend is bound to the exact product/device pair. TCP and
  BLE readback compares the numeric requested datapoint ID directly, avoiding
  false verification when a generated `field_<id>` name collides with a custom
  property code. TCP/BLE BOOL tags retain fixed two-byte framing while the
  cloud MQTT writer remains minimal width. The synthetic regressions include
  low ID 31, custom ID 731, multiple device maps, malformed/duplicate maps,
  wrong product binding, exact readback, and no-write readonly cases.
- For `.97`, upstream `pecron-monitor/cloud_api.py::get_product_tsl` catches
  broad parsing failures and can return an empty result; setup/runtime fallback
  through `constants.py::DEFAULT_CONTROLS` can then supply standard writable
  IDs. This behavior is documented rather than described as stronger upstream
  validation. Rust `CloudClient::get_product_tsl_catalog` returns
  `ProductTslCatalog` with completeness provenance: valid empty and unavailable
  lookup preserve the existing cache/default behavior, while malformed/partial
  live rows use only a valid nonempty cache and otherwise fail closed. Setup
  persists an authoritative empty catalog when needed and marks synthesized
  defaults so they cannot masquerade as valid cache after restart. The policy
  is applied to CLI setup/runtime, direct writes and warm-up, managed rules, and
  Home Assistant add-on setup/runtime. `docs/cli.md`,
  `docs/home-assistant-addon.md`, `docs/library-api-reference.md`, and
  `docs/parity-and-limitations.md` now explain the selection and safety rules,
  including the deliberate malformed-response deviation from upstream.
- `.94` tests: `controls::tests::control_writes_use_selected_tsl_datapoint_ids`,
  `controls::tests::mqtt_selected_ids_are_per_device_and_use_minimal_wire_tags`,
  TCP `wifi_low_selected_id_uses_fixed_tag_and_rejects_stale_builtin_readback`
  and `wifi_control_readback_requires_exact_id_when_code_matches_generated_field_name`,
  BLE `ble_low_selected_id_uses_fixed_tag_and_selected_readback_only` and
  `ble_readback_requires_exact_id_when_code_matches_generated_field_name`,
  plus `protocol::tests::cloud_bool_writer_keeps_minimal_tag_width_for_low_datapoint_ids`.
  `.97` tests: `cloud_api::tests::malformed_live_tsl_catalog_preserves_provenance_and_fails_closed`,
  CLI `malformed_live_tsl_setup_persists_authoritative_empty_cache`,
  `malformed_live_tsl_does_not_reuse_setup_synthesized_defaults`,
  `malformed_live_tsl_authoritative_empty_cache_stays_fail_closed_after_restart`,
  and add-on `addon_malformed_live_tsl_authoritative_empty_catalog_stays_closed_after_restart`.
- Verification on 2026-11-30: the focused `.94` resolver gate passed 1/1; the
  all-feature library suite passed 365/365, including packet bytes, exact
  readback and all malformed-TSL regressions; the `.97` filter passed 5/5
  across library and add-on targets. `cargo check --offline --locked
  --all-features --tests` and the no-default-feature test check both passed.
  The test helper for HA pack category now tests the deferred pack discovery
  definition directly rather than parsing the retained tombstone emitted before
  a pack slot is actually observed. Independent source review gates for `.94`
  and `.97` remain pending; these tasks must stay open until fresh review and
  any findings are resolved.
- Independent review follow-up on 2026-11-30 found three additional edge cases
  before either task can close: flat TTLV parsing let nested struct children
  satisfy or override a root-level control ID; simultaneously present nested
  and flat TSL arrays could disagree while the nested array was treated as
  complete; and setup could relabel an authoritative empty cache after a valid
  empty live response even though the runtime selector still returned no
  controls. The final review also corrected the `ProductTslCatalog` and test
  comments, and clarified the add-on reference's valid-empty exception.
- Fixes now use a scope-aware `protocol::find_top_level_field` for TCP and BLE
  readback, mark contradictory nested/flat TSL arrays incomplete, and make a
  fresh valid empty catalog follow upstream cache/default fallback consistently
  through setup and runtime. A valid empty live catalog can release a saved
  fail-closed empty cache; an unavailable request does not. Added a direct
  nested/flat conflict regression asserting no standard AC write mapping, a
  valid-empty-after-malformed-cache setup/restart regression, and transport
  tests where nested host ID 1 cannot verify a selected root control ID 1.
  This follow-up supersedes the earlier reviewer-pending implementation note;
  fresh final review and the full post-fix test run are still required.
- Second independent review on 2026-12-01 confirmed `.94` passes and found
  one more `.97` malformed-container case: a valid nested empty catalog must
  not mask an explicitly present but non-array flat `properties` value. The
  decoder now marks that response incomplete and a synthetic nested-empty plus
  flat-object readonly-AC fixture asserts that no defaults are selected. The
  `.97` gate remains open for a final fresh review and post-fix full-suite run.
- The malformed-container follow-up passed the exact `.97` filter again on
  2026-12-01: all five matching library tests and the add-on restart test
  passed (6 total). The added fixture specifically supplies valid nested
  `properties: []` alongside malformed flat object-valued `properties` and
  verifies the catalog remains incomplete and selects no default AC mapping.
- Final 2026-12-01 validation supersedes the pending-gate notes above. The
  all-feature library suite passed 369/369; the malformed-live-TSL filter
  passed 6/6 across library and add-on; the nested TCP/BLE readback filter
  passed 2/2 and the direct root-scope helper passed 1/1. All-feature and
  no-default `cargo check --tests`, `cargo fmt --all -- --check`, `git diff
  --check`, and the Markdown-link check passed. Fresh independent gpt-6.2-sol
  reviews passed `.94` and `.97` against the original source and referenced
  upstream tests. All gates passed; GUR `.97` and `.94` are closed, which also
  releases `.94`'s dependency for downstream tasks.
- GUR `.95` implementation completed on 2026-12-01. Managed Wi-Fi status and
  control share a per-device session coordinator in CLI rules and the add-on;
  each status cycle and each control write authenticates a fresh TCP session
  and closes it on completion, failure, or cancellation. Controls cannot dial
  a placeholder address before authenticated discovery supplies one. Recovery
  now scans before a stale-address retry after a prior poll exhausted its
  connect budget, starts scan cooldown only after acquiring session ownership,
  preserves real connection failures across a session-gate wait, and reports
  pre-dial deadline expiry as coordination timeout. Synthetic regressions
  cover threshold recovery after exhausted budgets, a started scan cancelled
  by timeout, retained streak through a held gate, no pre-discovery socket,
  no replay after ambiguous writes, and same-device serialization with
  independent-device progress.
- The exact `.95` lifecycle gate passed 6/6. The Wi-Fi selection/recovery
  filter passed 5/5 and the timed-out discovery cooldown regression passed
  1/1. Full `cargo test --offline --locked --all-features --
  --test-threads=1` passed across library, binaries, integration tests, and
  doctests; `cargo fmt --all -- --check`, all-features test compilation,
  no-default-feature `cargo check --tests`, and `git diff --check` passed.
  Independent gpt-6.2-sol review compared Rust with upstream
  `monitor_controls.py::send_control`, `_local_session_lock`,
  `monitor_polling.py::_request_status`, upstream control/session tests and
  `tests/unit/test_request_status.py`; it passed after verifying timeout
  classification, recovery/cooldown behavior, socket lifecycle, and per-device
  isolation. Both `.95` GUR gates passed and the task is closed.

## Managed rules startup and monitor integration — 2026-12-02

- GUR `.75` completed the managed-runtime integration of configured automation
  rules for CLI status/watch/TUI flows and the Home Assistant add-on. Rust now
  runs init rules after startup telemetry becomes available, processes fresh
  observations through the runtime, routes rule controls through writable TSL
  metadata, and preserves the diagnostics-mode suppression policy.
- The original cloud monitor starts MQTT callbacks before `_run_init_rules`.
  Each accepted callback updates telemetry and evaluates rules immediately
  (`pecron-monitor/monitor_cloud.py::_on_message` and
  `pecron-monitor/monitor.py::PecronMonitor._process_data`), so callback order
  can affect shared rule state before initialization. The Rust startup path in
  `src/rules.rs::ManagedRuleRuntime::catch_up_startup_mqtt` now uses a separate
  rule subscription cursor, drains and orders queued MQTT observations across
  devices, evaluates them before init, and returns startup telemetry for init
  conditions. The CLI (`src/cli.rs`) and add-on (`src/bin/pecron-addon.rs`)
  retain independent monitor cursors, so catch-up does not consume the fresh
  packet provenance used for their first monitor/HA snapshot. MQTT sequence and
  gap metadata prevent duplicate evaluation across cursors and prevent stale
  cached battery/pack fields from authorizing init rules after queue or ingress
  gaps. Startup catch-up is bounded to eight drain rounds to avoid starving
  initialization if a source continuously publishes.
- `ManagedRuleRuntime::initialize_with_telemetry` sanitizes MQTT-backed startup
  values according to their freshness provenance. Its once-only init guard is
  set before awaiting side effects so cancellation cannot replay an attempted
  startup action. Later monitor snapshots deduplicate MQTT events already
  evaluated by startup catch-up while leaving the monitor's fresh observations
  intact. CLI one-shot collection retains earlier device observations across
  retries rather than dropping a packet when another device has not reported.
- Evidence: upstream behavior is defined by `monitor_cloud.py::_on_message`,
  `monitor.py::_process_data/_run_init_rules`, and
  `monitor_rules.py::_evaluate_rules/_run_init_rules`, with source-backed
  assertions in `tests/unit/test_monitor_run.py`,
  `tests/unit/test_rules_boundaries.py`, `test_rules_compound.py`,
  `test_rules_engine_state.py`, `test_rules_multivar.py`, and
  `test_rules_voltage.py`. The independent gpt-6.2-sol review compared those
  paths and tests with `src/rules.rs`, CLI/add-on lifecycle call sites, and Rust
  contract coverage. The review passed and reported 46 original test functions
  and deterministic upstream probes exercised; the upstream pytest runner was
  unavailable in this environment.
- Focused Rust gates passed: `configured_rules_run_in_monitor_lifecycle`
  (1/1); CLI status retry preservation (1/1);
  `offline_addon_fallback_authorizes_upstream_default_rule_controls` (1/1);
  `canceled_init_action_is_not_replayed_when_initialization_retries` (1/1);
  startup MQTT ordering, cursor ownership, deduplication, and gap handling
  (`startup_mqtt`, 2/2). The full locked all-features suite passed across
  library, binary, integration, and doc-test targets. Also passed
  `cargo check --offline --locked --no-default-features --tests`,
  `cargo fmt --all -- --check`, and `git diff --check`.
- All six GUR `.75` gates passed, including the independent source-parity
  review. Its upstream prerequisite tasks `.88`, `.85`, `.89`, `.90`, `.91`,
  `.92`, `.93`, and `.94` are closed. Follow-up work remains tracked rather
  than hidden: `.98` covers cross-source accumulation, `.99` covers per-event
  timing and steady-state cross-device callback order, and `.100` covers MQTT
  arriving during the final one-shot status collection interval. These tasks
  and the existing rule-engine audit `.23` still gate the overall runtime audit
  `.25`; `.75` must not be treated as completion of those behaviors.

## Per-device rule cooldown identity — 2026-12-02

- GUR `.32` corrected a source-backed cooldown mismatch. At upstream revision
  `284af05`, `monitor_rules.py::_evaluate_rules` keys cooldown state by both
  rule identity and triggering `device_key` (`monitor_rules.py:292–301`), so
  the same rule can run once for DK and independently for DK2. Its regression
  `tests/unit/test_rules_boundaries.py::test_rule_cooldown_is_per_device`
  asserts DK fires at 100000, DK2 fires at 100060 inside a 30-minute cooldown,
  and DK remains suppressed.
- Rust `AutomationEngine` previously stored cooldown time under rule name
  alone. `src/rules.rs` now uses the tuple `(rule_name, input.device_key)`;
  `action.device_key` remains a separate target selection and does not affect
  trigger cooldown identity. Existing exact-equality behavior remains `<`
  suppression, so execution is allowed when elapsed time equals cooldown.
- `tests/rules_contract.rs::rule_cooldown_isolated_per_device` reproduces the
  upstream DK/DK2 timeline, verifies DK remains suppressed, tests just-before
  and exact 30-minute equality, and directs both trigger events to the same
  `TARGET` while asserting three executor calls. It also checks that a rule
  explicitly scoped to DK does not evaluate for DK2. This catches using the
  action target rather than triggering device as the cooldown key.
- The focused GUR test passed 1/1; all `rules_contract` tests passed 23/23;
  no-default-feature test compilation passed, as did formatting and diff
  checks. Independent gpt-6.2-sol source review passed after the shared-target
  strengthening, comparing the original evaluator/test with Rust trigger
  filtering, cooldown equality, target routing, and test assertions. Both GUR
  `.32` gates passed and the task closed, releasing its prerequisite edge to
  `.99` and its dependency edge to `.25`. The `.99` event-time review depends
  on this per-device cooldown behavior. The follow-up dependency path is
  `.32 -> .99 -> .98 -> .100 -> .25`, with `.99` also directly blocking
  `.100`; `.75` is a completed prerequisite for `.98`, `.99`, and `.100`. The
  graph check confirmed these edges point from prerequisite to dependent and
  introduce no cycle. The remaining audit tasks still keep `.25` open.

## TSL typed REST value normalization — 2026-12-02

- Upstream `pecron-monitor/cloud_api.py::get_device_properties_rest` converts
  integer-like TSL types with `int(float(s))`, float-like types with
  `float(s)`, and leaves explicit `text`/`string` values textual. It skips
  empty strings before returning the REST map. The shared merge in
  `monitor.py::_merge_device_data` then treats numeric zero as a placeholder
  against an existing value. `tests/unit/test_request_status.py::test_rest_only_fetches_and_processes_every_cycle_even_with_cached_data`
  covers REST polling cadence and processing, but the converter itself is the
  source for decimal truncation behavior; no direct upstream numeric-string
  unit test was found.
- Independent gpt-6.2-sol reviews found and drove fixes for several source-backed
  gaps: typed REST zero remained a string at merge time; STRING, unsupported,
  or missing types could still be parsed into numeric rule inputs/SOC after a
  gap; Rust-only flat component fields could create power when tagged STRING;
  `2^63` saturated to `i64::MAX`; empty duplicate rows erased earlier usable
  values; Python underscore/Unicode decimal syntax was not accepted; and
  JSON-shaped REST STRING values under output/host-packet structure codes were
  decoded into power/SOC despite their declared type. Rust now normalizes valid
  REST integer/float strings before shared-state merging, carries nonnumeric
  provenance into managed-rule filtering and trusted SOC/pack checks, applies
  strict integer extraction for raw string power values, rejects `2^63` while
  preserving exact JSON integers, and selects the last nonempty duplicate
  property. It parses string structures only for declared STRUCT/JSON-like
  types (plus native object values); empty-only rows remain represented as
  ignored REST values. `DeviceProperties.raw` retains all source entries;
  telemetry `raw` is the effective map after REST conversion.
- Upstream's converter has a best-effort numeric fallback for unrecognized
  `dataType` values. GUR `.70` intentionally follows its stricter acceptance
  criteria for explicit unsupported/text values; missing-type plain integers
  remain compatible, while missing-type decimal strings are excluded from
  integer summaries and managed numeric rule inputs.
- Added direct model tests for integer, float, enum, negative, malformed,
  out-of-range, zero, digit-separator, Unicode-digit, text, unsupported types,
  and duplicate empty rows; telemetry tests verify zero does not overwrite
  cached 100W, explicit text/unsupported numeric strings do not fabricate
  sensors, component powers use strict integer strings, 2^63 is rejected,
  exact i64 JSON values survive, and valid FLOAT values agree with summary
  truncation. Managed contracts prove text power cannot fire a rule and
  text/untyped-decimal SOC cannot restore low-SOC trust after a gap. The fake
  Cloud REST fixture exercises typed zero through the client.
- A final gpt-6.2-sol review found a double-decoding edge: a declared REST
  STRUCT/JSON string containing a second JSON document could be decoded again
  by generic nested-path consumers. The REST path now validates the decoded
  shape before allowing a typed structure into telemetry: host and AC/DC
  structures must be objects, and charging-pack data must be an array. Invalid
  or double-encoded text is marked nonnumeric and excluded from numeric rule
  input; `DeviceProperties.raw` still preserves the exact API wire value.
  Regression tests prove valid structured fragments retain voltage,
  temperature, and SOC through merge/backfill, valid AC/DC fragments yield
  103 W, double-encoded output cannot fire a power rule, and double-encoded
  host SOC cannot recover after an MQTT gap.
- Final verification on 2026-12-02: focused telemetry normalization passed
  1/1; managed text/double-encoded power and post-gap SOC cases passed 1/1 each;
  `rules_mqtt_provenance_contract` passed 18/18 and `soc_provenance_contract`
  9/9; all library unit tests passed 416/416; all-feature/all-target
  `cargo check`, rustfmt, and `git diff --check` passed. The independent
  gpt-6.2-sol source review passed after comparing upstream
  `cloud_api.py::_convert_value`, `helpers.py::_get_kv_single`, and
  `_merge_device_data` with the Rust normalization and managed rule paths.
  GUR test and review gates are passed. All checks used synthetic values; no
  device or cloud account was contacted.

## Charging-pack integer coercion parity — 2026-12-02

- Upstream `monitor_status.py` and `ha_state.py` independently use
  `int(float(value))` for charging-pack status and battery. Rust now routes CLI
  `monitor.rs::value_integer` and Home Assistant `value_as_i64` through shared
  `model::parse_python_integer`, which handles JSON integers/floats/bools and
  Python-compatible decimal strings (whitespace, underscores, Unicode decimal
  digits) while rejecting non-finite or values outside `i64`.
- The HA cache still distinguishes missing battery input (upstream default 0)
  from malformed or out-of-range present input (preserve the prior cached
  value). Status 4 stays excluded; invalid/out-of-range status cannot fabricate
  a connected pack. Python's float rounding at the negative `i64` lower edge is
  preserved by parsing decimal forms through `f64`; already integral JSON and
  ASCII integer strings retain exact integer parsing.
- `monitor_tests.rs::charging_pack_numeric_string_coercion_matches_upstream_and_rejects_invalid_values`
  and `ha_state_contract.rs::charging_pack_decimal_strings_match_upstream_in_ha_state`
  cover decimal truncation, Unicode `" ５.0 "`, separator `"8_7.0"`, booleans,
  malformed/non-finite values, positive overflow, and cache semantics. Existing
  `monitor_report_and_text_include_multi_pack_status` pins rendered output.
- Final verification: the focused parser, CLI report, and HA state contracts
  passed; all HA state contracts passed 16/16; the full library suite passed
  416/416; all-feature/all-target `cargo check`, rustfmt, and `git diff --check`
  passed. Fresh independent gpt-6.2-sol review compared 20 conversion cases
  with Python `int(float(...))` and found no remaining mismatch. All `.44`
  gates passed and the task is closed; no live device/account was used.

## Authenticated LAN discovery pacing — 2026-12-02

- Upstream `lan_scan.py::discover_devices` sleeps 100 ms before each
  auth-key handshake and continues past candidate-specific connection or
  protocol failures. Its opt-in `tests/hardware/test_auto_discovery.py` checks
  discovered IPs but does not assert pacing, so the source control flow is the
  evidence for the delay.
- Rust keeps TCP/6607 scanning bounded and concurrent (32 probes at once),
  then uses an injected pacing boundary to wait 100 ms before each candidate
  authentication. Failed transport and malformed-TTLV handshakes are local to
  that candidate; invalid caller/configuration errors still propagate. The
  production verifier explicitly disconnects on every handshake result
  before the next identity attempt.
- `config::tests::discovery_handshake_pacing` pins the literal delay and
  wait-before-attempt ordering; it continues after negative, transport, and
  malformed-TTLV results, succeeds on candidate four, and proves a fifth
  sentinel candidate is not attempted. An independent paused-clock probe also
  confirmed the scan starts immediately and the malformed candidate does not
  stop later candidates.
- The focused all-features contract, all-feature/all-target check, rustfmt,
  and `git diff --check` passed. Fresh independent gpt-6.2-sol review passed
  against upstream source and the opt-in hardware-test boundary. Both GUR
  gates passed and `.66` is closed; no live LAN/device was used.

## Cross-source managed MQTT rule state — 2026-12-02

- Upstream keeps one `latest_data[device_key]` map across local, REST, and MQTT
  sources. `monitor_polling.py::_request_status` in
  `pecron-monitor/monitor_polling.py` merges BLE/TCP/REST packets with
  `monitor.py::_merge_device_data` before processing the raw local/REST packet.
  `monitor_cloud.py::_on_message` merges each nonempty `bus_` `kv` delta into
  the same map and passes the accumulated map to `_process_data`. The direct
  parity fixture is
  `tests/unit/test_monitor_mqtt.py::test_bus_message_merges_then_processes_accumulated_device_state`
  (assertions at lines 194–212).
- GUR `.98` implements this in `ManagedRuleRuntime` (`src/rules.rs`) as an
  event-ordered per-device accumulator. Each accepted local/REST/MQTT delta is
  merged before evaluation; local/REST rules still receive their raw event,
  while an MQTT rule receives the accumulated state. `src/cli.rs` and
  `src/bin/pecron-addon.rs` both provide each device's TSL to the runtime, so
  zero BOOL updates remain real and numeric zero placeholders retain the shared
  telemetry merge policy.
- MQTT cache snapshots seed missing fields before a gap. After a known gap,
  the runtime compares each packet's accumulated snapshot with the last MQTT
  snapshot it observed, then recovers only changed fields, recursively. It
  tracks accepted local/REST leaf updates since that baseline and preserves
  them when a dropped callback's changed field has unknown arrival time. A
  current explicit MQTT delta still applies in event order, and sibling
  nested host-packet fields can recover independently. First-value numeric
  zero is accepted when the shared map has no SOC field; a zero placeholder is
  rejected when the shared map already has a nonzero SOC. Gap provenance still
  masks stale SOC, pack arrays, and add-battery status until their own fresh
  post-gap observations restore them.
- `DeviceTelemetry::fill_missing_from_with_tsl` preserves an explicitly empty
  TSL BOOL during cache backfill. Contracts in
  `tests/rules_mqtt_provenance_contract.rs` cover local voltage then MQTT SOC,
  REST fields then partial MQTT, TSL BOOL zero/empty, first zero SOC, zero
  against newer cross-source SOC, changed nested MQTT fields, and pre-/post-gap
  REST precedence. The existing `.94` gap and field-recovery cases continue to
  verify stale SOC/pack masking and recovery of independent fields.
- GUR `.98` test gate `gate-0df8d80b` passed on 2026-12-02: the MQTT
  provenance contracts passed 16/16 and `soc_provenance_contract` passed 9/9.
  Additional managed event-time tests passed 7/7, rule contracts 23/23, and
  `telemetry::tests::rest_boolean_normalization_uses_data_type_and_tracks_empty_values`
  passed 1/1. `cargo check --offline --locked --all-features --all-targets`,
  `cargo fmt --all -- --check`, and `git diff --check` passed. All checks used
  synthetic inputs; no account, broker, device, or network was contacted. The
  independent gpt-6.2-sol upstream review gate `gate-29bd924e` also passed: it
  checked `monitor.py:90–146`, `monitor_polling.py:421/436/474–475`,
  `monitor_cloud.py:227–232`, and the upstream fixture at
  `test_monitor_mqtt.py:194–212`; its ten offline probes passed, including the
  first REST empty-BOOL backfill case. It confirmed only typed REST numeric
  string normalization remains out of scope and tracked by `.70`. Both `.98`
  gates are passed; `.98` remains open only on prerequisite `.70` (typed REST
  numeric string normalization), since `.75` and `.99` are closed.

## Opt-in hardware validation and E3800 follow-up — 2026-12-02

- GUR `.49` adds an ignored `hardware-tests` integration target with a local
  example config, complete validation before the first connection, redacted
  errors, read-only Wi-Fi TCP and BLE status checks, and explicit instructions
  for local opt-in. The actual hardware target requires `--ignored`; normal
  and all-features test runs compile but do not execute it. The gitignored
  `tests/hardware/devices.local.json` is explicitly excluded from Cargo
  package contents, while `devices.example.json` remains packaged.
- Independent gpt-6.2-sol review first found and then verified corrections for
  disconnected BLE reads, globally routed LAN destinations, whitespace being
  validated after trim but passed raw to transports, Rust 1.88 let-chain use
  above the 1.85 MSRV, and packaging of the local config. The config contract
  now covers malformed and wrong-length keys, public IPv4/IPv6, outer
  whitespace, an invalid later device row, malformed BLE, missing transport,
  and the disabled example. BLE is explicitly connected before read and
  disconnected after the result even on failure. The guide clarifies this is
  a nonempty-status smoke check, not model-specific field validation, and
  notes that BLE needs a backend exposing the peripheral's six-byte address.
- Verification on 2026-12-02: `cargo test --offline --locked --all-features
  --test hardware_config_contract --test pecron_hardware` passed four config
  contracts and reported one ignored hardware test (zero physical tests run).
  A package-list check created a temporary empty ignored local config and
  confirmed Cargo excluded it while including the safe example. The
  independent review confirmed the test feature boundary, IP/whitespace
  validation, BLE cleanup, MSRV compatibility, package exclusion, and scope.
  No Pecron hardware, account, cloud, LAN, or Bluetooth adapter was used.
- GUR `.49` gates `gate-e7fcbbe0`, `gate-92162cd7`, and `gate-6f035f93` all
  passed and the task is closed. The live-device check remains intentionally
  conditional on having an explicitly configured local device; `.49` does not
  claim a physical run on this host.
- GUR `.64` preserves the optional route detector for interactive setup, so
  manual CIDR entry and blank-to-skip behavior remain reachable. Automatic
  setup/runtime use `build_lan_discovery_adapters()` to select upstream's
  `192.168.1.0/24` fallback only when there is no detected or explicit subnet.
  Its regression injects fake route, scanner, and authenticator factories
  through the production helper; it verifies the fallback reaches the scanner
  and rejects an unrelated open TCP/6607 candidate before authenticating the
  configured device. The upstream live `test_auto_discovery.py::test_discovery`
  does not cover route-probe failure, so deterministic Rust coverage exercises
  that source-established branch. The all-features fallback tests passed 2/2,
  setup CIDR passed 1/1, and independent gpt-6.2-sol review passed. Both GUR
  gates passed and `.64` is closed; no live network or hardware ran.
- The reviewer identified a separate source-backed parity item for upstream
  `tests/hardware/test_e3800_readonly.py`: that test selects E3800/E3800LFP,
  permits only `0x7032`, `0x7034`, and `0x0011` outbound, blocks any other
  command before socket send, retries inside a 45-second window, and requires
  battery percentage, nonzero voltage, and temperature. Rust `.49` remains
  intentionally generic; its fake peers pin the read command and BLE test
  rejects `0x0013`, but it lacks the model-specific physical assertions and
  explicit test-path wire guard. This was tracked separately as GUR `.101`
  with a hardware-free command-guard/readings contract, an opt-in E3800 test,
  and an independent upstream review. GUR `.101` is now closed; the dependency
  direction remains `.49 -> .101 -> .25`. Live model validation remains
  optional on hosts with a configured E3800/E3800LFP.

## E3800 read-only validation implementation — 2026-12-02

- Compared the upstream `tests/hardware/test_e3800_readonly.py` and
  `local_transport.py` with the Rust TCP transport. The opt-in validator now
  filters to `E3800`/`E3800LFP`, extracts battery percentage, nested battery
  voltage, and temperature using the upstream fallback paths, requires a
  nonzero voltage, retries reconnect/read attempts inside a bounded 45-second
  window, and disconnects after every incomplete/failing attempt and on exit.
- Added `ReadOnlyCommandGuard` at the sole `LocalTcpTransport` packet-write
  boundary. It parses the actual framed bytes, checks the decoded command
  against the caller's expected command, then applies an allowlist of exactly
  `0x7032`, `0x7034`, and `0x0011`; malformed, mismatched, and control `0x0013`
  frames are rejected before `write_all` can reach the peer. The guard is
  opt-in so ordinary transport/control behavior remains unchanged.
- Added `tests/hardware/e3800_readonly.rs` as a `hardware-tests`-gated,
  ignored physical check that reuses `tests/hardware/devices.local.json`, plus
  `tests/hardware/e3800_readonly_contract.rs` with loopback fake-TCP coverage
  for model filtering, field extraction, the pre-write guard, disconnect
  retry, deadline termination, and cleanup. No device, cloud, LAN, or BLE
  hardware was contacted.
- Final verification on 2026-12-02: the hardware-free loopback contract passed
  6/6, including sticky blocked-command state, rejection before the peer reads
  bytes, finite voltage validation, bounded retry, and client disconnect at
  the global deadline. Both physical targets reported `0 passed; 1 ignored`
  without `--ignored`. `cargo package --offline --list --allow-dirty` includes
  the example config and harness but omits `tests/hardware/devices.local.json`;
  `.gitignore` excludes that local path and no local credential file exists.
  The independent gpt-6.2-sol review passed against the exact upstream test and
  local TCP code. The reviewer accepted Rust's stricter finite-voltage check,
  rejection-only command diagnostics, and fail-fast reporting across selected
  devices; those do not change the safety or overall pass/fail criteria. All
  checks used only the fake loopback peer; no real device or cloud service was
  contacted. The `.101` test, collection/package, and review gates passed.

## Managed rule event-time review follow-up — 2026-12-02

- The first GUR `.99` implementation added an ordered MQTT cursor and preserved
  MQTT packet callback order, but its fresh independent gpt-6.2-sol review
  failed the acceptance gates. Local/REST observations still had only a
  monotonic timestamp and were evaluated using one dequeue clock; local `HH:MM`
  was derived during MQTT drain and fell back to UTC on non-Unix hosts; MQTT
  wall time was truncated to milliseconds; CLI/add-on drained MQTT separately
  before `observe_snapshot`, which then drained a second time and processed
  local/REST in device order; global overflow resync IDs were passed into
  per-device MQTT sequence deduplication; and the exact gate test filter
  selected zero tests.
- Upstream `_process_data` evaluates each accepted BLE/Wi-Fi/REST/MQTT
  observation in callback order, using that event's wall time for cooldown and
  local schedule clauses. The correction must carry native-precision wall
  time, captured local `HH:MM`, and a stable common arrival order on every fresh
  source observation; merge one MQTT cut with snapshot observations; preserve
  `.94` provenance/resync behavior while separating global and per-device
  sequence domains; and avoid inventing events for cached snapshots.
- Required deterministic normal-handler contracts are still pending: exact
  scheduled-minute events before/inside/after one batch; just-before and exact
  cooldown equality; shared-state A→B and B→A actions with reversed device
  config order and equal timestamps; mixed local/MQTT ordering; empty-cache
  no-replay; and ordered-gap recovery. Both GUR `.99` gates were marked failed
  pending those changes and a fresh independent review. The fix is continuing;
  `.99` remains open and blocks `.25`.
- Follow-up implementation now stamps every fresh `SourceObservation` with
  native-precision Unix nanoseconds, portable ingress-local `HH:MM`, and a
  process-wide arrival identity. MQTT ingress carries the same stamp; its
  ordered cursor uses global callback IDs while retaining independent
  per-device packet sequences and gap/resync provenance. CLI and add-on
  normal snapshot handling now merge one ordered MQTT cut with fresh local/
  REST observations before managed rules run, while cached snapshots remain
  non-events. The `managed_rule_event_time` contract covers exact schedule
  minute boundaries, strict cooldown equality, equal-time cross-device state
  in both callback directions, mixed local/MQTT ordering, and no-fresh-cache
  suppression. Focused four-test execution passed on 2026-12-02; full feature
  gates and independent review remain pending.
- Final cursor review also exposed stalled and pruned-publisher edge cases.
  Managed reads now normalize an unbounded read to the finite maximum of the
  source, publisher, and cached arrival watermarks; serialize each subscription
  read through cursor advancement; and read the publication queue and prune
  floor under one lock. A bounded wait timeout or ambiguous pruned prefix emits
  an ordered processing-gap marker. Local/REST observations in that snapshot
  still run immediately, and callbacks from the abandoned interval are
  suppressed if they arrive later. Startup uses the same finite cut, so later
  MQTT events resume normally. Dropping the optional guidance receiver no
  longer terminates the MQTT cache pump.
- Added regressions for pruned future publications, stale quiet-device state,
  late callbacks after timeout, finite startup recovery, and closed guidance
  receivers. A paused-clock managed-rule contract submits three fresh Wi-Fi
  observations while MQTT remains stalled and confirms all three commands run
  without storing deferred snapshots.
- Final verification on 2026-12-02: `cargo fmt --all -- --check` and
  `cargo check --offline --locked --all-features --all-targets` passed; the
  full all-features library suite passed 412/412; 13 managed MQTT cursor/timeout
  tests passed; the managed rule event-time
  integration target passed 7/7; `rules_contract` passed 23/23; CLI and TUI
  handlers passed 2/2; the add-on handler passed 1/1. Independent gpt-6.2-sol
  source review passed after 14 offline edge probes against upstream
  `monitor.py::_process_data`, `monitor_cloud.py::_on_message`, and the
  rule-boundary cases in `tests/unit/test_rules_boundaries.py`. Both `.99`
  gates passed, the task is closed, and prerequisites `.75` and `.32` are
  closed.
- GUR `.102` bounded this public-library retention edge. Precise ordered MQTT
  eviction records are capped at 4,096 independently of the 4,096-packet
  payload history. Each stalled cursor keeps only one compact summary for the
  evicted prefix: its known first and final arrival IDs, total loss count, and
  whether the first boundary was already reported. A partial cut reports the
  first known loss once, retains the tail without advancing past it, and emits
  the remaining count only at the actual final loss boundary. Intermediate
  local/Wi-Fi/REST arrival IDs therefore cannot inflate MQTT loss counts. If a
  timed-out `.99` cut overlaps the compacted interval, recovery reports the
  known final loss as a lower bound; a fully abandoned interval is retired
  without duplicate markers. Fast and stalled cursors remain independent, and
  trimming after an unread cursor is dropped releases its precise metadata.
- Deterministic tests cover sparse first/middle/final cutoffs, exact full-prefix
  counts, the cap under high-volume unread history, a fast reader beside a slow
  reader, dropped unread-cursor reclamation, and SOC/pack invalidation followed
  by fresh-field recovery. Against upstream
  `monitor_cloud.py::_on_message`, `monitor.py::_process_data`, and
  `tests/unit/test_monitor_mqtt.py::test_bus_message_merges_then_processes_accumulated_device_state`,
  the independent gpt-6.2-sol review confirmed that accumulated-state rule
  processing remains per accepted callback and the Rust-only cursor compaction
  introduces explicit provenance without replaying stale fields. No live
  broker or hardware was used.
- Final `.102` verification on 2026-12-02: the configured test gate command
  `cargo test --offline --locked --all-features --lib ordered_history_metadata`
  passed 1/1; all managed MQTT unit tests passed 16/16; MQTT provenance passed
  3/3; managed event-time passed 7/7; `rules_contract` passed 23/23;
  `cargo check --offline --locked --all-features --all-targets`, rustfmt, and
  `git diff --check` passed. Both `.102` gates passed and the task closed. The
  dependency direction remains `.99` → `.102` → final audit `.25`.

## Bounded control probe cancellation review — 2026-12-02

- The independent review of GUR `.56` first found three source-backed parity
  gaps against `pecron-monitor/monitor_controls.py::probe_control_values` and
  `tests/unit/test_monitor_probe.py`: integer candidates were aligned to the
  TSL step instead of trying every value in the inclusive range; textual enum
  originals could be accepted by readback but not safely restored; and CLI
  Ctrl-C did not interrupt the active probe.
- Probe generation now increments one integer at a time through the inclusive
  upper bound while retaining count and timeout limits. Text enum restoration
  is preflighted before candidate writes and checked again afterward. The
  library lets an already-dispatched write finish within its operation timeout
  before restoring, because dropping a client future does not guarantee a
  remote write was canceled. CLI interrupt handling polls Tokio's listener
  before starting the probe, then waits for the library restoration path.
- Added deterministic contracts for off-step values and inclusive max,
  textual enum restoration, an in-flight request that applies after its caller
  is dropped, and interrupt-listener readiness. The exact named default-feature
  gate passed 1/1; isolated CLI probe coverage passed 10/10, and the in-flight
  cancellation case passed 20 repeated runs. Independent gpt-6.2-sol review
  passed. No device or service was used.
- A Rust 1.85 all-target check reported no probe diagnostics; the repository
  check remains blocked by let-chain syntax in `src/cloud_api.rs:233` and
  `src/protocol.rs:135`, outside this task's probe changes.

## Home Assistant bypass discovery parity — 2026-12-02

- GUR `.54` corrected a confirmed mismatch with upstream
  `pecron-monitor/ha_discovery.py`: bypass is read-only, so upstream clears the
  old `switch/bypass` discovery config and advertises `binary_sensor/bypass`
  only when the device TSL includes `bypass_enable`. Rust now retains the old
  switch key only for stale retained-config cleanup and emits the binary sensor
  conditionally. Its name, `mdi:transfer` icon, state template, ON/OFF values,
  unique ID, device metadata, and diagnostic category match upstream; it has
  no command topic or command handler. The contract also checks that every
  discovered switch/select has a command topic.
- Evidence reviewed: upstream `tests/unit/test_ha_audit.py::test_bypass_is_a_tsl_gated_binary_sensor`,
  `::test_every_switch_and_select_has_a_command_topic`, and
  `tests/fixtures/ha_discovery/catalog.json`; Rust
  `tests/ha_discovery_contract.rs` and its golden catalog. Both exact upstream
  audit test bodies passed via AST extraction against the real bridge. An
  independent publisher probe confirmed retained QoS 1 tombstones when the
  legacy switch is removed and when the TSL capability disappears.
- Verification on 2026-12-02: `ha_discovery_contract` passed 4/4,
  `ha_state_contract` passed 16/16, all-features/all-target `cargo check`,
  rustfmt, and `git diff --check` passed. Independent gpt-6.2-sol review passed;
  GUR test and review gates passed and `.54` closed. The separate shared
  bridge/device availability parity was implemented under `.55`; its
  independent review found and then the Rust work fixed freshness-refresh,
  failed-publish retry, and incoming-queue backpressure gaps. MQTT retry cadence
  and reconnect retained-state seeding remain separate tasks `.103` and `.48`.

## Active Pecron MQTT status reads — 2026-12-02

- GUR `.59` adds the active device read request that the upstream monitor
  publishes to `q/1/d/{channel}/bus` at QoS 1. The Rust cloud status source
  shares packet IDs with MQTT control writes and is called after local routes,
  before REST fallback. Synthetic broker tests cover frame/topic/QoS,
  `bus_` response association, route order, local-only and BLE short-circuit
  behavior, empty BLE fallthrough, packet progression/wrap, and a control write
  sharing that sequence.
- Retry semantics were checked directly against
  `pecron-monitor/monitor_status.py::PecronMonitor.status_once` and
  `monitor_polling.py::_request_status_with_local_retries`. One-shot status
  checks every five seconds and repeats the complete request pass every ten
  seconds only while any device still lacks usable telemetry; that repeated
  pass includes peers that already completed. The separate targeted retry
  (`device_keys=...`) is for continuous local multi-packet retries when MQTT is
  absent. The Rust task and two-device regression now encode these separate
  rules.
- Independent review found that the first fake reply contained only battery
  percentage, which Rust correctly does not treat as complete telemetry, and
  that polling again after a delayed MQTT response could publish before
  checking the cache. Rust one-shot collection now drains cached MQTT replies
  without a request every five seconds and publishes a new full pass only at
  the retry interval if telemetry is still incomplete. The CLI collector uses
  the same sequence and evaluates each cache cut for managed rules.
- Focused verification so far: all three `mqtt_status` fake-broker tests passed
  (including a delayed-reply/no-duplicate-read case and two-device full-pass
  retry), and the CLI late-cache regression passed. A second independent review
  then found passive snapshots could drop earlier settings/local fields,
  fail to combine local battery with a delayed MQTT temperature, or let an
  unchanged older MQTT cache replace a newer Wi-Fi value while another device
  was waiting. Status retry snapshots now merge prior fields unless a newer
  MQTT gap invalidates their provenance; cache-only reads apply only new
  packets and reject entries older than the last non-MQTT observation.
- New paused-clock contracts in `src/monitor_tests.rs` prove settings-only Wi-Fi
  state survives the collection deadline, a 90% local battery plus later MQTT
  temperature completes after one read, and an older cached 41% MQTT value
  cannot replace a newer 91% Wi-Fi result. The focused monitor and broker
  contracts passed after these fixes. Full all-target, no-default, link,
  formatting, and fresh independent review gates remain pending.

### Passive MQTT merge follow-up — 2026-12-03

- A further independent gpt-6.2-sol review found four remaining passive-cache
  edge cases against upstream `monitor.py::_merge_device_data` and
  `monitor_cloud.py`'s MQTT delta merge: a numeric MQTT zero could replace a
  valid local SOC; a temperature-only packet could replay older SOC from the
  accumulated cache; derived charge-time and pack fields were not rebuilt
  after merging prior snapshot telemetry; and a stale cached result could be
  relabeled as current without a fresh observation.
- Snapshot retries now merge telemetry through the device coordinator's TSL
  aware partial-merge policy, retaining real readings when MQTT sends numeric
  zero placeholders while still honoring integer-coded BOOL controls. Passive
  MQTT reads apply unread packet deltas instead of replaying the accumulated
  cache map. Derived status values are recalculated after the merge, and stale
  quality is preserved unless a fresh observation arrives.
- Added/expanded paused-clock regressions in
  `src/monitor_tests.rs::{one_shot_cache_checks_keep_settings_only_local_values,
  one_shot_cache_check_merges_new_mqtt_fields_with_local_partial_data,
  one_shot_cache_check_does_not_replace_newer_wifi_with_old_mqtt,
  one_shot_cache_check_does_not_promote_stale_telemetry}`. The settings-only
  fixture verifies the final charge estimate and attached pack as well as the
  raw setting. The local/MQTT case now includes zero battery SOC beside a new
  temperature. The broker test
  `tests/connection_lifecycle_parity.rs::mqtt_status_once_merges_local_partial_data_with_late_cloud_data`
  seeds accumulated MQTT SOC at 41%, returns only a delayed temperature delta,
  and proves newer local 90% SOC survives with exactly one active request.
- Verification on 2026-12-03: the focused monitor cache tests passed 4/4;
  all `one_shot_` library tests passed 12/12; the all-features MQTT broker
  filter passed 4/4; CLI `status_collection` passed 2/2; and the exact MQTT
  resync-across-retry SOC contract passed 1/1. The complete all-features
  library suite passed 424/424 when run with permission for its ephemeral
  loopback mock servers. The all-features/all-targets `cargo check` and the
  no-default-features library check also passed (the latter reports seven
  pre-existing dead-code warnings in feature-disabled paths). Rustfmt,
  `git diff --check`, and `scripts/check-markdown-links.py` passed (17 Markdown
  files checked).

### Per-packet retry chronology follow-up — 2026-12-03

- The final independent review confirmed the zero-placeholder, stale
  accumulated SOC, derived charge/pack, and stale-quality fixes, then found two
  chronology gaps. An active full retry could reuse unchanged old MQTT state
  after a newer Wi-Fi result, and a passive batch could combine an old SOC
  packet with a later temperature packet before checking timestamps.
- `TransportCoordinator` now filters unread MQTT packets individually against
  the latest non-MQTT observation for both active reads and passive cache
  checks. `Monitor::preserve_retry_provenance` now carries forward prior
  telemetry by applying only the current pass's fresh source deltas, so a
  later empty read cannot replace an earlier value with the coordinator's old
  accumulated snapshot. When no local/REST baseline exists, the accumulated
  MQTT snapshot still supplies complete cloud state and stale cloud-only
  reporting remains available.
- Added paused-clock contracts
  `src/monitor_tests.rs::one_shot_active_retry_does_not_reapply_unchanged_mqtt_after_newer_wifi`
  and
  `src/monitor_tests.rs::one_shot_passive_mqtt_delta_drops_older_packet_before_merging_newer_temperature`.
  They cover a completed Wi-Fi peer during a full retry and BLE 91% followed
  by an unread MQTT 41% SOC plus a newer temperature-only delta. Also corrected
  transport selection fixtures to follow upstream `monitor_polling.py`:
  nonempty BLE data exits that device's request path, while local TCP continues
  to MQTT. The Rust contracts now encode the distinct BLE and Wi-Fi behavior.
- Reverification on 2026-12-03: all one-shot tests passed 12/12; `fresh_mqtt_`
  passed 2/2; BLE short-circuit, MQTT-only stale-cache, and stateless raw-cache
  regressions passed individually; the all-features library suite passed
  424/424 with loopback access; all-target/all-feature and no-default checks,
  the complete `connection_lifecycle_parity` integration target 6/6, CLI and
  broker filters, SOC resync, rustfmt, whitespace, and Markdown links passed.
  The final independent review of these two added chronology fixes is pending;
  keep GUR `.59` open until it passes.

### Accumulated MQTT backfill and REST fallback follow-up — 2026-12-03

- The final independent gpt-6.2-sol review confirmed the strict `(observed_at,
  arrival_id)` packet order and fresh-cache-only backfill, then found three
  adjacent shared-state mismatches: a newer partial MQTT delta could discard
  older still-fresh MQTT fields; a settings-only BLE success skipped already
  received MQTT cache state; and an old cached MQTT SOC could replace a newer
  last-good Wi-Fi SOC when a later Wi-Fi packet contained only settings.
- The coordinator now keeps accumulated MQTT state separate from unread MQTT
  deltas. It applies current local and eligible MQTT data first, merges fresh
  last-good state, and only then fills missing values from the MQTT snapshot
  using the device TSL-aware placeholder policy. Backfill has no MQTT packet
  provenance; an unchanged cache is not reused on a retry without a current
  local packet or unread MQTT delta. A
  settings-only BLE result can inspect the subscribed MQTT cache without
  publishing a cloud read; telemetry-bearing BLE retains its immediate route
  short-circuit. Cache-completed telemetry is persisted for later polls.
- REST eligibility now evaluates the composed current, fresh retained, and
  fresh MQTT-backfill telemetry, rather than judging local and MQTT fields in
  isolation. A fresh complete Wi-Fi/BLE result or complementary Wi-Fi plus
  MQTT fields avoids a redundant REST call; a cached Cloud MQTT result beyond
  `mqtt_freshness` still permits REST refresh even when it remains inside the
  display `stale_after` window. Fresh Wi-Fi and MQTT event ordering uses the
  stable arrival ID as a strict tie-breaker when monotonic timestamps match.
- Added contracts in `src/monitor_tests.rs` for settings-only Wi-Fi plus a
  new MQTT temperature delta, settings-only BLE cache preservation and next
  poll persistence, prior Wi-Fi SOC protection, and complementary Wi-Fi/MQTT
  fields avoiding REST. Added selection tests for fresh retained Wi-Fi,
  telemetry-bearing BLE, and MQTT freshness boundaries. These cases were
  compared against upstream `monitor.py::_merge_device_data`,
  `monitor_cloud.py::_on_message`, and `monitor_polling.py::_request_status`
  (including the BLE `continue` and REST `dk not in latest_data` branches).
- Final verification on 2026-12-03: the all-features `one_shot_` filter passed
  20/20; the complete all-features library suite passed 431/431 with loopback
  permission; `connection_lifecycle_parity` passed 6/6; all-features/all-targets
  `cargo check` passed; no-default-features library `cargo check` passed with
  seven pre-existing feature-disabled dead-code warnings; rustfmt,
  `git diff --check`, and the Markdown link checker passed. Independent
  gpt-6.2-sol review passed GUR `.59`; focused fake-broker MQTT verification
  passed 4/4 and CLI status collection passed 2/2. No device, live broker, or
  account was used.

### BOOL control fallback after local mismatch — 2026-12-03

- Source review of upstream `pecron-monitor/monitor_controls.py::send_control`
  and `tests/unit/test_monitor_controls.py::{
  test_bool_failures_try_ble_then_tcp_then_rest_and_return_false,
  test_bool_ble_and_tcp_exceptions_fall_through_to_exact_mqtt_publish}` found
  that local BOOL read-back mismatch and local BLE/TCP exceptions both count
  as failed local attempts. Upstream continues BLE → fresh TCP/Wi-Fi → MQTT →
  REST; a successful local write or cloud acceptance ends routing.
- Rust `ControlRouter::set_with_mode` now records a local BOOL mismatch and
  tries the next configured backend. Local BOOL backend errors also continue
  through later routes, matching upstream's exception handling. If local-only
  routing exhausts after a mismatch and a later local error, the result keeps
  the concrete mismatch rather than replacing it with an error or claiming a
  cloud write. Local eligibility and fallback use the same exact `BOOL`
  predicate: upstream live TSL rows whose `dataType` is empty (or `"BOOLEAN"`)
  skip BLE/TCP and go to cloud, even though unknown BOOL values remain
  eligible for cloud fallback. Non-BOOL errors and successful writes preserve
  their existing stop behavior.
- Added regressions in `src/controls_tests.rs` for BLE mismatch followed by
  verified Wi-Fi success, BLE+Wi-Fi mismatch followed by MQTT-unavailable then
  REST acceptance, BLE+Wi-Fi errors followed by MQTT acceptance, and local-only
  mismatch reporting even when a later local attempt errors. Added the named
  `local_verification_mismatch_routes_to_cloud_fallback` regression to match
  the original focused GUR gate command. Added exact-type
  cases for blank, `BOOLEAN`, and future live TSL values to verify local BLE/TCP
  is skipped and cloud BOOL is selected. Existing verified-local and cloud
  accepted-only tests continue to pin short-circuit semantics. GUR `.58` has
  linked test gate `gate-22d5b2e9` and independent upstream-review gate
  `gate-79b86638`.
- The initial shared-tree compile overlapped GUR `.60` edits; after those
  sources stabilized, the all-features library suite passed 450/450 and the
  focused upstream-equivalent control tests passed. An independent
  `gpt-6.2-sol` source review passed after the first review's exact-type,
  omitted-`dataType`, and lost-ack regression findings were corrected. The
  renamed gate command needed a compatible focused test name; that regression
  is now added. All four linked GUR test/review gates passed and `.58` was
  closed.

### Automatic-mode cloud fallback and recovery — 2026-12-03

- Upstream `pecron-monitor/monitor_cloud.py::{authenticate,_check_offline_capable,
  _build_devices_from_config,_try_cloud_recovery,run}` falls back only when each
  selected configured device can be monitored locally, marks outage fallback
  as unplanned, and retries cloud after the configured cooldown. Phase one
  requires successful login plus a nonempty resolved device list before cloud
  state changes; local monitoring remains usable on failure. Regression source
  includes `tests/unit/test_monitor_auth.py` offline-capability, cooldown,
  phase-one, and setup-failure cases and `tests/unit/test_offline_retry.py`
  retry/forced-offline cases.
- Rust `src/cli.rs` now allows Automatic mode to continue with valid cached
  LAN or enabled BLE credentials after login/device-list failure. Explicit
  cloud-only modes still propagate the failure; explicit Local/forced-offline
  never retries. Startup resolves the selected configured set by product/device
  identity, and `--device` matches both cached and account display names. A
  recovery probe requires login and at least one selected account device; it
  preserves configured key spelling when the product key is corrected and
  commits any nonempty resolved subset, matching upstream. Failed probes keep
  the local monitor and cooldown state intact.
- Recovery attempts now run independently of snapshot delivery; both watch and
  TUI continue polling/rendering while cloud login is pending. Shutdown cancels
  and joins phase one, waits for the bounded local phase-two ownership handoff,
  then stops recovered MQTT before returning even when output/monitor work
  failed. Shared replaceable `CloudMqttControlSession` and
  `CloudRestControlSession` objects let managed rule backends gain recovered
  cloud access and detach it at shutdown. Recovery refreshes REST routes with
  canonical account identities; they resolve cached device keys case
  insensitively and use the corrected product key for writes/readbacks. MQTT
  routes resolve the session's configured key spelling before publishing, so
  a cached product key cannot block a valid account device after recovery.
- Added a fake MQTT connector and
  `cloud_recovery_updates_startup_control_routes_to_canonical_device_identity`.
  It constructs managed MQTT and REST routers before recovery (as the actual
  CLI does), then verifies the existing routes publish on
  `q/1/d/qd{product}{device}/bus` and submit REST writes with the canonical
  product key after phase one. It also checks that shutdown detaches MQTT
  control. The partial-resolution recovery test uses two cached devices with
  one account-bound row; the resolved device attaches REST while the unmatched
  device remains local.
- Verification passed: all-feature all-target `cargo check`; all-feature
  library tests 455/455; focused `cloud_recovery_` 9/9,
  `automatic_cloud_recovery` 1/1, `monitor_mode_cloud_recovery` 2/2, and
  `automatic_cloud_failure_fallback` 3/3; no-default-feature all-target
  `cargo check` also passed (with feature-disabled dead-code/unused-import
  warnings). GUR `.60` test gates `gate-cb6b64fb`, `gate-cc15c8fd`,
  `gate-285162fc`, and `gate-4564ff32` were rerun and passed. These fake API and
  fake MQTT tests use localhost with loopback permission; no live Pecron
  account, cloud, broker, or hardware was used. The latest independent review
  found a missing startup-router identity/REST recovery path; this turn added
  both replaceable route sessions and an integration regression that keeps the
  router alive across recovery. The focused route test passed 1/1 and the
  `cloud_recovery_` filter passed 9/9. The complete all-features suite passed
  455 library tests plus every binary, integration, and doc-test target; the
  E3800 hardware-only test remains intentionally ignored. All-features and
  no-default-features all-targets checks passed; the no-default build reports
  existing feature-disabled unused/dead-code warnings. Independent
  `gpt-6.2-sol` re-review is pending because its service hit the usage limit
  before producing a new review result.

- Review-driven recovery follow-up: GUR `.60.1` now shares a replaceable
  effective TSL catalog between managed rule eligibility and routed controls.
  It maps recovered datapoint overrides into the catalog, disables rule writes
  during asynchronous REST/MQTT/source installation, and publishes the new
  catalog only after those routes are ready. Managed Wi-Fi and BLE backends
  take datapoint IDs from the current descriptor; managed MQTT can route a
  newly writable property absent from its startup map; boolean aliases encode
  as integer `0/1` for recovered `INT`/`ENUM` properties. Rule-originated
  REST writes preserve the original boolean input while explicit numeric
  writes preserve their integer input. Added contracts for
  changed Wi-Fi/BLE frame IDs, new MQTT mappings, stale-rule read-only
  rejection, INT/ENUM encoding, failed-probe preservation, and device
  isolation. The `.60.1` focused gate passed 6/6; supplemental lease-ordering
  gate `gate-f3c64636` and REST alias payload gate `gate-1f610601` also pass;
  the race test passed 1/1 and payload test 1/1. Fresh independent review is
  pending in thread `01a24867-8813-7410-973c-d20020c8e33c`.
- GUR `.60.2` now finalizes the cloud-selected startup set through the same
  helper used by `run_monitor_mode`. A mocked successful login and account
  listing retains its bound device and a local-only device with a valid
  16-byte Base64 auth key, skips an unrelated unbound entry without a usable
  transport, and reports an explicit error when no configured device is bound.
  Its focused gates passed and fresh independent gpt-6.2-sol review passed in
  thread `01a24867-7419-7242-a58e-205ee352618f`; GUR `.60.2` is closed.
- 2026-12-06: GUR `.60.3` now drives the full `run_monitor_mode` lifecycle
  through a localhost fake Pecron API and injected local/MQTT transports. The
  `automatic_cloud_recovery_cli_keeps_local_polls_live_then_attaches_rest_and_mqtt_controls`
  contract advances an injected monotonic clock to 999 ms (no retry) and then
  exactly 1 second (retry), while asserting local polling continues during the
  cooldown and a stalled phase-one login. Successful login/device/TSL
  resolution attaches REST telemetry plus MQTT status/control; prebuilt
  REST/MQTT routers use recovered canonical identity and detach on shutdown.
  Companion tests cover stalled-probe cancellation, incomplete local auth
  propagating a startup rejection, and explicit local mode remaining local
  after the retry deadline with no cloud connection. Upstream
  `monitor_cloud.py::authenticate` catches any cloud setup exception and falls
  back when every selected device is offline-capable; therefore a non-domain
  login rejection (code 5001) with valid local credentials must fall back. The
  initial GUR wording excluding such errors was corrected to match source and
  `tests/unit/test_monitor_auth.py`; explicit forced-offline never retries per
  `tests/unit/test_offline_retry.py`. Test-only `Monitor` and
  `TransportCoordinator` constructors bypass cloud-rate floors solely to use a
  20 ms fake poll cadence; public constructors retain the production floor.
  Verification: all-features `automatic_cloud_recovery_cli` 4/4,
  `automatic_cloud_recovery` 4/4, and `monitor_mode_cloud_recovery` 2/2; full
  all-features library suite 529/529; all-target all-features and
  no-default-features checks pass (the latter has existing feature-disabled
  unused/dead-code warnings). Localhost fake API tests use `TMPDIR=target/tmp`
  because the host `/tmp` user quota is exhausted. No live account, broker, or
  hardware. First independent gpt-6.2-sol review found the coarse timing and
  early forced-local shutdown gaps; those are corrected. Its source check also
  confirmed that the original task's non-domain-auth exclusion was not
  upstream-compatible, so the GUR acceptance and positive contract now pin
  fallback for any auth error when local capability is complete. Fresh review
  passed in thread `01a24a85-145e-7062-8b7c-03cacccc2880`: exact cooldown
  boundary, local polling during cooldown/stalled login, code-5001 startup
  fallback with complete local credentials, incomplete-credential failure,
  explicit-local no-retry, recovered REST/MQTT status/control attachment, and
  stalled-probe cancellation/shutdown were source-checked. The reviewer
  identified two remaining CLI fake-broker assertions—actual inbound
  `bus_` telemetry reaching the monitor-visible cache and direct observation
  of `MqttConnection::disconnect`—now tracked by child `.60.3.1` with test and
  review gates; it blocks `.60.3` until completed. Controller-level coverage
  already exercises completed phase-one failure and REST telemetry behavior.
  Child `.60.3.1` extends the integrated recovery fake connector with injected
  broker events and a disconnect counter. The all-features regression passed
  1/1: canonical `q/2/d/qdcanonical-pkdk/bus_` telemetry reached the shared
  cache for `dk` with battery 88 and voltage 12.4, and shutdown invoked the
  connection's graceful `disconnect()` exactly once. The main recovery
  lifecycle test also passed after this extension; formatting and diff checks
  pass. Child test gate `gate-6421ba16` passed; independent gpt-6.2-sol review
  gate `gate-69180b42` is pending in thread `01a24a90-30da-7133-a076-50042bab5f91`.

### CLI local status mapping after cloud recovery — 2026-12-09

- Original `monitor_cloud.py::_try_cloud_recovery` commits login and device
  resolution before invoking local and MQTT setup, as pinned by
  `tests/unit/test_monitor_auth.py::test_cloud_recovery_commits_state_before_local_and_mqtt_setup`.
  Original `monitor_polling.py::_setup_local_transports` passes resolved TSL
  controls to newly built TCP and BLE readers and skips already-configured
  readers. Rust updates the catalog in place at the verified recovery boundary.
- One catalog per monitored device drives local TTLV decoding and the
  coordinator's partial telemetry merge. The coordinator swaps it between
  polls, the TCP factory carries it into rediscovered sources, and connected
  BLE applies it on the next read. Existing sessions, addresses, retry timing,
  and accumulated telemetry stay in use. Failed or cancelled probes and
  unmatched devices preserve their prior mappings.
- If the product catalog is unavailable, recovery uses cached metadata only
  for the same verified product and uses the existing default catalog for a
  corrected product. A malformed catalog with no trusted cache retains local
  status through built-in telemetry fields and leaves managed write metadata
  empty. The focused `cloud_recovery_refreshes_local_status_mappings` gate
  covers the AC ID move from 40 to 47, integer-zero BOOL merges, connected BLE,
  Wi-Fi rediscovery, rejected/cancelled probes, and catalog outage fallback.
  These use synthetic local services and do not require physical devices.

### Home Assistant MQTT replay under backpressure — 2026-12-09

- Original `ha_bridge.py::_connect_attempt.on_connect` publishes discovery
  only after accepted CONNACK, then subscribes to the generated command
  topics at QoS 1. It next publishes retained availability and subscribes to
  each device's retained state. Original
  `tests/unit/test_ha_connection.py::test_accepted_connect_callback_publishes_then_subscribes_discovered_commands`,
  `::test_rejected_connect_callback_does_not_publish_or_subscribe`, and
  `tests/unit/test_ha_discovery_catalog.py::test_clear_then_republish_only_on_first_pass_and_resets_bookkeeping_each_pass`
  pin ordering and the first-connection cleanup.
- Rust registers metadata before the MQTT task starts. One cancellable replay
  worker owns the discovery and subscription sequence. When rumqttc's bounded
  queue fills, its event-loop owner keeps one pending publish and continues
  polling the broker. It retries admission after progress, then associates
  each accepted packet with its PUBACK waiter in send order. If dispatch
  times out, discovery releases the bridge lock and retries, skipping
  identical messages already admitted for that broker connection. Initial
  cleanup still requires broker acknowledgement for every retained tombstone.
  Monitor snapshots keep their order and fresh observations. Shutdown can
  interrupt a wait for the bridge and cancels replay before requesting the
  retained offline publication.
- The fake broker caps both the queue and in-flight window at one. Withheld
  acknowledgements exercise pending dispatch, forward progress through
  consecutive stalls, dynamic
  subscriptions, availability, cached state, and graceful shutdown during
  replay. Rejected connections and first-cleanup PUBACK failures also have
  separate broker tests.

### Add-on teardown when the monitor fails — 2026-12-09

- Original `monitor_cloud.py::run` tears down both MQTT clients in
  `finally`. Original `ha_bridge.py::disconnect` publishes retained offline
  at QoS 1, waits for confirmation within a bound, and then disconnects.
  `tests/unit/test_ha_audit.py::test_graceful_disconnect_marks_bridge_offline`
  pins the retained publication.
- Rust routes a normal monitor stop, returned error, or failed Tokio join
  through the same teardown. It cancels HA discovery replay, attempts the
  confirmed offline publish before MQTT DISCONNECT, stops the Pecron cloud
  MQTT runtime if present, and then propagates the monitor result. The fake
  broker tests exercise a cooperative stop and a real synthetic monitor
  panic after retained online, and inspect the retained QoS 1 offline
  message on the same connection before DISCONNECT.

- Availability checking uses one supervised task. Overlapping one-second
  ticks coalesce while it waits, and the event loop keeps polling MQTT and
  handling retained-state unsubscribe retries. Shutdown resolves queued
  publisher waiters before cancelling and joining the check. The original
  `monitor_cloud.py::run` invokes one synchronous availability pass per
  cycle. Original `test_ha_audit.py` stale/no-reading cases are covered by
  Rust's existing stale and retry contracts. A paused-clock add-on test
  verifies overlap, resumption on the next tick, and cancellation.

### Supervisor MQTT credentials — 2026-12-09

- Original `ha_bridge.py::_connect_attempt` calls Paho only when
  `mqtt_user` is nonempty. It defaults the password to an empty string;
  `tests/unit/test_ha_connection.py` verifies supplied credentials and
  anonymous defaults. Supervisor now accepts both username aliases, a
  username without a password, and explicit empty credentials. It drops an
  orphan password before persisting the runtime configuration.
- The loopback broker checks the actual MQTT 3.1.1 CONNECT flags and values.
  With a username and an empty password, rumqttc 0.25.1 suppresses the
  password flag in `mqttbytes/v4/connect.rs::Login::write`; Paho's
  `username_pw_set` and `_send_connect` set the flag and encode a zero-length
  field. GUR `.30.1.1` tracks this remaining packet-level distinction and
  the client dependency work needed to preserve it without changing normal
  TLS, reconnect, and packaging behavior.

### Home Assistant command topic admission — 2026-12-09

- Original `ha_bridge.py::_connect_attempt.on_message` separates state
  messages and admits only four-part command topics ending in `/set`.
  `tests/unit/test_ha_connection.py::test_message_callback_ignores_topics_outside_command_shape`
  pins the dispatch boundary.
- Rust checks the configured namespace and the device/control/set shape
  before enqueueing. The exact device and writable TSL binding are still
  checked during dispatch. State echoes and retained commands stay out of
  the command queue. In-scope payloads use the original replacement behavior
  for invalid UTF-8. The fake broker fills a capacity-one queue only with
  the valid command sent after malformed shapes, an unrelated namespace,
  a state echo, a retained command, and a malformed payload on an unrelated
  topic.

### Supervisor cloud recovery follow-up — 2026-12-09

- Original `monitor_cloud.py::authenticate` limits automatic fallback to
  devices with a usable local configuration. `_try_cloud_recovery` retries a
  verified login and account resolution after the configured cooldown, then
  restores cloud transport without returning to fallback if post-probe MQTT
  setup fails. `tests/unit/test_monitor_auth.py` covers invalid credentials,
  exact cooldown, partial phase-one failure, and the commit boundary.
- Supervisor options now accept and persist `cloud_retry_interval`.
  The default is 300 seconds, and zero uses the poll interval. A scheduled
  probe runs only after unplanned automatic fallback with cloud credentials
  and usable local status sources. It can be cancelled during shutdown.
- A verified recovery attaches cloud status sources and refreshed TSL to
  the existing coordinator between polls. REST calls and MQTT channels use
  the account's exact device key spelling. The monitor and Home Assistant
  retain their original device key and topics. Account availability is
  seeded before MQTT, and a failed control-router rebuild affects only its
  device. Recovery checks original cache provenance before enabling writes.
- The fake API and broker tests cover local status and HA connectivity during
  a stalled login, corrected cloud identity, restored MQTT and REST reads
  and writes, HA command routing, existing rule cooldown, retry eligibility,
  and cancellation. The same recovery handoff serves the daemon and the
  integration test.

### Managed token renewal and ingress ordering — 2026-12-11

- Original `monitor_cloud.py::_token_needs_refresh` uses the strict
  five-minute boundary. Its run loop disconnects MQTT, reauthenticates the
  account, resolves devices, and reconnects. The CLI watch/TUI and Supervisor
  now schedule renewal on known expiry, including after outage recovery.
  Renewal pauses MQTT before reauthentication and keeps REST inactive during
  retry. The live REST mutex protects installation of the new token after a
  final expiry check. Existing MQTT status and control handles survive the
  connection change.
- Renewal positively revalidates configured bindings. Verified peers resume
  using the new MQTT credentials and their original logical device keys.
  Removed or changed bindings cannot start operational REST reads or writes,
  subscribe, or submit MQTT commands through the renewed session. Changed
  products need a fresh TSL and route rebuild before they can rejoin. That
  handoff remains `.34.1`, which blocks closure of the credential task.
- The fake connection lifecycle checks the strict boundary, failed login,
  unusable replacement expiry, exact original and refreshed MQTT tokens,
  old-session teardown, fresh subscriptions for the verified peer, rejection
  of a revoked peer, and normal shutdown.
- Two full-suite runs exposed a clock precision mismatch affecting
  `managed_alerts_coordinator_preserves_pre_local_mqtt_event`. The public MQTT
  cache now captures the same nanosecond timestamp as a local observation.
  APIs taking a caller-supplied millisecond timestamp still use the supplied
  value. GUR `gur-f25fcf01` passed independent original-source review and the
  full hardware-free suite passed 886 tests after the fix.

### Home Assistant discovery clear lifecycle — 2026-12-03

- Upstream `pecron-monitor/ha_discovery.py::_publish_discovery` resets current
  and command topic bookkeeping on every pass but sets its
  `_discovery_cleared` flag once per bridge process. The direct lifecycle
  contract is `tests/unit/test_ha_discovery_catalog.py::
  test_clear_then_republish_only_on_first_pass_and_resets_bookkeeping_each_pass`;
  `tests/unit/test_ha_discovery_republish.py` separately covers stale and
  current-topic publishing. Rust cleared all known retained configs on every
  `publish_discovery`, including pre-connect registration, first ConnAck replay,
  and every later reconnect.
- `HomeAssistantBridge` now tracks first cleanup per device for its process.
  The first discovery pass clears old owned topics, then marks cleanup complete
  before publishing current configs; later passes republish active configs and
  still tombstone stale topics. A failed cleanup is eligible for retry, while a
  config-publish failure after successful cleanup will not cause active
  entities to be deleted on reconnect. The add-on registers devices before
  opening its broker loop and waits for PUBACK on startup cleanup tombstones;
  queue acceptance alone cannot commit the cleanup flag. A dropped connection
  before PUBACK leaves cleanup pending so the next accepted connection retries
  the tombstones before it republishes current discovery.
- Added `src/home_assistant.rs::
  discovery_clear_once_per_process_survives_preconnect_and_reconnects`, which
  covers pre-connect discovery, first `on_connected`, a later reconnect,
  current retained config payloads, stale-topic tombstones, and command-topic
  bookkeeping. Additional contracts prove a failed first cleanup remains
  retryable and `clear_discovery_on_connect=false` keeps current configs while
  still removing stale known topics. The known-topic catalog and golden fixture
  now also clear upstream's legacy `binary_sensor/ups` retained config.
- Added an add-on fake-broker regression that drops the first connection after
  receiving a retained tombstone but before PUBACK, verifies cleanup is retried
  and acknowledged before active configs replay, then checks graceful shutdown.
  The broker continues acknowledging QoS 1 traffic through shutdown so the
  client's bounded in-flight window cannot hide lifecycle failures.
- The independent source review found two add-on edge cases after the first
  regression: HA state could be queued before an accepted CONNACK and shift
  ACK tracking after a rejected connection; `disconnect().await` could block
  before the shutdown timeout when rumqttc's queue was full. `RumqttPublisher`
  now rejects sends until ConnAck and relies on its state cache/reconnect replay
  for offline updates. Graceful shutdown uses `try_disconnect`, pumps PUBACKs,
  and bounds the whole drain to three seconds. Added fake-broker and full-queue
  tests for both findings.
- Follow-up review found a disconnect-window race between `EventLoop::clean`
  and concurrent publisher calls, plus shutdown blocking when the incoming HA
  command channel was full. `RumqttPublisher` now admits messages to a bounded
  private queue; only `run_ha_mqtt` calls `try_publish`, serialized with
  `EventLoop::poll`. ACK markers survive resumable sessions, are cleared when a
  new session is reported, and retransmitted packet IDs retain their existing
  waiter association. Confirmations fail on disconnect while packet positions
  remain reserved for rumqttc replay. Incoming command handoff selects against
  shutdown so a full channel cannot prevent graceful exit.
- Added regressions for resumed-session ACK association and full incoming
  command-queue shutdown. The sandboxed localhost run compiled tests but lacked
  socket permission; the escalated fake-broker `mqtt_` filter passed 7/7,
  including reconnect, retry, shutdown, and TLS cases.
- Verification passed after the serialized publisher changes: Home Assistant
  bridge tests 22/22, discovery lifecycle 3/3, lost-PUBACK retry 1/1,
  rejected-CONNACK 1/1, outbound-full shutdown 1/1, retransmitted ACK ownership
  1/1, incoming-full shutdown 1/1, and complete add-on `mqtt_` filter 8/8.
  GUR `.52` test gates `gate-e8866105`, `gate-94a6d759`, `gate-883d546e`,
  `gate-5c02152d`, `gate-5d5a0353`, `gate-ccb55373`, and `gate-0568c060` all
  passed against the current tree. `gate-582b5ab8` upstream comparison passed;
  the independent re-review of queue ordering, session retransmission and
  incoming-queue shutdown finished in thread
  `01a24a7d-48e3-7b81-b288-7709c487bac3`. That review confirmed the previous
  queue/reconnect/shutdown fixes, then found two additional PUBACK lifecycle
  edges: failed cleanup confirmation must block every discovery/state/command
  replay path, and a buffered old-session `Outgoing::Publish(packet_id)` must
  not claim ACK ownership after clean CONNACK and packet-ID reuse. GUR children
  `.52.1` and `.52.2` capture these separately, each with a deterministic
  fake-broker test gate (`gate-0a615c46`, `gate-93772104`) and a fresh
  gpt-6.2-sol upstream review gate (`gate-2489bb77`, `gate-6299b3b8`); both
  block `.52`. Hardware and external brokers are not involved.
- `.52.1` now uses a bridge-wide two-phase initial cleanup: every registered
  device's retained tombstones must receive PUBACK before any active configs
  are replayed. During a timeout, the add-on exits that replay worker before
  command/state subscriptions and bridge/device availability; live telemetry
  remains locally cached and deferred port/pack entities stay queued. A later
  CONNACK retries cleanup before replay. The bridge regression passed 31/31;
  the localhost add-on test held a tombstone ACK past the 5-second timeout,
  observed no MQTT output for 6 seconds, then confirmed cleanup-first active
  and deferred replay after reconnect (1/1). Add-on `mqtt_` tests passed 13/13,
  with fmt and diff checks clean. Test gate `gate-0a615c46` passed; the fresh
  gpt-6.2-sol review gate `gate-2489bb77` is pending in thread
  `01a24aa1-64dc-7712-9993-c438bfe0e4bf`.
- Fresh review of `.52.1` found a standalone-library bypass: a direct
  `publish_discovery` for device A could publish active discovery after device
  B's cleanup failed, and direct `publish_status` could still emit state,
  availability, and deferred configs. The barrier now runs bridge-wide for
  direct discovery calls too. Standalone status keeps its local cache and
  fresh-reading clock but returns before retained state/availability/deferred
  output while any registered device cleanup remains pending. Managed replay
  still caches status and defers observed ports/packs until cleanup succeeds.
  Direct `check_availability`, device offline, and bridge offline also reject
  during the barrier. `direct_library_calls_cannot_publish_while_any_initial_cleanup_is_unconfirmed`
  pins the two-device failure and those call paths. A queue-only
  `HaMqttPublisher` now fails `publish_confirmed` by default, so an embedding
  cannot accidentally claim local queue admission was a PUBACK; in-memory test
  publishers explicitly model confirmation, and the library guide documents
  the adapter requirement. The pack-slot contract now asserts no active pack
  configs escape the failed cleanup pass (two successful discovery replays yield
  10 pack configs, not the prior failure-path artifact's 15). All 33 HA unit
  tests, 18 HA state contracts, five discovery contracts, three energy
  contracts, and nine SOC provenance tests pass. The original `.52.1` review
  failed on these uncovered gaps; a fresh review of the completed fix is pending.
- `.52.2` now quarantines clean-session rumqttc events after `CONNACK`: old ACK
  ownership is cleared, `Outgoing::Publish` events are ignored while the event
  stream drains, and queued publish requests remain undispatched until the
  event loop has stayed quiet for 50ms. This follows rumqttc 0.25.1's ordering:
  buffered `state.events` are returned before it polls new requests. Resumed
  sessions do not enter the drain and continue to preserve retransmitted
  packet-ID ownership. The deterministic reused-ID regression and retained
  same-session retransmission test pass; add-on `mqtt_` tests pass 13/13, and
  the fake-broker timeout/reconnect test passes 1/1. `cargo fmt --check` and
  `git diff --check` pass. The fresh `.52.2` independent review is pending.

### Home Assistant bridge and device availability — 2026-12-04

- Compared the implementation with upstream `pecron-monitor/ha_discovery.py::_pub_config`
  and `ha_bridge.py::_connect_attempt`, `on_connect`, `_set_device_online`,
  `check_availability`, and `disconnect`. Upstream discovery attaches both
  `pecron/bridge/availability` and `pecron/<device_key>/availability` to every
  entity with `availability_mode: all`; the bridge CONNECT Will is retained
  QoS 1 `offline`, successful connection publishes retained `online`, and
  graceful shutdown publishes retained `offline`. Device freshness uses a
  strict `elapsed > stale_after` comparison, with the timer starting when the
  bridge starts for devices that have not reported; repeat status is
  deduplicated and a new reading restores `online`.
- Rust now emits those two availability entries for every discovery config,
  with the exact upstream entity catalog pinned in
  `tests/fixtures/ha_discovery/catalog.json`. The golden catalog was extended
  after its first contract run exposed that the copied Rust fixture lacked the
  upstream availability fields. `HomeAssistantMqttConfig` defaults to 600
  seconds and maps the optional validated add-on `stale_after_seconds` setting.
  The add-on config checks positive finite values. Rust bridge state keeps a
  monotonic start/last-seen clock, publishes device-online transitions only for
  telemetry/partial observations, transitions after the strict threshold,
  suppresses duplicates, and returns online on fresh telemetry. Cached-only
  snapshots do not refresh last-seen, and failed online/offline publications do
  not commit deduplication state, so later checks retry. The add-on
  checks availability once per second while its broker loop runs. Its broker
  options set the retained QoS 1 offline Will; accepted CONNACK publishes the
  retained bridge online state, and graceful shutdown waits for the retained
  offline publish before requesting MQTT disconnect. Library hosts can call
  `HomeAssistantBridge::check_availability` on their own cadence.
- The parity references include upstream
  `tests/unit/test_ha_connection.py::test_connect_attempt_configures_paho_credentials_callbacks_and_loop_in_exact_order`,
  `::test_disconnect_stops_loop_then_disconnects_without_replacing_client`,
  and `tests/unit/test_ha_audit.py::test_every_entity_follows_bridge_and_device_availability`,
  `::test_device_goes_offline_when_no_reading_for_stale_after`,
  `::test_device_that_never_reports_goes_offline_after_stale_after`,
  `::test_graceful_disconnect_marks_bridge_offline`; state publication order
  is cross-checked against `tests/unit/test_ha_state_output.py::test_enabled_energy_integrator_receives_only_observed_power_sources`.
  Rust has deterministic fake-clock coverage for a previously seen device at
  599, exactly 600, and 601 seconds, never-seen expiration, duplicate
  suppression, and fresh recovery. Fake broker tests inspect CONNECT Will
  fields, retained QoS 1 online/offline publications, graceful DISCONNECT, and
  abrupt socket loss. The abrupt-loss fake stores the broker-applied Will and
  verifies a new subscriber receives the retained offline payload. It does not
  run an external production broker. `tests/ha_discovery_contract.rs` checks every golden
  catalog entity and its availability, while rejecting a missing writable TSL
  command and comparing deferred pack entities.
- Verification on 2026-12-04: the latest focused checks pass
  `home_assistant::tests` 30/30 and the full add-on binary 40/40 (loopback
  fake-broker tests used authorized network-test escalation). The add-on suite
  includes rejected-CONNACK recovery, accepted SUBACK ordering, retained QoS 1
  Will/graceful-offline behavior, shutdown with a full incoming command queue,
  discovery retries, and SUBSCRIBE acknowledgement association. `cargo fmt
  --all -- --check` and `git diff --check` pass. No production broker, live
  Pecron service, or hardware was used.
- Six successive independent `.55` reviews found and drove fixes for: stale
  freshness/failed-transition state and queue backpressure; bridge-online retry
  and SUBSCRIBE ordering; first-start/concurrent snapshot state publication;
  rejected/timed-out SUBACK replay, failed cached-state/deferred-port retry,
  and replay-worker cancellation; and late SUBACK FIFO misassociation when a
  timed-out SUBSCRIBE remains queued inside rumqttc. The current code defers
  cached state/availability until subscription confirmation, retries rejected
  and timed-out subscriptions, retains canceled FIFO placeholders so delayed
  packets cannot satisfy a retry or later topic, cancels and awaits replay
  workers on disconnect/new CONNACK/shutdown, and retries pending state and
  discovery during availability checks. The sixth review found a source-backed
  liveness difference: upstream publishes availability after queueing command
  subscriptions without waiting for SUBACK, while Rust's per-topic barrier can
  keep every device unavailable forever if a broker rejects or omits one ACK.
  It also found that recycled packet IDs can confuse the FIFO tracker after
  repeated missing acknowledgements, and shutdown can wait on the bridge mutex
  before waking pending operations. The current source restores upstream
  queue-then-publish order, and a fake broker withholds the first command
  SUBACK, rejects the second, accepts a later subscription, and checks retained
  QoS 1 bridge/state/device-availability messages plus graceful DISCONNECT.
  Fresh `gpt-6.2-sol` review passed the implementation ordering but found that
  the remaining shutdown coverage did not hold the bridge mutex across a
  confirmed publish waiting for PUBACK. GUR child `.55.1` now adds that exact
  deterministic interleaving: shutdown rejects the pending retained QoS 1
  bridge-offline publish and releases the lock before the fake broker is
  allowed to ACK; graceful DISCONNECT then completes. Its focused add-on test
  passed 1/1, and its independent source review is pending. Parent `.55` review
  remains failed until a fresh reviewer accepts the added regression.
- `.103` tracks configurable MQTT retry cadence, `.104` tracks persistent
  managed-app TSL safety, `.105` tracks exact Rust 1.85 validation, and `.48`
  tracks retained-state seeding. These are separate parity tasks; none requires
  a live device or external broker for its hardware-free checks.

### Final documentation audit refresh — 2026-12-04

- Refreshed GUR docs task `gur-a6ab774b.5` after the `.81` add-on health
  cadence work. The checkout link checker passed all 17 Markdown files. The
  archive contract caught a broken relative link in `docs/home-assistant-addon.md`
  because `../tests/README.md` is not packaged. The guide now links to the
  included add-on reference's Build and hardware checks section; the Linux and
  Windows release archives, Windows drive-path simulation, and all 13 packaged
  Markdown pages now validate.
- `cargo doc --offline --locked --all-features --no-deps`, doc tests, and
  `cargo check --offline --locked --no-default-features --example embedding`
  passed. The TUI guide's documented command was checked with
  `cargo run --offline --locked --all-features --bin pecron -- tui --help`;
  `pecron --help` and `pecron tui --help` include the documented commands and
  options. A doc build found a public API comment linking to the private
  `select_discovery_subnet`; the comment now uses public-facing wording and the
  follow-up `cargo doc` emitted no rustdoc link warning. Rustfmt and whitespace
  checks passed. The all-features build still reports an unrelated unused
  `CloudRecoveryController::try_recover` warning.
- Refreshed `.5` automated gate `gate-aa222b6d` passed. Independent
  `gpt-6.2-sol` review gate `gate-3615c9aa` later returned FAIL in thread
  `01a24211-c014-7181-bee9-3cc9143766fd`. It found the CLI automatic-write
  statement, TUI poll interval step, and MQTT delivery confirmation claims
  inaccurate; these guide paragraphs were corrected. It also found Rust 1.85
  let-chain failures, now rewritten and tracked for exact toolchain validation
  in `.105`, plus a managed app TSL fail-closed decision lost on restart, now
  implemented with a private atomic catalog state file and restart tests under
  `.104`. `.5` remains open and blocked by `.103`, `.104`, and `.105` until the
  feature work and independent follow-up review complete.

### Managed add-on TSL persistence and Rust minimum — 2026-12-04

- The documentation reviewer traced Supervisor options regeneration through
  `AddonOptions::persist_private_config` and `prepare_devices`: malformed live
  metadata correctly selected an empty catalog in that process, but the
  fail-closed marker was not carried into a later start when the TSL endpoint
  became unavailable. `/data/control-catalog-state.json` now stores only device
  identities, validated TSL metadata, and the decision in a bounded, owner-only
  atomic file. Version 2 tracks previously known devices: a newly configured
  local-only device receives and persists upstream default controls, while a
  previously known device whose entry disappears fails closed. The loader
  strictly validates persisted TSL fields, including requiring a serialized
  `data_type` key because the general-purpose model defaults an absent key to
  BOOL for legacy caches, while preserving explicitly empty values produced
  by upstream normalization. It validates duplicate identities, cache
  provenance, and catalog state. Explicit cache
  recovery persists; a `valid_empty` state preserves the legitimate upstream
  default fallback; an outage-only fallback yields to a newly malformed cache.
  Oversized files/writes, symlinks, FIFOs, corrupted/incomplete entries, and
  write failures fail closed or report errors without hanging. Unix writes use
  mode 0600; no credentials are stored.
- Verification on 2026-12-04: `cargo test --all-features --locked --bin
  pecron-addon pecron_addon_tsl_` passed 19/19, including restart/no-write,
  valid and malformed cache precedence, per-device isolation, newly added
  device fallback, duplicate recovery, incomplete-property rejection with zero
  backend calls, round-trip of explicit empty values from upstream TSL
  normalization, valid-empty persistence, FIFO/symlink/size checks, atomic
  write failure, and Unix permissions. The full add-on binary suite passed
  41/41 with loopback-test escalation. The fifth independent gpt-6.2-sol review
  passed after the normalization fix; GUR task `.104` is closed with both
  gates passed.
- The reviewer also ran Rust 1.85 and found let-chain syntax not stabilized
  until 1.88 despite Cargo, CI, Docker, and docs declaring 1.85. Rewrote the
  reported sites in `cloud_api.rs`, `transport/selection.rs`, and `cli.rs` into
  equivalent nested conditions. The exact Rust 1.85.0 toolchain is installed
  under `~/.rustup/toolchains` even though `rustup` is not on `PATH`. Its first
  isolated all-features build hit the shared `/tmp` quota; reusing an existing
  cache with one job then exposed two additional let-chains, in `protocol.rs`
  and a test-only broker branch in `src/bin/pecron-addon.rs`. Rewrote both.
  Exact Rust 1.85 checks now pass for no-default/all-targets,
  all-features/all-targets, all-features `pecron-addon`, and the no-default
  embedding example. Rustfmt and whitespace checks pass. Both `.105` gates
  passed after independent gpt-6.2-sol review; the task is closed.

### BLE nonempty-response source short-circuit — 2026-12-04

- The upstream `monitor_polling.py::_request_status` BLE branch treats any
  nonempty `read_status()` mapping as success and continues to the next device;
  telemetry completeness only affects local-source attribution. The upstream
  regressions are `tests/unit/test_request_status.py::test_ble_success_short_circuits_other_routes`,
  `::test_ble_settings_only_payload_is_processed_but_still_short_circuits_other_routes`,
  and `::test_tcp_marks_only_telemetry_local_but_always_publishes_mqtt`.
- Rust `TransportCoordinator::poll` now records the nonempty BLE result before
  freshness or telemetry checks. It skips Wi-Fi, active Pecron MQTT reads, and
  REST for that device in the same cycle. Settings-only BLE may inspect the
  already-subscribed MQTT cache passively to preserve cached telemetry; this
  does not issue a cloud read request. Empty or failed BLE results still fall
  through to Wi-Fi/cloud. Regressions cover complete, settings-only, stale but
  nonempty, empty, and failed BLE outcomes and assert each subsequent source
  request count.
- `cargo test --offline --locked --all-features --lib
  transport::selection::tests` passed 70/70 on the host compiler; the initial
  attempted filter `transport::selection_tests` matched zero tests and was
  discarded. Rust 1.85 all-target checks, including this code, also pass. GUR
  `.65` is closed: all test/review gates passed, including an independent
  gpt-6.2-sol source comparison. The reviewer confirmed passive MQTT-cache
  reads do not issue cloud requests and cannot overwrite current BLE fields.

### Typed non-BOOL REST-to-MQTT control fallback — 2026-12-04

- The initial `.46` implementation adds REST-first routing for writable
  ENUM/INT/LONG controls and typed MQTT TTLV encoding, while leaving BOOL
  routing unchanged. Its first test run passed the named fallback case and all
  37 controls unit tests, but an independent gpt-6.2-sol review found the
  result classification did not yet match the real API boundary. Upstream
  `cloud_api.py::set_device_property_rest` returns `False` for a decoded
  non-200 Pecron envelope, after which `monitor_controls.py::send_control`
  sends MQTT. A Rust `PecronError::Api` currently stops that fallback.
- The reviewer also found that upstream treats a parseable code-200 response
  as accepted without inspecting per-device `successList`/`failureList`, while
  Rust can turn a missing/malformed matching entry into a clean decline and
  risk a duplicate MQTT write. Existing routing tests use a fake
  `Unavailable` REST backend and the typed ENUM wire test is MQTT-only; they do
  not compose real REST parsing with the MQTT route or cover INT/LONG packets.
  The `.46` gates are failed pending endpoint-aware classification and
  composed fake-HTTP/MQTT contracts for explicit non-200, code-200 acceptance,
  and transport/parse/missing-code errors.

#### `.46` implementation follow-up — 2026-12-05

- Preserved the decoded Pecron envelope code for control writes. A numeric
  non-200 envelope is a clean REST decline and may fall through to MQTT; code
  200 is accepted even when `data` has no matching device result. A later
  source review traced that upstream `set_device_property_rest` also catches
  HTTP, transport, and JSON exceptions and returns `False`; the Rust REST
  control adapter now maps those internal request failures to MQTT fallback.
  A thrown exception from the control backend/caller boundary still propagates
  without MQTT, matching the mocked upstream exception test.
- Added composed fake HTTP plus MQTT coverage for REST acceptance, explicit
  decoded rejection, and HTTP/JSON/missing-code/transport failures. Rejection
  fallback asserts the Pecron topic, QoS 1, `cmd=0x0013`, selected datapoint ID,
  and typed value for ENUM, INT, and LONG.
- Connected the transient `high_frequency_reporting` warm-up control to the
  managed replaceable MQTT session. It still requires a writable TSL property;
  REST is attempted first and a clean decline uses the TSL datapoint's typed
  MQTT mapping only when that ID is unambiguous across the full TSL, including
  read-only rows. Fake HTTP/MQTT lifecycle regressions prove enable value 3
  and cleanup value 0 take this route; a duplicate-ID case proves no MQTT
  write is sent for an ambiguous mapping.
- Latest verification on 2026-12-05: full all-feature library suite 497/497
  after the final exception-classification and collision fixes; focused
  composed REST/MQTT tests 4/4; warm-up tests 10/10; no-default-feature
  library check passed with 10 existing optional-feature dead-code warnings;
  `cargo fmt --all -- --check` and `git diff --check` passed. Upstream
  exception semantics and a warm-up datapoint collision were source-reviewed
  and corrected. A subsequent review found JSON code values `200.0` and `2e2`
  compare equal to `200` upstream; Rust now parses integral finite numeric
  spellings so these responses cannot incorrectly trigger MQTT. Focused
  regression passed. The final independent `gpt-6.2-sol` re-review passed:
  it confirmed integer/decimal/exponent code-200 acceptance, typed MQTT
  fallback after helper-caught REST failures, propagation of a backend-boundary
  exception, collision-safe warm-up mapping, and enable/restore values 3/0.
  Both `.46` gates passed and GUR `.46` is closed. No live account or hardware
  was used.

### Healthy pre-shutdown output snapshot (`.43`) — 2026-12-05

- Upstream `monitor_restore.py::_note_outputs_while_charged` observes merged
  readings only while SoC is strictly above the shutdown percentage; when a
  voltage threshold is configured, voltage must also be present and strictly
  above it. `_on_device_offline` prefers these last healthy AC/DC values over
  transient output-off values in the final low-battery packet. The upstream
  tests `test_outputs_reported_off_during_shutdown_are_not_snapshotted` and
  `test_output_turned_off_before_battery_got_low_stays_off` pin both transient
  shutdown suppression and intentional healthy OFF behavior.
- Rust `RestoreManager::observe_outputs_while_healthy` now tracks AC and DC
  independently and updates only fields present in each qualifying reading.
  Low-battery snapshots prefer each remembered value, then the matching final
  telemetry value, then OFF for an unknown switch. The remembered record stays
  available across duplicate offline notifications and failed persistence,
  then is cleared when a new online period begins. The public
  `clear_observed_outputs` hook also lets hosts discard a session explicitly.
  Restore now uses upstream `extract_soc`-style numeric conversion directly on
  raw values: nested host packet first, decimal strings accepted and truncated
  toward zero, then top-level fallback. A present null or unrecognized switch
  is remembered as OFF; empty JSON arrays/objects are false and nonempty ones
  are true. Nested host switch parsing remains a final-sample fallback.
- `tests/output_restore_contract.rs` adds regressions for healthy true/true
  followed by shutdown false/false, a healthy AC OFF transition with DC still
  ON, strict SoC and voltage boundaries, missing configured voltage, and
  clearing stale values on online. A source parity case proves healthy SoC
  `40.5` and offline SoC `3.5` use upstream truncation/precedence, and present
  null/unrecognized/empty-container output fields beat final ON values as OFF;
  nonempty containers and nested host switch values are covered too. The complete
  `cargo test --offline --locked --all-features --test output_restore_contract`
  passed 14/14; formatting and diff checks passed. The first independent review
  found and prompted fixes for duplicate offline overwrite and remembered-state
  loss after a failed save; a second found and prompted the decimal-string and
  switch-coercion corrections. Clearing remembered values on a new online
  session remains an explicit GUR acceptance safety requirement; upstream
  itself keeps the record across online callbacks, so this is a deliberate
  difference rather than a parity claim. Fresh `gpt-6.2-sol` source re-review
  passed after the stale source comment was corrected; the review confirmed
  the implementation and upstream empty/non-empty container behavior. The
  reviewer reran the 14 Rust contracts and `git diff --check`.

### Home Assistant select template parity (`.47`) — 2026-12-05

- Rust now emits the same `default(none)` then `is not none` template guard as
  upstream `_select_template` for both AC charging power and UPS charge
  threshold selects. Missing and null values render empty, preserving the
  existing selected option. The threshold discovery no longer adds
  `unit_of_measurement`; `%` remains part of each option label.
- Updated the Rust discovery catalog fixture and added
  `select_templates_keep_options_for_missing_null_and_numeric_states`, which
  covers string/integer values, missing/null inputs, option membership, exact
  templates, and the omitted threshold unit. Rust discovery contract passed
  5/5.
- Independent `gpt-6.2-sol` source review passed. It confirmed the emitted
  configs match current upstream fixture entries while retaining the Rust
  bridge/device availability fields. The reviewer rendered all 38
  integer/string option values under Jinja `StrictUndefined`; the focused
  upstream `test_ha_audit.py::test_select_templates_render_options_and_skip_missing_fields`
  also passed. The reviewer noted the separate Rust state fixture contains
  select values outside the catalog ranges; this is not part of the select
  discovery rendering contract. No live HA broker was used.

### Home Assistant retained-state cache seeding (`.48`) — 2026-12-05

- Upstream `ha_bridge.py::on_connect` subscribes to each `pecron/{dk}/state`
  topic after publishing bridge/device availability. `_on_state_message`
  ignores live echoes, unsubscribes after a retained delivery, accepts only
  JSON objects, and uses `setdefault` for each cached field. The upstream
  regressions `test_retained_state_seeds_cache_so_first_payload_is_complete`
  and `test_live_state_echo_does_not_seed_cache` pin the retained-vs-live
  distinction and preservation of current-process values.
- Rust `HomeAssistantBridge::state_topics` exposes exact configured topics;
  `seed_retained_state` applies the retained-only, registered-device,
  object-payload, per-field setdefault contract. The add-on subscribes on each
  connection after publishing bridge/device availability. Cached state replay
  waits for retained deliveries for every configured device or a 2s bound;
  state SUBACKs do not gate normal publishing, so a rejected/missing ACK falls
  back after the same bounded window rather than leaving the bridge deferred
  until reconnect. Delivery markers and queued payloads are tagged with the
  current connection generation, so a previous connection cannot satisfy the
  new connection's wait. A retained message arriving after the bound merges
  missing fields and triggers a corrective retained state publish. Retained
  payload work uses a coalescing per-device handoff to a worker so the MQTT
  event loop does not block on the bridge mutex while it must continue polling
  PUBACKs. State topic unsubscribe uses nonblocking queue admission and retries
  on the periodic tick when the bounded request queue is full.
- Added `retained_state_seeds_the_first_partial_publish_after_restart` and
  `retained_state_never_overwrites_live_fields_and_ignores_invalid_echoes` to
  `tests/ha_state_contract.rs`. The add-on MQTT fake broker now requires state
  topic subscribe/unsubscribe, sends a non-retained live echo before a
  retained object delayed 350ms after SUBACK, and starts with a pre-CONNACK
  partial telemetry cache. The reconnect sends a new retained-only marker after
  the 2s bound and verifies the corrected replay contains that marker; the
  broker also rejects the prior-session delivery set as sufficient for the new
  connection. Separate fake-broker coverage rejects a state SUBACK while live
  state and availability recover, and withholds command and state SUBACKs while
  the bounded state replay still completes.
  `cargo test --offline --locked --all-features --test ha_state_contract`
  passed 18/18, and the full add-on binary test suite passed 42/42 with loopback
  permission. The reconnected fake broker now continues reading while delaying
  the new marker to 2.2s, beyond the wait cap; it requires a markerless QoS 1
  retained timeout publish before the snapshot is sent, followed by a distinct
  QoS 1 retained corrective publish with the exact new marker. A markerless
  packet buffered until after snapshot delivery or any unexpected marker value
  fails the contract. The delayed writer waits on a oneshot sent only after the
  continuously running reader parses the markerless timeout replay, then waits
  until at least 2.2 seconds after the state SUBSCRIBE before sending the
  retained snapshot. This removes the scheduler race where the writer could set
  its delivery flag before the reader consumed an already-buffered timeout
  PUBLISH. The retained worker takes the bridge mutex before validating a queued
  payload's connection generation, so a payload waiting on that mutex is
  discarded after reconnect. `cargo fmt --all -- --check` and `git diff --check`
  passed. Fresh independent `gpt-6.2-sol` review passed in thread
  `01a24865-565f-7891-b6bb-5d0daaffbacd` after the reader/writer handshake fix;
  the reviewer ran the reconnect case normally and twice with the 650ms pause
  that reproduced the prior race. GUR review gate `gate-719475d1` passed and
  task `.48` is closed.

### Stale product-key recovery (`.42`) — 2026-12-05

- Upstream `cloud_api.py::resolve_devices` verifies the saved `(pk, dk)` first.
  If that fails, it reads the authenticated account's `userDeviceList` and
  repairs the product key using a case-insensitive device-key match. The
  corrected product key is then used for TSL and cloud operations. The existing
  upstream `test_normal_authentication_logs_in_resolves_and_sets_up_local_in_order`
  covers resolve orchestration, though it does not directly assert this repair
  branch.
- Rust now shares `cloud_api::match_account_device` between CLI `cli_devices`
  and add-on `prepare_devices_with_catalog_state`. It prefers an exact pair,
  otherwise only accepts a unique account-scoped case-insensitive device-key
  match; ambiguous and unbound devices fail closed. Setup, CLI status/monitor,
  CLI automatic-cloud recovery and add-on preparation use the same resolver.
  When recovery corrects a product key, it fetches that product's TSL and
  replaces the stale cached catalog before starting recovered MQTT.
- Added pure exact/stale/ambiguous/unbound matcher cases, a CLI device-list
  contract, and an add-on local-HTTP runtime-preparation contract. The add-on
  fake API verifies `productTSL` receives the corrected product key and that an
  unbound key remains `DeviceNotFound` in CloudOnly mode. The gated Rust command
  `cargo test --offline --locked --all-features stale_product_key` passed 2/2;
  additional corrected-product recovery contracts verify `productTSL?pk=pk`
  and datapoint ID 47 replaces the stale ID 40, and the unrelated-device
  fallback contract still passes. Independent reviews found and prompted fixes
  for first-match setup selection, a second lookup against a reduced account
  list, and select-all saving duplicate device keys which the monitor rejected.
  Setup now preserves the exact selected pair, rejects a bare ambiguous key,
  prevents configuring two rows sharing a runtime device key, and the TUI asks
  the operator to deselect duplicate rows. Monitor startup keeps the complete
  authenticated account list for its second resolution pass. Regression tests
  cover both account-list orders, exact TSL/auth-key identity, stale ambiguous
  binding, the corrected MQTT packet datapoint, duplicate-key validation and
  TUI deselection. `cargo test --offline --locked --all-features setup_` passed
  all 34 setup-related tests; focused account-selection, monitor-resolution,
  TSL identity and TUI duplicate tests passed. Independent `gpt-6.2-sol` review
  passed after all three findings were fixed; it also reports 13 CLI/add-on
  contracts and all 20 upstream auth tests passed offline.

### Final one-shot MQTT cutoff review — 2026-12-04

- The first `.100` implementation added a cache-only terminal sample after an
  executor yield. Its paused-time test passed with five requests and a packet
  delivered at 42 seconds before the 45-second sample, but independent review
  found this does not prove a strict cutoff. `Monitor::poll_once_inner`
  captures its arrival watermark after readers join; neither collector filters
  by an event-time cutoff, and CLI rule evaluation precedes the time check.
  Delayed scheduling, callback handling, or cache reads could therefore admit
  a packet after the deadline. There is no CLI final-window action-count or
  post-deadline exclusion test yet.
- Upstream references remain `monitor_status.py::status_once` (five active
  requests and a final passive sample), `monitor_cloud.py::_on_message`,
  `monitor.py::_process_data`, and
  `tests/unit/test_status_output.py::test_status_once_exact_no_data_message`.
  Both `.100` gates were failed and the fixer is implementing event-time/
  arrival-cutoff filtering plus public and CLI tests for before/after-deadline
  events, no-event bounded completion, five active requests, and exactly one
  eligible rule action.

### One-shot MQTT cutoff follow-up — 2026-12-05

- Added strict monotonic event-time filtering to both `Monitor::status_once`
  and `collect_status_with_rule_runtime`; the final passive sample takes no
  extra Pecron read. Fixed terminal samples keep the same arrival cutoff from
  `SourceEventCutoff` through the returned `MonitorSnapshot`. Upstream behavior
  remains pinned to `pecron-monitor/monitor_status.py::status_once` and
  `monitor_cloud.py::_on_message` (callback-time observation and immediate
  cache update).
- A passive probe that lands exactly on a scheduled retry now gets at most
  10ms to observe already-cached telemetry, capped by the collection deadline.
  `cli_status_collection_checks_late_mqtt_data_before_retrying` delivers MQTT
  at 6s after the 5s cache check and before the 10s retry and asserts only one
  active request.
- The terminal drain budget is centralized as
  `ONE_SHOT_MQTT_INGRESS_BUDGET`: 850ms for concurrent callback-pump drain,
  50ms for bounded processed-watermark capture, and 100ms for cache reads and
  snapshot assembly. The monitor groups device subscriptions by shared cache
  identity and reads each watermark once, so a pump commit cannot split one
  cache's device cuts. Distinct public MQTT caches keep separate per-device
  cuts; the snapshot exposes a global ordered cutoff only when those cuts
  agree. A missing global cut never becomes a fresh live ordered read. This
  preserves the 4,096-entry managed stream when a display reader resynchronizes
  after its 256-packet queue overflows.
- `cli_terminal_rules_use_the_frozen_processed_cut_after_a_late_cache_commit`
  forces a published callback to commit after the one-second drain and proves
  the final snapshot and ordered rule cursor both exclude it.
  `cli_terminal_cut_preserves_partial_mqtt_progress_after_local_only_device`
  places a local-only device first, commits packet A while published packet B
  remains pending, and proves the reserved cache-read slice makes status and
  rules include A together while excluding B. The 257-packet regression
  `cli_terminal_rules_keep_ordered_events_when_display_cache_resynchronizes`
  verifies that all accepted ordered rule events survive display resync.
  A terminal source read that never returns is marked separately from an
  ordinary MQTT request timeout; rules exclude only events for that omitted
  device while retaining the ordered stream for completed peers.
  `cli_terminal_cut_reads_one_watermark_for_shared_mqtt_cache` commits an event
  between a shared cache watermark read and device reads, proving all devices
  use the same frozen cut.
  `cli_final_cut_waits_for_mqtt_pump_and_filters_events_by_callback_time`
  still verifies one eligible action and exclusion of a late event.
- Fresh verification on 2026-12-05: the full all-feature library suite passed
  495/495; the `one_shot_` filter passed 32/32; managed CLI collection tests
  passed 15/15; retry-boundary, shared-watermark, partial-drain, late-commit,
  timed-out-peer, display-overflow, and final-window contracts passed. The
  independent `gpt-6.2-sol` upstream review passed after six parallel managed
  test runs. Upstream source/test comparison covered
  `monitor_status.py::status_once`, `monitor_cloud.py::_on_message`,
  `monitor.py::_process_data`, `test_status_output.py:204-215`, and
  `test_status_once_local_retry.py:34-68`. `cargo fmt --all -- --check`,
  `git diff --check`, and no-default-feature library compilation passed.
  This supersedes the earlier failed-review and pending-verification notes;
  both `.100` gates passed and GUR `.100` was closed.

### Upstream fixture and hardware-boundary audit (`.29`) — 2026-12-05

- The original-only audit of `pecron-monitor/tests/conftest.py`,
  `tests/contract/test_sensor_fields.py`, `tests/unit/test_ha_discovery_catalog.py`,
  `tests/unit/test_protocol.py`, `tests/hardware/config_loader.py`,
  `tests/hardware/validate_config.py`, and all `tests/hardware/*` surfaced
  these scenario groups: E1500 zero AC/DC output readings; Rust-only flat and
  nested voltage-source behavior; per-model sanitized capture coverage and
  registry validation; captured TTLV packet IDs; exact HA catalog/replay,
  deferred-port and all-pack metadata contracts; hardware config precedence,
  schema, redaction and example packaging; config-validator CLI behavior;
  offline device-result validity; failure aggregation/continue behavior in
  normal and E3800 runners; E3800 LAN eligibility; live LAN auto-discovery; and
  test collection/opt-in boundaries. Synthetic protocol fixtures must remain
  separate from real device captures; missing captures are recorded as absent,
  not fabricated.
- Filed seven child implementation tasks under `.29`, each with its own
  deterministic test gate and independent upstream-review gate (the reviewer
  instructions request gpt-6.2-sol): `.29.1` telemetry/capture/TTLV
  (`gate-9ee7a9d3`, `gate-2e2446f0`); `.29.2` hardware config/schema/redaction
  (`gate-bfa11168`, `gate-d6b9ed5d`); `.29.3` HA catalog/replay/deferred
  metadata (`gate-3571b2d3`, `gate-8cf3396f`); `.29.4` collection/CI opt-in
  (`gate-b37894dd`, `gate-21a48861`); `.29.5` injected plus explicitly
  opt-in live LAN discovery (`gate-46c223be`, `gate-9f42e002`); `.29.6`
  hardware config validator CLI (`gate-a16153a5`, `gate-deb889cf`); `.29.7`
  offline hardware runner and E3800 aggregate/eligibility behavior
  (`gate-92e7ee45`, `gate-9be1f941`). Each task cites the specific upstream
  test/source cases and Rust implementation/tests.
- Dependency direction was set so the loader `.29.2` blocks validator `.29.6`,
  LAN discovery `.29.5`, and runner `.29.7`; opt-in/collection `.29.4` blocks
  live LAN `.29.5` and runner `.29.7`. Every child blocks final parity `.25`;
  `.29` itself already blocks `.25`. No reverse edge or dependency cycle was
  added. Independent gpt-6.2-sol re-review of completeness and edge direction
  is pending in thread `01a24851-00c0-7403-8313-ce0d1da5101b`; audit gate
  `gate-33f80fca` stays open until the reviewer validates the task matrix.

### Follow-up verification and audit-gate corrections — 2026-12-05

- Fresh review-driven fixes for GUR `.60.1`: Wi-Fi/BLE single-property reads
  and writes now rebuild reverse maps from only the current TSL property, so
  valid datapoint swaps do not collide with stale startup IDs. `ManagedControlCatalog`
  now uses per-device async write leases; the lease spans rule catalog lookup
  through the routed write. Cloud recovery invalidates only previously or newly
  account-resolved selected devices, installs each recovered catalog after its
  routes/sources are ready, and keeps unrelated/local-only catalogs intact.
  Recovered INT/ENUM/LONG AC/DC/UPS aliases retain integer MQTT encoding;
  rule-originated REST writes preserve booleans and explicit numeric REST
  writes preserve integers. The latest independent review found cooldown loss
  during a missing-catalog handoff and rejection of ENUM switch aliases with
  no option metadata. Both are fixed: rules skip cooldown only when their
  target control catalog is temporarily absent, unrelated devices remain
  evaluable, and metadata-free switch ENUMs accept only 0/1 while other ENUMs
  remain strict. Added regressions for those cases and corrected a stale Wi-Fi
  test assertion (the property declared datapoint 731 but the assertion still
  expected 38). The full all-features library suite passes 518/518, including
  the new REST typing, ENUM metadata, cooldown handoff, stale-version, per-rule
  interleaving, and Wi-Fi ID checks; all-features test-target check and
  formatting/diff checks pass. Managed rules take atomic catalog/availability/
  version snapshots per rule and refresh them after awaited actions; routed
  writes reject an outdated version under the per-device recovery lease and
  roll back cooldown if no action ran. Supplemental gate `gate-aa20b668` passed
  its 6/6 managed catalog suite. Fresh gpt-6.2-sol re-review is pending in
  thread
  `01a24867-8813-7410-973c-d20020c8e33c`.
- GUR `.60.2` now tests the actual `run_monitor_mode` production path against a
  fake localhost API and temporary config, in addition to helper coverage. The
  mixed account-bound plus unbound/unrunnable case returns a snapshot for only
  the resolved device; the all-unrunnable case returns `DeviceNotFound` before
  monitor construction. `run_monitor_mode_` passed 2/2. Test-only endpoint and
  collection-window injection are excluded from release builds. The original
  helper test gate and supplemental production-path gate `gate-c10394d1` pass;
  fresh independent review is pending in thread
  `01a24867-7419-7242-a58e-205ee352618f`.
- The new HA child `.55.1` passed its deterministic withheld-PUBACK shutdown
  test and fresh gpt-6.2-sol review, then closed. The reviewer confirmed that
  the pending confirmed publisher is rejected and releases the bridge lock
  before the fake broker sends PUBACK, after which graceful DISCONNECT occurs.
  The review noted that permanently withheld PUBACK and full process-level
  shutdown remain additional stress scenarios; they are outside the closed
  child’s acceptance scope. Parent `.55` received a fresh complete review
  PASS, its stale SUBACK wording was corrected, and the parent task is closed.
- Independent re-review of the `.29` task matrix confirmed all 13 dependency
  edges point the right way and the graph is acyclic, but required explicit
  criteria for empty capture registries/per-sensor reports, the complete
  captured TTLV packet, the empty `PECRON_HARDWARE_CONFIG` override, all nine
  deferred-port goldens and split catalog inputs, exact expected-IP matching
  plus scan order/ambiguity, and E3800 guard/retry cases. These are now in
  child descriptions. Five supplemental test gates are linked: `.29.1`
  `gate-cd5587f6`, `.29.2` `gate-3c812001`, `.29.3` `gate-99018fdf`, `.29.5`
  `gate-c01809ef`, and `.29.7` `gate-5d94d462`. `.29.4` now explicitly records
  the upstream `python_files`/`collect_ignore_glob` interaction; `.29.6` points
  to the correct upstream unit-loader test path. The children remain open until
  implementation and both test/review gates pass. The latest scenario-matrix
  review identified two remaining specification issues: `.29.1` did not
  separately require the visible skip when `status_request.hex` is absent, and
  `.29.3` had a stale Rust publisher reference. The `.29.1` acceptance now
  includes the absent-capture branch and supplemental gate `gate-977fdfad`;
  `.29.3` now names `publish_deferred_packs` and uses upstream
  `tests/unit/test_ha_discovery_catalog.py` in corrected review gate
  `gate-5ffd0cff`. Fresh gpt-6.2-sol matrix review passed in thread
  `01a24851-00c0-7403-8313-ce0d1da5101b`; parent audit gate `gate-33f80fca`
  is passed. The old implementation review gate `gate-8cf3396f` still has its
  historical wrong path and remains pending until implementation review; the
  corrected supplemental review gate provides the authoritative references.

### Hardware test collection and opt-in boundary (`.29.4`) — 2026-12-06

- Upstream `pecron-monitor/tests/conftest.py` supplies the shared fixture paths,
  safe fake 16-byte auth key, config/telemetry factories, and Paho module
  mocks. `pyproject.toml` selects `test_*.py` and registers `network`,
  `hardware`, and `slow`; marker registration itself does not exclude tests.
  `tests/contract/test_sensor_fields.py` uses `skipif` when no real captures
  are registered. Python `tests/__init__.py` and
  `tests/hardware/__init__.py` support imports and package-qualified test
  helpers; Rust replaces those with explicit `tests/support` modules, fixture
  files, and Cargo integration-test targets.
- The upstream `tests/hardware/conftest.py` actively sets
  `collect_ignore_glob = ["test_*.py"]`. Overriding `python_files` does not
  disable that conftest variable, so the pytest command printed in that file
  does not collect the live scripts by itself. The upstream README's direct
  `python3 tests/hardware/test_*.py` instructions execute those scripts
  outside pytest collection. The Rust equivalent has no filename discovery:
  `pecron_hardware` and `e3800_readonly` are explicit `[[test]]` targets,
  require `hardware-tests`, and their only physical test is `#[ignore]`.
  `e3800_readonly_contract` intentionally remains an ordinary feature-free
  fake TCP contract bound to `127.0.0.1:0`; `pecron-validate-hardware` is a
  source utility, not a live test target.
- Added `scripts/check-hardware-test-boundaries.py` and invoke it from Linux
  CI. It reads resolved `cargo metadata`, asserts the complete set of
  `tests/hardware` integration targets, requires the hardware feature and
  ignored test on every physical target, keeps the loopback contract available
  and non-ignored, checks workflows do not pass `--ignored`, verifies manual
  README invocations, and checks local hardware JSON ignore rules. `tests/README.md`
  now maps the pytest fixture/marker/package behavior to Cargo, explains that
  `--all-features` compiles but does not run ignored hardware tests, and calls
  out the upstream `collect_ignore_glob`/`python_files` interaction.
- A full `cargo test --offline --locked --all-features` run passed after
  correcting two test snapshots that entered the ordered MQTT evaluator with
  no arrival cutoff despite asserting cursor-drained events. The test fixes
  only make the fake snapshots include the queued events they claim to cover;
  runtime code did not change. The run reported `pecron_hardware` and
  `e3800_readonly` ignored and executed the six E3800 loopback contract tests.
  `cargo check --offline --locked --no-default-features --tests` passed with
  existing feature-specific unused/dead-code warnings. A default
  `cargo test --offline --locked -- --list` listing omitted both physical test
  names while retaining the ordinary validator and loopback-contract targets.
  The boundary script, Markdown link checker (17 files), rustfmt, and
  `git diff --check` passed. No account, cloud, device, LAN scan, or BLE
  adapter was used.
- The first independent gpt-6.2-sol review correctly failed the checker after
  in-memory mutation probes found false passes: an extra `#[test]` behind
  `#[should_panic]`, one wildcard listener alongside loopback listeners,
  `hardware-tests` added to default features, a `.yaml` workflow running
  `--include-ignored`, docs missing the feature opt-in, and a later negated
  ignore rule exposing `devices.local.json`. The E3800 instructions also did
  not state that every enabled E3800/E3800LFP row selected by the target needs
  a LAN IP. The checker now counts every test attribute independent of other
  attributes, requires all fake listeners to bind exactly to loopback,
  self-tests the two key mutation cases, rejects the hardware feature in both
  manifest and resolved defaults, scans both workflow suffixes, matches the
  required feature and ignored flag in each documented command, and uses
  `git check-ignore` to verify effective ignore behavior. The E3800 docs now
  spell out the per-row IP requirement. A second reviewer pass confirmed the
  six original probes now fail, but found three more false passes: a trailing
  comment after an ordinary `#[test]`, an aliased `TcpListener` wildcard bind,
  and a transitive default feature alias. The checker now searches test attrs
  independent of line endings/comments, checks every `::bind` call and rejects
  aliases that do not resolve textually to `TcpListener`, recursively follows
  Cargo feature aliases, and includes internal mutation self-checks for all
  three cases. A third independent rerun confirmed all nine prior false-pass
  mutations now exit 1, the checker and Markdown link check pass, and the
  E3800 per-row IP documentation is correct. The final reviewer pass also
  confirmed the extra captured-function-pointer mutation
  (`let open = TcpListener::bind; open("0.0.0.0:0")`) returns exit 1 with the
  expected loopback error and the unmodified contract still passes the
  checker. All ten probes are now rejected, the independent gpt-6.2-sol review
  is PASS in thread `01a24a0e-c4e6-73d2-852a-03806b6aafc6`, and
  `gate-21a48861` passed. Reviewer made no repository edits and ran no physical
  tests.
- Dependency review for the next HA discovery contract found that `.29.3`
  asserts first-clear/reconnect replay semantics while the independent `.52`
  lifecycle fix is still in progress. Added the directed edge `.52 -> .29.3`;
  `.52` currently has no blockers and `.29.3` continues to block `.25`, so this
  prerequisite adds no cycle. The `.29` audit graph had 13 prior edges; this is
  a separately documented fourteenth edge.

### Offline hardware checks and runner failure semantics (`.29.7`) — 2026-12-06

- Upstream `tests/hardware/test_all_devices.py::test_device/main` returns a
  failed result for connect/empty/missing/zero-voltage cases, then continues
  across every configured device and aggregates a final process result.
  `test_e3800_readonly.py::validate_device/main` similarly retries incomplete
  reads within one 45-second deadline and continues after each device failure.
- Rust's `tests/hardware/runner_harness.rs` now supplies the common sequential
  runner and summary policy. The Wi-Fi/BLE target checks all configured local
  transports even after one transport fails, then proceeds to later devices;
  E3800 validation does the same after one device fails. Final reports contain
  only masked device-key suffixes, counts, and pass/fail state, not IPs,
  credentials, telemetry values, or raw transport errors.
- A source review caught that the generic Rust target previously accepted any
  nonempty status map. It now validates battery percentage, nonzero voltage,
  and temperature through upstream `SENSOR_FIELDS` fallback paths; zero battery
  and temperature remain valid. Added fake-map contracts cover missing fields,
  absent/zero voltage, and the upstream battery/temp fallback paths.
- E3800/E3800LFP model, LAN-IP, and auth-key eligibility is fully preflighted
  before the physical target opens its first socket. A later BLE-only E3800
  therefore fails the run before any earlier TCP target is contacted. An empty
  E3800 selection returns a clear failure without attempting I/O. The shared
  E3800 target records every selected device before invoking the read loop.
- Hardware-free contracts now pin empty/offline status, missing battery or
  temperature, absent/zero voltage, and valid zero battery/temperature; they
  cover first-device failure followed by a passing device, all-pass and
  zero-device aggregation, BLE-only late preflight, disconnect/retry after a
  nonempty incomplete response, empty responses, refused loopback connections,
  and a stalled handshake bounded by the validation deadline. A TCP unit test
  sends a deliberately truncated frame through the actual guarded write
  boundary and verifies the peer receives EOF before any frame byte.
- Intentional upstream differences: Rust parses the complete actual outbound
  frame and rejects malformed, truncated, or command-mismatched bytes before
  writing; its required voltage must be finite and nonzero, whereas Python only
  checks `voltage != 0`. Rust reports success and attempt counts but omits the
  upstream diagnostic trace of every successful command ID; the allowlist and
  rejected-write behavior remain explicitly tested.
- Verification: `cargo test --offline --locked --all-features --test
  harness_contract --test e3800_readonly_contract` passed 9 generic contracts
  and 13 E3800 contracts; focused
  `read_only_guard_rejects_truncated_outbound_frame_before_socket_write`
  passed; the `pecron_hardware` and `e3800_readonly` feature-gated physical
  targets compiled with `--no-run`. The
  hardware boundary checker, Markdown link check (17 files), rustfmt, and
  `git diff --check` passed. Fake loopback tests required network-capable
  escalation because the default sandbox returns `EPERM`; the approved run
  used only ephemeral `127.0.0.1` peers. No device, LAN, cloud, or broker was
  contacted. Final independent gpt-6.2-sol review passed in thread
  `01a24a29-ff78-7002-95d6-ca27272337c0`; GUR review gate `gate-9be1f941`
  passed and `.29.7` is closed.

### LAN auto-discovery parity (`.29.5`) — 2026-12-06, implementation complete

- Upstream `lan_scan.py::discover_devices` scans port 6607 concurrently with
  30 workers; `timeout=0.5` becomes a one-second per-candidate timeout. It
  traverses open IPs first, then configured device keys in order, waits 100 ms
  before each authenticated handshake, uses a three-second local transport
  timeout, and maps each candidate/device at most once. The hardware test
  compares every found IP with that device's configured expected IP.
- Rust's scanner now exposes an injected TCP-connect probe behind the same
  bounded candidate implementation, enabling hardware-free open/closed/timeout
  tests. Production uses the upstream 30-way concurrency and one-second
  candidate timeout, sorts open addresses, then tries candidates in ascending
  IP order and devices in configuration order with the upstream 100 ms pacing.
  Ambiguous keys claim the first matching candidate/device in that traversal;
  already matched keys and candidates are skipped. The live target's exact-IP
  comparison turns a wrong first match into an aggregate failure.
- Added a separate `lan_auto_discovery` target requiring `hardware-tests` and
  `#[ignore]`. It requires both explicit local config and
  `PECRON_HARDWARE_SUBNET`; unlike setup's optional route detection, this
  hardware target never infers the subnet. It permits only private or
  link-local IPv4 ranges of `/24` or narrower, verifies every configured
  expected IP is within scope before scanning, and uses authentication only.
  README documents timeout, traversal, ambiguity, invocation, scope, and skip.
- Added ordinary injected `lan_discovery_contract` coverage for safe CIDRs,
  exact/wrong/missing/duplicate/unknown IP results and redaction. The multi-
  device injected path now produces a wrong-IP result and a missing device in
  one aggregate check. Library tests cover timeout/open/closed candidate
  probes, 3-second connect/read/write bounds, handshake mismatch and success,
  paced failure continuation, and deterministic ambiguous traversal.
- The independent gpt-6.2-sol reviewer found that a present-but-empty
  `PECRON_HARDWARE_JSON` passed the live target's presence check; the shared
  loader then treated it as absent and could select the default fixture. The
  live target now requires at least one nonempty explicit config override, with
  injected boundary cases for absent, empty, and valid inline/path sources.
  The ordinary loader's documented empty-inline fallback remains available to
  non-live callers.
- Verification: `cargo test --offline --locked --all-features lan_discovery`
  passed 3 scanner/auth-timeout library tests and all 7 injected contracts; it
  compiled the ignored live target without running it. The hardware boundary
  checker, 17-file Markdown link check, rustfmt, and `git diff --check` passed.
  Independent gpt-6.2-sol review passed in thread
  `01a24a40-9e85-7bb2-8d91-70d605284848`; GUR review gate `gate-9f42e002`
  passed and `.29.5` is closed. No live scan or hardware was used.

### Negative eligibility race follow-up — 2026-12-05

- The latest `.60.1` review found a second cooldown race: a rule can capture a
  catalog without AC, then cloud recovery can add writable AC before
  `execute_actions` checks the captured controls. The old branch skipped the
  write before consulting the catalog version, so cooldown could be consumed
  and suppress the first post-recovery action.
- Added `RuleActionExecutor::validate_catalog_version` for negative
  eligibility decisions. `RoutedRuleExecutor` validates under the same
  per-device lease used by recovery. If the version changed, managed evaluation
  returns through the existing stale-catalog path and rolls back cooldown.
  Added `stale_missing_control_decision_does_not_consume_rule_cooldown`, which
  deterministically restores writable AC between the snapshot and the skip,
  then confirms the next event two seconds later writes AC. Gate
  `gate-4fa137e1` passed; the complete managed catalog module passed 7/7.
- Attempted the broader all-features library suite at 519 tests: 494 passed
  and 25 failed. Multiple failures report `Disk quota exceeded` while tests
  write temporary config/state files; the isolated MQTT state-action test also
  failed its completion assertion during this storage-limited run. Do not
  treat this run as a full-suite pass. Formatting and `git diff --check` pass.
  No shared build artifacts were removed. Fresh gpt-6.2-sol review is pending
  in thread `01a24867-8813-7410-973c-d20020c8e33c`.

- That review confirmed the stale negative-decision fix but found rollback
  could erase an earlier successful cooldown timestamp. The evaluator now
  restores the previous `RuleClockValue` on a stale no-action result and only
  removes the provisional entry when no earlier timestamp existed. The
  regression fires at t=100, forces a stale catalog at t=400, confirms a
  delayed t=200 event remains suppressed, and confirms t=500 is eligible.
  `managed_control_catalog_tests` now passes 8/8; fresh gpt-6.2-sol re-review
  is pending in the same thread.

### Telemetry fixture and capture contract implementation — 2026-12-05

- Implemented the open `.29.1` telemetry/capture gaps against upstream
  `tests/contract/test_sensor_fields.py`, `constants.py::SENSOR_FIELDS`,
  `helpers._get_kv`, and `tests/unit/test_protocol.py`.
- Added explicit E1500 synthetic assertions for zero AC/DC output power.
  Pinned the Rust flat `voltage` alias precedence when both flat and nested
  values conflict, plus Rust's non-positive voltage filtering; comments and
  assertions call out that upstream uses a nested-only path and returns its
  raw value. This records the behavior difference instead of treating the
  synthetic sample as evidence of real-device parity.
- Added raw/wrapped/empty/malformed capture contracts, required battery
  0–100 checks, optional upstream-path voltage 5–80 and temperature −20–80
  checks, and per-sensor coverage output. The empty real MQTT capture registry
  visibly skips real-capture assertions and reports E1500LFP, E300LFP,
  E3800LFP, and WB12200 as missing for each sensor.
- Renamed the synthetic TTLV vector to `status_request_synthetic.hex` and left
  the upstream optional real-capture path `status_request.hex` absent. The
  harness visibly skips the absent real capture without claiming parity. Its
  shared comparison helper checks frame magic/checksum, captured packet ID,
  command, full payload, and entire frame; the present branch is exercised
  with the clearly labeled synthetic vector only.
- Verification: `telemetry::tests` passed 18/18 and `harness_contract` passed
  7/7 with `--nocapture`; `rustfmt --check` and `git diff --check` passed.
  Test gates `gate-9ee7a9d3`, `gate-cd5587f6`, and `gate-977fdfad` passed.
  Independent gpt-6.2-sol review is pending in thread
  `01a249a1-24cb-7330-a77f-3ca4910e4f90`. Real per-model MQTT and TTLV
  captures remain absent and are not fabricated or claimed.

- The independent review found three additional issues. The golden comparator
  was using the transport parser on the upstream unstuffed application frame,
  which misreads valid `AA 55` packet bytes, and the hex reader did not accept
  Python `bytes.fromhex` whitespace. It now uses `parse_unstuffed_packet`,
  removes ASCII whitespace, and tests packet ID `0xAA55`. The coverage report
  now uses an exact raw-path table copied from upstream `SENSOR_FIELDS`,
  rejects nonnumeric string battery values, validates and reports every
  registered model including unexpected names, and reports known unregistered
  models as missing. Added a synthetic unknown-model fixture contract. Gate
  `gate-29038b1f` runs with `--nocapture` because Rust suppresses output from
  passing tests by default; visible skip/report output is now a recorded gate.
  Updated harness result: 9/9; telemetry: 18/18. Fresh independent review is
  pending after these corrections. The earlier `gate-9ee7a9d3` command still
  lacks `--nocapture`; the supplemental visibility gate is authoritative for
  proving the report is visible.

### Hardware config loader/schema/redaction implementation — 2026-12-06

- Implemented GUR `.29.2` against upstream `tests/hardware/config_loader.py`,
  `tests/unit/test_hardware_config_loader.py`, and
  `tests/hardware/hardware-devices.example.json`. The Rust test loader now
  accepts upstream JSON arrays as well as the existing Rust `{"devices": [...]}`
  wrapper. Upstream `auth_key` maps to Rust `auth_key_base64`; the opt-in Rust
  hardware runner intentionally retains stronger local-safety requirements:
  valid Base64 decoding to 16 bytes, a model, and a private/link-local LAN
  address or valid BLE address. It retains optional `product_key` and
  `controls` data; unknown fields are ignored in upstream list rows as in
  Python and rejected in the strict Rust wrapper.
- Implemented inline JSON precedence (`PECRON_HARDWARE_JSON`), empty-inline
  fallback to the configured/default file, explicit empty-path rejection,
  `~`, `~/`/`~\`, and resolvable `~user/` expansion, default/explicit file
  loading, and generic malformed-config errors that never echo supplied key
  material. Required
  enabled strings are trimmed before both validation and use. Disabled rows
  remain excluded from target selection; every enabled row is validated
  before a hardware test can connect. Manual Debug redacts auth and product
  keys and omits controls.
- Renamed the Rust safe sample to upstream's
  `tests/hardware/hardware-devices.example.json` filename. The Rust sample
  keeps an `enabled: false` wrapper so copying it cannot turn upstream's
  always-enabled list rows into immediate hardware targets. `.gitignore` and
  Cargo package rules exclude every JSON file in the hardware test directory
  except the safe example. `tests/README.md` explains the accepted source
  forms, intentional stricter Rust validation, precedence, trimming, and
  explicit-empty-path behavior.
- Added 13 hardware-free loader/schema contracts for wrapper/list forms,
  optional fields, type and unknown-field failures, duplicate keys, disabled
  rows, object-only row shapes, duplicate JSON keys, later-row preflight,
  trimmed values, LAN/BLE validation, auth-key and Debug/error redaction,
  inline/file precedence, empty/malformed inline JSON,
  default/explicit/missing/unreadable/empty/malformed files, no-config errors,
  and tilde expansion. Verification: all-features and default-feature
  contracts each passed 13/13; no-default-features passed 13/13 with unrelated
  existing dead-code warnings elsewhere in the crate. The all-features contract
  also passed with `HOME`, `USERPROFILE`, `USER`, and `USERNAME` all unset,
  proving UID-based current-user home resolution. With
  `PECRON_HARDWARE_CONFIG=` and inline JSON unset, the contract passed 13/13
  with the pinned empty-path error; with valid inline JSON and the empty path,
  it passed 13/13 and proved inline precedence. Physical target compile-only
  verification passed for both `pecron_hardware` and `e3800_readonly`, with no
  hardware connection. `cargo package --list --allow-dirty --offline --locked`
  included the safe example and excluded both suffixed and unsuffixed temporary
  local configs, including nested paths and upstream's root config filename.
  The independent review found and prompted fixes for serde's array-shaped
  struct rows, duplicate JSON keys enabling devices, ambiguous `~//`
  expansion, nested local JSON packaging, optional `null` preservation, and
  empty-path tests that depended on inherited inline JSON. A final review found
  that tilde fallback still depended on `USER`/`USERNAME` when both home
  variables were absent. Unix test configuration now resolves the current UID
  through `/etc/passwd`; `libc` is a Unix-only dev dependency, so production
  library dependencies and feature behavior are unchanged. The final review
  passed the loader on this Linux host, including all 13 contracts with every
  home/identity variable absent, and confirmed the earlier schema, redaction,
  preflight, and package-boundary fixes. Reviewer thread:
  `01a249bd-9b98-7cb1-a997-9ce30ddc5cfb`. The first run used the host's full
  temp directory and scratch-file tests hit its quota; rerunning with
  `TMPDIR=$PWD/target/tmp` passed. `cargo fmt --all -- --check` and
  `git diff --check` passed after the final edits.
  GUR test gates `gate-bfa11168` (12/12 contracts), `gate-3c812001`
  (explicit empty override), `gate-382d9407` (package boundary),
  `gate-2e6af2d5` (default features), `gate-aea56f97` (suffixed and
  unsuffixed/nested package boundary), `gate-f02c4266` (empty path with inline
  precedence), `gate-4bc3796d` (home variables absent), and
  `gate-28745ed5` (all home/identity variables absent) are passed. The
  independent review gate `gate-d6b9ed5d` has passed. The `.29.7` review also
  noticed that its
  E3800-specific LAN eligibility check occurs inside the connection loop; the
  shared loader still preflights all general schema before any connection.
  Keep target-specific all-device eligibility preflight in `.29.7`.

### Hardware config validator CLI parity — 2026-12-06

- Upstream `tests/hardware/validate_config.py::main` loads the common hardware
  config first, treats positional arguments as an exact `device_key` set,
  filters after loading, sorts requested keys in the no-match message, prints
  the selected count, and exits 1 when no configured entry matches. Its
  `json.dumps` output includes the auth key; the Rust utility intentionally
  redacts auth and product keys to preserve local credential safety.
- Added `pecron-validate-hardware` as a CLI-feature binary at
  `tests/hardware/validate_config.rs`. It uses the exact loader and full
  validation from `tests/hardware/config.rs`, so all enabled rows are checked
  before the requested key filter, and it contains no cloud, LAN, BLE, or MQTT
  transport calls. It prints normalized JSON and the selected count; exact
  filters are case-sensitive, repeated keys collapse, and the no-match list is
  sorted. Errors and output avoid auth/product key material.
- Added process contracts in `tests/cli_operator_contract.rs` for all-entry
  output and count, exact upstream-list and Rust-wrapper inputs, Wi-Fi/BLE
  output, auth/product-key redaction, exact filtering, sorted no-match output
  and exit 1, malformed/missing/unreadable/empty files, and an invalid
  unselected row blocking a filtered request. Parser unit contracts pin empty
  and multiple positional keys, case and leading-hyphen preservation,
  duplicate collapse, and deterministic no-match ordering. `docs/cli.md` and
  `tests/README.md` show the source invocation through Cargo and document the
  no-connection boundary.
- Independent review repeatedly probed secret leakage beyond top-level
  fields. The final renderer first uses the shared recursive sensitive-key
  redactor, then scrubs configured auth and product key string values from all
  output rows and no-match diagnostics. Secret values are gathered from every
  parsed row, including disabled rows, with raw and trimmed variants. Scrubbing
  visits ordinary nested fields, object member names, and JSON-encoded strings
  after parsing their escapes. When two sensitive member names redact to the
  same marker, deterministic suffixes preserve every metadata entry instead of
  overwriting it. The shared diagnostics redactor now classifies `product_key`
  as sensitive as well.
- Final process contracts include selected row A copying row B's auth/product
  values, disabled-row credentials repeated with whitespace in selected
  controls, secrets under innocuous field names, credential member names,
  escaped embedded JSON, a no-match key equal to a configured credential, and
  collision cases with pre-existing `[REDACTED]` names. They assert no
  configured value appears in output and that all colliding metadata values
  survive. A dash-leading key is accepted without requiring `--`, as upstream
  accepts arbitrary positional strings.
- Verification on 2026-12-06: validator parser tests passed 3/3; all-features
  `cli_operator_contract` passed 11/11; default-feature validator process
  contracts passed 4/4; and the minimal `--no-default-features --features
  cli` validator passed 3/3 (with three unrelated existing dead-code warnings
  elsewhere in the CLI/transport library). All-feature/all-target `cargo
  check` passed without warnings. The package list includes
  `tests/hardware/validate_config.rs` and the safe hardware example, with no
  local hardware JSON files. Rustfmt and `git diff --check` passed. The first
  synthetic rows exposed that upstream list form requires `lan_ip`; the test
  uses upstream-list rows for that contract and the Rust wrapper for BLE-only
  selection. Fresh independent gpt-6.2-sol review passed in thread
  `01a249bd-9b98-7cb1-a997-9ce30ddc5cfb`; GUR gates `gate-a16153a5`,
  `gate-fc22615c`, `gate-3a69dae7`, and `gate-294c3e1d` all passed. No
  physical device, cloud account, broker, LAN, or BLE adapter was used.

### Rule-state persistence and path parity — 2026-12-06

The `.24` source audit covers `pecron-monitor/monitor_rules.py::_rule_state_path`,
`_initial_rule_states`, `_load_rule_states`, `_save_rule_states`,
`_set_rule_states`, and `_rule_state_matches`. The focused upstream evidence is
`tests/unit/test_rules_boundaries.py` (path precedence and malformed/corrupt
state), `tests/unit/test_rules_multivar.py` (initial maps, named state gates,
updates, sibling preservation, and legacy migration), and
`tests/unit/test_rules_engine_state.py` (persist/reload and state/list gates).
The Rust comparison is in `src/rules.rs` (`resolve_rule_state_path`,
`RuleStateStore`, `load_rule_states`, `state_updates`, `state_matches`, and
`atomic_private_json`) plus `src/config.rs::AppConfig::validate`.

| Upstream scenario and references | Rust mapping and focused evidence | Result |
| --- | --- | --- |
| Environment path beats nested and legacy config; nested beats legacy; legacy is used when nested is absent; default sits under home. `test_rules_boundaries.py::test_rule_state_path_environment_overrides_both_config_forms`, `::test_rule_state_path_nested_config_overrides_legacy_config`, `::test_rule_state_path_uses_legacy_top_level_config_when_nested_path_is_missing`, `::test_rule_state_path_defaults_below_home_directory`. | `resolve_rule_state_path_from`; `rule_state_path_tests::rule_state_path_environment_override_wins_over_both_config_paths` and `::rule_state_path_uses_nested_then_legacy_then_home_and_skips_empty_values`. | Matches the cited precedence cases; empty and nested/legacy behavior remain pinned. |
| Empty env/config paths fall through; configured paths use pathlib `expanduser`, while the environment override is passed directly to `Path`. `monitor_rules.py::_rule_state_path` and `tests/unit/test_rules_boundaries.py`. | `resolve_rule_state_path_from`, lazy `resolve_rule_state_path_from_with`, `configured_path_uses_current_home`, `expand_home_with`, and `AppConfig::validate`; tests cover `~//`, leading `./`, POSIX backslashes, named users, unresolved tilde homes, Windows drive-like suffixes, and lazy home call counts. | Focused path/home/warning tests pass; independent reviews passed `.24.2.1` and `.24.2.2`. Native Windows execution remains for GitHub Actions. |
| `Path.home()` is platform-specific: POSIX uses `HOME`, otherwise current UID passwd; Windows uses `USERPROFILE`, otherwise `HOMEPATH` joined with optional `HOMEDRIVE`. Empty native variables and empty passwd home normalize to `/` or `.` per pathlib; unresolved literal `~` is rejected according to platform rules. | `home_dir`, `posix_home_dir_from`, lazy `os_home_dir` (`getpwuid_r`), `windows_home_dir_from`, UTF-16 `windows_splitroot_units`/`windows_join_path_units`, and `windows_build_path`; tests inject empty values, relative/drive-qualified/UNC cases, sibling profiles, bare UNC shares, Unicode drive casing, and unpaired UTF-16. | Independent `.24.3` review passed. Native Windows compilation is unavailable here (`rustup` is absent), so CI remains the platform build gate. |
| Upstream `_load_rule_states` returns configured initial state when `Path.exists()` is false, then warns on OSError/JSON decode only after existence succeeds. Stable tested false cases are missing and ENOTDIR; existing directories/read failures and valid-UTF-8 malformed JSON warn; valid non-object JSON stays quiet. `Path.open("r")` does not specify `encoding`, so upstream decoding follows Python's [runtime default encoding](https://docs.python.org/3.13/library/functions.html#open); under UTF-8, `UnicodeDecodeError` escapes the `(OSError, json.JSONDecodeError)` handler. `monitor_rules.py::_load_rule_states` and `test_rules_boundaries.py::test_corrupt_persisted_rule_state_falls_back_to_configured_initial_state`. | `load_rule_states_with_warning` first probes `fs::metadata`; warning unit covers missing, ENOTDIR, existing-directory read error, malformed JSON without payload disclosure, invalid UTF-8 propagation without warning, and valid non-object. Persistence contracts verify fallback values and Rust's explicit strict-UTF-8 constructor error. | Missing/ENOTDIR and read/JSON warning boundaries match. Rust intentionally requires UTF-8; invalid bytes propagate as `InvalidInput`. This matches upstream decode failure when Python's default text encoding is UTF-8; a non-UTF-8 upstream runtime may decode bytes Rust rejects. Independent reviews `.24.1.4`, `.24.1.6`, `.24.1.7`, and `.24.1.8` passed. |
| Initial strings/maps, Python scalar/container `str`/`repr`, arbitrary-precision JSON integers, single default state, and non-map `set_state` coercion. | `initial_states`, `upstream_truthy`, `python_integer_text`, shared `python_float_value`, `python_float_repr`, `python_string_repr`, `state_updates`; `::initial_and_set_state_values_use_upstream_python_string_conversion` and `::legacy_numeric_state_uses_python_integer_and_float_truthiness`. serde_json enables `preserve_order` and `arbitrary_precision`; floats are canonicalized to shortest binary64 before Python notation cutoffs, Unicode categories drive printable escapes. | Persistence contracts passed 8/8. Cases include out-of-range signed integers, `-0`, shortest float round-trip, `1e10000` ±inf truthiness, underflow falsey fallback, nested order, Unicode boundaries, and invalid UTF-8 propagation. Independent `.24.1.3` and `.24.1.5` reviews passed. |
| Named `state` maps require every variable; named `states` allowlists accept any listed value per variable; mismatches block. `test_rules_multivar.py::{test_state_gate_dict_all_match_fires,test_state_gate_dict_one_mismatch_blocks,test_states_gate_dict_member_fires,test_states_gate_dict_non_member_blocks}` and `test_rules_engine_state.py::{test_state_gate_prevents_rule_in_wrong_state,test_states_gate_accepts_any_listed_state}`. | `validate_rule` and `state_matches`; `tests/rules_contract.rs::named_state_allowlists_match_any_value_and_require_every_variable` and `::state_gate_requires_match_and_state_only_rules_do_not_fire`. | Existing all-match, list-membership, and mismatch contracts match. |
| Legacy/direct guard branches: when present, `state` takes precedence over `states`; scalar `state` values are Python-stringified, including list/null; `states: null` means no guard; direct strings check `default`; direct sequences check any stringified item. For named `states`, Python iterates mapping keys when an allowlist value is itself a dict. The source is `monitor_rules.py::_rule_state_matches` (`if "state" in condition` before `condition.get("states")`). The upstream named-state tests do not directly test null, list-valued `state`, scalar-string `states`, both-keys precedence, or dict-valued allowlists. | `validate_rule` skips `states` validation when `state` is present; `state_matches` implements null as no guard and uses `upstream_state_text` for `state`/sequence values. `allowed_values` converts dict allowlists to their keys. New `tests/rules_contract.rs::state_and_states_guard_forms_follow_upstream_string_and_precedence_rules` covers list/null `state`, named-map null values, direct string/array/null `states`, null array members, precedence when both keys exist, and `{"mode":{"peak":false}}` matching `mode=peak`. | Source-derived Rust contracts cover each branch. Malformed named `states` allowlists with non-iterable numeric/null values are rejected early with `InvalidInput`, matching the fact that upstream would fail while iterating but preserving a typed Rust validation boundary; `::non_iterable_named_state_allowlist_is_rejected_as_python_would_fail` explicitly tests both numeric and null. Dict-valued allowlists are iterable and match on keys regardless of their values. Updated all-features and no-default-features rules contracts passed 26/26 each; fresh independent gpt-6.2-sol review passed. |
| `run_command` payload contains the full named `states` map and sets legacy `state` to null when no `default` variable exists. `test_rules_multivar.py::test_run_command_payload_includes_states_dict`. | `ManagedRuleRuntime` command context assembly in `src/rules.rs` (`"state"` and `"states"` payload fields around 2982); `tests/rules_contract.rs::rule_command_context_contains_default_and_named_state_payload` captures `RuleCommandRequest.context` through `FakeExecutor` and checks `context.get("state") == Some(&Value::Null)`, proving the field is present. | Cross-referenced to command audit `.23.1`; updated all-features and no-default-features rules contracts passed 26/26 each, including explicit null presence and the default-plus-siblings case; fresh independent gpt-6.2-sol review passed. |
| State update persists/reloads, named updates preserve siblings, no-op writes are skipped, and atomic replacement uses an owned private temp. Upstream `_save_rule_states` uses `mkstemp` + `os.replace`; `_set_rule_states` updates memory before saving and writes a naive ISO timestamp with microseconds. | `RuleStateStore::{set,save}`, `atomic_private_json`, `open_private_temp`, `atomic_private_json_with_temp`; contracts `::named_updates_preserve_siblings_skip_noop_writes_and_save_atomically`, `::failed_atomic_replace_removes_the_temporary_state_file`, and unit collision test. | Temp ownership, no-op sentinel, 0600 mode, cleanup, and collision behavior pass focused tests. Rust intentionally stages state until save succeeds, improving failed-write retryability; `.24.1.2` review passed. Rust's `updated_at` wire text differs, but the loader ignores that field, so it is metadata-only and not claimed as exact timestamp-format parity. |

The verified dependency direction is blocker → dependent: `.24.1.1` through
`.24.1.8` block `.24.1`, which blocks `.24`; `.24.2.1` and `.24.2.2` block
`.24.2`, which blocks `.24`; `.24.3` blocks both `.24.2` and `.24`; and
`.24.4` blocks `.24`. No reverse edges or cycles were added.

The first independent gpt-6.2-sol reviews found real gaps in atomic-temp
ownership, exact Python value rendering, warning observability, configured
`expanduser`, and platform-specific home lookup. These were filed as GUR
children `.24.1.1`–`.24.1.8`, `.24.2.1`, and `.24.2.2`; `.24.3` acceptance was corrected to
match platform-specific pathlib semantics. Follow-up source reviews passed for
`.24.1.1`–`.24.1.8`, `.24.2.1`, `.24.2.2`, and `.24.3`. The refreshed `.24.1`
parent review also passed after the UTF-8 runtime-default caveat and versioned
`Path.exists()` behavior were added to the matrix. The root reviewer found
unmapped guard branches and the command-state payload; these were tracked under
`.24.4` and the separate `.23.1` command audit, respectively. After adding the
dict-key regression, explicit numeric/null rejection coverage, and the
present-null payload assertion, all three fresh gpt-6.2-sol reviews passed:
`.24.4`, `.23.1`, and root `.24`. Their test gates pass, and `.24.4`, `.23.1`,
and `.24` are closed in GUR.

The original `pyproject.toml` supports Python `>=3.9`. CPython `Lib/pathlib.py`
for Python 3.9–3.13 uses `Path.exists()` with selected-error suppression; the
CPython 3.9–3.12 source ignore lists include POSIX `ENOENT`, `ENOTDIR`, `EBADF`,
and `ELOOP`, plus Windows errors 21 (not ready), 123 (invalid name), and 1921
(cannot resolve filename). The 3.13 documentation confirms the pre-3.14 mix of
suppressed and propagated OS errors. Other `OSError` values, such as permission
failures, can propagate from `exists()` before the original loader enters its
`(OSError, json.JSONDecodeError)` handler. Python 3.14 changed these predicates
to return false for any OS `OSError`.
Rust currently treats every `fs::metadata` error as a quiet missing-state
fallback. We therefore claim exact behavior only for stable tested missing and
ENOTDIR cases; the Rust behavior is intentionally quiet for all metadata errors,
matching 3.14 and suppressing some errors that Python 3.9–3.13 may propagate.
The upstream test suite has no deterministic inaccessible-metadata case, and
root/ACL-dependent tests would not provide a portable contract.

References for that boundary: original
`pecron-monitor/pyproject.toml` (`requires-python`),
`monitor_rules.py::_load_rule_states`; CPython source at
[3.9 `Lib/pathlib.py`](https://github.com/python/cpython/blob/3.9/Lib/pathlib.py),
[3.13 `Lib/pathlib/_abc.py`](https://github.com/python/cpython/blob/3.13/Lib/pathlib/_abc.py), and
[3.14 `Lib/pathlib/__init__.py`](https://github.com/python/cpython/blob/3.14/Lib/pathlib/__init__.py); and the
versioned [Python 3.14 pathlib documentation](https://docs.python.org/3.14/library/pathlib.html#pathlib.Path.exists).
The Windows join implementation
and named-home resolution now share one UTF-16 splitroot parser; cases include
drive-relative `C:alice`, bare UNC shares, trailing `\\.` profiles, Unicode
drive casing, and homes that remain `~`. The versioned pathlib and UTF-8 policy
findings were independently reviewed against upstream after correction; all
eight `.24.1` child reviews and the refreshed parent review passed.

Final focused verification on this host: latest `cargo test --all-features
--locked --offline --lib rule_state_` passed 18/18; the no-default-feature
filter passed 18/18 (with unrelated existing dead-code/unused-import
warnings); `rule_state_persistence_contract` passed 8/8 with both all-features
and no-default-features; latest `rules_contract` passed 26/26;
`cargo fmt --all -- --check` and `git diff --check` passed. The machine has no
`rustup` executable, so no native Windows target build ran; Windows-specific
runtime validation remains with GitHub Actions. No real account state or device
was accessed.

## 2026-12-07 parity continuation

### BLE indication framing — `.4.10`

Upstream `pecron-monitor/ble_transport.py::_parse_all_packets` locates raw
`AA AA` magic and delegates frame-end/unstuffing to
`protocol.py::_ttlv_stuffed_frame_end` and `_ttlv_parse_packet`. Rust now uses
`src/transport/ble.rs::parse_indication_packets` to scan raw indication bytes
and `src/protocol.rs::parse_stuffed_frame_at` to unstuff after each candidate's
magic. This preserves a declared-length high byte `0x55` when a frame follows
noise or another frame. The `.4` crosswalk at row 1243 names the upstream
`TestIndicationCodec::test_splits_concatenated_indications_into_complete_packets`
and `::test_splits_packets_whose_payload_needs_byte_stuffing` references and
the Rust production/test symbols.

`src/transport/ble.rs::tests::ble_indication_unstuffing_preserves_magic_before_0x55_length`
uses a `0x5500` declared length at offset zero and after a control frame plus
noise, then checks an exact following frame with literal `AA 55` payload. It
also covers checksum rejection with following-frame recovery, incomplete-tail
handling, and packet-count rejection. Gate `gate-fa17d9ec` passed 1/1, all 27
BLE unit tests passed, and independent gpt-6.2-sol review gate
`gate-dce906e9` passed; GUR `.4.10` is closed. No hardware or live network was
used.

### Managed alert voltage provenance — `.77.1`–`.77.5`

Upstream `constants.py::SENSOR_FIELDS` and `monitor.py::_process_data` select
`host_packet_data_jdb.host_packet_voltage`; `helpers.py::_get_kv_single` walks
actual dictionaries. `monitor.py::_merge_device_data` keeps nonzero/nonempty
nested updates, including finite negative numbers and nonempty text, while its
early return checks exact numeric zero. This differs from Rust's positive-only
normalized display voltage and from its explicit top-level `voltage` alias.

Managed Rust alert eligibility now reads only an actual nested object when raw
source data exists. `alerts.rs::alert_voltage` rejects REST values carrying
`rest_nonnumeric:host_packet_data_jdb` and no longer reparses arbitrary JSON
strings. Declared REST STRUCT is decoded once by telemetry normalization; text,
unsupported types, double-encoded STRUCT, and JSON-string MQTT maps do not gain
managed alert eligibility. Raw-less `DeviceTelemetry` from embedding callers
retains its explicit normalized-voltage fallback.

The nested managed merge retains finite negative values and nonempty source
strings for alert selection, but numeric zero remains an accumulator
placeholder. Alert tests prove strings `"0.0"` and `"NaN"` suppress delivery
without consuming cooldown; a later valid nested value for the same device and
timestamp alerts normally. Normalized display remains positive-only: invalid
flat aliases cannot evict a cached value, fresh positive aliases update both
the public field and sensor, and fallback runs after REST metadata
re-normalization. Raw nested voltage remains independent from display voltage.
Alert numeric strings use the shared Python-compatible float parser, including
Unicode decimal digits and digit separators; zero, malformed separators and
nonfinite values remain ineligible.

Focused alert evidence is in
`tests/alerts_contract.rs::{snapshot_alert_accumulates_upstream_nested_voltage_without_changing_normalized_display,snapshot_alert_prefers_fresh_display_voltage_after_nested_negative,snapshot_alert_respects_rest_host_source_type,snapshot_alert_accepts_upstream_voltage_number_grammar}`.
Upstream references include `monitor.py::_merge_device_data/_process_data`,
`cloud_api.py::get_device_properties_rest`, `helpers.py::_get_kv_single`, and
`tests/unit/test_voltage_filter.py::{test_negative_voltage_not_treated_as_valid,test_subsequent_real_voltage_replaces_cached}`.
The complete alert suite passed 20/20 after the numeric-string case; the exact
`.77.5` numeric-grammar gate passed 1/1. The add-on shared-ingest contract
passed 1/1, and the generic non-positive voltage cache test passed 1/1.
Independent reviews and gates passed for `.77.1`–`.77.5`; all five children
are closed. The `.74 → .77` dependency is closed and points in the correct
direction. The remaining source-ordered alert findings and their evidence are
recorded below; parent review gates must be refreshed after all child fixes.

### Managed alert event provenance, cache behavior, and cooldown — `.77.6`–`.77.9`

These follow-up findings came from independent source reviews of the managed
alert path. They preserve one key upstream distinction: a newly received
source event can be alert-eligible even when its numbers equal the last event,
while a monitor poll that merely republishes cached display state is not a new
alert observation.

| Finding | Upstream behavior and references | Rust mapping and regression evidence | Gate/review outcome |
| --- | --- | --- | --- |
| Cache-only state must not send or reset episodes (`.77.6`) | `pecron-monitor/monitor_cloud.py::_on_message` invokes `_process_data` for actual nonempty bus data; `monitor_polling.py::_request_status` processes nonempty local/REST replies and does not turn `latest_data` into a fresh sample on empty/error reads. `monitor.py::_process_data` still checks alerts when a newly received packet’s values are unchanged. `monitor_alerts.py` cooldown state advances on eligible observations. | `src/transport/selection.rs` returns `last_good` when no source produces a packet and marks it `Telemetry` until `stale_after`, then `Stale`; it emits an empty `fresh_observations` list. `src/monitor.rs::to_device_status` records managed `Some(empty)` distinctly from embedding `None`; `src/alerts.rs::observe_snapshot` now skips managed cache-only snapshots before delivery, episode, recovery, or cooldown mutation while keeping the raw-less embedding path. `tests/alerts_contract.rs::managed_monitor_cache_only_polls_preserve_alert_state` drives real `TransportCoordinator` and public `Monitor::poll_once` through fresh low → ordinary cached low beyond cooldown → stale cached low → fresh identical low → fresh healthy. It asserts cached SOC 10/90 and voltage 48.2V remain present, the same-value event alerts, and fresh healthy recovers. A separate active-low trajectory proves cached healthy state does not clear recovery state. Synthetic one-second event timestamps remove wall-clock sleeps while `SourceObservation::now` still supplies monotonic and arrival stamps. | Test gates `gate-15d0dae6` and `gate-c2dce557` passed; fresh independent gpt-6.2-sol review `gate-b87fbab8` passed after an initial review required producer-level coverage, deterministic timestamps, and retained telemetry assertions. `.77.6` closed. |
| Evaluate each source’s effective alert sample (`.77.7`) | `monitor.py::_process_data` receives source data before later status/display handling, and `monitor_cloud.py::_on_message` merges and processes accumulated MQTT device state. Thus cached display backfill must not make an incomplete local/REST packet eligible, local zero-power shutdown guard applies to the current local input, and MQTT packets must use their accumulated event view in order. | `src/alerts.rs` evaluates raw or accumulated source samples rather than only the merged `DeviceStatus` display view. `tests/alerts_contract.rs::managed_alerts_follow_source_sample_shapes` covers raw Wi-Fi/BLE/REST incomplete input with cached voltage, a local shutdown frame, split MQTT accumulation, ordered low then healthy events, and replay suppression. | Test gate `gate-9ce2cc87` and independent gpt-6.2-sol review `gate-1685b8fd` passed; `.77.7` closed. |
| Apply cooldown using each event’s timestamp and strict boundary (`.77.8`) | `pecron-monitor/monitor_alerts.py` checks elapsed event time per invocation; a coalesced snapshot must not apply one collection timestamp to every source event. Existing upstream unit coverage includes `tests/unit/test_monitor_alerts.py::test_cooldown_requires_elapsed_time_strictly_greater_than_boundary` and `::test_failed_delivery_still_starts_cooldown_and_suppresses_repeat`. | Managed Rust alert processing uses each `FreshTelemetryObservation::observed_at_unix_nanos`; zero/legacy event timestamps fall back to snapshot collection time. `tests/alerts_contract.rs::managed_alert_cooldown_uses_source_event_time` pins exact sent SOC identities for same-time distinct arrivals at zero cooldown, an exact positive boundary versus +1 ms, a replay after cooldown, and a fresh legacy-timestamp event at the fallback time. | Test gate `gate-0b9a3401` and independent gpt-6.2-sol review `gate-2e4da166` passed; `.77.8` closed. |
| Keep delayed MQTT events alert-only behind a newer local display baseline (`.77.9`) | Upstream MQTT callback processing accepts new source events, but Rust’s multi-transport display arbitration additionally must avoid regressing a newer local/REST view when a cache gap is recovered late. Alert handling still needs the previously unseen source event; duplicate/replayed event IDs must remain once-only. | `src/transport/selection.rs` preserves delayed unseen events for alert consumers while marking events behind the published non-MQTT baseline as `alert_only`; these events do not enter display/HA/rule/SOC provenance. A real `MqttStatusCache` regression in `src/transport/selection_tests.rs::delayed_post_ingress_gap_mqtt_event_is_alert_only_behind_local_baseline` creates an 80% local baseline, ingress gap, delayed 10% MQTT event, and later 80% local snapshot, then proves a newer output-power MQTT delta remains display-merge eligible. `tests/alerts_contract.rs::managed_alerts_delayed_mqtt_event_is_processed_once` verifies one-time alerting with prior shared local voltage and replay suppression. `Monitor` cutoff contracts independently filter the display and alert-only event streams. | Test gates `gate-4c2fc77c`, `gate-52ebb1e7`, `gate-b9755a60`, `gate-ba130bc5`, and `gate-4d2cfa0a` passed; fresh independent gpt-6.2-sol review passed after correcting an ingress-gap bypass that had made all unseen MQTT events display-eligible. `.77.9` closed. |

The complete `cargo test --offline --locked --all-features --test
alerts_contract` suite passes 26/26 after these changes. Its three local HTTP
fixture tests require permission to bind loopback; the sandbox-only run rejects
those binds, and the authorized loopback run passes all 26. The focused
`.77.6` producer contract passes 1/1. `cargo fmt --all -- --check` and
`git diff --check` pass. The `.77.1`–`.77.9` edges all point child → parent,
and `.74` blocks `.77`; there are no reverse dependencies. Parent source and
managed-path review gates remain failed until their new child tasks are complete.

### Parent-review findings requiring .77.10–.77.12

The fresh gpt-6.2-sol review executed the original Python merge/process
functions with recording alert callbacks and found these differences after
.77.1–.77.9 were complete. It returned FAIL for both parent gates
gate-d7b04fa1 and gate-7e8810e4. Each finding has a focused test gate, an
independent gpt-6.2-sol source-review gate, and a child → .77 dependency.

| Child | Upstream evidence and observed Rust gap | Required regression and gate IDs |
| --- | --- | --- |
| .77.10 — reconcile newer MQTT accumulated alert state after ingress loss | Upstream pecron-monitor/monitor_cloud.py::_on_message merges each actual nonempty callback into latest_data, then calls _process_data with the accumulator (around lines 213–232); monitor.py::_merge_device_data keeps the updated SOC. tests/unit/test_monitor_mqtt.py::test_bus_message_merges_then_processes_accumulated_device_state covers callback accumulation/dispatch but not a subscriber losing an intermediate callback. Reviewer replayed SOC 10/48.2V → SOC-only 80 → power-only, observing upstream alert samples (10,48.2), (80,48.2), (80,48.2). Rust src/cloud/mqtt.rs builds accumulated MQTT telemetry, but src/alerts.rs::observe_snapshot currently uses fill_missing_from; stale SOC 10 already in the manager is not replaced by later accumulated SOC 80, so a power-only event can repeat a low alert after cooldown. | Add a producer/consumer contract that processes low SOC, skips an intervening healthy MQTT update during an ingress/history gap, then receives a distinct power-only event carrying the newer healthy accumulator. Assert stale low does not repeat, correct recovery behavior, replay suppression, and no regression of newer local/REST fields. Test gate gate-60437bfd; source review gate-2a747bd5. |
| .77.11 — prevent delayed MQTT alerts from borrowing future local voltage | Upstream monitor_cloud.py::_on_message merges and processes the event immediately at callback time; monitor.py::_process_data checks voltage at that point. Reviewer replayed battery 10 before any voltage, followed by later local SOC 80/52.8V; upstream callback checks only the later (80,52.8) event, so the earlier battery event remains ineligible. Rust has one undated shared map in alerts.rs::observe_snapshot; it can process a newer local sample first, then deliver an old alert_only MQTT event whose accumulated view lacked voltage, and borrow the future 52.8V. Existing tests/alerts_contract.rs::managed_alerts_delayed_mqtt_event_is_processed_once proves preceding shared voltage use but gave older/newer local samples the same voltage, masking event-time availability. | Add deterministic source timestamps and producer-level ordering: prior local voltage is usable by MQTT; an older battery event with no voltage cannot borrow a later local voltage when released late; a genuinely newer MQTT event can use it. Verify exactly-once behavior and HA/rules/display isolation. Test gate gate-a0cf5c9e; source review gate-6987e9e9. |
| .77.12 — match Python integer parsing for alert battery text | Original monitor.py::_process_data converts SOC with int() at line 171. The reviewer executed "١_٠" with nested 48.2V and the upstream callback saw SOC 10. Rust src/telemetry.rs::integer_value trims and calls parse::<i64>(), which rejects Unicode decimal digits and legal Python underscore grouping, leaving battery_percentage absent. The .77.5 grammar contract covers voltage float strings only. No upstream test directly asserts this rare battery spelling; it is derived from the Python conversion implementation. | Add source-aware alert and parser contracts for Python integer string grammar: Unicode decimal digits, whitespace/sign and valid underscore placement accepted; decimal-point, malformed underscore, and invalid strings rejected; ordinary numeric and REST-typed behavior preserved. Test gate gate-b8b9e667; source review gate-bd436c19. |

The parent review found no additional issue in runtime wiring: CLI once/repeat,
TUI, and the add-on all call AlertManager::observe_snapshot; the add-on
recording-sender contract verifies shared eligibility. It also noted the
managed partial-sample test directly drives Wi-Fi and REST while BLE shutdown
is covered separately; no distinct BLE behavior mismatch was reported.

### .77.10–.77.12 follow-up implementation (2026-12-07)

A second independent gpt-6.2-sol review found further ordering defects in the
first fixes: a missed MQTT SOC could be older than a later local SOC; local
history needed an arrival-ID tie-break and bounded checkpoint; delayed
reconstruction had to compare local and MQTT values per field; and an
alert-only accumulator needed to remain available to a later power-only packet.
The `.77.12` review also found a REST `rest_nonnumeric:battery_percentage`
marker bypass and local raw `false` shutdown handling.

Per-field MQTT callback stamps now originate in `src/cloud/mqtt.rs` while the
session decodes each callback, before either event broadcast. The session
accumulator retains the callback order `(observed_at_unix_nanos, arrival_id)`
for every raw field and attaches those stamps to each later accumulated event.
`CloudMqttIngressEvent` carries them through `run_cloud_mqtt_arrivals` into the
status cache, so a bounded broadcast gap does not make a carried SOC look as
new as the later power callback. A unit contract checks the accumulator, and a
capacity-one broadcast contract deliberately loses the SOC callback and
confirms the cache retains its original stamp on the next power-only callback.

The managed alert reducer compares each accumulated MQTT field with the
newer local/REST field order before replacing shared state. A missed or stale
accumulator no longer overwrites local SOC 80 after local voltage 52.8V is
seen, while a genuinely newer cloud SOC can still replace an older local SOC.
Delayed alert-only packets reconstruct local/REST data at the ordered event
cutoff `(observed_at_unix_nanos, arrival_id)` and overlay only MQTT fields whose
own stamps are not later than the event. Alert-only deltas also advance the
shared accumulator at their own source order, so a later power-only event can
reconcile prior MQTT SOC even when explicit field metadata is unavailable. If
such a legacy event carries an accumulated-only field absent from shared state,
the reducer seeds that field at the callback order while preserving any field
already known from local/REST. The regression covers SOC present only in an
alert-only power callback's accumulator, no voltage at that event time, a later
local voltage, and a subsequent power-only callback. The fallback handoff
regressions intentionally supply no synthetic field stamps.

The local history retains a compact baseline as detailed events roll out and
keeps a separately bounded, ordered set of late samples older than that
baseline. Reconstruction filters checkpoint fields by their individual source
orders, then merges eligible late and recent samples. A new contract compacts
520 events, delivers the only positive voltage afterward with an earlier
source time, and verifies a delayed MQTT alert at the intervening event time
can use that voltage without borrowing newer checkpoint state.

The Python-int battery selector now rejects flat REST values carrying the
non-numeric type marker. The local Wi-Fi/BLE shutdown predicate resolves the
raw first-non-null SOC and recognizes `false` as integer zero before alert
eligibility can mutate cooldown state.

Regressions in `tests/alerts_contract.rs` cover missed SOC 15 followed by local
SOC 80 and a power-only stale accumulator, same-time later-arrival local
voltage, delayed MQTT versus later local voltage, newer cloud SOC over older
local SOC, alert-only-to-power-only fallback handoff, REST/local shape
replacement in both event-time and live shared state, and 520-event history
checkpointing plus a late unique voltage. The historical shape regression
continues through a later power-only callback to ensure an erased voltage is
not reintroduced. Legacy unversioned inherited fields retain their known MQTT
callback order; when no field order is known, a candidate cannot replace a
conflicting live local/REST field. A post-replacement nested sibling can still
be seeded when no newer conflicting leaf exists.

Coordinator startup captures the process-wide MQTT arrival watermark.
Pre-start cache packets behind an already known local/REST baseline are
consumed without fresh provenance, including when their first read is delayed
until a later poll with no new local packet. New callbacks after coordinator
creation remain eligible for delayed alert-only delivery. Contracts cover
ordinary raw-cache replay and a subscription that withholds the pre-start
packet until after a local baseline.

Latest verification: `cargo test --offline --locked --all-features --test
alerts_contract` passed 39/39 with loopback access; the serial full library
suite passed 578/578 with loopback access; `cargo check --offline --locked
--all-features --tests`, `cargo fmt --all -- --check`, and `git diff --check`
passed. Focused cache-startup and historical shape-barrier regressions also
passed individually. Fresh independent gpt-6.2-sol source review passed
`.77.10`–`.77.12`: MQTT callback-time field stamps survive consumer gaps;
delayed alert-only evaluation is bounded by event-time field provenance and
shape barriers; and the managed SOC conversion follows source-first Python
integer parsing, including REST type markers and raw local `false` shutdown
handling. It compared the Rust cache/reducer and focused assertions with
`monitor_cloud.py::_on_message`, `monitor.py::_merge_device_data/_process_data`,
`helpers.py::_get_kv`, and
`tests/unit/test_monitor_mqtt.py::test_bus_message_merges_then_processes_accumulated_device_state`.
The upstream MQTT test covers callback accumulation, not a consumer losing an
intermediate callback; the Unicode SOC spelling is source-derived because no
direct upstream alert test covers it. All `.77.10`–`.77.12` test and review
gates passed, and all three child tasks are closed. A new independent audit of
the complete parent `.77` scope is in progress before refreshing its two
previously failed review gates.

### Home Assistant Energy Dashboard (`gur-1259c292.28.2`)

The app guide links to a Dashboard walkthrough covering the three derived kWh
channels, discovery metadata, the 1,800-second gap, private persistence with
an environment override, and the separate native PV counter. The Integral
helper example uses `W`, prefix `k`, hours, and the left method, then points
back to the Dashboard's entity selection. The original README's Energy
Dashboard section and `tests/unit/test_ha_energy_sensors.py` informed the
steps. Home Assistant's [Energy Dashboard](https://www.home-assistant.io/docs/energy/)
and [Integral helper](https://www.home-assistant.io/integrations/integration/)
documents confirm the current navigation and helper settings. The Markdown
checker and all three Rust energy contracts passed. Independent gpt-6.2-sol
review cleared the task, and GUR recorded both gates before closure.

### Managed output restore (`gur-1259c292.33`)

Upstream `monitor_cloud.py::_on_message` dispatches `onl_` into
`monitor_restore.py::_on_device_offline/_on_device_online`. Upstream
`monitor.py::_process_data` keeps the healthy output observation while
telemetry changes. The Rust continuous monitor forwards accepted local and
REST packets while the device poll is still in progress. The cache pumps
Pecron MQTT packets and online events to the same policy. The opt-in worker
checks the actual offline interval at event time, preserves healthy history
through duplicate online messages, and cancels attempts on a newer offline
event, loss of the MQTT stream, or shutdown. Controls use the managed
TSL-gated router and require a usable observation of the particular mismatch.
MQTT telemetry can verify the result when the write path has no synchronous
readback. The Supervisor defaults the policy to off and stores snapshots in
`/data/output-state.json` when enabled. The standalone `RestoreManager`
remains available to hosts that drive their own lifecycle.

The fake-broker contracts start the production MQTT event pump and continuous
monitor, combine healthy Wi-Fi and low-battery MQTT telemetry, and check probe
timing while a different device blocks. They exercise a short outage followed
by duplicate online packets, preservation of healthy switch state, a changed
AC with matching DC, invalid readback, and local and MQTT verification. The
Supervisor contract loads the manifest defaults and verifies private option
persistence. These cases build on upstream `tests/unit/test_restore_outputs.py`
and `tests/unit/test_restore_boundaries.py`.

Focused checks passed 20 output-restore and 7 Supervisor tests. The complete
hardware-free suite passed 894 tests with three physical tests ignored.
Independent gpt-6.2-sol review cleared the implementation after the fixes for
duplicate notifications, disconnects, invalid readback, and per-source
delivery. Both GUR gates passed before `.33` closed.

### Package verification and contributor guidance (`gur-1259c292.28.4`, `.28.3`)

Upstream's `.github/workflows/ci.yml` installs the Python package and imports
its entry point before pytest. The Linux quality job now verifies the actual
Rust archive with locked offline Cargo commands. It checks inventory before
archive creation and again from the archive, then starts the default CLI and
checks the no-default library and embedding example from unpacked files. A
deliberately broken include rule was rejected before writing an archive. The
existing desktop archive checks passed unchanged. Independent gpt-6.2-sol
review confirmed the Rust packaging contract against the upstream workflow
and `pyproject.toml` entry point and module list.

The contributor guide adapts upstream `CONTRIBUTING.md`, `llms.txt`, the
bug-report issue template, and the current test README. It covers opt-in
hardware tests, redacted diagnostic excerpts, and pull request and changelog
steps. Checkout and desktop archive Markdown links passed. CLI help, version,
and diagnostics JSON passed with an isolated empty Wi-Fi config. Independent
gpt-6.2-sol reviewed the new guide. Both tasks are closed.

### Strict Clippy gate (`gur-35ef2c2e`)

The Linux quality workflow still runs strict all-feature, all-target Clippy
before tests and the crate package contract. The lint corrections passed the
exact strict command and 894 hardware-free tests with three physical tests
ignored. The no-default library, formatting, Markdown, and hardware boundary
checks passed. Independent gpt-6.2-sol compared the changes with the pre-lint
tree and the original workflow's separate Ruff and pytest stages. Both gates
passed before closure.

### Output snapshot storage (`gur-1259c292.20.1` through `.20.5`)

The original `output_state.py` and `TestOutputStatePersistence` establish
empty reads for damaged files, isolation of bad records, required nullable
SoC, optional legacy voltage, and private atomic writes. Rust retains a
damaged whole file on mutation, emits sanitized warning categories, and only
cleans a temporary file after creating it exclusively. A canonical directory
lock covers the full transaction for concurrent in-process callers and all
filename aliases within the directory. Readers still see complete files via
atomic replacement. Warnings run after leaving the transaction. Coordinate
cross-process writes externally.

The default state path reuses the platform-aware current-user resolver used
for rule state. Tests exercise genuine Unix fallback with `HOME` unset,
literal environment precedence, configured tilde, and missing-home handling.
The Windows target is unavailable on the Linux host and platform CI remains
the validation path. All five tasks passed their independent original-source
reviews and closed; the final focused run passed 25 restore contracts and
four output-state unit cases.

### Home Assistant energy persistence and sampling (`gur-1259c292.27.1` through `.27.5`)

The original energy tracker establishes Python float conversion, the state
file and tilde conventions, and per-channel energy baselines. Rust protects
temporary-file ownership with exclusive creation, logs sanitized file-read
categories, and expands paths via the shared platform home resolver.
Continuous integration uses chronological, fresh source observations in
the supplied clock domain. Resync invalidates the affected integration
baseline. It cannot add energy from old display cache, alert-only packets,
or observations on either side of a gap. Failed persistence and publish
leave per-channel reports pending without replaying samples. The energy
unit and bridge contracts and all five independent upstream reviews passed.

### Home Assistant state and discovery (`gur-1259c292.26.1` through `.26.3`, `.21.1`, `.21.2`, `.21.2.1`)

The original `ha_state.py` contracts establish the power alias order and
aggregation, Python's binary-float rounding, and per-pack payload defaults.
The bridge now derives displayed power from fresh deltas, retains known
pack-equipped totals across suppressed zeros and resync, and can backfill
unknown fields during resync. Rounding was compared against 4,832 Python
results, with regression coverage for zero power, small voltages, and native
and derived energy. Connected pack rows use zero defaults for omitted
voltage, current and temperature. Detached rows publish null.

Discovery requires coherent TSL access before creating an UPS command
topic. A read-only UPS definition becomes a binary sensor. WB12200 retains
the six upstream power and configuration entity payloads and keeps its
beep unique ID and state mapping. Home Assistant 2026.12.2 requires a
command topic for an MQTT switch, so the original state-only switch is
migrated to a binary sensor. The retained switch config is cleared before
the replacement on connection and replay. The discovery contracts cover
both UPS directions, duplicate WB replay, delivery of beep ON and OFF,
and a PPS alias that starts with WB. The current full suite passed 916
tests with three physical tests ignored. All independent reviews passed.

[Home Assistant MQTT binary sensor](https://www.home-assistant.io/integrations/binary_sensor.mqtt/)
and [MQTT switch command requirement](https://www.home-assistant.io/integrations/switch.mqtt/#command_topic).

### Managed alert minutes and device labels (`gur-1259c292.19.1`, `.19.2`)

The original `monitor.py::_process_data` and
`monitor_alerts.py::_send_alert` default absent remaining time to zero
and apply the five-minute, above-50% correction only to local observations.
Managed Rust notices preserve signed integer values and Python-style
division. Malformed estimates emit unknown text and webhook null. The
embedding API still accepts absent values independently. The alert contract
uses synthetic MQTT, REST, Wi-Fi, and BLE telemetry and a local HTTP receiver
to assert the actual JSON body.

The configured-binding path preserves the distinction between a missing
account display name and an explicit `Unknown`. The monitor uses the
verified or catalog label when available, then the account label or
configured name on applicable fallback paths, and the device key if needed.
The account-list branch retains Rust's preference for a supplied device
name over a product name. Seven fake cloud rows exercise these paths
through real monitor snapshots and a recording alert sender. Both independent
original-source reviews passed. The full suite passed 918 tests with three
physical tests ignored.

### Incomplete managed alert destinations (`gur-1259c292.19.3`)

Upstream checks each destination's required fields before sending and
continues with valid channels. Managed CLI and TUI loading can proceed
with invalid optional destinations. The alert manager receives an effective
configuration with the offending flags disabled. Supervisor applies the
same validation before persisting its private effective configuration.
Invalid URLs and credentials are never passed to the sender. Warnings
identify the channel and issue without URL or credential contents. Explicit
configuration validation and setup saves remain strict. The CLI contract
executes a real one-shot REST status and webhook against fake HTTP services.
Supervisor contracts exercise each channel, unsafe URLs, surviving deliveries,
and cooldown through a private config round trip. The full suite passed 920
tests with three physical tests ignored, and the independent review passed.

### Rule schedule and command string parsing (`gur-1259c292.23.5`, `.23.4`)

The original `monitor_rules.py::_in_time_window` parses unpadded time
components and uses a start-inclusive, end-exclusive window. Rust accepts
one or two decimal digits per civil time component and validates hour and
minute ranges before configuration can run. Exact schedules still use
`HH:MM`. The rule contract tests the engine at both boundaries and the
cross-midnight, equal-bound, and invalid cases described by upstream
`test_rules_compound.py`.

The original `_run_rule_command` uses default POSIX `shlex.split` and
hands the resulting argv to the process directly. Rust keeps literal
backslashes inside double quotes except for escaped quotes and
backslashes themselves. Whitespace, quoted empty arguments, literal shell
syntax, malformed strings and typed arrays are checked by a recording
executor. A small generated corpus of 11,111 inputs matched Python's
parser. Independent original-source review also corrected an earlier
audit claim about executable resolution. The CLI and Supervisor install
the standard shell-free process executor, which uses normal PATH lookup
for a bare executable name.

### Definite rule control declines (`gur-1259c292.23.3`)

The original `monitor_controls.py::send_control` can exhaust its available
routes and return false. The original `monitor_rules.py::_evaluate_rules`
then continues its fixed AC, DC, UPS, state and command sequence. Rust's
managed rule engine distinguishes route exhaustion and a terminal
read-back mismatch from an applied action. It reports the affected
action and runs the remainder. A raised transport error or indeterminate
MQTT publish still ends the current rule without repeating that write.
Later rules can run, and the attempted rule's cooldown remains consumed.
The embedding trait offers the typed result with an adapter for existing
implementations. The older concrete methods retain their previous return
values. The routed regression checks managed and legacy paths against the
original boundary tests through synthetic backends and a recording command
executor. Independent source review passed.

The resulting all-feature suite passed 923 tests. Three physical tests were
ignored, and strict Clippy, formatting, Markdown links, and test boundaries
passed.

### Managed rule host-voltage gate (`gur-1259c292.23.2`)

Upstream `monitor.py::_process_data` selects the raw nested host voltage
from `SENSOR_FIELDS` before calling the direct rule evaluator. Rust now
checks the same field before managed rule dispatch. Local and REST events
use their own source packet, and MQTT uses the ordered accumulated view.
A display alias cannot supply eligibility for a packet with valid SOC and
missing or zero host voltage. Malformed readings replace older raw
values and suppress actions until recovery. The deliberate post-gap
exception allows a fresh MQTT power observation with stale SOC to drive
power conditions. A flat voltage cannot lift that restriction, and
restored SOC returns the source to the normal gate. Focused tests cover
no writes, state changes or cooldown consumption on skipped samples.
Independent original-source review passed, and the full suite passed 924
tests with three physical tests ignored.

### CLI device selector precedence (`gur-1259c292.18.2`)

The original `pecron_monitor.py::select_device` checks the exact
case-insensitive key before checking the name and refuses a multiple match.
Rust uses those same first two tiers across bound listing, configured
selection, and monitor/cloud fallback. Rust continues to offer substring
matching when both exact tiers are empty. Partial reads can return
multiple devices, while writes require a single explicit match. The
authenticated fake account test exercises configured aliases and key
collisions and verifies that failed write selection stops after login
and account listing. Independent review covered the original
`test_cli_device_selection.py`.

### Operator shutdown signals (`gur-1259c292.18.3`)

The original `pecron_monitor.py` registers SIGINT and SIGTERM before
authentication and unwinds the monitor to run cleanup.
`test_cli_device_selection.py` exercises prompt SIGTERM exit and
`test_monitor_run.py` verifies MQTT and Home Assistant cleanup.
The Rust CLI now owns a shared interrupt signal across the cloud
startup reads, startup automation, live polls, one-shot collection,
alert output, and dashboard. Cleanup waits for reporting reset and
the owned cloud MQTT session to stop. The channel-based embedding API
keeps its existing between-poll shutdown behavior.

Injected tests interrupt a stalled cloud login, active or sleeping polls,
and a reporting-enable operation with a pending reply. The local Unix PTY
checks hold the fake Wi-Fi handshake open during SIGINT to `status`
and SIGTERM to `monitor` and `tui`. All three exit promptly; the TUI
leaves the alternate screen and restores the saved terminal attributes.
Independent source review verified the cloud and terminal cleanup paths.

### Probe original values and dispatch (`gur-1259c292.17.1`, `.17.2`)

The original `monitor_controls.py::_normalize_probe_readback` accepts
numbers, decimal text, and named booleans. Rust uses one bounded
normalization path for the original and candidate readback, with exact
truncation at signed integer boundaries and Python-compatible decimal
characters and separators. An exact advertised textual enum can retain
its wire value. Malformed, nonfinite and out-of-range originals prevent
candidate writes.

The original probe restores in `finally` after entering its candidate
loop. The Rust router checks cancellation before the initial read and
before each candidate route. It validates that a route can encode the
original without a preliminary write. A backend's explicit unsent
result clears that attempt's restoration obligation. Indeterminate
REST responses keep the obligation. MQTT probe writes allow encodable
integer values beyond the advertised catalog while ordinary writes still
enforce the catalog. Focused tests exercise the no-write and restoration
paths, and independent reviews compared the original interruption and
coercion tests.

### Nested probe readback and owned cleanup (`gur-1259c292.17.3`, `.17.4`)

The original recursive lookup checks the exact key at each level before
descending ordered objects and arrays. A null exact field masks deeper
values within its branch. The REST probe builds an ordered property map
before lookup, ignores empty rows, applies the last accepted duplicate,
and decodes declared JSON structures once. Wi-Fi and BLE probe reads
use their current status packet. Ordinary reads and local wire ID
verification keep their original paths.

The original probe's `finally` block restores after candidate attempts
when interrupted. Rust now owns each probe in a bounded worker.
Dropping the awaiting future or the explicit operation handle signals
cancellation. Cleanup waits for the in-flight candidate attempt and
restores once when needed. An independent observer can distinguish
initial failure and unconfirmed restoration without transport error
details. The handle returns the original typed error when awaited.
Tests abort during candidate I/O, settling, and readback, and verify
drop before dispatch produces no write. The host must keep runtime and
transports alive and await completion before writing to that property.

### Numeric REST write outcomes (`gur-1259c292.106`)

The original `monitor_controls.py::send_control` tries REST first for ENUM,
INT and LONG controls. `tests/unit/test_monitor_controls.py::test_non_bool_rest_exception_propagates_without_mqtt_fallback`
requires an exception from the REST helper to stop the sequence. The real
`cloud_api.py::set_device_property_rest` catches request and decoding errors
and returns `False`, so the monitor can republish after a POST was processed.
Rust propagates HTTP, transport and decoding errors from the concrete REST
adapter. A decoded command decline or a managed session without a REST route
still allows MQTT fallback. An unfollowed redirect cannot supply a command
decline. A connection error alone cannot establish that a
POST was unsent when an injected HTTP client can follow redirects. HTTP 429
and decoded quota codes 4026 and 429 return `RateLimited`.

The loopback regression captures the complete command POST before dropping
the connection or sending a malformed, missing-code, HTTP error or quota
response. It pairs the REST adapter with a connected fake MQTT session and
asserts zero publishes. Separate decline tests verify the exact MQTT topic,
QoS and typed payload for ENUM, INT and LONG controls.

### Product changes during token renewal (`gur-1259c292.34.1`)

The upstream `monitor_cloud.py::run` calls `authenticate` before
`connect_mqtt` each time credentials need renewal. `authenticate` resolves
the device list again. `cloud_api.py::resolve_devices` looks up the account
list on a failed binding check and requests TSL for the corrected product.
`tests/unit/test_monitor_auth.py::test_normal_authentication_logs_in_resolves_and_sets_up_local_in_order`
checks authentication sequencing. `tests/unit/test_monitor_run.py::test_token_refresh_preserves_force_offline_and_reconnects_before_poll`
pins that ordering and checks that init rules run only at startup.

The managed renewer pauses cloud I/O, re-resolves the account bindings and
requests fresh TSL for a corrected product. A malformed catalog keeps the
verified telemetry route usable with an empty control catalog. The CLI
and Supervisor install the REST route, status sources, and control metadata
before the shared client activates refreshed credentials. Both preserve the
monitor identity and local status adapters, and the Supervisor updates the
existing Home Assistant discovery identity. Pending handoff keys are
reconciled on retry even when the replacement token expires and the next
attempt sees the original binding again.

MQTT keeps the existing event consumers across reconnect. Credentials,
verified publish topics and subscription metadata share one generation.
A packet encoded for an earlier product is rejected before admission.
Only changed devices have old cloud telemetry withdrawn from the MQTT
and coordinator caches, accumulated rule and alert inputs, and Home
Assistant state. The matching route floor rejects delayed cloud events.
Unchanged peers retain their data, and rule engine state, alert cooldowns,
and cumulative energy counters survive the handoff.

The corrected-product gate tests retained and revoked peers, a 40→47
datapoint change, malformed TSL, old commands queued across reconnect,
shutdown during product verification, and expiry after a host handoff.
It also exercises the CLI rule route and the Supervisor's existing Home
Assistant command topic using fake Pecron HTTP and MQTT connections.

The parent renewal gate (`gur-1259c292.34`, duplicate `.61`) retains the
strict five-minute lead for tokens with a known deadline. The original
`cloud_api.py` supplies zero when the initial JWT omits `exp`, so Rust now
rechecks an expiry-less startup token after 60 seconds instead of ending
renewal. Refreshed credentials still need a usable expiry before either
cloud transport can activate. MQTT device and TSL lookups prefer exact
keys and permit a case-insensitive alias only when it is unique.

Final Linux verification passed 949 tests with three physical tests
ignored. Strict all-target Clippy, formatting, Markdown links, and the
hardware test boundary passed. Independent source review passed for the
corrected-product task, its parent renewal task, and the duplicate finding.

### Final switch status after a one-shot write (`gur-1259c292.18.5`)

The original `monitor_status.py::one_shot_command` applies AC before DC
and requests fresh status once after both commands. Its output shows both
switches. `tests/unit/test_cli_device_selection.py` covers the selected
write command's dispatch into that workflow. The Rust `run_set` already
validates selection and confirmation and keeps the same write order. Its
control results report transport acceptance or per-write verification.

The final observation should run after the last successful alias write
and before shutting down the selected device's control runtime. Read both
switches from one fresh status response per attempted route and use the
existing transport priority. An MQTT status request must ignore cache
observations stamped before the write finished. Give the observation a
bounded deadline, render missing fields as unavailable, and preserve the
existing JSON control-result array. Tests should pin the write order, the
single post-write read on the successful route, and acceptance with no
observed switch value.

The command now prints a separate observation for human-readable `--ac`
and `--dc` writes. It shares the write runtime's transport and metadata.
REST and local reads use one status operation per attempted route. MQTT
initializes a cursor before issuing one read request and uses only later
packet deltas, so an earlier cached switch cannot fill an unknown result.
The REST, MQTT and encrypted BLE gates passed. The Linux all-feature run
passed 952 tests with three physical targets ignored, and independent
review confirmed the request ordering and unchanged JSON receipts.

### TSL-typed output aliases (`gur-1259c292.16.1`)

The original `monitor_controls.py::set_ac`, `set_dc` and `set_ups` forward
their exact codes and boolean arguments to `send_control`. The selected
TSL determines the packet type and route order. The original tests
`test_aliases_forward_exact_control_codes_and_values` and
`test_non_bool_types_bypass_local_and_use_rest_first` cover that dispatch.
Rust public aliases and CLI `--ac`/`--dc` now reuse the typed switch path.
Numeric TSL switches send JSON booleans to REST and numeric 0 or 1 to MQTT
after a decoded REST decline. Native BOOL aliases retain local priority and
verification. Explicit property writes keep their supplied value type.

Alias preflight rejects conflicting rows and invalid writable access.
For a combined AC/DC command, both values are validated against the chosen
product's catalog before either can be written. Synthetic REST and MQTT
tests cover all three alias codes and assert the selected datapoint tag
and numeric byte on the fallback packet.

### Numeric Home Assistant command spellings (`gur-1259c292.16.2`)

The original `monitor_controls.py::_ha_command` treats bare AC charging
power values from 0 through 10 as indices. A percent suffix or a bare
value above 10 uses integer division by ten. The result must be in the
0–10 index range. UPS thresholds accept a bare integer or percent suffix
from 30 through 100 without converting to an index. Upstream unit tests
`test_ac_charging_power_dispatch_ten_percent`,
`test_ac_charging_power_dispatch_fifty_percent`,
`test_ac_charging_power_dispatch_raw_index_fallback` and
`test_ups_charge_threshold_dispatch` exercise those paths.

The Rust bridge resolves only registered TSL-writable command topics.
For these two controls, exact valid options take precedence. Legacy
numeric fallbacks must resolve to an advertised option, and normal
TSL validation still checks writable access and the value range or step.
The shared Python-compatible integer parser accepts decimal characters and
digit separators. Only a single trailing percent sign is accepted. The
Supervisor fake dispatch gate covers `59%` for index 5, the distinction
between `10` and `10%`, and refusal of invalid, read-only or unknown
commands before backend invocation.

### Legacy warm-up duration (`gur-1259c292.13.1`)

The original `monitor_cloud.py::run` reads `high_freq_warmup_seconds`,
defaults to 60 seconds and starts warm-up only when MQTT is present and
the duration is positive. `tests/unit/test_monitor_run.py` exercises active
warm-up and runs with zero to disable it. Rust now accepts the legacy key
in YAML and JSON. Serialization uses `high_frequency_warmup_seconds` and
validation retains the 0–3600 second range. If both spellings are supplied,
deserialization fails before any cloud operation. The dry managed CLI gate
observes no writes at zero and values `3` and `0` for a positive window.

### Supervisor reporting warm-up (`gur-1259c292.13.2`)

The upstream monitor enables reporting after init rules and only with its
Pecron MQTT client. `tests/unit/test_monitor_run.py` covers timed reset and
`tests/unit/test_model_behavior.py` covers the E3600 and E3600LFP exclusions
and values `3` and `0` with verification disabled. Supervisor now launches
the shared Rust warm-up session in a background task after init rules and
requires a startup MQTT connection. The shared policy skips known-offline
and ineffective models. The Supervisor setting defaults to 60 seconds.
Zero disables it, and the schema and runtime validate the 3600-second limit.
Status polling and the Home Assistant broker run independently of warm-up.
The shutdown path signals the worker and waits for its reset attempts
before stopping cloud renewal or the MQTT runtime.

The fake Supervisor tests cover a disconnected startup, disabled policy,
typed enable/reset requests, model and offline skips, a declined enable,
ordinary expiry and early shutdown. If a token renewal has already paused
both cloud routes before a reset, cleanup can report a failure. The gated
follow-up `gur-caa894ff` tracks coordinating that overlap in both hosts.

### Reporting reset across credential renewal (`gur-caa894ff`)

The original `monitor_cloud.py::run` resets a due warm-up before checking
for token refresh in the same iteration. The managed Rust hosts now let
renewal request an early end to warm-up and wait for its bounded cleanup
before pausing REST or MQTT. The cleanup task owns the lease through the
last reset attempt, including when the host drops the session. An
in-flight enable settles before renewal-triggered cleanup. A lost REST
reset response is terminal and does not trigger a second write. Binding
verification and replacement still run before the new cloud routes resume.

The fake Pecron HTTP and MQTT regression tests suspend the reset, check
that local polling and the old broker stay usable, then allow re-login.
They cover an accepted reset, a lost response, and corrected, revoked, or
failed renewal. A paused-clock test verifies that a stalled reset releases
renewal at the ten-second per-device deadline. The Linux all-feature suite
passed 963 tests, with three physical tests ignored.

### Shared managed BLE sessions (`gur-1259c292.16.3`)

`monitor_polling.py::_setup_local_transports` stores one BLE transport per
device. `monitor_controls.py::send_control` uses it while connected, then
falls back to local TCP or cloud. The upstream tests
`test_bool_ble_success_short_circuits_every_later_route_and_forwards_verify`
and `test_bool_ble_failure_reconnects_tcp_then_tcp_success_short_circuits_cloud`
pin that order and verification flag. Rust managed CLI and Supervisor now
create one BLE session per device and pass it to the status and control
adapters. Supervisor reuses it when rebuilding routes during recovery or
renewal. One-shot control retains on-demand connection behavior.

The session holds an operation lock through the write and its verification
readback. A cancelled operation requires disconnect before reuse. A managed
command leaves reconnection to status polling. The current status TSL and
the verified control mapping are each installed under the lock on use.
The strict fake peripheral rejects a second simultaneous connection and
exercises parallel status and control, unaffected peer devices, cancellation,
reconnection, and honest mismatch when an explicit override is absent from
the readback.

### Bounded Wi-Fi rediscovery (`gur-1259c292.14.5`)

`monitor_polling.py::_rediscover_device` keeps the active TCP transport
unless discovery finds an authenticated, different address.
`tests/unit/test_request_status.py::test_rediscover_device_replaces_transport_and_preserves_model_read_timeout`
checks that replacement keeps model-specific status settings. Rust now
keeps the current adapter and skips persistence for a same-address match.
A changed address remains active even if saving it fails. Pinned routes
stay scan-free. The Rust scan cooldown also applies while an address is
missing, including after a no-match result or a timed-out scan.

The paused-clock tests cover the first scan, the exact retry boundary,
and factory and persistence calls for unchanged and changed addresses.
The TCP catalog regression runs against two loopback addresses to exercise
a genuine change and check that the replacement uses the current catalog.

### Wi-Fi failed-connect cooldown (`gur-1259c292.14.4`)

`monitor_polling.py::_connect_local` skips a retry less than one second
after the start of a failed connection attempt and clears the failure
count after a successful handshake. Upstream exercises both paths in
`tests/unit/test_request_status.py::test_connect_local_cooldown_and_exception_are_contained`
and `test_connect_local_tracks_failures_and_reconnects_fresh_after_cooldown`.
Managed Rust status reads and explicit probes now use the same per-device
monotonic cooldown. A skip leaves the connect streak intact and returns
control to the route selector so cloud fallback can proceed. A successful
handshake clears the streak even if the following read fails. A busy
session does not count as a failed connection. Five real failures retain
the existing rediscovery behavior, and a different verified address can
be tried immediately.

Paused-clock tests exercise the same client at 999 ms and 1,000 ms,
independent devices, cloud fallback, consecutive successful connections,
and the five-failure threshold without counting suppressed attempts.

### Per-device BLE opt-out (`gur-1259c292.14.2`)

`monitor_polling.py::_setup_local_transports` checks explicit `ble: false`
before considering `ble_address`. Rust now retains the three preferences
in `ConfigDevice::ble_enabled`. An absent flag follows the saved address,
`false` disables BLE, and `true` permits discovery by identity. Config save
and reload retain the preference and the address. CLI setup writes `true`
for eligible discoveries or BLE-only setup and leaves an explicit opt-out
intact. CLI `--no-ble` still applies to the entire run. Supervisor's schema
uses an optional boolean so an old device entry can omit the flag.
[Home Assistant option schema](https://contributors.home-assistant.io/apps/guides/options/#options-and-schema)

Both hosts use `ConfigDevice::uses_ble` when installing routes, including
managed control rebuilds. CLI offline feasibility and diagnostic output use
the same rule. The config regression checks all six flag and address
combinations across YAML reload. The CLI and Supervisor regressions check
the disabled route through control and monitor assembly without Bluetooth
hardware. Synthetic setup discovery and parsed Supervisor options directly
exercise those entry points as well.

### Multi-packet retries restart at BLE (`gur-1259c292.14.3`)

`monitor_polling.py::_request_status_with_local_retries` retries incomplete
multi-packet stations with a configured Wi-Fi route while cloud MQTT is
absent. Each retry invokes `_request_status` again. A nonempty settings-only
BLE response stops that attempt before Wi-Fi and leaves collection
incomplete. Upstream tests pin that short-circuit in `test_request_status.py`
and the targeted cadence and completion checks in `test_run_local_retry.py`.

The Rust coordinator restarts the local route at BLE on each eligible
attempt. It keeps the same ten-second retry interval and caps scheduling
at the smaller of 45 seconds and the poll interval. A Wi-Fi-only route
retains its existing retry loop. With both sources, each pass tries Wi-Fi
at most once, after BLE yields no data. Settings and their packet provenance
are retained across passes, and fresh operating telemetry ends the retry.
The paused regression checks exact call order and timing, settings retained
with later Wi-Fi voltage, and single attempts for completed stations,
non-multi-packet models, and stations without Wi-Fi. An additional case with
configured MQTT checks that the BLE short-circuit stays passive.

### Local keys during authenticated startup (`gur-1259c292.14.1`)

`monitor_polling.py::_setup_local_transports` fetches a missing key when
an eligible device has an active account token. The Wi-Fi and BLE adapters
can use the same key. Upstream tests `test_fetches_auth_key_from_cloud_if_missing`
and `test_no_auth_key_no_token_skips` in `tests/unit/test_local_fix.py` cover
the initial Wi-Fi cases. Rust automatic startup now resolves the verified
account binding first, requests the key through `getAuthKey`, and stores it
on the runtime device record used for status and control. The configured
file is untouched. Devices with a cached key, no local route, no verified
binding, no token, or a mode without both cloud and local routes do not
make this request. Empty values are treated as missing. Failed lookups
leave cloud and other devices usable.

The HTTP regressions check successful and malformed keys, a missing
endpoint, the mismatched configured product versus verified cloud product,
cached credentials, CLI offline and REST-only exclusions, and creation of
a local status or control adapter from the fetched key. Recovery after an
offline start has separate acceptance tests and an upstream review gate in
`gur-7e11c4f2`. Its dependency on this startup work and its position before
the final parity suite are recorded in Gur.

### Power totals in human status (`gur-1259c292.10.4`)

`monitor.py::_process_data` and `monitor_status.py::status_once` display
the positive sum of reported AC and DC components when the total is zero
or missing. A missing component contributes zero. The typed telemetry
contract follows `monitor_data.py::extract_power`, which requires both
components. Upstream pins that behavior in `test_monitor_data.py` and
the Home Assistant contract in `test_total_power_fallback.py`.

Rust applies the positive-sum rule only in `MonitorSnapshot::to_human`,
which is used for one-shot and watch text. Explicit nonzero totals take
precedence, including negative values. Invalid REST total fields remain
excluded. The fake-poll regression covers each lone component, zero and
missing totals, absent and invalid data, and a nonpositive sum. It also
checks the corresponding typed telemetry values used by JSON and other
consumers.

### Flat battery and temperature corroboration (`gur-1259c292.10.2`)

`monitor_polling.py::_has_telemetry_fields` accepts top-level battery
percentage with a flat temperature field. Nested battery percentage still
feeds display normalization, but it cannot provide the flat battery
reading for this check. Rust matches the upstream finite `int(float(...))`
check, including decimal strings and fractions that truncate to zero. REST
values excluded by their type metadata stay excluded. The host voltage,
host temperature, and power checks still apply independently.

The unit regression separates displayed SOC from packet classification
and covers malformed and nonfinite values. The fake Wi-Fi and REST
regression checks the resulting source selection for partial nested SOC,
settings-only, decimal and integer flat SOC, and a valid host packet. The
upstream fixture is `tests/unit/test_telemetry_field_detection.py`.

### Human watch status deduplication (`gur-1259c292.10.3`)

`monitor.py::_process_data` compares SOC, host voltage, temperature, and
total input/output before logging. It suppresses missing readings,
battery percentage without host voltage, and local shutdown placeholders.
`tests/unit/test_monitor_mqtt.py::test_bus_message_merges_then_processes_accumulated_device_state`
shows that MQTT continues processing the shared map after a partial update.

The Rust CLI text watch tracks the last printed readings per device, plus
status changes such as stale data, cloud availability, and reconnects. A
device without telemetry prints its offline or broker transition once.
Incomplete and shutdown-placeholder readings can still report a cloud
transition without printing a measurement row or losing the last eligible
measurements.
JSON, the TUI, and one-shot text retain their own output paths. The watch
passes the original snapshot to rule and alert processing ahead of text
filtering. A deterministic two-device regression verifies incomplete and
repeated packets, peer changes, source-aware shutdown filtering, cloud
notices and reconnects, JSON cadence, and delivery of repeated rule and
alert inputs.

### Nested telemetry merge boundary (`gur-1259c292.10.1`)

`monitor.py::_merge_device_data` merges the immediate members of an outer
object. If a member is itself an object, the new value replaces that
member as a whole. `tests/unit/test_merge_device_data.py` covers related
placeholder and boolean behavior. The deeper object rule follows from
the single loop over immediate members.

The Rust bus decoder and cache keep that boundary and prune leaf stamps
that no longer have a corresponding value. A new stamp for a leaf with
value zero stays attached when the zero arrived inside a wholly replaced
member. Older packet snapshots retain their own versions. Alert replay
checks order for an entire member before applying it, and rule gap
recovery carries the full changed member through local-authority checks.
Backfill can still supply a missing member while keeping a member the
preferred source already supplied.

The regressions use real MQTT decoding and both cache stamp paths,
check a mixed-age alert patch against newer local data, and verify that
gap replay does not reintroduce removed values or overwrite a local
replacement.

### Point-to-point LAN discovery (`gur-1259c292.9.1`)

`lan_scan.py::_scan_lan_for_pecron` and `discover_devices` use
`IPv4Network.hosts()`, which yields both endpoints on a `/31`. The shared
Rust enumerator now includes both endpoints after canonicalizing either
input address. A point-to-point subnet uses the same bounded probe as the
other accepted prefixes. The fake probe observes each expected address
once and checks single-host `/32`, ordinary `/30`, and the highest IPv4
boundary. The hardware fixture retains its own subnet validation.

### Invalid local discovery keys (`gur-1259c292.9.2`)

`lan_scan.py::discover_devices` skips missing device identities and keys,
and contains failures from a candidate's local transport creation and
handshake. The Rust batch validates each configured key once before
candidate pacing or authentication. A malformed, wrong-size, empty, or
missing key cannot lose another device's match. An empty identity is
skipped. Scanner failures and unrelated hard authenticator failures still
reach the caller. Persisted configuration retains its existing key checks.

The synthetic regression uses invalid records before and after the valid
record, rejects the first open endpoint, matches the second, and verifies
the exact number of paced attempts. It also passes genuine scanner and
authenticator errors through the public discovery boundary. The upstream
key setup cases are in `tests/unit/test_local_fix.py`.

### Pecron MQTT online values (`gur-1259c292.12.1`)

`monitor_cloud.py::_on_message` treats a valid `onl_` data object as an
availability event. `true`, `1`, and `1.0` mean online. An empty object or
any other value, including the string `"1"`, means offline. Rust ignores
absent or malformed data containers and validates topic and body identity
before applying the event. Upstream's `test_online_message_routes_to_online_or_offline_restore_handler`
in `tests/unit/test_monitor_mqtt.py` covers numeric values `1`, `0`, and
`2`.

The Rust decoder matrix exercises scalar, container, and identity cases.
A fake MQTT session sends the wire messages through the regular cache
path and verifies that an empty object changes online to offline, while
an invalid or mismatched message preserves the preceding state.

### Pecron MQTT broker rejection cooldown (`gur-1259c292.7.1`)

`monitor_cloud.py::_on_connect` counts rejected CONNACKs and clears the
failure state on acceptance. `_recover_mqtt_connection` separately gates
the explicit Paho client rebuild with `mqtt_reconnect_interval`. A failed
rebuild keeps the failure state. The original cases are in
`tests/unit/test_mqtt_recovery.py`.

Rust owns its MQTT event loop and client replacement together. It
classifies rumqttc's refused CONNACK as a broker rejection and drops the
unaccepted adapter. The delay after rejection is the greater of ordinary
transport backoff and the remainder of the configured interval since the
last attempt began. A failed replacement retains rejection state, and an
accepted connection clears it. Notifications about an unchanged token
keep the scheduled boundary. Credential renewal and shutdown can
interrupt the wait. Ordinary disconnects keep their existing backoff.

CLI and Supervisor accept the upstream setting with a 60-second default.
Zero leaves the ordinary backoff. The setting is passed to startup and
automatic recovery sessions. Local-only and REST-only modes skip Pecron
MQTT setup. Paused-clock regressions cover the exact boundary, a slow
failed replacement, acceptance, ordinary disconnect, same-token wakeups,
updates during a dial or before CONNACK, and cancellation. A loopback
broker sends an actual refused CONNACK and confirms that the adapter drops
the rejected connection without dialing immediately. YAML and Supervisor
JSON regressions cover defaults, custom settings, and zero.

### Scheduled REST-only polls (`gur-1259c292.15.1`)

`monitor_polling.py::_request_status` fetches REST on every REST-only
cycle, including when the cache is populated. The upstream regression is
`tests/unit/test_request_status.py::test_rest_only_fetches_and_processes_every_cycle_even_with_cached_data`.
Rust marks scheduled callback and channel cycles so a REST-only device can
wait for its next permitted request if the outer clock reached the cycle
slightly early. The readiness check still uses at least 63 seconds from
the preceding attempt, including a failed request. Manual polls and
automatic-mode REST fallback keep their immediate throttle checks. The
scheduled wait leaves the poll lock available, rechecks the quota before
reserving it, and stops before a new request when shutdown is signaled.

Paused-clock tests inject 100 ms of first-cycle scheduling skew, exercise
both monitor hosts, and check the exact quota boundary. They also cover
manual polling between scheduled attempts, concurrent manual callers,
a failed request, cancellation while waiting, and the unchanged timing
of automatic fallback.

### TCP status request stuffing (`gur-1259c292.11.1`)

`local_transport.py::read_status` uses the local stuffed packet builder for
both `0x0011` requests. Upstream's
`tests/unit/test_local_transport_wire.py::test_read_status_decodes_frame_whose_ciphertext_contains_stuffed_bytes`
covers inbound stuffing. Both Rust outbound status attempts now share the
local builder used by the TCP handshake.

The loopback peer captures literal bytes for packet ID `0xAA55` on the
first attempt and for the checksum and packet-ID join at `0x5544` on the
empty-read retry. The read-only guard stays enabled. The peer confirms that
it receives only the expected handshake and two status requests and that
the retry response still decodes as telemetry.

### TCP cleanup after status mapping failure (`gur-1259c292.11.2`)

`local_transport.py::read_status` clears its connection flag if
`_fields_to_kv` raises. Rust now disconnects when `fields_to_map` returns
an error and preserves the typed error. The fake peer sends a valid
encrypted status packet with a valid battery field followed by a struct
whose child fields are missing. The client closes the socket, drops its
session IV, and reports `InvalidStructCount`. The next managed status
read establishes a fresh handshake and returns a valid battery value.

### Conflicting TCP login results (`gur-1259c292.11.3`)

`local_transport.py::connect` checks every decoded numeric login field
before enabling the local session. Rust now rejects any nonzero numeric
result while still requiring a numeric zero in the primary result field
`3`. The error remains static, and the adapter discards the rejected
socket before any status packet can be sent. The fake peer covers integer
and decimal zero, contradictory results in either order, an unrelated
nonzero field, and missing primary results. The upstream cleanup fixture
is `test_handshake_failures_disconnect_and_clear_encryption_state` in
`tests/unit/test_local_transport_wire.py`.

### TCP status deadline includes writes (`gur-1259c292.11.4`)

Upstream `local_transport.py::read_status` sends each status request with
the socket timeout before collecting packets with its model-specific
timeout. `tests/unit/test_local_transport_wire.py::test_e3800_five_second_timeout_collects_and_merges_encrypted_status_packets`
pins the collection window. The Rust advertised upper bound now includes
one packet write on each of the two possible attempts. The packet count,
per-model collection timeout, delays, and control timeout path keep their
existing behavior. The deterministic budget test covers both attempt
windows, zero delays, and saturating limits.

### BLE identity before connection (`gur-1259c292.8.1`)

Upstream `setup_wizard.py` matches an advertisement suffix before saving
the BLE address, and `ble_transport.py::BLETransport.connect` then requires
that address. Rust accepts an explicit address or a unique advertisement
matching a configured key. It rejects a wrong singleton before contacting
GATT, and it keeps the embedding convenience of using a sole Pecron
advertisement when neither an address nor usable key is provided.

The fake backend verifies no connect or GATT write on a wrong or ambiguous
match, a successful case-insensitive match, the no-key case, and a
normalized explicit address taking precedence. Upstream's nearby-device
filter cases are in `tests/unit/test_ble_transport.py::TestBleScan`.

### BLE indication collection deadlines (`gur-1259c292.8.2`)

`ble_transport.py::_collect_indications` retains bytes when its quiet wait
ends or the stream closes. `TestIndicationCodec::test_collection_keeps_all_indications_when_expect_terminates`
tests both endings. Rust retains partial arrivals and decodes the complete
frames collected. Each phase also has an absolute budget equal to its
first wait plus quiet wait. Only nonempty chunks restart the quiet timer.
The same collector serves challenge, login, status, and control.

The advertised status deadline includes both possible GATT writes, the
first wait, the delay before a retry, and the extended collection window
on that retry. A retry remains limited to a truly empty response. The
fake clock covers multipart reads, a frame completed near the absolute
deadline, continuous low-volume and empty notifications, and a successful
read after an empty-response retry. When the absolute deadline ends an
active stream before its quiet window, the current operation can still
return complete frames. The next managed command opens a fresh connection
so it cannot consume late frames from the previous response. The fake
GATT regression queues a stale response just after the deadline and
verifies that the next status read performs a fresh handshake.

### BLE resource cleanup on cancellation (`gur-1259c292.8.3`)

Upstream `ble_transport.py::connect` and `_cleanup` disconnect and close
the GATT process on failure. The upstream
`TestCleanupAndFailureState::test_handshake_write_failure_closes_gatttool_and_clears_session`
fixture checks those calls and the cleared encryption state. With
`btleplug`, Rust owns scan stop and peripheral disconnect from before
calling the platform start/connect operations. Cancellation drops the
pending setup and schedules one bounded cleanup on the same runtime.
The cleanup holds the scan or per-address link lock until it finishes,
so the next attempt on that backend cannot race the previous stop or
disconnect. Each platform stop or disconnect call has a five-second
budget. If the platform fails to acknowledge cleanup by then, release
of the native resource is best effort.

After a GATT connection is handed to the transport, a cancelled session
setup clears the connection and IV and starts the same bounded disconnect
used by explicit shutdown. A later connection attempt waits for that
cleanup. The fake tests cover scan interruption, service discovery
timeout, cleanup timeout, setup failure after handoff, repeated explicit
disconnect, and successful subsequent attempts.

### BLE control acknowledgments excluded from telemetry (`gur-1259c292.8.4`)

Upstream `ble_transport.py::read_status` skips payloads smaller than
16 bytes, then attempts decryption and falls back to plaintext. The
matching fixtures are
`TestStatusRead::test_merges_decoded_fields_from_multiple_response_packets`
and `test_falls_back_to_unencrypted_fields_when_decryption_fails`. Rust
ignores the known control ACK command and otherwise retains support for
short, nonempty plaintext settings on command `0x0014`. A fake GATT
stream puts a misleading ACK on both sides of legitimate status frames.
Only the device's settings determine the readback result. An ACK-only
response yields empty telemetry without an empty-response retry.

### Unknown REST scalar types (`gur-1259c292.6.2`)

Upstream `cloud_api.py::get_device_properties_rest` tries an integer and
then a float for an unrecognized explicit type. The dispatch fixtures in
`tests/unit/test_request_status.py` cover the REST request path. The
converter itself defines the type behavior. The Rust summaries and
managed telemetry use the same conversion, keeping exact signed or
unsigned integers when they fit JSON and accepting only finite floats.
Explicit text and omitted types retain their existing handling.
The original `RawProperty` model coalesced omitted, empty, and null type
declarations. Follow-up `gur-06d341bf` preserves the distinction at the
REST response boundary and extends the numeric fallback to explicit empty
and null declarations. Unsupported type
strings cannot become structured telemetry, including through Home
Assistant's state and energy readers.

The loopback HTTP fixture reaches both the properties and runtime
telemetry APIs. It checks an integer power value, fractional power,
invalid and nonfinite strings, explicit STRING, omitted type, numeric
switch values, exact large signed/unsigned values, native numbers, and
untrusted structured text. The properties API retains the original
values for diagnostics. A Home Assistant fixture checks state and observed
power with an unsupported port object, host object, and pack array.

### Invalid REST auth-key response (`gur-1259c292.6.1`)

Upstream `cloud_api.py::get_auth_key` tries the alternate endpoint after
a failed lookup and surfaces the alternate endpoint's error if both
fail. The original `tests/unit/test_auth_key.py` covers successful
lookup, fallback, and final error. Rust treats invalid Base64 and wrong
decoded length in an authenticated response as invalid response data.
That classification permits the existing fallback when its caller has
opted in. Caller input validation and rate-limit handling retain their
existing errors.

The loopback test uses synthetic material to verify both invalid key
shapes, successful permitted fallback, one request without opt-in, the
second error when both endpoints fail, and one lookup on HTTP 429.
Neither error formatting path exposes the key material.

### CLI setup selects region before login (`gur-1259c292.5.4`)

Upstream `setup_wizard.py` prompts for NA, EU, or CN before login and
defaults to NA. The Rust CLI uses the saved region if available and
otherwise defaults to NA. An explicit flag or environment region skips
the question. Invalid input and EOF stop before credentials, network
requests, or config writes. Reading the saved default is read-only at
this stage. After a valid selection, normal config permission handling
resumes. The same selected region goes to login and config save.

The loopback tests cover each saved region, an explicit flag overriding
the saved region, automatic setup, invalid input, and cancellation with
or without a config file. The fake login checks the different China
login domain. Europe and North America share the same domain in that
fixture. Upstream `tests/unit/test_setup_security.py` covers credential
and config handling.

### Cloud setup can retain devices with unavailable local keys (`gur-1259c292.5.1`)

Upstream `setup_wizard.py` catches key lookup failures per device and
continues preparing the other devices. Rust keeps selected cloud
identities and metadata, valid cached keys, and keys fetched for peers.
Automatic and cloud-only modes can save that setup while reporting the
number of devices without local access. A local-only setup with missing
keys stops before discovery or save and gives recovery options.

The CLI defaults to declining regeneration. The TUI requires Y to
approve it, Enter skips it, and Escape cancels setup. Retrying an
approved fallback leaves existing and newly fetched keys intact. The
loopback fixtures cover all seven transport modes, interactive refusal,
mixed cached/fetched/missing keys, and zero rotation requests on
refusal. Upstream `tests/unit/test_setup_security.py` covers secret inputs
and permissions.

### Output restore uses fractional snapshot times (`gur-1259c292.20.6`)

Upstream `output_state.py::OutputSnapshot.now` writes ISO-8601 UTC with
microseconds, and `age_seconds` subtracts a fractional wall clock.
`monitor_restore.py::_on_device_online` discards a snapshot only when its
age exceeds the configured limit. The Rust managed path now keeps the
callback wall-clock time through capture, storage, and the eligibility
check. It compares integer microseconds before rounding the displayed
plan age. Legacy whole-second methods and snapshot files still work.
Embedding hosts can supply `SystemTime` through the new precision
methods.

The contract stores and reloads a fractional snapshot, tests a microsecond
below, at, and above expiry, and covers a future timestamp and a malformed
one. A managed MQTT test separately checks the ingress handoff. The
upstream anchors in `tests/unit/test_restore_outputs.py` are
`test_age_seconds_for_recent_snapshot` and `test_stale_snapshot_discarded`.

### TUI local discovery choices and LAN address entry (`gur-1259c292.5.3`)

Upstream `setup_wizard.py` asks independently about LAN and Bluetooth
scans. Its LAN address prompt remains available to unconfigured devices
after a skipped or unsuccessful scan. The Rust TUI displays separate
opt-in prompts, scan progress and results, and optional typed IPv4/IPv6
entry. Discovery preserves saved addresses and respects transport mode,
`--no-ble`, and per-device BLE disable. LAN scanning uses authenticated
matching for devices with keys. Bluetooth leaves ambiguous matches
unconfigured. Cancel before save keeps the previous configuration.

The fake tests cover skip, no match, partial match, failure, saved
addresses, BLE mode and opt-out, typed LAN validation, and cancelling
after entering an address. Upstream's actual discovery exercise in
`tests/hardware/test_auto_discovery.py` remains hardware-only.

### Optional Telegram and Home Assistant setup (`gur-1259c292.5.2`)

Upstream `setup_wizard.py` supplies a battery threshold and offers
separate Telegram and Home Assistant MQTT prompts. Rust CLI and TUI
share the settings and validation. Skipping leaves saved options intact.
Fresh configurations start disabled and automatic setup opens no
integration prompts. Optional edits stay in memory until input is
accepted. The CLI uses hidden input for bot tokens and broker passwords.
The TUI masks both fields and clears its input buffer.

The wizard validates the battery threshold, Telegram recipient and
token, and the MQTT broker host and credentials. An empty saved broker
host uses localhost. Saved credentials follow the same broker and
username, while entering a different broker clears credentials the
operator did not re-enter. The YAML settings use the same field names
as the managed configuration. The Supervisor app takes its broker
settings from its own options, as described in the CLI guide.

The fixtures cover fresh defaults, preservation on skip, both
integrations enabled, owner-only save, masked rendering, diagnostics,
invalid input, a different broker, and cancellation after staged edits.
The upstream setup prompts are source-derived.
`tests/unit/test_setup_security.py` covers hidden input and save permissions.

### TTLV frame representation contracts (`gur-1259c292.4.13`)

Callers that know the encoding use the parser for that representation.
The legacy convenience parser still accepts stuffed input and falls back
to exact unstuffed validation. Its original preference for a valid
stuffed interpretation remains. TCP stream decoding and BLE indication
decoding use their own framing and do not use the compatibility fallback.
The read-only command guard uses the dedicated local parser.

The stuffed path checks the exact decoded length and checksum. It uses
the existing upstream-style unstuffing policy, which can consume an
escape pair at the end of the raw byte sequence. It does not require a
canonical byte-for-byte encoding of a valid decoded frame.

### Successful rule command diagnostics (`gur-1259c292.23.6`)

Upstream `monitor_rules.py::_run_rule_command` logs trimmed stdout and
stderr from each completed command before returning any failure.
`test_rules_boundaries.py::test_run_command_nonzero_logs_output_then_raises_runtime_error`
pins that order. Rust now offers a library output reporter and installs
it in the CLI and Supervisor app. Both report on their diagnostic
stream, with a warning label for program stderr. Process exit codes,
timeouts, and cancellation continue through the existing execution path.

Reporting caps each stream at 4 KiB after the existing 64 KiB capture
limit. It suppresses recognized command input echoes and redacts values
from credential fields, arguments, and credential-shaped environment
variables, including JSON-escaped output. It filters terminal controls
and suppresses incomplete JSON at the capture limit. The fixtures cover
success, nonzero exit and its diagnostics, empty and oversized output,
credential redaction, and pretty-printed command input.

### REST metadata presence and telemetry quality (`gur-06d341bf`)

Upstream `cloud_api.py::get_device_properties_rest` uses STRING only
when the type key is absent. Explicit null, empty, whitespace, and
wrong-shaped declarations reach the numeric fallback. Rust preserves
the legacy omitted-type behavior and exposes explicit empty, null or
non-string declarations as `"unknown"` in the existing public string
field. The raw business-attributes API keeps the original JSON shape
and old serialized properties with empty type remain readable.

REST's unsupported structure text remains available to diagnostics.
Normalization, usable-telemetry classification, and Home Assistant
readers use the same suppression decision. The tests check actual REST
requests, exact raw metadata, old and new serialization, and quality
for rejected text, native objects, and legacy omitted-type structures.

### Local and cloud routes for unknown control types (`gur-1259c292.96`)

Upstream `monitor_controls.py::send_control` defaults missing stored
descriptors to BOOL. `cloud_api.py::get_product_tsl` emits explicit
unknown metadata for a missing live type. Exact case-insensitive BOOL
keeps local eligibility and the normal MQTT-first cloud route. Other
Boolean-valued controls skip local backends and try REST first. Only
a definite REST decline or unavailable REST route permits MQTT fallback.
Rust requires a typed Boolean input for unknown types. Malformed
cached rows and out-of-range datapoint IDs fail closed.

Fake REST and MQTT peers exercise successful REST, safe decline,
unavailable REST, and a response error. Assertions pin the selected
datapoint, QoS and topic, and verify that neither local adapter is used.
Other fixtures cover historical missing types, live missing and
malformed types, unpadded BOOL matching, read-only metadata, and HA
ON/OFF commands for supported writable switches. Source comparisons
include `test_monitor_controls.py` cases for absent type, unknown type,
non-BOOL route priority, and REST errors.

### Verified manual device enrollment (`gur-1259c292.40`)

Upstream `setup_wizard.py` offers manual device entry beside listed
devices and when the listing is empty. Its catalog path verifies a
selected product or scans candidates using `cloud_api.py::verify_device`.
Rust reuses the managed binding validator on the authenticated binding
endpoint, and only passes verified product/device pairs into the normal
TSL and local-key preparation. A manually verified selection for the same
device key replaces an earlier bare selector. Authentication and quota
errors stop enrollment. The TUI can cancel an active verification scan
before saving.

Loopback fixtures cover empty or unavailable listings, a mixed manual
and listed selection, explicit model selection, one or multiple matches,
no match, a contradictory binding, and auth and quota boundaries.
Existing settings and cached credentials survive. The upstream prompt
flow is source-derived and `tests/unit/test_setup_security.py` covers
credential and config safety.

### Linux systemd setup (`gur-1259c292.37`)

Upstream `setup_wizard.py::_setup_systemd_service`,
`pecron-monitor.service` and `run.sh` define the network-online order,
service user, stable absolute launcher, journal output, 30-second
restart delay, and multi-user target. Rust renders a unit using the
chosen installed executable and saved config path. It retains a local
generated copy for manual installation or recovery after failure.

The CLI asks separately before installation, enabling on boot, and
immediate start. The privileged installer reads the already-rendered
unit through stdin, so replacing the generated file later cannot change
what is installed. Tests use stubs for every privileged action.
`systemd-analyze verify` accepted a disposable unit with spaces, quotes,
a literal dollar sign, and a percent specifier in its paths. No service
was installed or started.
[systemd.service command-line parsing](https://www.freedesktop.org/software/systemd/man/latest/systemd.service.html#Command%20lines)

### Read-only raw snapshot (`gur-1259c292.18.1`)

Upstream `pecron_monitor.py::_main` collects from the configured transports
and prints known fields, unknown fields, and device-keyed raw JSON.
`tests/unit/test_cli_device_selection.py` covers the shared selector inputs.
Rust uses the same one-shot collection as `status`, with JSON records keyed by
`product_key::device_key` and the existing diagnostics sensor crosswalk.
`raw --rest-envelope` retains the authenticated business-attributes response
for diagnostic use. It requires a mode that permits REST. Both forms redact
credential-shaped keys, including REST rows that identify a sensitive
attribute by code.

The original raw path temporarily enables high-frequency reporting.
The Rust parity task explicitly requires an observational raw command.
Raw collection requests status without enabling high-frequency reporting,
evaluating control rules, delivering alerts, or persisting rediscovered
LAN addresses. Fake Wi-Fi, REST and MQTT fixtures cover unique identity for
equal display names, selector filtering, empty data, no cloud traffic for
forced Wi-Fi, and no device writes from the REST or MQTT routes.

### Home Assistant MQTT reconnect cadence (`gur-1259c292.103`)

Upstream `ha_bridge.py::connect` timestamps the first attempt, and
`try_reconnect` retries at `now - last_retry_at >= retry_interval` only
before a background Paho session owns reconnects. Its `_connect_attempt`
sets Paho's automatic reconnect delay from one second to the configured
limit. Rust uses one rumqttc event loop for both stages and a monotonic
clock. Before the first accepted CONNACK, attempt starts are spaced by
`homeassistant.retry_interval`. After acceptance, the event loop backs off
from one second, doubling to the same cap and resetting on each accepted
connection. The persisted config and Supervisor option default to 60 seconds
and reject zero.

The paused scheduler fixture mirrors the exact-boundary and below-boundary
checks in `tests/unit/test_ha_connection.py`. Loopback tests cover a refused
CONNACK followed by discovery and resubscription after acceptance, the
absence of a competing retry during an active session, and shutdown during
both reconnect stages. An unaccepted session needs no shutdown CONNECT.
Established sessions retain the existing bounded graceful disconnect.

### Recover local routes after Pecron cloud reconnect (`gur-7e11c4f2`)

Upstream `monitor_cloud.py::_try_cloud_recovery` re-runs
`monitor_polling.py::_setup_local_transports` after resolving the account
bindings. `tests/unit/test_monitor_auth.py` covers successful account
recovery even if local or MQTT setup fails. `tests/unit/test_local_fix.py`
covers missing keys and the authenticated lookup requirement.

Rust checks for missing eligible local adapters after resolving the
account. It uses the verified product and device pair for one read-only
`getAuthKey` call when the saved key is missing. A valid cached key bypasses
the request. Wi-Fi and BLE can share the recovered key. The control and
status adapters for each transport share their device session. Existing
adapters and observations are preserved. An explicit model override wins
over the verified product name when setting multipacket read behavior.
The CLI honors `--no-ble` and the saved per-device opt-out. The add-on keeps
its configured LAN address policy and prepares new adapters in the background
recovery probe. A failed key lookup remains local to the device. The
recovered key is held in memory. Offline startup still requires an eligible
configured local source for each selected device.

Synthetic fixtures exercise corrected binding identity, cached and malformed
keys, route attachment without replacement, repeated recovery, and preservation
of existing status. The add-on and CLI lifecycle tests also exercise shutdown
during a pending probe and continued local telemetry.

### Home Assistant MQTT credential fields (`gur-1259c292.30.1`)

Upstream `ha_bridge.py::_connect_attempt` supplies an empty password to
Paho when a username is configured without a password. The CONNECT packet
has a password-present flag and a zero-length password field in that
case. Upstream `tests/unit/test_ha_connection.py` checks default credentials
and the Paho connection call order.

Rust uses the MQTT 3.1.1 `rumqttc-v4-next` 0.29 release series for the HA
broker. The release declares Rust 1.85 support, and its encoder represents
credential presence independently of the password bytes. Pecron cloud MQTT
retains its own client. A loopback broker checks credential flags and values
for omitted and empty pairs, orphan passwords, username-only options,
explicit empty passwords, and full credentials. The same add-on suite
exercises retained discovery replay, acknowledgment attribution, bounded
queues, verified TLS configuration, and shutdown.
[MQTT 3.1.1 client and credential options](https://docs.rs/rumqttc-v4-next/0.29.0/rumqttc/struct.MqttOptions.html)

### Standalone Home Assistant MQTT bridge (`gur-1259c292.18.4`)

Upstream `pecron_monitor.py::_main` combines the command flag with the
saved enable setting. `monitor_cloud.py::run` builds the bridge and
installs its command callback before startup rules and the initial poll.
`tests/unit/test_monitor_run.py::test_ha_wiring_and_startup_initialization_order`
and `::test_disabled_ha_path_does_not_construct_bridge` cover both paths.

Rust continuous monitor, watch, and TUI sessions use the same broker
transport as the Supervisor add-on. Discovery, cached state and command
subscriptions replay on reconnect, with retained command messages rejected
at admission. Standalone HA receives the latest snapshot through a bounded
watch channel so its broker cannot stall Pecron polling. Commands use the
same station router and current TSL lease as managed rules. Devices with
invalid control mappings still publish telemetry with read-only discovery,
including after catalog recovery. Shutdown stops command admission before
sending offline availability and disconnecting the broker.

The standalone loopback contract enters managed monitoring with HA disabled,
enabled by configuration, and enabled by the flag. The broker verifies
discovery, status, the registered command subscription, one accepted
Pecron control, and graceful shutdown. A retained command and an unknown
station cannot generate writes. Additional fixtures exercise catalog
replacement with invalid controls and stop during a pending command lease.

### Standalone Linux container and Compose (`gur-1259c292.28.1`)

The original Dockerfile, Compose service, and README Docker instructions
define the standalone packaging scope. Rust's `Dockerfile.cli` runs the
normal CLI, defaults to `monitor`, and permits a one-shot `status`. Compose
binds `config.local.yaml` or `PECRON_CONFIG_FILE` read-only, uses the host
network, and mounts the named data volume at `/data`. The image sets the
rule, output restore, and optional energy paths under that volume. A build
context allowlist keeps runtime configuration outside both image builds.
The separate Supervisor image uses its own options and health check.

Rootless Podman built the Linux x86-64 image on Rust 1.85 and passed CLI
help/version, no-config filesystem inspection, offline one-shot JSON, and
startup rule persistence on a writable data mount. The private config was
mounted read-only and the monitor exited successfully after SIGTERM.
The same script validates the rendered Docker Compose configuration. The
Supervisor minimal build-context check also passed. The Docker daemon's
socket was inaccessible on this host, so the image runtime test used Podman.

## Final implementation verification — 2026-12-21

`gur-0743a475` verifies the source index above against the current Rust
implementation. The upstream checkout is
`284af0534d995bf67d5ece53ca7f203c9d7495e4` with 111 tracked paths.
The GUR graph has 315 tasks, 402 directed blocker edges, and 688 task
links to quality gates. The graph is acyclic. Its 217 original-parity bug
cards each have an executable test gate and an independent source-review
gate. Every closed card has passed all its linked gates. Dated work
sections and task records carry the focused assertions and review findings.

The final Linux hardware-free run of
`cargo test --offline --locked --all-features` passed 1,058 tests. The
three physical targets remained ignored and the boundary checker verified
their Cargo feature requirements and CI invocation. Strict all-targets
Clippy, formatting, and the Rust 1.85 all-targets check passed. Link and
heading checks, rustdoc, no-default embedding, the unpacked crate, and CLI
archive contracts passed. The standalone image smoke used rootless Podman
and the Supervisor minimal-context build passed separately.

The workstation run used fake Pecron HTTP, MQTT, TCP, and BLE boundaries
where required. Native macOS and Windows execution was deferred at the
user's direction to the hosted workflow. Archive format and simulated
Windows drive paths were verified locally. Physical devices and live
account/broker validation remain opt-in per the hardware scenarios.
The sanitized real-capture registry remains empty until suitable samples
are supplied.

The `raw` command deliberately skips the upstream reporting-mode write,
and the Home Assistant discovery fixture includes the intentional legacy
`binary_sensor/beep` deletion described above. These choices are covered
by their focused gates and preserve the documented safety and migration
behavior.

## Upstream Python v0.8.9 follow-up (`gur-4370e758`)

This follow-up covers the 13 commits after
`284af0534d995bf67d5ece53ca7f203c9d7495e4` through
`9d31a5e4a647b9c2db1c9073bebd55b2ac2a195a` inclusive. The README
reference advances after the final release checkpoint and review.

### Access and value validation (`0e4a305`, `gur-4370e758.10`)

Upstream `protocol.py::_parse_tsl_specs` and `_validate_control_write`
check access before dispatch and parse mapped/listed enum options and
numeric bounds. `cloud_api.py::get_product_tsl` falls back to nested
`dataType.specs` when the top-level field is absent or null.
`tests/unit/test_control_validation.py` covers each shape, both local
adapters, the managed dispatch rejection, and the probe range exception.

Rust now preserves those enum and bound shapes at live TSL parsing,
including wrapped specs and exact integral decimal bounds. Direct
`CloudClient::set_tsl_property` shares the managed validator. Direct TCP
and BLE callers can install a typed control catalog to apply preflight to
every write, including transient writes. A supplied empty catalog closes
the write path. Legacy untyped local calls and raw cloud setters remain
explicit wire APIs for embedders who supply their own routing policy.

Managed switch aliases retain the upstream REST boolean payload, with
validation against the corresponding TSL value before dispatch. The
confirmed probe continues to bypass advertised range bounds and checks
access, integer/enum type and datapoint limits. Invalid or inverted Rust
specs continue to fail closed. Rust also enforces an advertised step and
requires exact integral bounds for integer controls, so a fractional
bound is rejected rather than rounded. Existing named enum tokens remain
supported for compatibility.

### E1000LFP charging select (`86b18d4`, `gur-4370e758.3`)

Upstream `helpers.py::ac_charging_power_steps` matches normalized
product/device names or product key `p11vxg`.
`ha_discovery.py` and `monitor_controls.py` use the model table for both
the select and command callback. Rust uses the same four indexes for
discovery, state decoding, and percent or raw-index commands. Options are
intersected with the writable TSL. Unknown or prohibited indexes render no
state and cannot authorize a command.

The discovery and dispatch fixture follows
`tests/unit/test_ha_audit.py::test_e1000_ac_charging_power_select_offers_four_steps`
and the E1000LFP cases in `tests/unit/test_ha_command_dispatch.py`.
It uses the documented ENUM datapoint 89 and tests all four options,
shortened and read-only catalogs, and unchanged E3800LFP discovery.

### Concurrent local polling and device diagnostics (`5169a5f`, `gur-4370e758.4`)

Upstream `monitor_polling.py::_request_status` overlaps per-device TCP
reads and publishes results in configured order. Rust already gathers
device polls concurrently and sorts by configured index. The paused
two-TCP-source regression proves the second read can finish while the
first is pending and the resulting snapshot still follows configuration.

Upstream `monitor_cloud.py` subtracts elapsed cycle time from the poll
interval. Both Rust monitor entry points now start the next forced
local cycle immediately after an overrun, with no replay of missed
cycles. Cloud-capable policies, including Automatic while it can
recover cloud routes, retain the existing post-overrun backoff. Cloud
rate floors and per-device serialization remain in force. A dropped
shutdown sender prevents another cycle even when its timer is due.

CLI status and watch, the TUI, and the add-on show sanitized terminal
diagnostics for unsuccessful local reads. Automatic mode also surfaces
TCP warnings for devices without a configured cloud status source.
Python also warns on exceptional TCP reads while a cloud fallback exists.
Rust reports connection and read errors as one sanitized outcome and keeps
that warning on the local-only path.
Labels include the stable key and the name when available. The focused
tests exercise empty and failed TCP outcomes and the elapsed-time and
shutdown cases, following `test_request_status.py`,
`test_monitor_run.py`, and `test_run_local_retry.py`.

### Account availability and domain reuse (`4e3e6bd`, `gur-4370e758.1`)

Upstream `cloud_api.py::_fetch_user_device_list` pages through
`userDeviceList` using `pageNum` and `pageSize=100`. Rust now uses
that route for the account listing and online status. CLI and add-on
startup, cloud recovery, and diagnostics reuse one listing per account
resolution. Status matching requires a unique, case-exact product key
and a case-insensitive device key. The account hint stays tri-state
through the monitor, the human and JSON device listings, and diagnostics.
MQTT remains the source of live availability transitions.
Cloud binding checks, setup's full selector, warm-up TSL, and durable
control metadata use that same exact product identity. A corrected
binding gets its own TSL and datapoint mappings even when the product
keys differ only by case.

Rust rejects malformed pagination metadata, incomplete later pages, and
listings that exceed the 20-page limit. A partial account listing cannot
prove a device key unique or seed availability. Independently verified
bindings remain usable when an optional availability read fails.
Unrecognized status leaves availability unknown. The direct cloud API
continues to return typed HTTP or API errors for failed reads.

Upstream `monitor_cloud.py::_cloud_login` remembers the successful
login domain for future attempts, including recovery. Rust retains the
same in-memory preference across startup, recovery and token renewal.
The preferred domain can change after a documented domain error. Rust
keeps its existing account identity and binding checks at renewal before
resuming cloud writes. Local adapters continue operating through this
handoff. Binding changes can refresh cloud routes and TSL, while a
renewal with unchanged verified routes keeps their existing adapters.

The account fixtures follow the pagination, explicit offline, unknown
and one-list coverage in `tests/unit/test_cloud_online_status.py`.
Recovery and renewal cases follow `tests/unit/test_monitor_auth.py`
and `tests/unit/test_domain_fallback.py`, including a successful login
followed by an unsuccessful device-resolution attempt and a later retry
on the cached fallback domain.

### Python v0.8.5 checkpoint (`8486510`, `gur-4370e758.2`)

The [v0.8.5 release commit](https://github.com/attractify-logan/pecron-monitor/commit/8486510bb75cc4fc943313ef7f83aafb064344e8)
dated 2026-11-30 labels the changelog's cloud fixes and updates the
Python README banner, CLI version constant, and package version.
`gur-4370e758.1` covers all four changelog entries. The startup and
diagnostic views use account-list availability, recovery prefers the
last successful domain, and token renewal keeps the active local
adapters while verifying cloud account and device bindings. The
all-feature mock-peer suite passed 1,070 tests with three hardware
cases ignored. Rust uses its own package version.

### Local numeric writes and plaintext acknowledgements (`9ed582a`, `gur-4370e758.5`)

Upstream `protocol.py::_ttlv_encode_number` adds sign, scale, and
magnitude length after the fixed two-byte local tag. The Rust TCP and
BLE clients share this encoder for signed integer and numeric enum writes.
The legacy unsigned-byte API remains available and uses the same encoding.
Cloud MQTT retains its separate wire format.

The local clients wait for `0x7036` within an eight-second maximum and
accept a successful result only when its complete payload contains
numeric field 1 equal to zero. A valid nonzero result is a rejection.
An interrupted or unconfirmed write invalidates its session and reports
an indeterminate result. The router stops after that result to avoid
replaying the write through another transport. Confirmed switch writes
retain their existing optional readback.

The regressions port upstream's numeric vectors and result shapes from
`tests/unit/test_protocol.py`, the success and failure cases from
`tests/unit/test_local_transport_wire.py`, and the fragmented BLE cases
from `tests/unit/test_ble_transport.py`. Rust also checks cancellation
after dispatch and an absolute deadline under unrelated indications.
Managed numeric dispatch depends on the encrypted acknowledgement
follow-up in `gur-4370e758.9`.

### Python v0.8.6 checkpoint (`919dd26`, `gur-4370e758.6`)

The [v0.8.6 release commit](https://github.com/attractify-logan/pecron-monitor/commit/919dd262ebdc6f36172e0baf7dedb7c6e351bfcf)
dated 2026-12-01 updates the Python changelog heading, README banner, CLI
version constant, and package version. Its behavior comes from the
E1000LFP Home Assistant step mapping (`gur-4370e758.3`), concurrent
local polling, cycle timing, and device diagnostics (`gur-4370e758.4`),
and local numeric frames and plaintext write results (`gur-4370e758.5`).
The preceding v0.8.5 checkpoint was verified under `gur-4370e758.2`.
The plaintext write implementation passed the full all-feature suite
with 1,076 tests and three hardware cases ignored. A dedicated BLE test
also passed after the final deadline check. The encrypted acknowledgement
and managed numeric routing follow in `gur-4370e758.9`.

### Encrypted local write results (`1b6dcdc`, `gur-4370e758.9`)

Rust's TCP and BLE clients use their established session decoder for
block-aligned replies, then apply the same result checks as for plaintext.
A decoded rejection stays a rejection. A corrupt reply is indeterminate,
so Rust discards the connection and the router avoids replaying the
write. Python's corrupt-result fixtures keep their connection open.

Cloud-backed routes retain Python's REST-first numeric policy. An
explicit local-only write can use a verified numeric TSL datapoint via
TCP or BLE. Both enforce advertised access, type, and range before
dispatch. Managed probes and switch aliases retain their prior eligibility.

Synthetic TCP and BLE peers cover the encrypted success, rejection, and
corrupt-reply cases from `tests/unit/test_local_transport_wire.py` and
`tests/unit/test_ble_transport.py`. The protocol test follows
`_ttlv_check_write_result` in `tests/unit/test_protocol.py`. Local-only
router fixtures verify signed integer Wi-Fi and numeric enum BLE, and
confirm that out-of-range values are rejected before dispatch.

### Fast TCP polling and session ownership (`e42f0dd`, `gur-4370e758.7`)

The scheduled monitor can keep a healthy Wi-Fi TCP session below a
25-second poll interval. At 25 seconds or more, and for one-shot and
manual reads, the adapter opens a fresh session for each poll.
The same per-device lock covers status, control, and rediscovery.
Control writes release any retained status socket before opening
their own connection. Normal shutdown and cancellation release
retained sockets, including when a device worker is still unwinding.

A stale retained socket gets one fresh authenticated attempt. Data
decoded before a close remains available. Empty responses, partial
frame timeouts and the packet cap discard the socket. The adapter also
checks for queued traffic before reuse so old packets cannot be queued
into the next request. The threshold, per-device ownership, successful
and failed reconnect, data before EOF, empty live read, and shutdown
fixtures follow `tests/unit/test_request_status.py` and
`tests/unit/test_monitor_run.py`.

### Python v0.8.7 checkpoint (`b55d971`, `gur-4370e758.8`)

The [v0.8.7 release commit](https://github.com/attractify-logan/pecron-monitor/commit/b55d971fe6eea02e8f81f762709a6a0d1b0bf28a)
dated 2026-12-04 updates the Python changelog heading, README banner,
CLI version constant, and package version. The only behavior entry is
fast TCP session reuse and one stale-session reconnect, verified under
`gur-4370e758.7` with 1,088 passing tests and three hardware cases
ignored. The checkpoint also inherits the completed v0.8.6 review.

### Python v0.8.8 checkpoint (`3e1fcc4`, `gur-4370e758.11`)

The [v0.8.8 release commit](https://github.com/attractify-logan/pecron-monitor/commit/3e1fcc4a96b42906afcccf7bbe1e7066b04c50b8)
marks the 2026-12-12 changelog and updates the Python README banner, CLI
version constant, and package version. `gur-4370e758.9` verifies
encrypted and plaintext TCP and BLE results and `gur-4370e758.10`
verifies TSL enum options, numeric bounds, write access, and probe
range handling. The v0.8.7 checkpoint is complete under `gur-4370e758.8`.
Rust's packet acceptance does not substitute for validating writable TSL.

### F5000LFP empty reads and battery direction (`c5a3da5`, `gur-4370e758.12`)

The F5000LFP, identified by product key `p11vwW` or the normalized
model name, gets one fresh authenticated Wi-Fi session after an empty
response. A stale retained socket and an empty response share the same
reconnect allowance. Other models retain their existing retry behavior.
CLI and add-on selection use the resolved product key when available.

Read diagnostics record the session type, attempt count, ACK/data frame
counts and byte lengths, parsed-field count, completion reason and
elapsed time. Consecutive empty reads and last success are tracked per
transport instance and survive reconnect. Diagnostic messages carry
shape and timing without credentials or payload values. A reply that
contains only unmapped fields counts as empty for retry and diagnostics,
while Rust retains those fields in the raw API. A successful read
resets the streak and reports recovery.

The CLI and TUI display explicit station status when supplied. Host-only
telemetry uses signed battery current to infer charging, discharging, or
idle, and displays `Not reported` for missing current. The fake-peer
tests follow `test_local_transport_wire.py` and
`test_request_status.py` for empty reads, reconnect limits, and recovery.
The display fixture follows `test_status_output.py` and includes
passthrough input power while the battery discharges.

### Python v0.8.9 checkpoint (`9d31a5e`, `gur-4370e758.13`)

The [v0.8.9 release commit](https://github.com/attractify-logan/pecron-monitor/commit/9d31a5e4a647b9c2db1c9073bebd55b2ac2a195a)
sets the changelog date to 2026-12-15 and updates the Python README
banner, CLI version constant, and package version. Both changelog
entries map to `gur-4370e758.12`, which verifies F5000LFP retry and
battery-direction display and the safe TCP read diagnostics. The
all-feature suite passed 1,091 tests with three hardware cases ignored.
The expanded F5000LFP regression passed after the final socket-retention
check. The cumulative v0.8.8 checkpoint passed under `gur-4370e758.11`.

### Verified README baseline (`gur-4370e758.14`)

The thirteen upstream commit cards are closed with their review and
regression gates passed. The README now identifies
[`9d31a5e4a647b9c2db1c9073bebd55b2ac2a195a`](https://github.com/attractify-logan/pecron-monitor/commit/9d31a5e4a647b9c2db1c9073bebd55b2ac2a195a)
as the reviewed Python baseline. The original
`284af0534d995bf67d5ece53ca7f203c9d7495e4` stays in these historical
notes. Publication and the green GitHub Actions run are tracked by
`gur-4370e758.15`.
