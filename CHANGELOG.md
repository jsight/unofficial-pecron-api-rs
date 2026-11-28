# Changelog

This file records user-visible changes.

## [0.1.0] - 2026-11-28

- Added an optional Ratatui live dashboard with multi-device status, detail,
  diagnostics and raw views, text-based quality/alert cues, configurable
  refresh, pause/resume, and immediate source polling. Build it with
  `--features tui`; library-only builds do not need its terminal dependencies.
- Added a Home Assistant app package using the Rust library, including MQTT
  discovery/state, guarded controls, energy counters, alerts, and private
  persistent state under `/data`.
- Expanded the Rust library and operator CLI across cloud REST/MQTT, encrypted
  Wi-Fi TCP, BLE, telemetry normalization, monitoring, diagnostics, controls,
  alerts, rules, output restoration, and Home Assistant integration.
- Documented supported model capacities, transport boundaries, security
  behavior, upstream mappings, and hardware-validation limits.

## Release notes

The crate is pre-1.0. See [`docs/library-api.md`](docs/library-api.md) for the
current API compatibility policy and [`docs/parity-and-limitations.md`](docs/parity-and-limitations.md)
for the present support boundaries.
