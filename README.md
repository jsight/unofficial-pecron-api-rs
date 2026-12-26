> **WORK IN PROGRESS — MOSTLY UNTESTED**

# unofficial-pecron-api-rs

**Experimental.** An unofficial Rust library and set of tools for Pecron power
stations.

The reviewed Python `pecron-monitor` parity baseline is
[`9d31a5e4a647b9c2db1c9073bebd55b2ac2a195a`](https://github.com/attractify-logan/pecron-monitor/commit/9d31a5e4a647b9c2db1c9073bebd55b2ac2a195a) (v0.8.9).

## Choose a task

| I want to… | Start here |
| --- | --- |
| Install, configure, monitor, or control a station | [CLI guide](https://github.com/jsight/unofficial-pecron-api-rs/blob/main/docs/cli.md) |
| Run the standalone monitor in a container | [Docker Compose guide](https://github.com/jsight/unofficial-pecron-api-rs/blob/main/docs/cli.md#run-with-docker-compose) |
| Set up the full-screen dashboard | [TUI guide](https://github.com/jsight/unofficial-pecron-api-rs/blob/main/docs/tui.md) |
| Run the Home Assistant app | [Home Assistant guide](https://github.com/jsight/unofficial-pecron-api-rs/blob/main/docs/home-assistant-addon.md) |
| Embed the crate in another Rust application | [Library guide](https://github.com/jsight/unofficial-pecron-api-rs/blob/main/docs/library-api.md) |
| Report a bug or contribute a change | [Contributing guide](https://github.com/jsight/unofficial-pecron-api-rs/blob/main/CONTRIBUTING.md) |

For model-specific behavior, see [model support](https://github.com/jsight/unofficial-pecron-api-rs/blob/main/docs/model-support.md) and
[parity and limitations](https://github.com/jsight/unofficial-pecron-api-rs/blob/main/docs/parity-and-limitations.md). Alert behavior is in
[alerts](https://github.com/jsight/unofficial-pecron-api-rs/blob/main/docs/alerts.md); automation and output restore are in
[automation and restore](https://github.com/jsight/unofficial-pecron-api-rs/blob/main/docs/automation-and-restore.md). See the
[changelog](https://github.com/jsight/unofficial-pecron-api-rs/blob/main/CHANGELOG.md) for release history.

## Build

The default build includes the CLI, BLE, and cloud MQTT features. The optional
TUI is enabled with `--features tui`.

```sh
cargo build --release
cargo build --release --features tui
```

## Embed

The host application owns its Tokio runtime and chooses when to poll. The
compile-checked [embedding example](https://github.com/jsight/unofficial-pecron-api-rs/blob/main/examples/embedding.rs)
shows a monitor using an injected status source.

```sh
cargo check --no-default-features --example embedding
```

The example compiles without starting a cloud session or accessing hardware.
