# Building and releasing

Pull requests and pushes to `main` run `.github/workflows/ci.yml`. The Rust
checks run on Linux x86_64 and aarch64, macOS Intel and Apple silicon, and
Windows x86_64. The workflow also builds the Home Assistant add-on image for
`amd64` and `aarch64`.

Pushing a `vMAJOR.MINOR.PATCH` tag runs `.github/workflows/release.yml`. It
validates the tag against `Cargo.toml` and `CHANGELOG.md`, builds and tests the
CLI on each desktop target, packages the binary with its documentation, and
attaches platform archives and SHA-256 checksums to a GitHub Release. It also
builds both supported Home Assistant image architectures before publishing.

The `v0.1.0` tag is reserved for pipeline validation. After checking that each
platform archive was attached, the workflow deletes that GitHub Release and
confirms the release endpoint returns 404. The source tag remains for
traceability. Later version tags publish normal GitHub Releases and remain
available.

To publish a later version, update the crate and add-on versions and changelog,
commit the changes, then push a matching tag such as `v0.1.1`.
