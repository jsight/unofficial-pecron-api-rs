#!/bin/sh
set -eu

repo_root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
build_context_dir=$(mktemp -d "${TMPDIR:-/tmp}/pecron-addon-build.XXXXXX")
cleanup() {
    rm -rf "$build_context_dir"
}
trap cleanup EXIT HUP INT TERM

cp "$repo_root/Cargo.toml" "$repo_root/Cargo.lock" "$build_context_dir/"
cp "$repo_root/README.md" "$build_context_dir/README.md"
cp -R "$repo_root/src" "$build_context_dir/src"

cargo build \
    --offline \
    --release \
    --locked \
    --no-default-features \
    --features ha-addon \
    --bin pecron-addon \
    --manifest-path "$build_context_dir/Cargo.toml" \
    --target-dir "$repo_root/target"
