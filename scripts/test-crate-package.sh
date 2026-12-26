#!/bin/sh
set -eu

repo_root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$repo_root"
test_root=$(mktemp -d "${TMPDIR:-/tmp}/pecron-crate-test.XXXXXX")
sentinel="tests/hardware/pecron-package-sentinel.${test_root##*.}.json"
if ! (set -C; printf '{}\n' > "$sentinel"); then
    rmdir "$test_root"
    exit 1
fi
cleanup() {
    rm -f "$repo_root/$sentinel"
    rm -rf "$test_root"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM

# Check the candidate paths before archiving, so a broken include rule cannot
# put a local hardware configuration into even a temporary crate archive.
cargo package --offline --locked --allow-dirty --list > "$test_root/inventory"
check_inventory() {
    python3 - "$1" "$sentinel" <<'PY'
from pathlib import Path, PurePosixPath
import sys

inventory = set(Path(sys.argv[1]).read_text().splitlines())
example = 'tests/hardware/hardware-devices.example.json'
required = {'Cargo.toml', 'Cargo.lock', 'src/lib.rs', 'src/bin/pecron.rs',
            'src/bin/pecron-addon.rs', 'examples/embedding.rs', example}
missing = required - inventory
if missing:
    sys.exit(f'Required crate files are missing: {", ".join(sorted(missing))}')
if sys.argv[2] in inventory or any(
    name.startswith('tests/hardware/') and PurePosixPath(name).suffix == '.json'
    and name != example for name in inventory
):
    sys.exit('Crate package includes a private hardware configuration')
PY
}
check_inventory "$test_root/inventory"

cargo package --offline --locked --allow-dirty --target-dir "$test_root/target"
set -- "$test_root"/target/package/*.crate
if [ "$#" -ne 1 ] || [ ! -f "$1" ]; then
    echo 'Expected one Cargo crate archive' >&2
    exit 1
fi
archive=$1
crate_name=${archive##*/}
crate_name=${crate_name%.crate}
tar -tzf "$archive" > "$test_root/archive-inventory"
sed "s|^$crate_name/||" "$test_root/archive-inventory" > "$test_root/archive-paths"
check_inventory "$test_root/archive-paths"
mkdir "$test_root/unpacked"
tar -xzf "$archive" -C "$test_root/unpacked"
cd "$test_root/unpacked/$crate_name"

# The first command uses Cargo's default binary selection from the package.
version_output=$(cargo run --offline --locked --quiet --target-dir "$test_root/target" -- --version)
if [ "$version_output" != "pecron ${crate_name#unofficial-pecron-api-rs-}" ]; then
    echo 'The packaged default CLI returned an unexpected version' >&2
    exit 1
fi
cargo check --offline --locked --target-dir "$test_root/target" --no-default-features --lib --example embedding
printf 'Packaged crate inventory, CLI, and no-default embedding checks passed\n'
