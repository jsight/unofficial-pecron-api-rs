#!/bin/sh
set -eu

if [ "$#" -ne 4 ]; then
    echo "usage: package-cli.sh TARGET VERSION BINARY OUTPUT_DIR" >&2
    exit 2
fi

target=$1
version=$2
binary=$3
output_dir=$4
case "$target:$version" in
    *[!A-Za-z0-9_.:-]*)
        echo "target and version may contain only letters, digits, dot, underscore, colon, and hyphen" >&2
        exit 2
        ;;
esac
if [ ! -f "$binary" ]; then
    echo "CLI binary does not exist: $binary" >&2
    exit 1
fi
binary_name=${binary##*/}
case "$binary_name" in
    pecron|pecron.exe) ;;
    *)
        echo "CLI binary must be named pecron or pecron.exe: $binary_name" >&2
        exit 2
        ;;
esac

repo_root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
stage_dir=$(mktemp -d "${TMPDIR:-/tmp}/pecron-cli.XXXXXX")
cleanup() {
    rm -rf "$stage_dir"
}
trap cleanup EXIT HUP INT TERM

mkdir -p "$output_dir"
archive_name="pecron-${version}-${target}.tar.gz"
cp "$binary" "$stage_dir/$binary_name"
cp "$repo_root/README.md" "$repo_root/CHANGELOG.md" "$repo_root/LICENSE" "$stage_dir/"
cp -R "$repo_root/docs" "$stage_dir/docs"
cp -R "$repo_root/examples" "$stage_dir/examples"
tar -czf "$output_dir/$archive_name" -C "$stage_dir" "$binary_name" README.md CHANGELOG.md LICENSE docs examples
printf 'Created %s\n' "$output_dir/$archive_name"
