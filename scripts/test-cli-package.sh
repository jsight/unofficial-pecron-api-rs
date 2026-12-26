#!/bin/sh
set -eu

repo_root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
test_root=$(mktemp -d "${TMPDIR:-/tmp}/pecron-package-test.XXXXXX")
cleanup() {
    rm -rf "$test_root"
}
trap cleanup EXIT HUP INT TERM

mkdir -p "$test_root/bin" "$test_root/out"
cat > "$test_root/bin/pecron" <<'EOF'
#!/bin/sh
printf 'synthetic pecron package test\n'
EOF
chmod 0755 "$test_root/bin/pecron"

"$repo_root/scripts/package-cli.sh" \
    x86_64-unknown-linux-gnu v0.1.0 \
    "$test_root/bin/pecron" "$test_root/out"

archive="$test_root/out/pecron-v0.1.0-x86_64-unknown-linux-gnu.tar.gz"
tar -tzf "$archive" | sort > "$test_root/archive-files.txt"
cat > "$test_root/expected-files.txt" <<'EOF'
CHANGELOG.md
LICENSE
README.md
docs/
docs/alerts.md
docs/automation-and-restore.md
docs/cli.md
docs/home-assistant-addon-reference.md
docs/home-assistant-addon.md
docs/library-api-reference.md
docs/library-api.md
docs/model-support.md
docs/parity-and-limitations.md
docs/releasing.md
docs/tui.md
examples/
examples/embedding.rs
pecron
EOF
diff -u "$test_root/expected-files.txt" "$test_root/archive-files.txt"
if grep -Eq '^(design_docs|\.github|config\.yaml|Dockerfile)(/|$)' "$test_root/archive-files.txt"; then
    echo "CLI archive contains internal, deployment, or local configuration material" >&2
    exit 1
fi
if grep -Fq '](design_docs/' "$repo_root/README.md"; then
    echo "Packaged README points to an internal file omitted from the release archive" >&2
    exit 1
fi
tar -xzf "$archive" -C "$test_root/out"
python3 "$repo_root/scripts/check-markdown-links.py" "$test_root/out"
output=$("$test_root/out/pecron")
test "$output" = "synthetic pecron package test"

cat > "$test_root/bin/pecron.exe" <<'EOF'
synthetic Windows executable placeholder
EOF
"$repo_root/scripts/package-cli.sh" \
    x86_64-pc-windows-msvc v0.1.0 \
    "$test_root/bin/pecron.exe" "$test_root/out"

windows_archive="$test_root/out/pecron-v0.1.0-x86_64-pc-windows-msvc.tar.gz"
tar -tzf "$windows_archive" > "$test_root/windows-archive-files.txt"
grep -Fxq pecron.exe "$test_root/windows-archive-files.txt"
if grep -Fxq pecron "$test_root/windows-archive-files.txt"; then
    echo "Windows archive contains a Unix-named executable" >&2
    exit 1
fi

# GitHub's Windows runner provides RUNNER_TEMP in drive-letter form. Simulate
# Git Bash's cygpath conversion so the archive script receives a Windows path
# with a colon and must normalize it before invoking tar.
mkdir -p "$test_root/cygpath-bin" "$test_root/windows-drive-output"
cat > "$test_root/cygpath-bin/cygpath" <<'EOF'
#!/bin/sh
if [ "$#" -ne 2 ] || [ "$1" != "-u" ] || [ "$2" != 'D:\a\_temp\pecron-release' ]; then
    echo "unexpected cygpath invocation: $*" >&2
    exit 2
fi
printf '%s\n' "$PECRON_TEST_OUTPUT"
EOF
chmod 0755 "$test_root/cygpath-bin/cygpath"
PECRON_TEST_OUTPUT="$test_root/windows-drive-output" \
    PATH="$test_root/cygpath-bin:$PATH" \
    "$repo_root/scripts/package-cli.sh" \
    x86_64-pc-windows-msvc v0.1.0 \
    "$test_root/bin/pecron.exe" 'D:\a\_temp\pecron-release'
windows_drive_archive="$test_root/windows-drive-output/pecron-v0.1.0-x86_64-pc-windows-msvc.tar.gz"
test -f "$windows_drive_archive"
tar -tzf "$windows_drive_archive" > "$test_root/windows-drive-archive-files.txt"
grep -Fxq pecron.exe "$test_root/windows-drive-archive-files.txt"
if ! grep -A4 -F 'uses: actions/download-artifact@v6' "$repo_root/.github/workflows/release.yml" | grep -Fq 'pattern: pecron-*'; then
    echo "Release workflow must download only pecron-* CLI archives" >&2
    exit 1
fi
if ! grep -Fq 'gh release create --repo "$GITHUB_REPOSITORY"' "$repo_root/.github/workflows/release.yml"; then
    echo "Release creation must specify its repository because the publish job has no checkout" >&2
    exit 1
fi
if ! grep -Fq 'gh release view "$GITHUB_REF_NAME" --repo "$GITHUB_REPOSITORY"' "$repo_root/.github/workflows/release.yml"; then
    echo "Release asset verification must specify its repository because the publish job has no checkout" >&2
    exit 1
fi
if ! grep -Fq 'gh release delete "$TAG" --repo "$REPOSITORY"' "$repo_root/.github/workflows/release.yml"; then
    echo "Temporary release cleanup must specify its repository because the publish job has no checkout" >&2
    exit 1
fi
printf 'CLI archive and release artifact contracts passed\n'
