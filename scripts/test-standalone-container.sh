#!/bin/sh
set -eu

repo_root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$repo_root"
engine=${PECRON_CONTAINER_ENGINE:-docker}
test_root=$(mktemp -d "${TMPDIR:-/tmp}/pecron-cli-image.XXXXXX")
image="localhost/pecron-cli-contract:${test_root##*.}"
container=
cleanup() {
    if [ -n "$container" ]; then
        "$engine" rm -f "$container" >/dev/null 2>&1 || true
    fi
    "$engine" image rm "$image" >/dev/null 2>&1 || true
    rm -rf "$test_root"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM

config="$test_root/config.yaml"
mkdir "$test_root/data"
umask 077
cat >"$config" <<'YAML'
transport: wifi_only
poll_interval: 5
devices:
  - name: Container fixture
    product_key: SYNTHETIC-PRODUCT
    device_key: SYNTHETIC-STATION
    lan_ip: 192.0.2.11
    auth_key: AQIDBAUGBwgJCgsMDQ4PEA==
rules:
  - name: Record container startup
    device_key: SYNTHETIC-STATION
    condition: {init: true}
    action: {set_state: {container: ready}}
YAML

PECRON_CONFIG_FILE="$config" docker compose -f docker-compose.yml config --format json >"$test_root/compose.json"
python3 - "$test_root/compose.json" "$config" <<'PY'
import json
import sys
from pathlib import Path

compose = json.loads(Path(sys.argv[1]).read_text())
service = compose["services"]["pecron"]
assert service["build"]["dockerfile"] == "Dockerfile.cli"
assert service["network_mode"] == "host"
mounts = {entry["target"]: entry for entry in service["volumes"]}
config = mounts["/config/config.yaml"]
assert config["type"] == "bind" and config["source"] == sys.argv[2]
# Compose versions can omit false-valued options from the rendered JSON.
assert config["read_only"] and config.get("bind", {}).get("create_host_path", False) is False
assert mounts["/data"]["type"] == "volume"
assert mounts["/data"]["source"] in compose["volumes"]
PY

"$engine" build --file Dockerfile.cli --tag "$image" .
"$engine" image inspect "$image" >"$test_root/image.json"
python3 - "$test_root/image.json" <<'PY'
import json
import sys
from pathlib import Path

container = json.loads(Path(sys.argv[1]).read_text())[0]["Config"]
assert container["Entrypoint"] == ["/usr/local/bin/pecron", "--config", "/config/config.yaml"]
assert container["Cmd"] == ["monitor"]
env = dict(value.split("=", 1) for value in container["Env"])
assert env["PECRON_RULE_STATE_PATH"] == "/data/rule-state.json"
assert env["PECRON_STATE_PATH"] == "/data/pecron-state.json"
assert env["PECRON_ENERGY_STATE_PATH"] == "/data/energy-state.json"
PY

"$engine" run --rm --network none "$image" --help | grep -q 'monitor'
"$engine" run --rm --network none "$image" --version | grep -q '^pecron '
"$engine" run --rm --network none --entrypoint /bin/sh "$image" -c \
    'test ! -e /config/config.yaml && test ! -e /data/options.json'
timeout 75 "$engine" run --rm --network none \
    -v "$config:/config/config.yaml:ro" -v "$test_root/data:/data" \
    "$image" --json status >"$test_root/status.json"
python3 - "$test_root/status.json" <<'PY'
import json
import sys
from pathlib import Path

snapshot = json.loads(Path(sys.argv[1]).read_text())
assert snapshot["devices"][0]["device_key"] == "SYNTHETIC-STATION"
assert snapshot["devices"][0]["telemetry"] is None
PY

container=$("$engine" run --detach --network none \
    -v "$config:/config/config.yaml:ro" -v "$test_root/data:/data" "$image")
remaining=30
while [ ! -f "$test_root/data/rule-state.json" ] && [ "$remaining" -gt 0 ]; do
    sleep 1
    remaining=$((remaining - 1))
done
if [ ! -f "$test_root/data/rule-state.json" ]; then
    "$engine" logs "$container"
    exit 1
fi
# Read the private state file using the same container identity as the writer.
"$engine" exec "$container" cat /data/rule-state.json >"$test_root/rule-state.json"
python3 - "$test_root/rule-state.json" <<'PY'
import json
import sys
from pathlib import Path

state = json.loads(Path(sys.argv[1]).read_text())
assert state["states"]["container"] == "ready"
PY
"$engine" stop --time 15 "$container" >/dev/null
test "$("$engine" inspect --format '{{.State.ExitCode}}' "$container")" = 0
printf '%s\n' 'Standalone CLI image, offline status and monitor, and Compose mount contract passed'
