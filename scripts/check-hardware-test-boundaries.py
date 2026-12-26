#!/usr/bin/env python3
"""Keep live Pecron hardware tests out of ordinary Cargo test runs."""

from __future__ import annotations

import json
import re
import subprocess
import sys
import tomllib
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
PHYSICAL_TARGETS = {
    "pecron_hardware": "tests/hardware/pecron_hardware.rs",
    "e3800_readonly": "tests/hardware/e3800_readonly.rs",
    "lan_auto_discovery": "tests/hardware/lan_auto_discovery.rs",
}
FAKE_CONTRACTS = {
    "e3800_readonly_contract": "tests/hardware/e3800_readonly_contract.rs",
    "lan_discovery_contract": "tests/hardware/lan_discovery_contract.rs",
}


def fail(message: str) -> None:
    print(f"hardware-test boundary error: {message}", file=sys.stderr)
    raise SystemExit(1)


def one_ignored_test(source: str) -> bool:
    test_attributes = list(
        re.finditer(
            r"#\[(?:tokio::)?test(?:\([^]]*\))?\]",
            source,
        )
    )
    if len(test_attributes) != 1:
        return False
    function = re.search(
        r"(?m)^[ \t]*(?:async[ \t]+)?fn\s+[A-Za-z_][A-Za-z0-9_]*",
        source[test_attributes[0].end() :],
    )
    if function is None:
        return False
    attributes = source[
        test_attributes[0].end() : test_attributes[0].end() + function.start()
    ]
    return re.search(
        r"(?m)^[ \t]*#\[ignore(?:[ \t]*=[ \t]*\"[^\"]*\")?\][ \t]*$",
        attributes,
    ) is not None


def loopback_listener_only(source: str) -> bool:
    if re.search(r"::bind\b(?!\s*\()", source):
        return False
    binds = list(
        re.finditer(
            r"(?P<path>\b[A-Za-z_]\w*(?:::[A-Za-z_]\w*)*::bind)\s*\((?P<argument>[^)]*)\)|(?P<method>\.\s*bind)\s*\((?P<method_argument>[^)]*)\)",
            source,
        )
    )
    return bool(binds) and all(
        (match.group("path") or "").rsplit("::", 1)[0].endswith("TcpListener")
        and (match.group("argument") or "").strip() == '"127.0.0.1:0"'
        for match in binds
    )


def default_enables_feature(
    features: dict[str, list[str]], defaults: list[str], target: str
) -> bool:
    pending = list(defaults)
    seen: set[str] = set()
    while pending:
        feature = pending.pop()
        if feature == target:
            return True
        if feature in seen:
            continue
        seen.add(feature)
        pending.extend(member for member in features.get(feature, []) if member in features)
    return False


def integration_test_source(target: dict, expected_path: str) -> Path:
    name = target.get("name", "<unnamed>")
    if target.get("kind") != ["test"]:
        raise ValueError(f"{name!r} is not an integration-test target")
    raw_path = target.get("src_path")
    source = Path(raw_path) if isinstance(raw_path, str) else None
    expected = ROOT / expected_path
    if source != expected or source.resolve() != expected:
        raise ValueError(f"{name!r} must point to {expected_path}, got {raw_path!r}")
    return source


def read_integration_test_source(target: dict, expected_path: str) -> str:
    try:
        return integration_test_source(target, expected_path).read_text(encoding="utf-8")
    except (ValueError, OSError) as error:
        fail(str(error))


def self_check() -> None:
    safe_test = '#[tokio::test]\n#[ignore = "hardware"]\nasync fn live() {}\n'
    if not one_ignored_test(safe_test):
        fail("checker self-test rejected an ignored physical test")
    extra_test = safe_test + "\n#[test]\n#[should_panic]\nfn accidental() {}\n"
    if one_ignored_test(extra_test):
        fail("checker self-test accepted an extra ordinary test")
    trailing_comment_test = safe_test + "\n#[test] // ordinary test\nfn accidental() {}\n"
    if one_ignored_test(trailing_comment_test):
        fail("checker self-test accepted a test attribute with a trailing comment")
    safe_peer = 'TcpListener::bind("127.0.0.1:0");'
    if not loopback_listener_only(safe_peer):
        fail("checker self-test rejected a loopback listener")
    wildcard_peer = safe_peer + ' TcpListener::bind("0.0.0.0:0");'
    if loopback_listener_only(wildcard_peer):
        fail("checker self-test accepted a wildcard listener")
    aliased_wildcard = safe_peer + ' Listener::bind("0.0.0.0:0");'
    if loopback_listener_only(aliased_wildcard):
        fail("checker self-test accepted a wildcard listener through an alias")
    bind_function = safe_peer + " let open = TcpListener::bind;"
    if loopback_listener_only(bind_function):
        fail("checker self-test accepted a captured listener bind function")
    feature_graph = {
        "default": ["hardware-alias"],
        "hardware-alias": ["hardware-tests"],
        "hardware-tests": ["ble"],
        "ble": [],
    }
    if not default_enables_feature(feature_graph, ["default"], "hardware-tests"):
        fail("checker self-test missed default hardware feature activation through an alias")

    name = "e3800_readonly_contract"
    expected = FAKE_CONTRACTS[name]
    fake_target = {"name": name, "kind": ["test"], "src_path": str(ROOT / expected)}
    if integration_test_source(fake_target, expected) != ROOT / expected:
        fail("checker self-test rejected the intended fake test source path")
    invalid_targets = [
        {"src_path": str(ROOT / "tests/hardware/renamed_contract.rs")},
        {"src_path": str(ROOT / FAKE_CONTRACTS["lan_discovery_contract"])},
        {"src_path": str(ROOT / PHYSICAL_TARGETS["e3800_readonly"])},
        {"src_path": str(ROOT / "alternative" / expected)},
        {"src_path": expected},
        {"kind": ["bin"]},
    ]
    for invalid in invalid_targets:
        try:
            integration_test_source({**fake_target, **invalid}, expected)
        except ValueError:
            continue
        fail(f"checker self-test accepted retargeted Cargo metadata {invalid!r}")


def is_git_ignored(path: str) -> bool:
    result = subprocess.run(
        ["git", "check-ignore", "--no-index", "-q", path],
        cwd=ROOT,
        check=False,
    )
    if result.returncode not in (0, 1):
        fail(f"git check-ignore failed for {path!r} with exit {result.returncode}")
    return result.returncode == 0


self_check()
manifest = tomllib.loads((ROOT / "Cargo.toml").read_text(encoding="utf-8"))
targets = subprocess.run(
    [
        "cargo",
        "metadata",
        "--offline",
        "--locked",
        "--no-deps",
        "--format-version",
        "1",
    ],
    cwd=ROOT,
    check=True,
    capture_output=True,
    text=True,
)
packages = json.loads(targets.stdout)["packages"]
if len(packages) != 1:
    fail(f"expected one workspace package, found {len(packages)}")
if default_enables_feature(
    manifest.get("features", {}),
    manifest.get("features", {}).get("default", []),
    "hardware-tests",
):
    fail("hardware-tests must not be enabled by Cargo's default feature set")
if default_enables_feature(
    packages[0].get("features", {}),
    packages[0].get("features", {}).get("default", []),
    "hardware-tests",
):
    fail("Cargo metadata shows hardware-tests enabled by default")
resolved_targets = {target["name"]: target for target in packages[0]["targets"]}
manifest_tests = {target["name"]: target for target in manifest.get("test", [])}
hardware_test_targets = {
    target["name"]
    for target in packages[0]["targets"]
    if target["kind"] == ["test"]
    and Path(target["src_path"]).is_relative_to(ROOT / "tests/hardware")
}
expected_hardware_test_targets = set(PHYSICAL_TARGETS) | set(FAKE_CONTRACTS)
if hardware_test_targets != expected_hardware_test_targets:
    fail(
        "unexpected Cargo tests under tests/hardware: "
        f"expected {sorted(expected_hardware_test_targets)}, got {sorted(hardware_test_targets)}"
    )

for name, expected_path in PHYSICAL_TARGETS.items():
    target = resolved_targets.get(name)
    declaration = manifest_tests.get(name)
    if target is None or declaration is None:
        fail(f"physical target {name!r} must be explicitly declared in Cargo.toml")
    required = set(target.get("required-features", []))
    if "hardware-tests" not in required:
        fail(f"{name!r} must require the hardware-tests feature")

    source = read_integration_test_source(target, expected_path)
    if not one_ignored_test(source):
        fail(f"{name!r} must contain exactly one test and that test must be ignored")

for name, source_path in FAKE_CONTRACTS.items():
    contract = resolved_targets.get(name)
    contract_decl = manifest_tests.get(name)
    if contract is None or contract_decl is None:
        fail(f"the fake contract {name!r} must remain an explicit test target")
    if "hardware-tests" in set(contract.get("required-features", [])):
        fail(f"the fake contract {name!r} must remain available without hardware-tests")
    contract_source = read_integration_test_source(contract, source_path)
    if re.search(r"#\[ignore(?:\s*=|\])", contract_source):
        fail(f"the fake contract {name!r} must not be ignored")
    if name == "e3800_readonly_contract":
        if not loopback_listener_only(contract_source):
            fail("every E3800 fake-peer listener must bind only to 127.0.0.1:0")
        if "BleTransport" in contract_source or "scan_lan" in contract_source:
            fail("the E3800 fake-peer contract must not use BLE or LAN discovery")
    if name == "lan_discovery_contract" and any(
        marker in contract_source
        for marker in (
            "TcpLanScanner",
            "TcpDeviceAuthenticator",
            "scan_lan_tcp",
            "TcpStream::connect",
        )
    ):
        fail("the LAN discovery contract must use injected fakes, never the real scanner")
    if name == "lan_discovery_contract" and (
        "lan_discovery_live_scan_requires_a_nonempty_explicit_config_override" not in contract_source
    ):
        fail("the LAN discovery contract must pin explicit, non-empty config opt-in")

live_discovery = read_integration_test_source(
    resolved_targets["lan_auto_discovery"], PHYSICAL_TARGETS["lan_auto_discovery"]
)
if not all(
    marker in live_discovery
    for marker in (
        'env::var("PECRON_HARDWARE_SUBNET")',
        'env::var_os("PECRON_HARDWARE_CONFIG")',
        'env::var_os("PECRON_HARDWARE_JSON")',
        "validate_explicit_config_sources",
        "TcpLanScanner",
        "TcpDeviceAuthenticator",
        "discover_lan_devices",
    )
):
    fail("live LAN discovery must require explicit config/subnet and authenticate scanner candidates")
if "detect_default_lan_subnet" in live_discovery:
    fail("live LAN discovery must not infer or expand its scan scope")

ci_files = sorted(
    path
    for suffix in ("*.yml", "*.yaml")
    for path in (ROOT / ".github/workflows").glob(suffix)
)
for workflow in ci_files:
    contents = workflow.read_text(encoding="utf-8")
    if re.search(r"--(?:include-)?ignored\b", contents):
        fail(f"CI workflow {workflow.relative_to(ROOT)} explicitly runs ignored tests")

readme = (ROOT / "tests/README.md").read_text(encoding="utf-8")
readme_commands = readme.replace("\\\n", " ")
for target_name in PHYSICAL_TARGETS:
    if not re.search(
        rf"--features(?:=|\s+)hardware-tests[^\n]*--test\s+{re.escape(target_name)}\s+--\s+--ignored",
        readme_commands,
    ):
        fail(
            "tests/README.md must document an explicit hardware-tests invocation "
            f"with --ignored for {target_name}"
        )

if not is_git_ignored("tests/hardware/devices.local.json"):
    fail("the local hardware config must remain ignored by Git")
if is_git_ignored("tests/hardware/hardware-devices.example.json"):
    fail("the safe hardware example must remain trackable")
if "PECRON_HARDWARE_SUBNET" not in readme:
    fail("tests/README.md must explain the explicit safe LAN scan subnet")

print(
    "Hardware-test boundary verified: all three physical targets require hardware-tests "
    "and are ignored; fake contracts remain ordinary, and CI does not run ignored tests."
)
