"""Prepare and verify native inputs on each A5 Host, without card allocation."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import re
import shlex
import subprocess
import time

from host_run import CANN, HERE, INSTALL, NODES, SCENE, logged, package, python_command, refused_before_session, run, ssh


def native_files(helper):
    names = ["CMakeLists.txt", "aiv_transport.asc", "hixl_transport.cpp"]
    entries = {name: HERE / "native" / name for name in names}
    for name in ("device_part.py", "pool.py", "host_cases.py", "host_ub.py"):
        entries[name] = HERE / name
    entries["a5_cleanup.py"] = helper
    return entries


def execute(name, evidence, helper, transport):
    evidence.mkdir(parents=True, exist_ok=False)
    packed, pins = package(native_files(helper))
    (evidence/"source-sync.json").write_text(json.dumps(pins, indent=2), encoding="utf8")

    library_name = "librun08_ddr.so" if transport == "aiv" else "librun08_hixl.so"

    def prepare(node):
        start = time.monotonic()
        root = SCENE/NODES[node][0]/name
        run(node, ["python3", "-I", "-S", "-c", INSTALL, str(root), json.dumps(pins)],
            evidence/f"install-{node}", packed)
        cmd = f"""set -eo pipefail
umask 077
source {CANN}/set_env.sh
scene={shlex.quote(str(root))}
mkdir -p "$scene/host-tmp"
export TMPDIR="$scene/host-tmp" TMP="$scene/host-tmp" TEMP="$scene/host-tmp"
cmake -S "$scene" -B "$scene/build" -DCMAKE_ASC_ARCHITECTURES=dav-3510 -DRUN08_BUILD_HIXL={'ON' if transport == 'hixl' else 'OFF'}
cmake --build "$scene/build" --parallel 2
sha256sum "$scene/build/{library_name}"
"""
        for attempt in range(4):
            result = subprocess.run(ssh(node, ["bash", "-c", cmd]), capture_output=True, timeout=210)
            (evidence/f"build-{node}-{attempt + 1}.stdout").write_bytes(result.stdout)
            (evidence/f"build-{node}-{attempt + 1}.stderr").write_bytes(result.stderr)
            if not refused_before_session(result.returncode, result.stdout, result.stderr):
                break
            time.sleep(2 * (attempt + 1))
        if result.returncode:
            return {"prepared": False, "root": str(root), "exit": result.returncode}
        library = root/"build"/library_name
        preflight = python_command(root/"device_part.py", "--preflight", "--library", str(library),
                                   "--transport", transport)
        rows = run(node, logged(preflight, root/"fresh-device-runner.log"), evidence/f"loader-{node}", native_log=True)
        return {"prepared": True, "host_prepare_seconds": time.monotonic() - start,
                "root": str(root), "preflight": rows[-1]}

    with ThreadPoolExecutor(max_workers=2) as pool:
        host_status = dict(zip(NODES, pool.map(prepare, NODES)))
    (evidence/"host-native-prepare.json").write_text(json.dumps(host_status, indent=2), encoding="utf8")
    print(json.dumps(host_status))
    return all(v["prepared"] for v in host_status.values())


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("name")
    parser.add_argument("--evidence", required=True, type=Path)
    parser.add_argument("--cleanup-helper", required=True, type=Path)
    parser.add_argument("--transport", choices=("aiv", "hixl"), default="aiv")
    parser.add_argument("--manifest-only", action="store_true")
    args = parser.parse_args()
    if not re.fullmatch(r"native-[a-z0-9-]{3,28}", args.name):
        parser.error("select a new native-* build name")
    if args.manifest_only:
        _, pins = package(native_files(args.cleanup_helper))
        print(json.dumps({"name":args.name, "paths":[str(SCENE/host/args.name) for host, _ in NODES.values()], "files":pins}))
        return
    raise SystemExit(0 if execute(args.name, args.evidence, args.cleanup_helper, args.transport) else 1)


if __name__ == "__main__":
    main()
