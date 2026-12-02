"""Load the device and Host entry points in a fresh CPU-only process."""

import json
import os
from pathlib import Path
import subprocess
import sys
import time

from cases import NODES, SEED, OBJECT, digest
from host_ub import load
from pool import SimplerBacking, emit


PINS = {
    "pypto": "a89f1831bc13b9aa015d25dc989234c20d46f62d",
    "pypto/runtime": "69e17ad336db3a5a8df1634da0151256a9d7c3b3",
    "pto-isa": "45435c0624c1d0d056bf38aa60d4f56dc0ef3b6b",
}


def run(root, mode):
    build = root / "build"
    historical = Path(os.environ["PYPTO_DEMO_HISTORICAL"])
    for location, sha in PINS.items():
        actual = subprocess.check_output(["git", "-C", str(historical / "source" / location), "rev-parse", "HEAD"],
                                         text=True, timeout=15).strip()
        if actual != sha:
            raise RuntimeError(f"unexpected {location} source pin")
    host_ub = build / "librun08_host_ub.so"
    library = load(host_ub)
    if not 1 <= library.run08_ub_grant_bytes() <= 4096:
        raise RuntimeError("wrong Host transport ABI")
    backing = SimplerBacking("preflight")
    try:
        provider = backing.identity["allocator"]
    finally:
        backing.close()
    paths = {str(host_ub): digest(host_ub.read_bytes())}
    native = None
    if mode == "native":
        from ddr_aiv import DdrAiv
        from fabric import preflight
        import device_actor
        native = preflight(build)
        bridge = DdrAiv(build)
        paths[str(bridge.binary)] = digest(Path(bridge.binary).read_bytes())
        paths.update(native["files"])
    now = time.time_ns()
    can = Path(os.environ["ASCEND_HOME_PATH"])
    result = {
        "mode": mode, "prepared": True, "pid": os.getpid(), "artifacts": paths,
        "host_prepare_seconds": (now - int((root / "logs/host-start-ns").read_text())) / 1e9,
        "pins": PINS, "ptoas": subprocess.check_output(["ptoas", "--version"], text=True, timeout=10).strip(),
        "cann": str(can.resolve()), "allocator": provider, "fabric": native, "nodes": NODES,
        "input_seed": SEED, "input_sha256": digest(OBJECT), "no_device_initialized": True,
    }
    (root / "logs" / "host-ready.json").write_text(json.dumps(result, indent=2) + "\n")
    emit("host_preflight", **result)


if __name__ == "__main__":
    run(Path(sys.argv[1]), sys.argv[2])
