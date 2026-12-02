"""Load the prepared runner in a fresh Host process without constructing a rank."""
import argparse
import hashlib
import importlib.util
import inspect
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from case_data import read_images
from native import Native
import rank_runner


PINS = {
    "PyPTO": "a89f1831bc13b9aa015d25dc989234c20d46f62d",
    "Simpler": "69e17ad336db3a5a8df1634da0151256a9d7c3b3",
    "PTO-ISA": "45435c0624c1d0d056bf38aa60d4f56dc0ef3b6b",
}


def sha(file):
    with Path(file).open("rb") as reader:
        hasher = hashlib.sha256()
        for block in iter(lambda: reader.read(1 << 20), b""):
            hasher.update(block)
        return hasher.hexdigest()


def command(*args):
    return subprocess.check_output(args, text=True, stderr=subprocess.STDOUT, timeout=18).strip()


def inspect_prepared(scene):
    historical = Path(os.environ["PYPTO_DEMO_HISTORICAL"])
    source = historical / "source"
    for name, suffix in {"PyPTO": "pypto", "Simpler": "pypto/runtime", "PTO-ISA": "pto-isa"}.items():
        if command("git", "-C", str(source / suffix), "rev-parse", "HEAD") != PINS[name]:
            raise RuntimeError("wrong source pin " + name)

    for name in ("pypto", "simpler", "simpler_setup"):
        origin = Path(importlib.util.find_spec(name).origin).resolve()
        if not origin.is_relative_to((historical / "conda-env").resolve()):
            raise RuntimeError("global package shadows pinned package: " + name)

    import _task_interface
    from pypto.runtime import DistributedWorker
    from simpler.worker import Worker
    from simpler_setup.runtime_builder import RuntimeBuilder

    for name in ("alloc_child_tensor", "export_buffer", "release_export", "free", "close"):
        if not callable(getattr(Worker, name)):
            raise RuntimeError("Simpler owner API missing: " + name)
    if "exportable" not in inspect.signature(Worker.alloc_child_tensor).parameters:
        raise RuntimeError("exportable VMM ABI missing")
    if not hasattr(_task_interface.DataType, "UINT8"):
        raise RuntimeError("Simpler UINT8 unavailable")
    # The runner uses the already built binaries discovered by this same loader.
    binary = RuntimeBuilder("a5").get_binaries("tensormap_and_ringbuffer", build=False)
    runtime_files = [binary.host_path, binary.aicpu_path, binary.aicore_path, binary.dispatcher_path]
    if not all(Path(path).is_file() for path in runtime_files):
        raise RuntimeError("prebuilt A5 runtime is incomplete")
    library = scene / "prepared/libdemo_ctp.so"
    native = Native(library)
    read_images(scene / "prepared/input")
    cann = Path(os.environ["ASCEND_HOME_PATH"]).resolve()
    dependencies = [
        library,
        Path(_task_interface.__file__),
        *runtime_files,
        *(cann / "lib64" / name for name in ("libascendcl.so", "libcann_hixl.so", "libhcomm.so")),
    ]
    ready = {
        "pid": os.getpid(), "ready_at_ns": time.time_ns(), "host_prepare_started": (scene / "logs/host-start").read_text().strip(),
        "python": sys.executable, "python_version": sys.version.split()[0],
        "runner": inspect.getfile(rank_runner), "simpler_worker": inspect.getfile(Worker),
        "pypto_worker": inspect.getfile(DistributedWorker), "pins": PINS,
        "cann": str(cann), "endpoint_desc_bytes": native.endpoint_size,
        "loaded_library_paths": command("ldd", str(library)).splitlines(),
        "artifacts": {str(Path(f).resolve()): sha(f) for f in dependencies},
        "available_ptoas_path": command("which", "ptoas"),
        "available_ptoas_version": command("ptoas", "--version"),
        "prebuilt_runtime_historical_ptoas": "0.72",
        "new_ptoas_invocation_for_kernels": False,
        "new_worker_or_device_initialized": False,
    }
    if any("not found" in line for line in ready["loaded_library_paths"]):
        raise RuntimeError("unresolved native linkage")
    metadata = json.dumps(ready, sort_keys=True, indent=2) + "\n"
    (scene / "logs/host-ready.json").write_text(metadata, encoding="utf-8")
    (scene / "prepared/host-ready.json").write_text(metadata, encoding="utf-8")
    print("fresh Host loader passed", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scene", type=Path)
    inspect_prepared(parser.parse_args().scene)
