"""Load the selected Host allocator in a fresh process and exercise its lifetime."""
import hashlib
import importlib.util
import os
from pathlib import Path
import subprocess
import sys

from host_ub import DEVICE, LIBRARY, host_eid, load
from pool import BACKING_BYTES, SimplerBacking, emit, require

ROOT = Path("/data/pyptouser/duanshijin/run011-phase-a-20261127")
CANN = Path("/usr/local/Ascend/cann-9.3.0")


def file_identity(path):
    path = Path(path).resolve(strict=True)
    with path.open("rb") as stream:
        digest = hashlib.sha256()
        for chunk in iter(lambda: stream.read(1 << 20), b""):
            digest.update(chunk)
    return {"path": str(path), "bytes": path.stat().st_size, "sha256": digest.hexdigest()}


def head(root):
    return subprocess.check_output(["git", "-C", str(root), "rev-parse", "HEAD"],
                                   text=True, timeout=6).strip()


def main():
    import _task_interface
    from simpler import buffer

    bound = getattr(_task_interface, "__build_commit__", None)
    build_tags = {k: getattr(_task_interface, k) for k in dir(_task_interface)
                  if ("commit" in k.lower() or "git" in k.lower()) and isinstance(getattr(_task_interface, k), str)}
    backing = SimplerBacking("preflight")
    try:
        native = load()
        require(native.run08_ub_grant_bytes() > 0, "host_ub_abi")
        require(len(backing.view) == BACKING_BYTES, "backing_extent")
        require(backing.identity["allocated_bytes"] == BACKING_BYTES, "allocator_extent")
        source_head = head(ROOT/"source/pypto/runtime")
        require(bound == source_head, "installed_binding_commit_mismatch")
        emit("fresh_host_preflight", executable=sys.executable, version=sys.version,
             python_pid=os.getpid(), allocator_source=file_identity(buffer.__file__),
             simpler_native=file_identity(_task_interface.__file__),
             native_commit=bound, native_tags=build_tags,
             simpler_source_head=source_head,
             pypto_source_head=head(ROOT/"source/pypto"),
             pypto_module_path=importlib.util.find_spec("pypto").origin,
             pto_isa_source_head=head(ROOT/"source/pto-isa"),
             cann_lib=file_identity(CANN/"lib64/libascendcl.so"),
             host_ub_shim=file_identity(LIBRARY),
             host_ub_lib=file_identity("/usr/lib64/liburma.so"),
             host_ub_device=DEVICE, host_ub_eid=host_eid(DEVICE),
             backing=backing.identity)
    finally:
        backing.close()
    emit("preflight_backing_retired", unlinked=True)


if __name__ == "__main__":
    main()
