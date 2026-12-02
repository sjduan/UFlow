"""Stage the exact source files and prepare both A5 hosts before reserving devices."""

from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
from pathlib import Path, PurePosixPath
import subprocess

from host_run import NODES, package, run


ROOT = PurePosixPath("/data/disk2/users/duanshijin/uflow/run08-a5-data-process-ldst-20261203")
HERE = Path(__file__).resolve().parent
REPO = HERE.parent.parent
SUITE = PurePosixPath("source/examples/a5_data_process_ldst")

FILES = (
    "cases.py", "contract.py", "run_step.py", "host_provider.py", "device_actor.py", "runtime_env.sh",
    "prepare.sh", "preflight.py", "test_contract.py", "device_entry.sh", "fabric.py", "prepare_fabric.py",
    "ddr_aiv.py", "native/cpu_mapping.c", "native/ddr_aiv.asc", "native/CMakeLists.txt",
    "native/fabric_map.cpp", "native/fabric_pull.cpp", "native/fabric_orchestration.cpp",
)
SUPPORT = (
    "examples/a5_ddr_pool/device_part.py", "examples/a5_ddr_pool/host_cases.py",
    "examples/a5_ddr_pool/pool.py", "examples/a5_ddr_pool/host_ub.py",
    "examples/a5_ddr_pool/native/host_ub.c", "examples/a5_ddr_pool/native/aiv_transport.asc",
    "examples/a5_hbm_direct/runtime_env.sh", "sdk/python/uflow/__init__.py", "sdk/python/uflow/idl.py",
)

INSTALL = r"""
import hashlib, json, os, shutil, sys, tarfile
from pathlib import Path
root = Path(sys.argv[1])
expected = json.loads(sys.argv[2])
assert root.parent.parent == Path('/data/disk2/users/duanshijin/uflow/run08-a5-data-process-ldst-20261203')
assert root.parent.name in ('a5dt-1', 'a5dt-2') and root.resolve() == root
assert os.stat('/data/disk2').st_dev != os.stat('/data').st_dev
assert shutil.disk_usage('/data/disk2').free >= 200 << 20
os.umask(0o077)
root.mkdir(parents=True, exist_ok=False)
seen = set()
with tarfile.open(fileobj=sys.stdin.buffer, mode='r|gz') as archive:
    for item in archive:
        assert item.isfile() and item.name in expected and item.name not in seen
        scope = root / item.name
        assert scope.resolve() == scope and scope.is_relative_to(root)
        raw = archive.extractfile(item).read()
        assert len(raw) == expected[item.name]['bytes']
        assert hashlib.sha256(raw).hexdigest() == expected[item.name]['sha256']
        scope.parent.mkdir(parents=True, exist_ok=True)
        with scope.open('xb') as f:
            f.write(raw)
        seen.add(item.name)
assert seen == set(expected)
print(json.dumps({'root': str(root), 'verified_files': len(seen)}))
"""


def prepare(build, mode, evidence, helper):
    sources = {str(SUITE / path): HERE / path for path in FILES}
    sources.update({f"source/{path}": REPO / path for path in SUPPORT})
    sources["a5_cleanup.py"] = helper
    raw, checks = package(sources)
    evidence.mkdir(parents=True, exist_ok=False)
    commit = subprocess.check_output(["git", "-C", str(REPO), "rev-parse", "HEAD"], text=True).strip()
    (evidence / "source-sync.json").write_text(json.dumps({
        "local_commit": commit, "mode": mode, "entries": checks, "bytes": len(raw),
        "archive_sha256": hashlib.sha256(raw).hexdigest(),
    }, indent=2) + "\n", encoding="utf8")

    def one(node):
        root = ROOT / NODES[node][0] / build
        run(node, ["python3", "-I", "-S", "-c", INSTALL, str(root), json.dumps(checks)],
            evidence / f"install-{node}", data=raw, timeout=45)
        rows = run(node, ["bash", str(root / SUITE / "prepare.sh"), str(root), mode],
                   evidence / f"prepare-{node}", timeout=160, native_log=True)
        proof = rows[-1]
        if proof["event"] != "host_preflight" or not proof["no_device_initialized"]:
            raise RuntimeError("missing fresh Host loader evidence")
        return {"root": str(root), "proof": proof}

    with ThreadPoolExecutor(max_workers=2) as pool:
        output = dict(zip(NODES, pool.map(one, NODES)))
    (evidence / "host-ready.json").write_text(json.dumps(output, indent=2) + "\n", encoding="utf8")
    print(json.dumps({"mode": mode, "loaded_nodes": list(output),
                      "host_prepare_seconds": {n: r["proof"]["host_prepare_seconds"] for n, r in output.items()}}))
