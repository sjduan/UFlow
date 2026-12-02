"""Build the exact Demo 2 Host upload from task files and the skill helper."""
import argparse
import gzip
import hashlib
import json
from pathlib import Path
import tarfile

NAMES = (
    "case_data.py", "device_entry.sh", "host_preflight.py", "native.py", "native_bridge.cpp",
    "prepare_host.sh", "rank_runner.py", "runtime_env.sh", "test_uflow_session.py", "topology.py",
    "uflow_session.py",
)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def make_package(output, cleanup):
    here = Path(__file__).resolve().parent
    repo = here.parent.parent
    output.mkdir(parents=True, exist_ok=True)
    files = [(f"examples/a5_hbm_direct/{name}", here / name) for name in NAMES]
    files.extend((name, repo / name) for name in ("sdk/python/uflow/__init__.py", "sdk/python/uflow/idl.py"))
    files.append(("a5_cleanup.py", cleanup))
    bundle = output / "demo2-host-input.tar.gz"
    with bundle.open("wb") as raw:
        with gzip.GzipFile(fileobj=raw, filename="", mode="wb", mtime=0) as compressed:
            with tarfile.open(mode="w", fileobj=compressed) as out:
                for name, path in files:
                    if not path.is_file() or path.is_symlink():
                        raise ValueError(f"not an ordinary upload input: {path}")
                    info = out.gettarinfo(str(path), arcname=name)
                    info.uid = info.gid = info.mtime = 0
                    info.uname = info.gname = ""
                    info.mode = 0o644
                    with path.open("rb") as data:
                        out.addfile(info, data)
    result = {"archive": bundle.name, "bytes": bundle.stat().st_size, "sha256": sha(bundle),
              "inputs": [{"path": name, "sha256": sha(path), "bytes": path.stat().st_size}
                         for name, path in files]}
    (output / "demo2-host-input-manifest.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({key: result[key] for key in ("archive", "bytes", "sha256")}))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("output", type=Path)
    p.add_argument("--cleanup", type=Path, required=True)
    args = p.parse_args()
    make_package(args.output, args.cleanup)
