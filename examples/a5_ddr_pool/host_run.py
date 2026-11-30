"""Run the real dual-host matrix over the PyPTO jump host."""

import argparse
import hashlib
import io
import json
from pathlib import Path, PurePosixPath
import queue
import re
import secrets
import shlex
import subprocess
import tarfile
import threading
import time
import uuid

from host_ub import DEVICE
from pool import actor_key

HERE = Path(__file__).resolve().parent
SCENE = PurePosixPath("/data/disk2/users/duanshijin/uflow/run08-a5-ddr-20261130")
TOOLCHAIN = "/data/pyptouser/duanshijin/a5-v41-k5-0018a39-ZI6jUr/toolchain/runtime-libs"
CANN = "/usr/local/Ascend/cann-9.3.0"
PYTHON = "/data/pyptouser/duanshijin/run011-phase-a-20261127/conda-env/bin/python"
NODES = {
    "A": ("a5dt-1", "192.168.86.141"),
    "B": ("a5dt-2", "192.168.129.237"),
}
SOURCE_FILES = ("pool.py", "host_cases.py", "host_preflight.py", "host_ub.py")

INSTALL = r"""
import hashlib, json, os, shutil, sys, tarfile
from pathlib import Path
root = Path(sys.argv[1])
allow = json.loads(sys.argv[2])
assert root.parent.parent == Path('/data/disk2/users/duanshijin/uflow/run08-a5-ddr-20261130')
assert root.parent.name in ('a5dt-1', 'a5dt-2') and root.resolve() == root
assert os.stat('/data/disk2').st_dev != os.stat('/data').st_dev
assert shutil.disk_usage('/data/disk2').free >= 40 << 20
root.mkdir(mode=0o700, parents=True, exist_ok=False)
with (root/'storage-write-check').open('xb') as proof:
    proof.write(b'Run08 Demo1 project disk')
    proof.flush()
    os.fsync(proof.fileno())
(root/'storage-write-check').unlink()
seen = set()
with tarfile.open(fileobj=sys.stdin.buffer, mode='r|gz') as archive:
    for item in archive:
        assert item.isfile() and item.name in allow and item.name not in seen
        assert Path(item.name).name == item.name and item.size == allow[item.name]['bytes']
        body = archive.extractfile(item).read()
        assert hashlib.sha256(body).hexdigest() == allow[item.name]['sha256']
        with (root/item.name).open('xb') as f:
            f.write(body)
        seen.add(item.name)
assert seen == set(allow)
print(json.dumps({'event':'source_installed', 'root':str(root), 'files':allow, 'write_check':True}))
"""


def ssh(node, argv):
    return ["ssh", "-J", "PyPTO", "-o", "BatchMode=yes", "-o", "ConnectTimeout=12",
            "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=4",
            NODES[node][0], shlex.join(str(arg) for arg in argv)]


def python_command(path, *args):
    return ["env", "PYTHONNOUSERSITE=1", "PYTHONDONTWRITEBYTECODE=1",
            f"ASCEND_HOME_PATH={CANN}", f"LD_LIBRARY_PATH={TOOLCHAIN}:{CANN}/lib64",
            PYTHON, "-B", "-s", str(path), *args]


def logged(args, path):
    pipeline = "umask 077; " + shlex.join(args) + " 2>&1 | tee " + shlex.quote(str(path))
    return ["bash", "-o", "pipefail", "-c", pipeline]


def config_bytes(config):
    return json.dumps(config, separators=(",", ":")).encode("ascii") + b"\n"


def refused_before_session(code, stdout, stderr):
    return (code == 255 and not stdout
            and b"Connection closed by UNKNOWN port 65535" in stderr)


def run(node, args, log, data=None, timeout=28, native_log=False):
    start = time.monotonic_ns()
    for attempt in range(4):
        result = subprocess.run(ssh(node, args), input=data, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE, timeout=timeout)
        if not refused_before_session(result.returncode, result.stdout, result.stderr):
            break
        log.with_suffix(f".jump-{attempt + 1}.stderr").write_bytes(result.stderr)
        if attempt < 3:
            time.sleep(1.5 * (attempt + 1))
    log.with_suffix(".stdout").write_bytes(result.stdout)
    log.with_suffix(".stderr").write_bytes(result.stderr)
    log.with_suffix(".json").write_text(json.dumps({
        "command": args, "SSH_exit": result.returncode,
        "elapsed_seconds": (time.monotonic_ns() - start) / 1e9, "node": NODES[node][0],
    }, indent=2), encoding="utf8")
    if result.returncode:
        raise RuntimeError(f"{NODES[node][0]} command exited {result.returncode}; see {log}.stderr")
    return [json.loads(line) for line in result.stdout.splitlines()
            if not native_log or line.lstrip().startswith(b"{")]


def package(paths=None):
    if paths is None:
        paths = {name: HERE / name for name in SOURCE_FILES}
        paths["host_ub.c"] = HERE / "native" / "host_ub.c"
    files = {name: path.read_bytes() for name, path in paths.items()}
    pins = {name: {"bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}
            for name, data in files.items()}
    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode="w:gz") as tar:
        for name, raw in files.items():
            info = tarfile.TarInfo(name)
            info.size = len(raw)
            info.mode = 0o600
            tar.addfile(info, io.BytesIO(raw))
    return stream.getvalue(), pins


class Owner:
    def __init__(self, node, root, evidence, config):
        self.node = node
        self.evidence = evidence
        self.lines = queue.Queue()
        stderr_path = evidence / f"owner-{node}.stderr"
        self.stdout_path = evidence / f"owner-{node}.jsonl"
        argv = logged(python_command(root / "pool.py", "owner"), root / "owner.jsonl")
        for attempt in range(4):
            self.stderr = stderr_path.open("wb")
            self.proc = subprocess.Popen(ssh(node, argv), stdin=subprocess.PIPE,
                                         stdout=subprocess.PIPE, stderr=self.stderr)
            try:
                self.proc.stdin.write(config_bytes(config))
                self.proc.stdin.close()
            except BrokenPipeError:
                pass
            time.sleep(0.45)
            if not refused_before_session(self.proc.poll(), b"", stderr_path.read_bytes()):
                break
            self.stderr.close()
            (evidence / f"owner-{node}.jump-{attempt + 1}.stderr").write_bytes(stderr_path.read_bytes())
            if attempt < 3:
                time.sleep(1.5 * (attempt + 1))
        else:
            raise RuntimeError(f"{node} jump host refused the owner session")
        self.reader = threading.Thread(target=self.read)
        self.reader.start()

    def read(self):
        with self.stdout_path.open("xb") as log:
            for line in self.proc.stdout:
                log.write(line)
                log.flush()
                if b'"owner_ready"' in line:
                    self.lines.put(json.loads(line))
        self.lines.put(None)

    def ready(self):
        row = self.lines.get(timeout=20)
        if row is None:
            raise RuntimeError(f"{self.node} allocator/owner exited before readiness")
        return {"description": {k: v for k, v in row.items() if k not in ("port", "event", "time_ns")},
                "address": [NODES[self.node][1], row["port"]]}

    def wait(self, seconds):
        try:
            code = self.proc.wait(timeout=seconds)
        finally:
            if self.proc.poll() is not None:
                self.reader.join(timeout=3)
                self.stderr.close()
        return code


def execute(case, evidence, continuation=None, max_seconds=110):
    scene = {node: SCENE / host / case for node, (host, _) in NODES.items()}
    data, pins = package()
    evidence.mkdir(parents=True, exist_ok=False)
    (evidence / "source-sync.json").write_text(json.dumps(pins, indent=2), encoding="utf8")

    def install(node):
        run(node, ["python3", "-I", "-S", "-c", INSTALL, str(scene[node]), json.dumps(pins)],
            evidence / f"install-{node}", data)
        run(node, ["gcc", "-std=gnu11", "-Wall", "-Wextra", "-Werror", "-O2", "-shared", "-fPIC",
                   "-I/usr/include/ub/umdk/urma", str(scene[node] / "host_ub.c"), "-lurma",
                   "-Wl,--no-undefined", "-o", str(scene[node] / "librun08_host_ub.so")],
            evidence / f"build-host-ub-{node}", timeout=45)
        return run(node, logged(python_command(scene[node] / "host_preflight.py"),
                               scene[node] / "preflight.log"), evidence / f"preflight-{node}", native_log=True)

    preflights = {node: install(node) for node in NODES}
    if not all(rows[-1]["event"] == "preflight_backing_retired" for rows in preflights.values()):
        raise RuntimeError("both fresh-process preflights must complete")
    secret = secrets.token_bytes(32)
    pool_id, pool_epoch = uuid.uuid4().hex, uuid.uuid4().hex
    owners, directory = {}, {}
    completed = []
    ub_operations = []
    owner_codes = {}
    native_result = None
    matrix_pass = False

    def client(node, op, region, name):
        actor_names = {
            "directory": ("reader",), "produce": ("writer", "control"),
            "rewrite": ("writer", "reader", "control"), "verify": ("reader", "control"),
            "negative": ("writer", "reader", "control", "fault"), "close": ("control",),
        }
        config = {"node": node, "owners": directory, "ub_device": DEVICE,
                  "keys": {key: actor_key(secret, key) for key in actor_names[op]}}
        rows = run(node, logged(python_command(scene[node] / "host_cases.py", op, region),
                                      scene[node] / (name + ".log")),
                   evidence / name, config_bytes(config), native_log=True)
        if rows[-1]["event"] != "case_pass":
            raise RuntimeError(f"{op} {region} did not pass")
        completed.append({"action": op, "node": node, "region": region,
                          "client_pid": rows[0]["pid"], "file": name + ".stdout"})
        ub_operations.extend(row for row in rows if row["event"] == "host_transfer_completed"
                             and row["transport"] == "host_ub_ctp")

    try:
        for node, (host, address) in NODES.items():
            owners[node] = Owner(node, scene[node], evidence, {
                "node": node, "host": host, "address": address, "pool_id": pool_id,
                "ub_device": DEVICE,
                "pool_epoch": pool_epoch, "max_seconds": max_seconds,
                "session_secret": secret.hex(), "peer_ipv4": [ipv4 for _, ipv4 in NODES.values()],
            })
        for node, owner in owners.items():
            directory[node] = owner.ready()
        for node in NODES:
            client(node, "directory", node, f"01-directory-{node}")
        for owner, peer in (("A", "B"), ("B", "A")):
            client(owner, "produce", owner, f"02-produce-{owner}")
            client(peer, "rewrite", owner, f"03-rewrite-{owner}-by-{peer}")
            client(owner, "verify", owner, f"04-owner-verify-{owner}")
            client(peer, "verify", owner, f"05-fresh-peer-verify-{owner}")
        client("B", "negative", "A", "06-negative-A-by-B")
        witnessed = {(row["node"], row["region"], row["operation"]) for row in ub_operations}
        required = {(peer, owner, kind) for owner, peer in (("A", "B"), ("B", "A"))
                    for kind in ("get", "put")}
        if not required <= witnessed:
            raise RuntimeError("Host UB GET and PUT evidence required in both directions")
        matrix_pass = True
        if continuation is not None:
            native_result = continuation(scene, directory, secret, pool_id, pool_epoch)
    finally:
        for node in directory:
            if node == "B" and native_result and native_result.get("owner_quarantined"):
                continue
            try:
                client(node, "close", node, f"07-drain-{node}")
            except (OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as error:
                print(f"Owner {node} drain: {error}", flush=True)
        for node, owner in owners.items():
            try:
                owner_codes[node] = owner.wait(max_seconds + 10)
            except subprocess.TimeoutExpired:
                # The remote owner has its own bounded lifetime. Close only its SSH session.
                owner.proc.terminate()
                owner.wait(8)
                owner_codes[node] = "SSH timeout; remote proof unavailable"
        report = {"pool_id": pool_id, "pool_epoch": pool_epoch, "directory": directory,
                  "steps": completed, "owner_SSH_exits": owner_codes,
                  "backends": {"allocator": "simpler POSIX_SHM", "host_payload": "host_ub_ctp",
                               "local_payload": "local_ddr"},
                  "host_ub_transfers": ub_operations,
                  "host_pass": matrix_pass, "normal_owner_exit": set(owner_codes.values()) == {0}}
        if continuation is not None:
            report["device_result"] = native_result
        (evidence / "host-result.json").write_text(json.dumps(report, indent=2), encoding="utf8")
    if not report["host_pass"] or continuation is None and not report["normal_owner_exit"]:
        raise RuntimeError("Host matrix incomplete")
    print(json.dumps(report), flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("case")
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--manifest-only", action="store_true")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z][a-z0-9-]{2,37}", args.case):
        parser.error("expected a short unique case name")
    if args.manifest_only:
        _, pins = package()
        print(json.dumps({"case": args.case, "destinations": [str(SCENE/host/args.case)
                         for host, _ in NODES.values()], "files": pins}))
        return
    execute(args.case, args.evidence)


if __name__ == "__main__":
    main()
