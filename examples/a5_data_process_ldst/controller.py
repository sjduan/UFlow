"""Prepare and run one two-node data-process test scene through TaskQueue."""

import argparse
import json
from pathlib import Path
import re
import secrets
import subprocess
import time
import uuid

from cases import DEVICE, HOST
from device_run import CREATE_CASE, Pair
from host_run import NODES, SCENE, config_bytes, refused_before_session, ssh
from stage import ROOT, SUITE, prepare


CREATE_DEVICE = CREATE_CASE.replace(str(SCENE), str(ROOT))
CREATE_PROVIDER = CREATE_DEVICE.replace("'runs'", "'providers'")
CAPACITY = """
import json,subprocess,sys
d=json.loads(subprocess.check_output(['task-submit','--monitor','--json'],timeout=15))
print(json.dumps({k:d.get(k) for k in ('status','inventory_complete','age_ms','observed_at','summary')}))
"""
PROVIDER_SHELL = r"""
set -euo pipefail
root="$1"
case_dir="$2"
src="$root/source/examples/a5_data_process_ldst"
source "$src/runtime_env.sh" "$root"
export TMPDIR="$root/build/tmp" TMP="$root/build/tmp" TEMP="$root/build/tmp"
"$PYPTO_DEMO_PYTHON" -u -B "$src/host_provider.py" "$case_dir" "$root/build" 2>&1 | tee "$case_dir/provider.log"
"""
READ_PROVIDER = r"""
import json,sys,time
from pathlib import Path
path=Path(sys.argv[1])
end=time.monotonic()+45
while time.monotonic()<end:
    if path.is_file():
        d=json.loads(path.read_bytes())
        d.pop('local_path', None)
        print(json.dumps(d))
        raise SystemExit(0)
    time.sleep(.1)
raise SystemExit(1)
"""
RELEASE_PROVIDER = r"""
import sys
from pathlib import Path
p=Path(sys.argv[1])
q=p/'provider-release.json.new'
with q.open('xb') as f: f.write(sys.stdin.buffer.read(4096))
q.replace(p/'provider-release.json')
"""


def load(path):
    return json.loads(path.read_bytes())


def launch(root, case):
    return ["bash", str(root / SUITE / "device_entry.sh"), str(root), str(case)]


class Run:
    def __init__(self, name, build, evidence, host_ready, host_only):
        self.evidence = evidence
        self.host_only = host_only
        self.pair = Pair(build, name, evidence, "original-provider", host_ready, "aiv",
                         scene_root=ROOT, launcher=launch, runtime_seconds=270)
        self.providers = {n: self.pair.dirs[n].parent.parent / "providers" / name for n in NODES}
        self.children = {}
        self.started = set()

    def checked(self, node, label, argv, data=None, timeout=28):
        p = self.pair.call(node, label, argv, data=data, timeout=timeout)
        if p.returncode:
            raise RuntimeError(f"{node} {label} failed with exit {p.returncode}, see {self.evidence}")
        return p.stdout

    def refresh(self):
        for node in self.started:
            self.checked(node, "owner-keepalive", ["touch", str(self.providers[node] / "provider-keepalive")])

    def wait_available(self):
        while True:
            snapshots = {}
            for node in NODES:
                response = self.pair.call(node, "capacity", ["python3", "-I", "-S", "-c", CAPACITY])
                snapshot = json.loads(response.stdout) if response.returncode == 0 else {}
                snapshots[node] = snapshot
            ready = all(record.get("status") == "ok" and record.get("inventory_complete") is True
                        and 0 <= record.get("age_ms", 999999) <= 15000
                        and record.get("summary", {}).get("free", 0) >= 1
                        for record in snapshots.values())
            self.pair.event("capacity", required_per_host=1, snapshots=snapshots,
                            decision="can_submit" if ready else "recheck_in_10_minutes")
            if ready:
                return
            print("Waiting for both A5 hosts to have an eligible card, next check in 10 minutes", flush=True)
            until = time.monotonic() + 600
            while time.monotonic() < until:
                self.refresh()
                time.sleep(min(120, max(0, until - time.monotonic())))

    def start(self, node, config):
        root, case = self.pair.roots[node], self.providers[node]
        self.checked(node, "prepare-provider", ["python3", "-I", "-S", "-c", CREATE_PROVIDER, str(case)],
                     config_bytes(config))
        log = self.evidence / f"provider-{node}.jsonl"
        err = self.evidence / f"provider-{node}.stderr"
        command = ["bash", "-c", PROVIDER_SHELL, "provider", str(root), str(case)]
        for i in range(4):
            with log.open("ab") as stdout, err.open("ab") as stderr:
                child = subprocess.Popen(ssh(node, command), stdout=stdout, stderr=stderr)
            time.sleep(0.4)
            if refused_before_session(child.poll(), b"", err.read_bytes()):
                time.sleep(i + 1)
                continue
            self.children[node] = child
            self.started.add(node)
            return
        raise RuntimeError(f"{node} provider could not connect through PyPTO")

    def end(self, safe):
        retired = {}
        for node in sorted(self.started):
            case = self.providers[node]
            wrote = self.pair.call(node, "release-provider",
                                   ["python3", "-I", "-S", "-c", RELEASE_PROVIDER, str(case)],
                                   config_bytes({"safe": safe}))
            if wrote.returncode:
                continue
            raw = self.checked(node, "provider-retired", ["python3", "-I", "-S", "-c", READ_PROVIDER,
                               str(case / "provider-retired.json")], timeout=54)
            retired[node] = json.loads(raw)
            self.children[node].wait(timeout=12)
            self.checked(node, "discard-provider-input", ["rm", "--", str(case / "pair-input.json")])
        return retired

    def execute(self):
        pair = self.pair
        if not self.host_only:
            self.wait_available()
        secret, epoch = uuid.uuid4().hex, uuid.uuid4().hex
        port = 45000 + secrets.randbelow(6000)
        config = {"ipv4": [info[1] for info in NODES.values()], "port": port, "host_port": port + 1,
                  "pair_key": secrets.token_hex(32), "pair_seconds": 75, "pool_id": secret, "pool_epoch": epoch}
        ready = {}
        error = None
        safe = True
        retired = {}
        try:
            for node in ("B", "A"):
                self.start(node, {**config, "rank": int(node == "B")})
            for node in NODES:
                ready[node] = json.loads(self.checked(node, "provider-ready", [
                    "python3", "-I", "-S", "-c", READ_PROVIDER, str(self.providers[node] / "provider-ready.json"),
                ], timeout=54))
            if not self.host_only:
                for node in NODES:
                    self.checked(node, "prepare-device", ["python3", "-I", "-S", "-c", CREATE_DEVICE,
                                 str(pair.dirs[node])], config_bytes({**config, "rank": int(node == "B")}))
                    pair.prepared_cases.add(node)
                self.wait_available()
                self.refresh()
                safe = False
                pair.submit("B")
                if pair.wait_allocation_B(self.refresh):
                    pair.submit("A")
                    self.refresh()
                    pair.wait_terminal(330)
        except (RuntimeError, OSError, ValueError, subprocess.TimeoutExpired) as exc:
            error = str(exc)
        finally:
            if pair.prepared_cases and not pair.uncertain_submission:
                try:
                    pair.retire()
                    no_allocation = not pair.allocations and all(
                        record["state"] in ("expired_unallocated", "not_submitted")
                        for record in pair.closed.values()
                    )
                    safe = no_allocation or (set(pair.results) == {"A", "B"} and all(
                        result["native_cleanup"] and not result["completion_unknown"] for result in pair.results.values()
                    ))
                except (RuntimeError, OSError, ValueError, subprocess.TimeoutExpired) as exc:
                    error = error or str(exc)
            if not pair.uncertain_submission:
                try:
                    retired = self.end(safe)
                except (RuntimeError, OSError, ValueError, subprocess.TimeoutExpired) as exc:
                    error = error or str(exc)
        success = (not error and set(retired) == {"A", "B"} and all(
            proof["state"] == "unlinked" for proof in retired.values()
        ) and set(ready) == {"A", "B"} and all(
            [entry["move"] for entry in proof["host"]] == [move.name for move in HOST]
            for proof in ready.values()
        ) and (self.host_only or set(pair.results) == {"A", "B"} and all(
            proof["native_cleanup"] and proof["compute_retired"] and
            [entry["move"] for entry in proof["device_moves"]] == [move.name for move in DEVICE]
            for proof in pair.results.values()
        )))
        report = {"passed": success, "host_only": self.host_only, "provider_retirement": retired,
                  "error": error, "host": ready, "device": pair.results, "tickets": pair.closed,
                  "host_preflight": pair.prepared, "object_version": 1, "pool_epoch": epoch}
        (self.evidence / "result.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf8")
        print(json.dumps({"passed": success, "host_only": self.host_only, "error": error,
                          "device_results": {n: [s["move"] for s in r.get("device_moves", [])]
                                             for n, r in pair.results.items()}}), flush=True)
        return success


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    prep = sub.add_parser("prepare")
    prep.add_argument("build")
    prep.add_argument("--evidence", type=Path, required=True)
    prep.add_argument("--cleanup", type=Path, required=True)
    prep.add_argument("--host-only", action="store_true")
    run = sub.add_parser("run")
    run.add_argument("case")
    run.add_argument("--build", required=True)
    run.add_argument("--host-ready", type=Path, required=True)
    run.add_argument("--evidence", type=Path, required=True)
    run.add_argument("--host-only", action="store_true")
    args = parser.parse_args()
    for name in (args.build, getattr(args, "case", args.build)):
        if not re.fullmatch(r"[a-z][a-z0-9-]{2,40}", name):
            parser.error("choose a fresh short scene name")
    if args.action == "prepare":
        prepare(args.build, "host" if args.host_only else "native", args.evidence, args.cleanup.resolve(strict=True))
        return
    proof = load(args.host_ready)
    if set(proof) != set(NODES) or any(
        proof[n]["root"] != str(ROOT / NODES[n][0] / args.build)
        or not proof[n]["proof"]["prepared"]
        or (not args.host_only and proof[n]["proof"]["mode"] != "native") for n in NODES
    ):
        parser.error("require the fresh Host loading proof for this build on both machines")
    args.evidence.mkdir(parents=True, exist_ok=False)
    if not Run(args.case, args.build, args.evidence, proof, args.host_only).execute():
        raise SystemExit(1)


if __name__ == "__main__":
    main()
