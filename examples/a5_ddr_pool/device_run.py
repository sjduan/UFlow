"""Keep the verified Host pool live while TaskQueue runs the two inner ranks."""
import argparse
import json
from pathlib import Path
import re
import secrets
import shlex
import subprocess
import time

from device_part import SOURCE_OFFSET, TARGET_LANE, TARGET_OFFSET, TRANSFER_BYTES
from host_cases import expected
from host_run import NODES, SCENE, config_bytes, execute, python_command, refused_before_session, ssh
from pool import ALIGN, actor_key, sha

TASK = re.compile(rb"\btask_\d+(?:_\d+)+\b")
TERMINAL = {"completed", "failed", "cancelled", "expired_unallocated"}

CREATE_CASE = r"""
from pathlib import Path
import json, os, sys
case = Path(sys.argv[1])
assert case.parent.name == 'runs' and case.resolve() == case
assert case.parent.parent.parent == Path('/data/disk2/users/duanshijin/uflow/run08-a5-ddr-20261130')
assert case.parent.parent.name in ('a5dt-1', 'a5dt-2') and case.parent.parent.is_dir()
os.umask(0o077)
case.mkdir(parents=True, exist_ok=False)
(case/'scratch').mkdir()
(case/'device-logs').mkdir()
raw = sys.stdin.buffer.read(16384)
assert json.loads(raw)['rank'] in (0, 1)
with (case/'pair-input.json').open('xb') as f:
    f.write(raw)
print('prepared')
"""
CARD_PROOF = r"""
import json, subprocess, sys, time
ticket = sys.argv[1]
d = json.loads(subprocess.check_output(['task-submit','--monitor','--json'],timeout=12))
devices = d.get('devices')
assert d.get('status') == 'ok' and devices
print(json.dumps({'ticket':ticket, 'snapshot_ok':True, 'confirmed_ns':time.time_ns(),
                  'remaining_card_locks':[v['id'] for v in devices if (v.get('allocation') or {}).get('task_id') == ticket]}))
"""

SUBMIT_WITH_CLOCK = r"""
import subprocess, sys, time
print('queue_submit_ns', time.time_ns(), flush=True)
raise SystemExit(subprocess.call(sys.argv[1:]))
"""
WAIT_FOR_ALLOCATION = r"""
from pathlib import Path
import sys, time
path = Path(sys.argv[1])
deadline = time.monotonic() + int(sys.argv[2])
while True:
    if path.is_file():
        value = path.read_text().strip()
        if value.isdecimal():
            print(value)
            raise SystemExit(0)
    if time.monotonic() >= deadline:
        raise SystemExit(1)
    time.sleep(0.1)
"""
RETIRE = r"""
from pathlib import Path
import json, sys
root = Path(sys.argv[1])
result = root/'native-result.json'
if result.is_file():
    print(result.read_text())
"""


class Pair:
    def __init__(self, build, case, evidence, memory_mode, prepared, transport, *,
                 scene_root=SCENE, launcher=None, runtime_seconds=190):
        self.build = build
        self.case_name = case
        self.evidence = evidence
        self.memory_mode = memory_mode
        self.prepared = prepared
        self.transport = transport
        self.launcher = launcher
        self.runtime_seconds = runtime_seconds
        self.dirs = {n: scene_root / h / "runs" / case for n, (h, _) in NODES.items()}
        self.roots = {n: scene_root / h / build for n, (h, _) in NODES.items()}
        self.tickets = {}
        self.submitted = {}
        self.node_submitted = {}
        self.allocations = {}
        self.counter = 0
        self.statuses = {}
        self.results = {}
        self.closed = {}
        self.uncertain_submission = set()
        self.ever_running = set()
        self.prepared_cases = set()

    def event(self, event, **fields):
        row = {"event": event, "time_ns": time.time_ns(), **fields}
        with (self.evidence / "device-timeline.jsonl").open("a", encoding="utf8") as log:
            log.write(json.dumps(row) + "\n")
        if event in ("ticket", "card_allocated", "terminal", "card_returned"):
            print(json.dumps(row), flush=True)

    def call(self, node, label, argv, data=None, timeout=28):
        for retry in range(4):
            result = subprocess.run(ssh(node, argv), input=data, capture_output=True, timeout=timeout)
            n = self.counter
            self.counter += 1
            base = self.evidence / f"queue-{n:03d}-{node}-{label}"
            base.with_suffix(".stdout").write_bytes(result.stdout)
            base.with_suffix(".stderr").write_bytes(result.stderr)
            if not refused_before_session(result.returncode, result.stdout, result.stderr):
                return result
            time.sleep(1.5 * (retry + 1))
        return result

    def submit(self, node):
        root, case = self.roots[node], self.dirs[node]
        elf = "librun08_ddr.so" if self.transport == "aiv" else "librun08_hixl.so"
        inner = python_command(root/"device_part.py", "--library", str(root/"build"/elf),
                               "--case", str(case), "--transport", self.transport)
        if self.launcher is not None:
            inner = self.launcher(root, case)
        launch = ["flock", "-s", str(case.parent.parent/".a5-assets.lock"), *inner]
        env = {
            "A5_TEST_CASE_DIR": case, "TMPDIR": case/"scratch", "TMP": case/"scratch",
            "TEMP": case/"scratch", "ASCEND_PROCESS_LOG_PATH": case/"device-logs",
            "ASCEND_WORK_PATH": case/"scratch", "HCCL_IF_IP": NODES[node][1],
            "HCCL_CONNECT_TIMEOUT": "120", "HCCL_EXEC_TIMEOUT": "50",
        }
        argv = ["task-submit", "--device", "auto", "--device-num", "1",
                "--timeout", "0", "--max-time", str(self.runtime_seconds)]
        for key, val in env.items():
            argv.extend(["--env", f"{key}={val}"])
        argv.append(shlex.join(launch))
        self.submitted[node] = time.time_ns()
        self.uncertain_submission.add(node)
        try:
            result = self.call(node, "submit", ["python3", "-I", "-S", "-c", SUBMIT_WITH_CLOCK, *argv])
            found = set(TASK.findall(result.stdout))
            for line in result.stdout.splitlines():
                if line.startswith(b"queue_submit_ns ") and line.split()[-1].isdigit():
                    self.node_submitted[node] = int(line.split()[-1])
                    break
        except subprocess.TimeoutExpired:
            found = set()
        if len(found) != 1:
            lookup = self.call(node, "find-submit", ["task-submit", "--find", str(case)])
            found = set(TASK.findall(lookup.stdout))
        if len(found) != 1:
            raise RuntimeError(f"{node} unique task receipt unavailable; no second submission")
        ticket = found.pop().decode("ascii")
        self.tickets[node] = ticket
        self.uncertain_submission.discard(node)
        self.event("ticket", node=node, ticket=ticket, submitted_ns=self.submitted[node])
        p = self.call(node, "record-ticket", ["python3", "-I", "-S", "-c",
                      "from pathlib import Path; import sys; (Path(sys.argv[1])/'task.ticket').write_text(sys.argv[2]+'\\n')",
                      str(case), ticket])
        if p.returncode:
            raise RuntimeError(f"{node} could not persist exact task receipt")

    def status(self, node):
        result = self.call(node, "status", ["task-submit", "--status", self.tickets[node]])
        label = result.stdout.decode(errors="replace").strip().split()
        state = label[0] if label else "unavailable"
        if state == "running":
            self.ever_running.add(node)
        if state == "not_found" and node not in self.ever_running and node not in self.allocations:
            # TaskQueue can remove an unallocated pending ticket upon cancel.
            # The exact no-allocation marker and card/owner audits still apply.
            p = self.call(node, "unallocated-marker", ["test", "!", "-e", str(self.dirs[node] / "allocated-at")])
            if p.returncode == 0:
                state = "expired_unallocated"
        if state != self.statuses.get(node):
            self.event("terminal" if state in TERMINAL else "ticket_state",
                       node=node, ticket=self.tickets[node], state=state)
        self.statuses[node] = state
        return state

    def allocation(self, node, wait_seconds=0):
        marker = str(self.dirs[node] / "allocated-at")
        argv = ["cat", marker]
        if wait_seconds:
            argv = ["python3", "-I", "-S", "-c", WAIT_FOR_ALLOCATION, marker, str(wait_seconds)]
        result = self.call(node, "allocation", argv, timeout=max(28, wait_seconds + 15))
        if result.returncode == 0 and result.stdout.strip().isdigit():
            actual = int(result.stdout.strip())
            if node not in self.allocations:
                self.event("card_allocated", node=node, ticket=self.tickets[node],
                           runner_started_ns=actual)
            self.allocations[node] = actual
            return True
        return False

    def wait_allocation_B(self, keepalive):
        renew_at = time.monotonic() + 120
        while True:
            try:
                if self.allocation("B", wait_seconds=25):
                    return True
                if self.status("B") in TERMINAL:
                    return False
            except subprocess.TimeoutExpired:
                pass
            if time.monotonic() >= renew_at:
                keepalive()
                renew_at = time.monotonic() + 120

    def wait_terminal(self, seconds):
        deadline = time.monotonic() + seconds
        pending = set(self.tickets)
        while pending and time.monotonic() < deadline:
            for node in tuple(pending):
                if self.status(node) in TERMINAL:
                    pending.remove(node)
            if len(self.tickets) == 2 and len(pending) == 1:
                waiting = next(iter(pending))
                if self.statuses[waiting] in ("queued", "pending"):
                    break
            if pending:
                time.sleep(4)
        return pending

    def cleanup_case(self, node, ticket=None):
        case = self.dirs[node]
        command = ["python3", str(self.roots[node] / "a5_cleanup.py"), "round", str(case), "--apply"]
        if ticket is not None:
            command.extend(["--ticket", ticket])
        cleanup = self.call(node, "round-cleanup", command, timeout=40)
        if cleanup.returncode:
            return {"scratch_cleanup_exit": cleanup.returncode, "session_input_removed": False}
        discard = self.call(node, "discard-session-input", ["python3", "-I", "-S", "-c",
                            "from pathlib import Path; import sys; (Path(sys.argv[1])/'pair-input.json').unlink()",
                            str(case)])
        return {"scratch_cleanup_exit": 0, "session_input_removed": discard.returncode == 0}

    def retire(self):
        for node in sorted(self.prepared_cases - self.tickets.keys() - self.uncertain_submission):
            self.closed[node] = {"state": "not_submitted", **self.cleanup_case(node)}
        pending = self.wait_terminal(25)
        for node in pending:
            state = self.statuses[node]
            if state in ("queued", "pending"):
                self.call(node, "cancel-exact", ["task-submit", "--cancel", self.tickets[node]])
        pending = self.wait_terminal(45) if pending else set()
        for node in pending:
            if self.statuses[node] == "running":
                self.call(node, "terminate-exact", ["task-submit", "--kill", self.tickets[node]])
        if pending and self.wait_terminal(22):
            raise RuntimeError("paired tasks do not have verified terminal states")
        for node, ticket in self.tickets.items():
            case = self.dirs[node]
            self.allocation(node)
            self.call(node, "task-log", ["task-submit", "--log", ticket], timeout=30)
            self.call(node, "device-usage", ["task-submit", "--device-usage", ticket, "--json"])
            proof = self.call(node, "card-proof", ["python3", "-I", "-S", "-c", CARD_PROOF, ticket])
            card = json.loads(proof.stdout) if proof.returncode == 0 else {}
            if card.get("remaining_card_locks") != []:
                raise RuntimeError(f"{node} exact task card release is not verified")
            allocated = self.allocations.get(node)
            submitted = self.node_submitted.get(node)
            confirmed = card.get("confirmed_ns")
            self.event("card_returned", node=node, ticket=ticket,
                       queue_seconds=(allocated - submitted) / 1e9 if allocated and submitted else None,
                       held_seconds_until_confirmed=(confirmed - allocated) / 1e9 if allocated and confirmed else None)
            result = self.call(node, "native-result", ["python3", "-I", "-S", "-c", RETIRE, str(case)])
            if result.returncode == 0 and result.stdout.strip():
                self.results[node] = json.loads(result.stdout)
            self.closed[node] = {"ticket": ticket, "card_locks_returned": True,
                                 "state": self.statuses[node], **self.cleanup_case(node, ticket)}

    def run(self, scene, owners, key, pool_id, pool_epoch):
        keys = {name: actor_key(key, name) for name in ("device", "control")}

        def owner(phase, node="B", **fields):
            data = {"node": node, "owners": owners, "keys": keys, "phase": phase, **fields}
            args = python_command(scene[node] / "host_cases.py", "native_control", node)
            p = self.call(node, "owner-" + phase, args, config_bytes(data))
            if p.returncode:
                raise RuntimeError(f"{node} authority {phase} failed with exit {p.returncode}")
            return [json.loads(line) for line in p.stdout.splitlines()][-2]

        reservation = owner("prepare")
        grant, backing = reservation["grant"], reservation["backing"]

        def keepalive():
            owner("keepalive", node="A")
            owner("keepalive", binding=grant["binding"])

        pair_key = secrets.token_hex(32)
        port = 43100 + secrets.randbelow(400)
        configuration = {"pool_id": pool_id, "pool_epoch": pool_epoch, "ipv4": [info[1] for info in NODES.values()],
                         "port": port, "pair_key": pair_key, "pair_seconds": 90, "memory_mode": self.memory_mode}
        report = {"pool_id": pool_id, "pool_epoch": pool_epoch, "backing": owners["B"]["description"]["backing"],
                  "memory_mode": self.memory_mode, "transport": self.transport,
                  "Host_preflights": self.prepared, "device_pass": False}
        try:
            for rank, node in enumerate(NODES):
                config = {**configuration, "rank": rank, "transport": self.transport,
                          "library_sha256": self.prepared[node]["preflight"]["binary_sha256"]}
                if node == "B":
                    config["backing"] = backing
                case = self.dirs[node]
                cert = self.call(node, "prepare-case", ["python3", "-I", "-S", "-c", CREATE_CASE, str(case)],
                                 config_bytes(config))
                if cert.returncode:
                    raise RuntimeError(f"{node} could not prepare the scoped device case")
                self.prepared_cases.add(node)
            self.submit("B")
            if self.wait_allocation_B(keepalive):
                self.submit("A")
                self.wait_terminal(245)
        except (RuntimeError, OSError, ValueError, subprocess.TimeoutExpired) as error:
            report["controller_error"] = str(error)
        finally:
            self.retire()
        report["tickets"] = self.closed
        report["native"] = self.results
        before = expected("B", modified=True)
        raw = json.dumps(self.results, sort_keys=True).encode()
        a, b = (self.results.get(node, {}) for node in NODES)
        clean = all(v.get("native_cleanup") is True for v in (a, b))
        no_store = not self.uncertain_submission and all(
            (self.statuses[node] == "expired_unallocated" and node not in self.allocations)
            or (self.results.get(node, {}).get("native_cleanup") is True
                and self.results[node].get("D2RH") == "not_run")
            for node in self.tickets
        )
        if clean and a.get("D2RH") == b.get("D2RH") == "complete" and b.get("B_mapping_closed") is True:
            idx = TARGET_LANE * ALIGN + TARGET_OFFSET
            pattern = bytes(x ^ 0x5A for x in before[SOURCE_OFFSET:SOURCE_OFFSET + TRANSFER_BYTES])
            expected_data = before[:idx] + pattern + before[idx+TRANSFER_BYTES:]
            origin = sha(expected_data)
            if b.get("original_B_mapping_readback_sha256") != origin:
                raise RuntimeError("B's native-side data did not validate")
            report["owner_readback"] = owner("finish", grant=grant, receipt={
                "disposition": "store_complete", "evidence_sha256": sha(raw), "full_sha256": origin})["proof"]
            report["physical_directions_pass"] = True
            report["device_pass"] = self.transport == "aiv"
        elif no_store:
            report["preserved_original_B"] = owner("finish", grant=grant, receipt={
                "disposition": "abort_before_store", "evidence_sha256": sha(raw), "full_sha256": sha(before)})["proof"]
        else:
            report["owner_quarantine"] = owner("quarantine")["proof"]
            report["owner_quarantined"] = True
        (self.evidence / "device-result.json").write_text(json.dumps(report, indent=2), encoding="utf8")
        return report


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("case")
    parser.add_argument("--evidence", required=True, type=Path)
    parser.add_argument("--native-build", required=True)
    parser.add_argument("--native-proof", required=True, type=Path)
    parser.add_argument("--memory-mode", choices=("direct-host", "mapped-host"), default="mapped-host")
    parser.add_argument("--transport", choices=("aiv", "hixl"), default="aiv")
    args = parser.parse_args()
    if not re.fullmatch(r"device-[a-z0-9-]{3,28}", args.case):
        parser.error("select a unique device-* case")
    if not re.fullmatch(r"native-[a-z0-9-]{3,28}", args.native_build):
        parser.error("select a prepared build")
    prepared = json.loads(args.native_proof.read_bytes())
    if prepared.keys() != NODES.keys() or not all(
        row["prepared"] and row["root"] == str(SCENE/NODES[node][0]/args.native_build)
        and row["preflight"]["event"] == "device_runner_host_preflight"
        and row["preflight"].get("transport", "aiv") == args.transport
        for node, row in prepared.items()
    ):
        parser.error("both exact fresh Host preflights are required")
    pair = Pair(args.native_build, args.case, args.evidence, args.memory_mode, prepared, args.transport)

    # Reproduce the Host matrix and hand its live original backing to the
    # devices. Each stage keeps its own result and share of the same epoch.
    def continuation(scene, owners, key, pool_id, pool_epoch):
        return pair.run(scene, owners, key, pool_id, pool_epoch)

    execute(args.case, args.evidence, continuation=continuation, max_seconds=1050)
    result = json.loads((args.evidence / "device-result.json").read_bytes())
    ok = result["device_pass"] if args.transport == "aiv" else result.get("physical_directions_pass")
    raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    main()
