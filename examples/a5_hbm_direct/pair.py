"""Prepare one private control pair, submit two one-card jobs and verify retirement.

Run this on the submitter with the configured PyPTO SSH jump. Both role
directories must already pass prepare_host.sh. Keep a different case per run.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import ipaddress
import json
from pathlib import Path
import re
import secrets
import shlex
import subprocess
import time


ROOT = "/data/disk2/users/duanshijin/uflow/run08-a5-hbm-20261130"
HOSTS = {"P": "a5dt-1", "D": "a5dt-2"}
SSH = ["ssh", "-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", "-o", "ServerAliveInterval=15",
       "-o", "ServerAliveCountMax=4", "-J", "PyPTO"]
TICKET = re.compile(r"(?<!\w)task_\d+(?:_\d+)+(?!\w)")
TERMINAL = {"completed", "failed", "cancelled", "expired_unallocated"}

CASE_SETUP = """
import json, os, pathlib, socket, sys
scene, path = map(pathlib.Path, sys.argv[1:])
data = json.load(sys.stdin)
if not (scene / 'prepared/host-ready.json').is_file():
    raise RuntimeError('Host readiness gate missing')
if scene.resolve() != scene or not path.is_relative_to(scene / 'runs'):
    raise RuntimeError('wrong role scope')
with socket.socket() as s:
    s.bind((data['local_ip'], 0))
path.mkdir(mode=0o700)
with (path / 'pair.private.json').open('x', encoding='ascii') as handle:
    os.chmod(handle.name, 0o600)
    json.dump(data, handle)
print('role case prepared')
"""

CONTROL_PROBE = """
import json, pathlib, socket, sys
cfg = json.loads((pathlib.Path(sys.argv[1]) / 'pair.private.json').read_text())
nonce = cfg['nonce'].encode('ascii')
port = cfg['host_probe_port']
if cfg['role'] == 'D':
    with socket.socket() as bound:
        bound.bind((cfg['local_ip'], port))
        bound.settimeout(15)
        bound.listen(1)
        print('listening', flush=True)
        conn, addr = bound.accept()
    with conn:
        conn.settimeout(5)
        if addr[0] != cfg['peer_ip'] or conn.makefile('rb').readline(64) != nonce + b'\\n':
            raise ValueError('control probe wrong peer')
        conn.sendall(b'ok\\n')
else:
    with socket.create_connection((cfg['peer_ip'], port), 6,
                                  source_address=(cfg['local_ip'], 0)) as conn:
        conn.sendall(nonce + b'\\n')
        if conn.makefile('rb').readline(8) != b'ok\\n':
            raise ValueError('control probe rejected')
print('paired Host probe passed')
"""

WAIT_ALLOCATION = """
import pathlib, sys, time
marker = pathlib.Path(sys.argv[1])
end = time.monotonic() + 25
while time.monotonic() < end:
    if marker.is_file() and marker.stat().st_size:
        sys.exit(0)
    time.sleep(0.1)
sys.exit(1)
"""

COLLECT = """
import hashlib, json, pathlib, re, sys
case = pathlib.Path(sys.argv[1])
files = {}
for name in ('launcher-events.jsonl','owner-events.jsonl','queue.log','round-cleanup.json'):
    path = case / name
    if not path.is_file(): continue
    raw = path.read_bytes()
    out = {'bytes':len(raw),'sha256':hashlib.sha256(raw).hexdigest()}
    if name.endswith('events.jsonl'):
        # Keep operation codes and result fields, not exception strings that can include addresses.
        events = [json.loads(line) for line in raw.splitlines() if line]
        for event in events:
            event.pop('error', None)
            event.pop('reason', None)
        out['events'] = events
    elif name == 'round-cleanup.json':
        try: out['proof']=json.loads(raw)
        except ValueError: out['parsed']=False
    files[name]=out
native = []
root = case / 'device-logs'
for path in sorted(root.rglob('*')):
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 64*1024*1024:
        continue
    found = []
    seen = set()
    matches = 0
    with path.open('rb') as log:
        for line_no, raw in enumerate(log, 1):
            markers = [word for word in ('DEV_NET','UB_CTP','AicpuTsUrmaChannel',
                                        'HixlCSClientConnect','BatchPutSync','HixlCSClientDestroy')
                       if word.encode() in raw]
            if markers:
                matches += 1
                if len(found) < 70 or set(markers) - seen:
                    found.append({'line':line_no,'markers':markers})
                seen.update(markers)
    if found:
        native.append({'path':str(path.relative_to(case)),'sha256':hashlib.sha256(path.read_bytes()).hexdigest(),
                       'matches':matches,'rows':found})
timing = {}
for name in ('submitted-at','allocated-at','released-at','task.ticket','device','task.final'):
    p = case / name
    if p.is_file(): timing[name]=p.read_text().strip()
print(json.dumps({'timing':timing,'files':files,'native_logs':native},sort_keys=True))
"""


def scene(role):
    return f"{ROOT}/{role}"


def remote_case(role, name):
    return f"{scene(role)}/runs/{name}"


def ssh(role, command, *, data=None, timeout=18, check=True, read=False):
    attempts = 3 if read else 1
    for i in range(attempts):
        try:
            proc = subprocess.run([*SSH, HOSTS[role], command], input=data, capture_output=True, timeout=timeout)
        except subprocess.TimeoutExpired:
            if i + 1 >= attempts:
                raise
            time.sleep(1 + i)
        else:
            if proc.returncode != 255 or i + 1 >= attempts:
                break
            time.sleep(1 + i)
    if check and proc.returncode:
        hint = proc.stderr.decode(errors="replace").strip()
        raise RuntimeError(f"{role} SSH exit={proc.returncode}: {hint[:700]}")
    return proc


def py(code, *args):
    return shlex.join(["python3", "-B", "-c", code, *args])


def control_ip(role):
    connection = ssh(role, 'printf "%s\\n" "$SSH_CONNECTION"', read=True).stdout.decode("ascii").split()
    if len(connection) != 4:
        raise RuntimeError(f"{role} SSH did not report its local endpoint")
    return str(ipaddress.IPv4Address(connection[2]))


def setup(name, port):
    ips = {role: control_ip(role) for role in HOSTS}
    nonce = secrets.token_hex(16)
    for role in ("P", "D"):
        peer = "P" if role == "D" else "D"
        private = {"role": role, "session": name, "nonce": nonce, "local_ip": ips[role],
                   "peer_ip": ips[peer], "local_host": HOSTS[role], "peer_host": HOSTS[peer],
                   "control_port": port, "server_ip": ips["D"], "hixl_port": port + 1,
                   "host_probe_port": port + 2}
        ssh(role, py(CASE_SETUP, scene(role), remote_case(role, name)),
            data=json.dumps(private).encode("ascii"))
    with subprocess.Popen([*SSH, HOSTS["D"], py(CONTROL_PROBE, remote_case("D", name))],
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE) as d:
        # Host listener is itself bounded to 15s.
        if d.stdout.readline().strip() != b"listening":
            raise RuntimeError("D did not listen in Host probe")
        p = ssh("P", py(CONTROL_PROBE, remote_case("P", name)), timeout=12)
        out, _ = d.communicate(timeout=18)
        if d.returncode != 0 or not all(b"paired Host probe passed" in x for x in (p.stdout, out)):
            raise RuntimeError("paired Host control preflight failed")
    print("P and D passed the CPU-only control socket preflight", flush=True)


def submit(role, name, queue_timeout, dispatch):
    case = remote_case(role, name)
    q = shlex.quote
    runner = f'A5_TEST_CASE_DIR={q(case)} bash {q(scene(role)+"/source/examples/a5_hbm_direct/device_entry.sh")} {q(case)} "$TASK_DEVICE"'
    task_cmd = shlex.join(["task-submit", "--device", "auto", "--device-num", "1", "--timeout",
                           str(queue_timeout), "--max-time", "210", runner])
    script = (f"set -eu; cd {q(case)}; test ! -e submitted-at; date -Ins > submitted-at; "
              f"task=$({task_cmd}); printf '%s\\n' \"$task\" | tee task.ticket")
    dispatch[f"{role}_submit_started_ns"] = time.time_ns()
    try:
        proc = ssh(role, script, check=False)
        ids = set(TICKET.findall(proc.stdout.decode(errors="replace")))
    except subprocess.TimeoutExpired:
        ids = set()
    # Receipt loss may mean a live task. Search the unique case command and never resubmit.
    if len(ids) != 1:
        proc = ssh(role, shlex.join(["task-submit", "--find", case]), read=True)
        ids = set(TICKET.findall(proc.stdout.decode(errors="replace")))
    if len(ids) != 1:
        raise RuntimeError(f"{role} queue receipt is missing or ambiguous; use --find with the case")
    ticket = ids.pop()
    print(f"{role} {ticket} submitted", flush=True)
    return ticket


def status(role, name, ticket):
    try:
        proc = ssh(role, shlex.join(["task-submit", "--status", ticket]), read=True, check=False)
    except subprocess.TimeoutExpired:
        return ""
    if proc.returncode == 255:
        return ""
    state = proc.stdout.decode(errors="replace").strip()
    if state == "not_found":
        marker = remote_case(role, name) + "/allocated-at"
        if ssh(role, "test ! -e " + shlex.quote(marker), read=True, check=False).returncode == 0:
            return "expired_unallocated"
    if not state or state == "not_found" or proc.returncode:
        raise RuntimeError(f"{role} {ticket} has no verifiable queue state")
    return state


def first_state(text):
    return text.split(maxsplit=1)[0] if text else "unknown"


def wait_d_allocation(name, ticket):
    marker = remote_case("D", name) + "/allocated-at"
    while True:
        try:
            observed = ssh("D", py(WAIT_ALLOCATION, marker), timeout=35, check=False)
            if observed.returncode == 0:
                return time.time_ns()
            state = first_state(status("D", name, ticket))
        except subprocess.TimeoutExpired:
            continue
        if state in TERMINAL:
            raise RuntimeError(f"D ticket ended before device allocation: {state}")


def wait_terminal(role, name, ticket, peer_ticket):
    # --wait logs can have topology addresses, so keep those on the remote case.
    end = time.monotonic() + 435
    while time.monotonic() < end:
        state = status(role, name, ticket)
        if first_state(state) in TERMINAL:
            return state
        if (role == "P" and first_state(state) in ("pending", "queued") and peer_ticket
                and first_state(status("D", name, peer_ticket)) in TERMINAL):
            ssh(role, shlex.join(["task-submit", "--cancel", ticket]), check=False)
        time.sleep(1.5)
    raise TimeoutError(f"{role} {ticket} did not reach a terminal state")


def closeout(role, name, ticket, output, peer_ticket=None):
    case = remote_case(role, name)
    q = shlex.quote
    st = wait_terminal(role, name, ticket, peer_ticket)
    print(f"{role} {ticket} {st}", flush=True)
    script = (f"set -eu; cd {q(case)}; "
              f"if test ! -s task.ticket; then printf '%s\\n' {q(ticket)} >task.ticket; fi; "
              f"printf '%s\\n' {q(st)} >task.final; "
              f"task-submit --log {q(ticket)} >queue.log 2>&1 || true; "
              f"task-submit --device-usage {q(ticket)} --json >device-usage.json 2>&1 || true; "
              f"python3 -B {q(scene(role)+'/source/a5_cleanup.py')} round {q(case)} --ticket {q(ticket)} "
              "--apply >round-cleanup.json 2>&1; date -Ins >released-at")
    cleanup = ssh(role, script, check=False, timeout=45)
    evidence = ssh(role, py(COLLECT, case), read=True, timeout=45)
    (output / (role + "-case.json")).write_bytes(evidence.stdout)
    if cleanup.returncode:
        raise RuntimeError(f"{role}: round cleanup failed, see raw round-cleanup.json on A5")
    if role == "D":
        for name in ("destination-0.bin", "destination-1.bin", "destination-2.bin"):
            got = ssh(role, "cat -- " + q(case + "/" + name), check=False, read=True)
            if got.returncode == 0:
                if len(got.stdout) != 12288:
                    raise RuntimeError("unexpected size for synthetic destination image")
                (output / name).write_bytes(got.stdout)
    return st


def run(name, output, port, queue):
    output.mkdir(parents=True, exist_ok=False)
    setup(name, port)
    tickets = {}
    dispatch = {"queue_timeout_seconds": queue}
    ticket_file = output / "tickets.json"
    dispatch_file = output / "dispatch.json"
    failure = None
    try:
        tickets["D"] = submit("D", name, queue, dispatch)
        ticket_file.write_text(json.dumps(tickets, indent=2) + "\n")
        dispatch_file.write_text(json.dumps(dispatch, indent=2) + "\n")
        dispatch["D_allocation_observed_ns"] = wait_d_allocation(name, tickets["D"])
        tickets["P"] = submit("P", name, queue, dispatch)
    except Exception as error:
        failure = error
        for role, ticket in tickets.items():
            if first_state(status(role, name, ticket)) in ("pending", "queued"):
                ssh(role, shlex.join(["task-submit", "--cancel", ticket]), check=False)
    finally:
        ticket_file.write_text(json.dumps(tickets, indent=2) + "\n")
        dispatch_file.write_text(json.dumps(dispatch, indent=2) + "\n")
    findings = {}
    with ThreadPoolExecutor(max_workers=2) as pool:
        reports = {
            role: pool.submit(closeout, role, name, ticket, output, tickets.get("D") if role == "P" else None)
            for role, ticket in tickets.items()
        }
        for role, report in reports.items():
            try:
                findings[role] = report.result()
            except Exception as error:
                failure = failure or error
    if failure:
        raise failure
    if (findings.keys() != HOSTS.keys()
            or any(first_state(s) != "completed" or ("exit=" in s and "(exit=0)" not in s)
                   for s in findings.values())):
        raise SystemExit(1)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--queue", type=int, default=0, help="TaskQueue wait in seconds, or 0 for unlimited")
    args = parser.parse_args()
    if not (re.fullmatch(r"run08-[a-z0-9-]{6,50}", args.case)
            and 32000 <= args.port <= 60000 and (args.queue == 0 or 15 <= args.queue <= 240)):
        parser.error("use a fresh run08-* case, a high control port, and a valid queue wait")
    run(args.case, args.output, args.port, args.queue)


if __name__ == "__main__":
    main()
