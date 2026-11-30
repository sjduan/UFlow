"""Verify device case evidence and the three independent destination readbacks."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import tempfile

from case_data import BATCHES, SIZE, TOTAL, prepare, read_images, verify_image


def require(ok, detail):
    if not ok:
        raise ValueError(detail)


def at(value):
    stamp = re.sub(r"(\.\d{6})\d+", r"\1", value)
    return datetime.fromisoformat(stamp)


def select(events, name):
    return [e for e in events if e["event"] == name]


def load_role(directory, role):
    data = json.loads((directory / f"{role}-case.json").read_text())
    timing = data["timing"]
    require(timing["task.final"].startswith("completed"), f"{role} did not complete")
    proof = data["files"]["round-cleanup.json"]["proof"]
    ticket = timing["task.ticket"]
    require(proof["applied"] and proof["tickets"] == {ticket: "completed"}
            and not any(proof[key] for key in ("remaining", "card_locks", "live_processes")),
            f"{role} retire proof incomplete")
    owner = data["files"]["owner-events.jsonl"]["events"]
    launcher = data["files"]["launcher-events.jsonl"]["events"]
    original, = select(owner, "owner_allocation")
    leased, = select(launcher, "export_lease_acquired")
    released, = select(launcher, "export_lease_released")
    freed, = select(launcher, "original_allocation_freed")
    closed, = select(launcher, "rank_closed")
    retired, = select(launcher, "uflow_retired")
    require(original["vmm_exportable"] and original["region"]["va"] == leased["original_va"]
            and original["allocation_id"] == leased["allocation_id"] == freed["allocation_id"]
            and original["region"]["lease"] == leased["lease"] == released["lease"]
            and original["region"]["pid"] == original["pid"] != leased["pid"]
            and original["region"]["device"] == int(timing["device"])
            and int(leased["nbytes"]) == SIZE,
            f"{role} original owner identity mismatch")
    match, = select(owner, "ctp_endpoint_matched")
    link, = select(owner, "link_ready")
    require(match["uniquely_selected"] and link["connections"] == retired["connections"] == 1,
            f"{role} endpoint or link count")
    require(closed["status"] == "drained"
            and retired["state"] == "retired" and retired["open_handles"] == 0
            and retired["per_put_uflow_rpc"] == 0 and retired["published_version"] == 2
            and released["time_ns"] <= freed["time_ns"] <= closed["time_ns"] <= retired["time_ns"],
            f"{role} uflow retirement not tied to physical teardown")
    operations = [e["function"] for e in select(owner, "native_status") if e["status"] == 0]
    require(all(operations.count(op) == 1 for op in ("create", "register", "unregister", "destroy"))
            and operations.count("connect" if role == "P" else "listen") == 1
            and operations.index("unregister") < operations.index("destroy")
            and (operations.count("put") if role == "P" else 2) == 2
            and not any(e["pid"] != original["pid"] for e in select(owner, "native_status")),
            f"{role} native operation order or context")
    markers = {m for file in data["native_logs"] for row in file["rows"] for m in row["markers"]}
    return data, original, match, lease_timing(timing), markers


def lease_timing(t):
    submitted, allocated, released = (at(t[name]) for name in ("submitted-at", "allocated-at", "released-at"))
    return {"queue_seconds_to_runner_start": (allocated - submitted).total_seconds(),
            "elapsed_seconds_to_lock_release_confirmation": (released - allocated).total_seconds(),
            "submitted": t["submitted-at"], "runner_started": t["allocated-at"], "released": t["released-at"]}


def verify(directory):
    p, p_region, p_endpoint, p_time, p_markers = load_role(directory, "P")
    d, d_region, d_endpoint, d_time, d_markers = load_role(directory, "D")
    require(p_endpoint["superpod"] == d_endpoint["superpod"]
            and p_endpoint["plane"] == d_endpoint["plane"]
            and p_endpoint["local_eid_sha256"] == d_endpoint["peer_eid_sha256"]
            and d_endpoint["local_eid_sha256"] == p_endpoint["peer_eid_sha256"]
            and p_endpoint["local_eid_sha256"] != d_endpoint["local_eid_sha256"],
            "endpoint matches disagree")
    ps = p["files"]["owner-events.jsonl"]["events"]
    ds = d["files"]["owner-events.jsonl"]["events"]
    submits, completes = select(ps, "native_submit"), select(ps, "native_complete")
    require(len(submits) == len(completes) == 2 and len(select(ps, "publish")) == 2,
            "missing batch submit/complete/publish evidence")
    for index, (submit, completion, plan) in enumerate(zip(submits, completes, BATCHES), 1):
        require(submit["batch"] == completion["batch"] == index
                and submit["source_va"] == p_region["region"]["va"]
                and submit["destination_va"] == d_region["region"]["va"]
                and submit["segments"] == [{"src_offset": x.src_offset, "dst_offset": x.dst_offset, "size": x.size}
                                          for x in plan]
                and completion["completion_kind"] == "native_sync"
                and completion["status"] == "complete" and completion["bytes"] == sum(x.size for x in plan),
                "native batch did not target original allocations and exact segment plan")
    verification = select(ds, "destination_verified")
    require([e["batch"] for e in verification] == [0, 1, 2], "D did not read every complete stage")
    require(all(e.get("original_va") == d_region["region"]["va"] for e in verification[1:]),
            "D verified a different address")
    require(len(select(ps, "source_ready")) == len(select(ps, "source_after")) == 1,
            "P original source evidence missing")
    with tempfile.TemporaryDirectory(dir=directory) as temp:
        prepare(Path(temp))
        images = read_images(temp)
        checks = [verify_image((directory / name).read_bytes(), images[name], i)
                  for i in range(3) for name in (f"destination-{i}.bin",)]
        require(all(x["sha256"] == y["sha256"] for x, y in zip(checks, verification)),
                "D returned image fingerprint differs from rank's verification")
    native_path_witnessed = ({"DEV_NET", "UB_CTP"} <= p_markers
                             and {"DEV_NET", "UB_CTP"} <= d_markers)
    report = {"time": datetime.now(timezone.utc).isoformat(),
              "payload_bytes": TOTAL, "connections": 1, "per_put_uflow_rpc": 0,
              "P_ticket": p["timing"]["task.ticket"], "D_ticket": d["timing"]["task.ticket"],
              "P_timing": p_time, "D_timing": d_time,
              "P_device": p["timing"]["device"], "D_device": d["timing"]["device"],
              "P_native_markers": sorted(p_markers), "D_native_markers": sorted(d_markers),
              "native_path_witnessed": native_path_witnessed,
              "superpod": p_endpoint["superpod"], "plane": p_endpoint["plane"], "byte_checks": checks}
    (directory / "acceptance-check.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    require(native_path_witnessed, "positive bytes and cleanup verified; native path markers require review")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("case_evidence", type=Path)
    verify(p.parse_args().case_evidence)
