"""Independently verify a completed scene's bytes, owners, routes and leases."""

import argparse
from dataclasses import asdict
import json
from pathlib import Path

from cases import DEVICE, HOST, INITIAL, NODES, PLAN, digest, image


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def audit(case, completed_prefix=False):
    result = json.loads((case / "result.json").read_bytes())
    require(result["object_version"] == 1, "unexpected object version")
    require(result["passed"] != completed_prefix, "scene completion does not match requested audit")
    owners = {n + "ddr": result["host"][n]["owner"] for n in NODES}
    host = result["host"]["A"]["host"]
    require(host == result["host"]["B"]["host"], "Host nodes disagree")
    completed = list(HOST)
    ops = list(host)
    tickets = result["tickets"]
    delay_ms = None
    if result["host_only"]:
        require(not completed_prefix and not tickets and not result["device"],
                "Host case unexpectedly submitted to TaskQueue or failed")
    else:
        device = result["device"]
        require(device["A"]["device_moves"] == device["B"]["device_moves"], "native nodes disagree")
        for n, row in device.items():
            name = n + "hbm"
            owners[name] = row["compute_owner"]
            if not completed_prefix:
                require(row["native_cleanup"] and row["compute_retired"] and not row["completion_unknown"],
                        f"{n} native retirement incomplete")
            require(row["data_pid"] != owners[name]["owner_pid"]
                    and row["provider_owner"]["fingerprint"] == owners[n + "ddr"]["fingerprint"]
                    and row["initial_original_hbm"] == digest(image(name, ())),
                    f"{n} original HBM and DDR identities were not preserved")
        device_moves = device["A"]["device_moves"]
        require((0 < len(device_moves) < len(DEVICE)) if completed_prefix else len(device_moves) == len(DEVICE),
                "unexpected number of completed device operations")
        completed.extend(DEVICE[:len(device_moves)])
        ops.extend(device_moves)
        for node, row in device.items():
            placements = row["after_fabric_placements"] if completed_prefix else row["placements"]
            expected = [asdict(span) for span in (*INITIAL, *(move.target for move in completed))
                        if span.node == node]
            require(len(placements) == len(expected)
                    and all(entry["span"] in expected and entry["version"] == 1
                            and entry["placement"]["state"] == "Committed" for entry in placements)
                    and all(any(entry["span"] == span for entry in placements) for span in expected),
                    "catalog did not publish the exact physical placements of version 1")
        timeline = [json.loads(line) for line in (case / "device-timeline.jsonl").read_bytes().splitlines()]
        ba, = [row for row in timeline if row["event"] == "card_allocated" and row["node"] == "B"]
        pa, = [row for row in timeline if row["event"] == "ticket" and row["node"] == "A"]
        delay_ms = (pa["submitted_ns"] - ba["time_ns"]) / 1e6
        require(delay_ms >= 0 and set(tickets) == set(NODES) and all(t["state"] == "completed" and t["card_locks_returned"]
                                     and t["scratch_cleanup_exit"] == 0 for t in tickets.values()),
                "paired dispatch order or TaskQueue cleanup is missing")

    require(len(ops) == len(completed), "move count")
    matrix = []
    for index, (move, trace) in enumerate(zip(completed, ops)):
        require(trace["move"] == move.name, "move ordering")
        proof = trace["completion"]
        require(proof["event"]["plan_id"] == PLAN.index(move) + 1
                and proof["event"]["bytes_done"] == move.source.size
                and proof["event"]["status"] == "complete", "missing native completion")
        if trace["path"]["transport"] == "fabric_v2":
            witness = proof["witness"]
            require(witness["api"] == "TLOAD/TSTORE"
                    and witness["peer_source"] == (move.source.node != move.executor)
                    and witness["peer_target"] == (move.target.node != move.executor),
                    "Fabric V2 peer operands do not match the move")
        elif trace["path"]["transport"] == "device_ub_ctp":
            witness = proof["witness"]
            write = move.intent == "ST"
            require(witness["protocol"] == "UB_CTP" and witness["engine"] == "AIV"
                    and witness["instruction"] == ("WriteNbi+Drain" if write else "ReadNbi+Drain")
                    and witness["confirmed"] and witness["nbytes"] == move.source.size
                    and witness["local_stage"] == ("before_ub" if write else "after_ub")
                    and witness["original_hbm_access"] == "Fabric V2 TLOAD/TSTORE",
                    "device UB completion or original HBM work stage is missing")
        for span in (move.source, move.target):
            actual = trace["owner_checks"][span.resource]
            require(actual["sha256"] == digest(image(span.resource, completed[:index + 1]))
                    and actual["owner"] == owners[span.resource]["fingerprint"]
                    and actual["owner_pid"] == owners[span.resource]["owner_pid"],
                    "original-owner byte check does not match")
        matrix.append({"op": move.name, "direction": move.direction, "intent": move.intent,
                       "executor": NODES[move.executor], "object_offset": move.source.object_offset,
                       "bytes": move.source.size, "data_sha256": digest(move.source.payload),
                       "path": trace["path"], "native": proof["witness"],
                       "cpu_mapping": trace.get("cpu_mapping")})
    for node, retired in result["provider_retirement"].items():
        original = owners[node + "ddr"]
        require(retired["owner"]["fingerprint"] == original["fingerprint"], "original DDR owner changed")
        if completed_prefix and retired["state"] == "preserved":
            reconciled = json.loads((case / f"{NODES[node]}-quarantine-retirement.json").read_bytes())
            require(reconciled["state"] == "verified_quarantine_unlinked"
                    and reconciled["owner_birth_gone"] and reconciled["fuser_no_users"]
                    and reconciled["device"] == original["device"] and reconciled["inode"] == original["inode"]
                    and reconciled["guard_ok"] and reconciled["sha256"] == digest(image(node + "ddr", completed)),
                    "quarantined DDR was not reconciled and released")
        else:
            require(retired["state"] == "unlinked", "original DDR owner did not close")
    return {"accepted": not completed_prefix, "completed_prefix_verified": completed_prefix,
            "content_version": 1, "matrix": matrix, "dispatch_ms": delay_ms,
            "tickets": tickets, "backing_fingerprints": {k: v["fingerprint"] for k, v in owners.items()},
            "a_hbm_b_ddr_a_hbm_round_trip": DEVICE[-1] in completed,
            "original_ddr_device_mapping_probe": None if result["host_only"] else
            result["device"]["B"]["original_ddr_device_mapping_probe"]}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case", type=Path)
    parser.add_argument("--completed-prefix", action="store_true")
    args = parser.parse_args()
    proof = audit(args.case, args.completed_prefix)
    (args.case / "independent-audit.json").write_text(json.dumps(proof, indent=2) + "\n")
    print(json.dumps({"accepted": proof["accepted"], "moves": [r["op"] for r in proof["matrix"]],
                      "round_trip": proof["a_hbm_b_ddr_a_hbm_round_trip"]}))
