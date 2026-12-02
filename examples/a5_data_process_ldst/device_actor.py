"""Run the independent data actor and its compute owner under TaskQueue."""

import argparse
import base64
import ctypes as ct
import mmap
import os
from pathlib import Path
import time

from cases import DEVICE, HOST, NODES, digest, image
from contract import Catalog, fingerprint
from ddr_aiv import DdrAiv
from device_part import Exchange
from fabric import ComputeOwner, FabricExecutor
from host_provider import actor, identify, load_json, original_ddr_proof, write_private
from pool import ALIGN, BACKING_BYTES, DATA_BYTES, emit
from run_step import run_step


FABRIC = {"transport": "fabric_v2", "engine": "simpler_aiv", "completion": "aiv_task_complete",
          "operands": {"r": "device_va", "w": "device_va"}}


def address(view, offset):
    return ct.addressof(ct.c_char.from_buffer(view, offset))


def shared_ddr(provider):
    path = Path(provider["local_path"])
    owner = provider["owner"]
    if path.parent != Path("/dev/shm") or not path.name.startswith("psm_"):
        raise ValueError("unexpected DDR provider path")
    fd = os.open(path, os.O_RDWR | os.O_NOFOLLOW)
    try:
        actual = os.fstat(fd)
        if (actual.st_dev, actual.st_ino, actual.st_size, actual.st_uid) != (
            owner["device"], owner["inode"], BACKING_BYTES, os.getuid()
        ):
            raise ValueError("original DDR backing identity changed")
        return mmap.mmap(fd, BACKING_BYTES, access=mmap.ACCESS_WRITE)
    finally:
        os.close(fd)


def decode(payload):
    return base64.b64decode(payload, validate=True)


def b64(payload):
    return base64.b64encode(payload).decode("ascii")


def run(case, build, device):
    os.umask(0o077)
    config = load_json(case / "pair-input.json")
    node = "AB"[config["rank"]]
    peer = "B" if node == "A" else "A"
    hbm, ddr = node + "hbm", node + "ddr"
    provider_case = case.parent.parent / "providers" / case.name
    provider = load_json(provider_case / "provider-ready.json")
    report = {"node": NODES[node], "device": device, "data_pid": os.getpid(),
              "host": provider["host"], "device_moves": [], "native_cleanup": False,
              "compute_retired": False, "provider_owner": provider["owner"]}
    owner = executor = bridge = mapping = catalog = None
    try:
        with Exchange(config) as wire:
            try:
                owner = ComputeOwner(build, device, image(hbm, ()))
                executor = FabricExecutor(build, device)
                bare_peer = wire.checkpoint("data-pid", executor.bare_pid)
                if type(bare_peer) is not int or bare_peer <= 0:
                    raise ValueError("invalid authorized peer bare PID")
                permitted = tuple(dict.fromkeys((executor.bare_pid, bare_peer)))
                allocated = owner.allocate(permitted)
                tag = identify({"allocation_kind": "aclrtMallocPhysical/FabricV2", "host": NODES[node],
                                "owner_pid": allocated["owner_pid"], "device_index": device,
                                "physical_bytes": allocated["extent"],
                                "data_offset_bytes": ALIGN, "usable_bytes": DATA_BYTES,
                                "descriptor_sha256": digest(allocated["descriptor"]),
                                "original_va_sha256": fingerprint((owner.pid, allocated["owner_va"]))})
                report["compute_owner"] = tag
                report["initial_original_hbm"] = owner.verify(image(hbm, ()))
                other = wire.checkpoint("owner-allocations", {
                    "ddr": provider["owner"], "hbm": tag, "descriptor": b64(allocated["descriptor"]),
                })
                peer_descriptor = decode(other["descriptor"])
                if digest(peer_descriptor) != other["hbm"]["descriptor_sha256"]:
                    raise ValueError("peer Fabric descriptor identity changed")
                owners = {hbm: tag, ddr: provider["owner"],
                          peer + "hbm": other["hbm"], peer + "ddr": other["ddr"]}
                catalog = Catalog(node, config["pool_epoch"], {hbm: tag, ddr: provider["owner"]}, HOST)
                views = {hbm: executor.import_region(allocated["descriptor"], BACKING_BYTES)}
                def meet_views(label):
                    ours = actor(node, config, execution="simpler-l2-aiv", bare_pid=executor.bare_pid,
                                 device=device, views={k: fingerprint((executor.bare_pid, v.va, v.extent))
                                                       for k, v in views.items()})
                    emit("fabric_views", node=NODES[node], actor=ours, physical_owners=owners,
                         physical_placement_count=len(catalog.snapshot()), whitelist_count=len(permitted))
                    return {node: ours, peer: wire.checkpoint(label, ours)}

                def owner_verify(name, completed):
                    return {"owner": owners[name]["fingerprint"], "owner_pid": owner.pid,
                            "sha256": owner.verify(image(name, completed)), "bytes": BACKING_BYTES}

                def run_fabric(move, actors):
                    def native_fabric():
                        src = views[move.source.resource].va + ALIGN + move.source.offset
                        dst = views[move.target.resource].va + ALIGN + move.target.offset
                        executor.copy(src, dst, move.source.size)
                        return {"api": "TLOAD/TSTORE", "peer_source": move.source.node != node,
                                "peer_target": move.target.node != node,
                                "source_operand": fingerprint(src), "target_operand": fingerprint(dst)}

                    return run_step(wire, node, catalog, move, actors, owners, FABRIC, native_fabric, owner_verify)

                report["device_moves"].append(run_fabric(DEVICE[0], meet_views("local-views")))
                views[peer + "hbm"] = executor.import_region(peer_descriptor, BACKING_BYTES)
                actors = meet_views("both-views")
                report["actors"] = actors
                for move in DEVICE[1:3]:
                    report["device_moves"].append(run_fabric(move, actors))
                report["after_fabric_placements"] = catalog.snapshot()

                (provider_case / "device-using-provider").touch()
                bridge = DdrAiv(build)
                if node == "B":
                    mapping = shared_ddr(provider)
                    pages = (address(mapping, ALIGN), address(mapping, 3 * ALIGN))
                    root = None
                else:
                    pages = None
                    root = b64(bridge.root_info())
                other_root = wire.checkpoint("ddr-hccl-root", root)
                bridge.start(config["rank"], decode(root if root is not None else other_root), pages)
                probe = bridge.probe_ddr_fabric() if node == "B" else None
                peer_probe = wire.checkpoint("original-ddr-device-mapping", probe)
                report["original_ddr_device_mapping_probe"] = probe if node == "B" else peer_probe
                local_port = bridge.prepare()
                peer_port = wire.checkpoint("ddr-listen-port", local_port)
                if bool(local_port) == bool(peer_port):
                    raise RuntimeError("expected exactly one native UB listener")
                bridge.connect(local_port or peer_port)
                if wire.checkpoint("ddr-connected", True) is not True:
                    raise RuntimeError("paired HCOMM link not ready")
                for move in DEVICE[3:]:
                    write = move.intent == "ST"
                    route = {"transport": "device_ub_ctp", "engine": "hcomm_aiv",
                             "completion": "AIV_HCOMM_Drain",
                             "operands": {"r": "device_va" if write else "hcomm_mr",
                                          "w": "hcomm_mr" if write else "device_va"},
                             "fallback_reason": "No verified peer AIV VA for original POSIX DDR",
                             "local_staging": "registered HBM in the same data process"}

                    def native_ddr():
                        slot = int(write)
                        workspace = bridge.workspace(slot)
                        nbytes = move.source.size
                        owner_span = move.source if write else move.target
                        original = views[hbm].va + ALIGN + owner_span.offset
                        if write:
                            executor.copy(original, workspace, nbytes, workspace=(workspace, ALIGN))
                        receipt = bridge.copy(write, slot, 0, 1, 512, nbytes)
                        if not write:
                            executor.copy(workspace, original, nbytes, workspace=(workspace, ALIGN))
                        return {**receipt, "original_hbm_access": "Fabric V2 TLOAD/TSTORE",
                                "local_stage": "before_ub" if write else "after_ub",
                                "original_hbm_operand": fingerprint(original),
                                "workspace_operand": fingerprint(workspace)}

                    def check_owner(name, completed):
                        if name == ddr:
                            return original_ddr_proof(provider_case, move)
                        return owner_verify(name, completed)

                    report["device_moves"].append(
                        run_step(wire, node, catalog, move, actors, owners, route, native_ddr, check_owner)
                    )
                report["placements"] = catalog.snapshot()
            finally:
                uncertain = catalog is not None and bool(catalog.unknown)
                report["completion_unknown"] = uncertain
                ddr_context_used = bridge is not None
                close_bridge = not (ddr_context_used and uncertain)
                cleanup_error = None
                if ddr_context_used and close_bridge:
                    try:
                        bridge.close()
                    except BaseException as exc:
                        close_bridge = False
                        cleanup_error = exc
                    finally:
                        if mapping is not None and close_bridge:
                            mapping.close()
                closed = False
                context_closed = executor is None
                if executor is not None:
                    try:
                        closed = executor.close(fenced=not uncertain and close_bridge)
                        context_closed = True
                    except BaseException as exc:
                        cleanup_error = cleanup_error or exc
                both_closed = wire.checkpoint("contexts-retired", {"closed": context_closed, "unmapped": closed})
                if owner is not None and context_closed and both_closed.get("closed"):
                    owner.close()
                    report["compute_retired"] = True
                report["native_cleanup"] = close_bridge and closed and both_closed.get("unmapped", False)
                if cleanup_error is not None:
                    raise cleanup_error
    except BaseException as exc:
        report["failure"] = str(exc)
        raise
    finally:
        write_private(case / "native-result.json", report)
        emit("data_actor_result", node=NODES[node], native_cleanup=report["native_cleanup"],
             compute_retired=report["compute_retired"], moves=[m["move"] for m in report["device_moves"]])


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("case", type=Path)
    p.add_argument("build", type=Path)
    p.add_argument("--device", type=int)
    args = p.parse_args()
    value = os.environ["TASK_DEVICE"]
    if not value.isdecimal() or (args.device is not None and args.device != int(value)):
        p.error("requires exactly the TaskQueue allocated device")
    (args.case / "allocated-at").write_text(str(time.time_ns()) + "\n", encoding="ascii")
    run(args.case, args.build, int(value))


if __name__ == "__main__":
    main()
