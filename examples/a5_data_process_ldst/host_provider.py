"""Own the original DDR across the zero-card and device phases."""

import argparse
import ctypes as ct
import json
import os
from pathlib import Path
import time

from cases import HOST, NODES, PLAN, image, verify_image
from contract import Catalog, fingerprint
from device_part import Exchange
from host_ub import DEVICE, Endpoint, address, checked
from pool import ALIGN, DATA_BYTES, SimplerBacking, emit
from run_step import run_step


def write_private(path, data):
    tmp = path.with_suffix(path.suffix + ".new")
    with tmp.open("x", encoding="ascii") as stream:
        json.dump(data, stream, sort_keys=True)
    tmp.replace(path)


def load_json(path):
    return json.loads(path.read_bytes())


def wait_json(path, seconds):
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        if path.is_file():
            return load_json(path)
        time.sleep(0.1)
    raise TimeoutError(f"owner did not produce {path.name}")


def actor(node, config, **details):
    return {"node": NODES[node], "session": config["pool_epoch"], "generation": 1,
            "pid": os.getpid(), **details}


def identify(data):
    return {**data, "fingerprint": fingerprint(data), "generation": 1}


def probe_map(endpoint, descriptor, write):
    fn = endpoint.lib.run08_cpu_mapping_probe
    fn.argtypes = (ct.c_void_p, ct.c_void_p, ct.c_bool, ct.POINTER(ct.c_uint))
    fn.restype = ct.c_int
    bits = ct.c_uint()
    rc = fn(endpoint.handle, descriptor, write, ct.byref(bits))
    return {"api": "urma_import_seg(mapping=1)", "rc": rc, "imported": bool(bits.value & 1),
            "mva_present": bool(bits.value & 2), "cpu_mapping": rc == 0 and bool(bits.value & 4)}


def host_copy(wire, node, catalog, move, actors, owners, backing, library):
    write = move.intent == "ST"
    local = move.source if node == move.source.node else move.target
    cpu = address(backing.view, ALIGN + local.offset)
    endpoint = Endpoint(DEVICE, receiver=node == "B", library=library)
    registration = None
    try:
        if node == "B":
            registration, descriptor = endpoint.register(cpu, local.size, write=write, export=True)
        else:
            descriptor = None
        remote = wire.checkpoint(move.name + "-port", descriptor)
        raw = ct.create_string_buffer(bytes.fromhex(remote)) if node == "A" else None
        observed = probe_map(endpoint, raw, write) if node == "A" else None
        other = wire.checkpoint(move.name + "-probe", observed)
        evidence = observed if node == "A" else other
        emit("cpu_peer_mapping", move=move.name, executor="a5dt-1", **evidence)
        direct = evidence["cpu_mapping"]
        path = {"transport": "cpu_peer_va" if direct else "host_ub_ctp",
                "engine": "cpu_scalar" if direct else "liburma",
                "completion": "cpu_fence" if direct else "urma_jfc",
                "operands": {"r": "cpu_va" if direct or write else "urma_mr",
                             "w": "cpu_va" if direct or not write else "urma_mr"}}
        if not direct:
            path["fallback_reason"] = "Host provider did not establish a CPU-accessible peer VA"
        if node == "A" and not direct:
            registration, _ = endpoint.register(cpu, local.size)

        def execute():
            if direct:
                fn = endpoint.lib.run08_cpu_copy
                fn.argtypes = (ct.c_void_p, ct.c_size_t, ct.c_uint64, ct.c_bool)
                fn.restype = ct.c_int
                checked(fn(endpoint.handle, cpu, local.size, write), "CPU mapped transfer")
                return {"api": "cpu_load_store", "peer_operand": "mapped_cpu_va"}
            checked(endpoint.lib.run08_ub_copy(endpoint.handle, registration, raw, write, local.size),
                    "Host UB completion")
            return {"api": "urma_write" if write else "urma_read", "peer_operand": "urma_mr",
                    "local_operand": "original_posix_ddr", "completion": "URMA_CR_SUCCESS"}

        def verify(name, completed):
            return {**verify_image(name, completed, backing.view[:]),
                    "owner": owners[name]["fingerprint"], "owner_pid": os.getpid()}

        result = run_step(wire, node, catalog, move, actors, owners, path, execute, verify)
        result["cpu_mapping"] = evidence
        return result
    finally:
        if move not in catalog.unknown:
            if registration is not None:
                endpoint.unregister(registration)
            endpoint.close()


def run(case, build):
    os.umask(0o077)
    config = load_json(case / "pair-input.json")
    node = "AB"[config["rank"]]
    peer = "B" if node == "A" else "A"
    name = node + "ddr"
    backing = SimplerBacking(node)
    backing.view[:] = image(name, ())
    owned = identify({**backing.identity, "host": NODES[node],
                      "data_offset_bytes": ALIGN, "usable_bytes": DATA_BYTES})
    local = actor(node, config, execution="host-ddr-provider")
    catalog = Catalog(node, config["pool_epoch"], {name: owned})
    preserve = False
    try:
        with Exchange({**config, "port": config["host_port"]}) as wire:
            other = wire.checkpoint("provider-identity", {"actor": local, "owner": owned})
            owners = {name: owned, peer + "ddr": other["owner"]}
            actors = {node: local, peer: other["actor"]}
            host = [host_copy(wire, node, catalog, move, actors, owners, backing,
                              build / "librun08_host_ub.so") for move in HOST]
        write_private(case / "provider-ready.json", {
            "local_path": str(backing.path), "owner": owned, "host": host,
            "placements": catalog.snapshot(), "bytes": backing.identity["allocated_bytes"],
        })
        emit("host_ready", node=NODES[node], owner=owned, moves=[move.name for move in HOST],
             placements=catalog.snapshot())
        served = set()
        deadline = time.monotonic() + 480
        heartbeat = 0
        while time.monotonic() < deadline:
            keepalive = case / "provider-keepalive"
            if keepalive.is_file() and keepalive.stat().st_mtime_ns != heartbeat:
                heartbeat = keepalive.stat().st_mtime_ns
                deadline = time.monotonic() + 480
            release = case / "provider-release.json"
            if release.is_file():
                preserve = not load_json(release)["safe"]
                return
            for index, move in enumerate(PLAN):
                request = case / f"owner-audit-{move.name}.json"
                if move.name in served or not request.is_file():
                    continue
                data = verify_image(name, PLAN[:index + 1], backing.view[:])
                answer = {**data, "owner": owned["fingerprint"], "owner_pid": os.getpid()}
                write_private(case / f"owner-confirm-{move.name}.json", answer)
                emit("original_ddr_verified", move=move.name, **answer)
                served.add(move.name)
            time.sleep(0.1)
        raise TimeoutError("DDR provider controller lease expired")
    except BaseException:
        preserve = bool(catalog.unknown) or (case / "device-using-provider").exists()
        raise
    finally:
        result = "preserved" if preserve else "unlinked"
        if preserve:
            backing.preserve()
        else:
            backing.close()
        retained = {"local_path": str(backing.path)} if preserve else {}
        write_private(case / "provider-retired.json", {"state": result, "owner": owned, **retained})
        emit("provider_retired", state=result, node=NODES[node], owner=owned)


def original_ddr_proof(case, move):
    write_private(case / f"owner-audit-{move.name}.json", {"move": move.name})
    return wait_json(case / f"owner-confirm-{move.name}.json", 15)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("case", type=Path)
    p.add_argument("build", type=Path)
    args = p.parse_args()
    run(args.case, args.build)


if __name__ == "__main__":
    main()
