"""Inner TaskQueue runner. All ACL activity starts after both cards rendezvous."""
import argparse
import base64
import ctypes as c
import json
import mmap
import os
from pathlib import Path
import socket
import time

from host_cases import expected
from pool import ALIGN, BACKING_BYTES, birth, emit, require, sha, signed

TRANSFER_BYTES = 1024
SOURCE_OFFSET = 2048
TARGET_OFFSET = 512
SOURCE_LANE = 0
TARGET_LANE = 2


def load(path):
    native = c.CDLL(str(path.resolve(strict=True)))
    for method, types in {
        "run08_abi": [], "run08_root_bytes": [], "run08_init": [c.c_int],
        "run08_root": [c.c_void_p], "run08_setup": [c.c_uint32, c.c_void_p, c.c_void_p, c.c_void_p, c.c_uint32],
        "run08_prepare_channel": [c.POINTER(c.c_uint32)], "run08_channel": [c.c_uint16],
        "run08_move_stage": [c.c_uint32, c.c_void_p], "run08_fini": [],
    }.items():
        symbol = getattr(native, method)
        symbol.argtypes = types
        symbol.restype = c.c_size_t if method == "run08_root_bytes" else c.c_int
    require(native.run08_abi() == 3 and 1 <= native.run08_root_bytes() <= 8192, "native ABI mismatch")
    return native


def loaded_libraries():
    known = ("libascendcl.so", "libhcomm.so", "libhccl.so", "libcann_hixl.so", "libruntime.so")
    paths = {Path(line.split()[-1]).resolve() for line in Path("/proc/self/maps").read_text().splitlines()
             if any(soname in line.split()[-1] for soname in known) and line.split()[-1].startswith("/")}
    return [{"path": str(p), "sha256": sha(p.read_bytes())} for p in sorted(paths)]


def load_hixl(path):
    native = c.CDLL(str(path.resolve(strict=True)))
    args = {"abi": [], "setup": [c.c_int, c.c_int, c.c_char_p, c.c_void_p, c.c_void_p],
            "connect": [c.c_char_p], "transfer": [c.c_int, c.c_uint64, c.c_void_p], "fini": []}
    for name, signatures in args.items():
        method = getattr(native, "run08_hixl_" + name)
        method.argtypes = signatures
        method.restype = c.c_int
    require(native.run08_hixl_abi() == 1, "HIXL physical probe ABI mismatch")
    return native


def preflight(path, transport):
    native = load(path) if transport == "aiv" else load_hixl(path)
    emit("device_runner_host_preflight", pid=os.getpid(), binary=str(path.resolve()),
         binary_sha256=sha(path.read_bytes()), root_bytes=native.run08_root_bytes() if transport == "aiv" else 0,
         transport=transport,
         byte_pattern_sha256=sha(expected("B", modified=True)), loaded_libraries=loaded_libraries())


class Exchange:
    def __init__(self, config):
        self.config = config
        self.sequence = 0

    def __enter__(self):
        ip_a, ip_b = self.config["ipv4"]
        if self.config["rank"] == 1:
            with socket.socket() as listener:
                listener.settimeout(self.config["pair_seconds"])
                listener.bind((ip_b, self.config["port"]))
                listener.listen(1)
                conn, peer = listener.accept()
                require(peer[0] == ip_a, "unexpected device pair peer")
                self.conn = conn
        else:
            deadline = time.monotonic() + self.config["pair_seconds"]
            while True:
                try:
                    self.conn = socket.create_connection((ip_b, self.config["port"]), timeout=3,
                                                         source_address=(ip_a, 0))
                    break
                except (ConnectionRefusedError, TimeoutError):
                    if time.monotonic() >= deadline:
                        raise
                    time.sleep(0.5)
        self.conn.settimeout(65)
        self.stream = self.conn.makefile("rb")
        self.checkpoint("both_allocated", {"host": socket.gethostname()})
        return self

    def __exit__(self, *_):
        self.stream.close()
        self.conn.close()

    def checkpoint(self, name, content=None):
        self.sequence += 1
        body = {"sequence": self.sequence, "stage": name, "rank": self.config["rank"],
                "pool_id": self.config["pool_id"], "pool_epoch": self.config["pool_epoch"], "value": content}
        key = self.config["pair_key"]
        body["signature"] = signed(key, body)
        self.conn.sendall(json.dumps(body).encode("ascii") + b"\n")
        raw = self.stream.readline(24576)
        require(raw.endswith(b"\n"), f"pair_stage_closed_{name}")
        peer = json.loads(raw)
        sig = peer.pop("signature")
        require(sig == signed(key, peer) and peer["sequence"] == self.sequence and peer["stage"] == name
                and peer["rank"] == 1 - self.config["rank"] and peer["pool_id"] == body["pool_id"]
                and peer["pool_epoch"] == body["pool_epoch"], "paired context mismatch")
        return peer["value"]


def map_backing(config):
    row = config["backing"]
    path = Path(row["local_path"])
    require(path.parent == Path("/dev/shm") and path.name.startswith("psm_"), "not the run's POSIX backing")
    fd = os.open(path, os.O_RDWR | os.O_NOFOLLOW)
    try:
        st = os.fstat(fd)
        require((st.st_dev, st.st_ino, st.st_size, st.st_uid) ==
                (row["device"], row["inode"], BACKING_BYTES, os.getuid()), "registered backing identity changed")
        return mmap.mmap(fd, st.st_size, access=mmap.ACCESS_WRITE)
    finally:
        os.close(fd)


def native_ok(step, code):
    emit("native_status", step=step, status=code)
    return code == 0


def hixl_control(native, config, channel, device, pointers, mapping, result):
    rank = config["rank"]
    before = expected("B", modified=True)
    expected_load = before[SOURCE_OFFSET:SOURCE_OFFSET + TRANSFER_BYTES]
    expected_store = bytes(value ^ 0x5A for value in expected_load)
    endpoints = [f"{ip}:{config['port'] + (index + 1) * 500}"
                 for index, ip in enumerate(config["ipv4"])]
    setup = native_ok("HIXL setup + register original backing", native.run08_hixl_setup(
        device, rank, endpoints[rank].encode("ascii"), *pointers))
    if not (channel.checkpoint("mem_registered", setup) and setup):
        result["first_failure"] = "HIXL_setup_or_MEM_HOST_registration"
        return result
    registered = channel.checkpoint("DDR_leased_addresses", list(pointers) if rank == 1 else None)
    ready = True if rank == 1 else native_ok("HIXL Connect", native.run08_hixl_connect(endpoints[1].encode("ascii")))
    if not (channel.checkpoint("hixl_connection", ready) and ready):
        result["first_failure"] = "HIXL_UB_CTP_connect"
        return result
    if rank == 0:
        load_data = c.create_string_buffer(TRANSFER_BYTES)
        result["RH2D"] = "unknown"
        if native_ok("HIXL Host-invoked RH2D", native.run08_hixl_transfer(0, registered[0], load_data)):
            require(load_data.raw == expected_load, "HIXL RH2D contents differ")
            result["RH2D"] = "complete"
            result["RH2D_sha256"] = sha(load_data.raw)
            control = c.create_string_buffer(expected_store, TRANSFER_BYTES)
            result["D2RH"] = "unknown"
            if native_ok("HIXL Host-invoked D2RH", native.run08_hixl_transfer(1, registered[1], control)):
                result["D2RH"] = "complete"
                result["D2RH_sha256"] = sha(control.raw)
        channel.checkpoint("transfers_finished", {k: result[k] for k in ("RH2D", "D2RH")})
    else:
        result["RH2D"] = result["D2RH"] = "unknown"
        result.update(channel.checkpoint("transfers_finished"))
        if result["D2RH"] == "complete":
            target = TARGET_LANE * ALIGN + TARGET_OFFSET
            complete = before[:target] + expected_store + before[target + TRANSFER_BYTES:]
            require(mapping[ALIGN:-ALIGN] == complete, "HIXL original B DDR readback differs")
            result["original_B_mapping_readback_sha256"] = sha(complete)
    channel.checkpoint("inspection_finished")
    return result


def execute(library, case, transport, device_argument):
    config = json.loads((case / "pair-input.json").read_bytes())
    device_text = os.environ["TASK_DEVICE"]
    require(device_text.isdecimal(), "exactly one queued device required")
    device = int(device_text)
    require(device_argument is None or device_argument == device, "device argument differs from TaskQueue assignment")
    emit("allocated", pid=os.getpid(), birth=birth(), rank=config["rank"], device=device, case=str(case))
    (case / "allocated-at").write_text(f"{time.time_ns()}\n", encoding="ascii")
    require(transport == config.get("transport", "aiv"), "wrong prepared native transport")
    if "library_sha256" in config:
        require(sha(library.read_bytes()) == config["library_sha256"], "prepared native ELF changed")
    native = load(library) if transport == "aiv" else load_hixl(library)
    result = {"rank": config["rank"], "device": device, "pool_id": config["pool_id"],
              "pool_epoch": config["pool_epoch"], "memory_mode": config["memory_mode"],
              "initiator": "device_aiv" if transport == "aiv" else "host_hixl",
              "RH2D": "not_run", "device_transform": "not_run", "D2RH": "not_run",
              "native_started": False, "native_cleanup": False}
    started = False
    mapping = view1 = view2 = None
    before = expected("B", modified=True)
    expected_load = before[SOURCE_OFFSET:SOURCE_OFFSET + TRANSFER_BYTES]
    expected_store = bytes(value ^ 0x5A for value in expected_load)
    try:
        with Exchange(config) as channel:
            if config["rank"] == 1:
                mapping = map_backing(config)
                view1 = c.c_char.from_buffer(mapping, ALIGN * (1 + SOURCE_LANE))
                view2 = c.c_char.from_buffer(mapping, ALIGN * (1 + TARGET_LANE))
                emit("B_original_ddr_mapped", inode=config["backing"]["inode"],
                     physical_bytes=BACKING_BYTES, registration_range_bytes=ALIGN, source_lane=0, target_lane=2)
            started = True
            result["native_started"] = True
            if transport == "hixl":
                pointers = tuple(c.addressof(view) if view is not None else None for view in (view1, view2))
                return hixl_control(native, config, channel, device, pointers, mapping, result)
            ready = native_ok("acl_context", native.run08_init(device))
            if not (channel.checkpoint("acl_context", ready) and ready):
                result["first_failure"] = "acl_context"
                return result
            root = c.create_string_buffer(native.run08_root_bytes())
            root_wire = None
            if config["rank"] == 0 and native_ok("HcclGetRootInfo", native.run08_root(root)):
                root_wire = base64.b64encode(root.raw).decode("ascii")
            peer = channel.checkpoint("root_info", root_wire)
            if (root_wire if config["rank"] == 0 else peer) is None:
                result["first_failure"] = "HcclGetRootInfo"
                return result
            if config["rank"] == 1:
                root.raw = base64.b64decode(peer, validate=True)
            setup = native_ok("comm_and_register", native.run08_setup(
                config["rank"], root, c.addressof(view1) if view1 is not None else None,
                c.addressof(view2) if view2 is not None else None, int(config["memory_mode"] == "mapped-host"),
            ))
            if not (channel.checkpoint("mem_registered", setup) and setup):
                result["first_failure"] = "comm_and_register"
                return result
            listen_port = c.c_uint32()
            ready = native_ok("aiv_ub_ctp_endpoint", native.run08_prepare_channel(c.byref(listen_port)))
            local_port = listen_port.value if ready else None
            peer_port = channel.checkpoint("aiv_listener", local_port)
            if local_port is None or peer_port is None:
                result["first_failure"] = "aiv_ub_ctp_endpoint"
                return result
            require(type(peer_port) is int and 0 <= peer_port <= 65535
                    and bool(local_port) != bool(peer_port), "expected exactly one UB listener")
            linked = native_ok("aiv_ub_ctp_channel", native.run08_channel(local_port or peer_port))
            if not (channel.checkpoint("aiv_channel", linked) and linked):
                result["first_failure"] = "aiv_ub_ctp_channel"
                return result
            result["channel"] = "COMM_ENGINE_AIV/COMM_PROTOCOL_UBC_CTP"
            if config["rank"] == 0:
                load_data = c.create_string_buffer(TRANSFER_BYTES)
                result["RH2D"] = "unknown"
                if native_ok("RH2D", native.run08_move_stage(0, load_data)):
                    require(load_data.raw == expected_load, "RH2D loaded bytes differ")
                    result["RH2D"] = "complete"
                    result["RH2D_sha256"] = sha(load_data.raw)
                    transform = c.create_string_buffer(TRANSFER_BYTES)
                    if native_ok("device_transform", native.run08_move_stage(2, transform)):
                        require(transform.raw == expected_store, "device consumption/transform differs")
                        result["device_transform"] = "complete"
                        result["D2RH"] = "unknown"
                        if native_ok("D2RH", native.run08_move_stage(1, None)):
                            result["D2RH"] = "complete"
                            result["D2RH_sha256"] = sha(transform.raw)
                channel.checkpoint("transfers_finished", {k: result[k] for k in ("RH2D", "device_transform", "D2RH")})
            else:
                # Until the peer reports its receipts its operations may be in flight.
                result["RH2D"] = result["D2RH"] = "unknown"
                peer_result = channel.checkpoint("transfers_finished")
                result.update(peer_result)
                if result["D2RH"] == "complete":
                    target = TARGET_LANE * ALIGN + TARGET_OFFSET
                    complete = before[:target] + expected_store + before[target + TRANSFER_BYTES:]
                    require(mapping[ALIGN:-ALIGN] == complete, "original B DDR readback differs")
                    result["original_B_mapping_readback_sha256"] = sha(complete)
            channel.checkpoint("inspection_finished")
            return result
    finally:
        if started:
            # On unknown device completion retain native and owner obligations.
            # The queue can reclaim this process without an invented ACK.
            unknown = "unknown" in (result["RH2D"], result["D2RH"])
            if not unknown:
                cleanup = native.run08_fini if transport == "aiv" else native.run08_hixl_fini
                result["native_cleanup"] = native_ok("native_cleanup", cleanup())
        else:
            result["native_cleanup"] = True
        view1 = view2 = None
        if mapping is not None and (not started or result["native_cleanup"]):
            mapping.close()
            result["B_mapping_closed"] = True
        result["loaded_libraries"] = loaded_libraries()
        (case / "native-result.json").write_text(json.dumps(result, indent=2), encoding="utf8")
        emit("native_result", **result)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--library", required=True, type=Path)
    parser.add_argument("--case", type=Path)
    parser.add_argument("--device", type=int, help="TaskQueue-injected device argument")
    parser.add_argument("--preflight", action="store_true")
    parser.add_argument("--transport", choices=("aiv", "hixl"), default="aiv")
    args = parser.parse_args()
    if args.preflight:
        preflight(args.library, args.transport)
        return
    require(args.case and Path(os.environ["A5_TEST_CASE_DIR"]) == args.case, "case marker mismatch")
    result = execute(args.library, args.case, args.transport, args.device)
    raise SystemExit(0 if result["D2RH"] == "complete" and result["native_cleanup"] else 1)


if __name__ == "__main__":
    main()
