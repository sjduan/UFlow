"""Run one of the two Simpler owners. Case data and native library are prebuilt."""
import argparse
from dataclasses import asdict
import functools
import hashlib
import ipaddress
import json
from multiprocessing import Pipe
import os
from pathlib import Path
import socket
import threading
import time

from case_data import BATCHES, SIZE, digest, envelope, read_images, verify_image
from native import Link, Native
from topology import pair_endpoints
from uflow_session import DirectSession, RankRegion, TRANSPORT

ROLE_HOSTS = {"P": "a5dt-1", "D": "a5dt-2"}
MAX_MESSAGE = 65536
PAIR_TIMEOUT = 90
WIRE_TIMEOUT = 35
OWNER_TIMEOUT = 150


class Wire:
    """Pair-control traffic carries sequence, identity, descriptors and hashes."""
    def __init__(self, connection, session, secret, role):
        self.connection = connection
        self.connection.settimeout(WIRE_TIMEOUT)
        # Control ownership returns from the child to the launcher at retirement.
        # An unbuffered reader cannot strand a following frame across the fork.
        self.reader = connection.makefile("rb", buffering=0)
        self.session, self.secret, self.role = session, secret, role

    def send(self, kind, body):
        data = {"session": self.session, "nonce": self.secret, "role": self.role,
                "kind": kind, "body": body}
        encoded = json.dumps(data, separators=(",", ":")).encode() + b"\n"
        if len(encoded) > MAX_MESSAGE:
            raise ValueError("control frame too large")
        self.connection.sendall(encoded)

    def recv(self, kind):
        data = self.reader.readline(MAX_MESSAGE + 1)
        if not data.endswith(b"\n") or len(data) > MAX_MESSAGE:
            raise RuntimeError("missing or oversized peer control frame")
        value = json.loads(data)
        peer = "D" if self.role == "P" else "P"
        if (value.get("session"), value.get("nonce"), value.get("role"), value.get("kind")) != (
                self.session, self.secret, peer, kind):
            raise RuntimeError("unexpected peer/session/control phase")
        return value["body"]

    def exchange(self, kind, body):
        if self.role == "P":
            self.send(kind, body)
            return self.recv(kind)
        other = self.recv(kind)
        self.send(kind, body)
        return other

    def close(self):
        self.reader.close()
        self.connection.close()


class Sink:
    def __init__(self, path, role):
        self.path, self.role = path, role

    def __call__(self, event, **fields):
        row = {"event": event, "role": self.role, "pid": os.getpid(),
               "thread": threading.get_native_id(), "time_ns": time.time_ns(), **fields}
        with self.path.open("a", encoding="ascii") as handle:
            handle.write(json.dumps(row, sort_keys=True) + "\n")


def digest_identity(item):
    return digest(json.dumps(item, sort_keys=True, separators=(",", ":")).encode())


def connect_wire(config, case):
    local = str(ipaddress.IPv4Address(config["local_ip"]))
    peer = str(ipaddress.IPv4Address(config["peer_ip"]))
    port = config["control_port"]
    if config["role"] == "D":
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.settimeout(PAIR_TIMEOUT)
            listener.bind((local, port))
            listener.listen(1)
            (case / "pair-listening").write_text("ready\n")
            conn, address = listener.accept()
        if address[0] != peer:
            conn.close()
            raise ValueError("unexpected control peer address")
    else:
        deadline = time.monotonic() + PAIR_TIMEOUT
        while True:
            try:
                conn = socket.create_connection((peer, port), timeout=3, source_address=(local, 0))
                break
            except (ConnectionRefusedError, TimeoutError):
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.25)
    wire = Wire(conn, config["session"], config["nonce"], config["role"])
    expected = {"host": config["peer_host"]}
    if wire.exchange("hello", {"host": config["local_host"]}) != expected:
        raise ValueError("peer host mismatch")
    return wire


def peer_region(document, role):
    region = RankRegion(**document)
    if region.role != role or region.host != ROLE_HOSTS[role] or region.size != SIZE:
        raise ValueError("unexpected peer memory owner")
    return region


def check_receipt(document, expected):
    if document != expected:
        raise ValueError("peer receipt differs from expected session stage")


class RankService:
    """Runs in the Simpler chip child after its ACL context has been created."""
    def __init__(self, context, pipe, config, case, library, images, wire):
        self.context, self.pipe, self.config, self.case = context, pipe, config, case
        self.images, self.wire = images, wire
        self.role = config["role"]
        self.log = Sink(case / "owner-events.jsonl", self.role)
        self.native = Native(library, self.log)
        self.original = self.native.context()
        if self.original[2] != config["device"] or context.worker_id != 0:
            raise RuntimeError("rank callback context does not own TASK_DEVICE")
        self.thread = threading.Thread(target=self.serve, name="run08-rank-service")
        self.thread.start()

    def serve(self):
        link = None
        session = None
        peer_can_submit = False
        wire = self.wire
        try:
            self.native.bind(self.original[0])
            if self.native.context() != self.original:
                raise RuntimeError("transfer thread re-bound a different ACL context")
            request = self.pipe.recv()
            if request["command"] == "stop":
                self.pipe.send({"state": "stopped"})
                return
            lease = request["lease"]
            local = RankRegion(
                self.role, ROLE_HOSTS[self.role], self.original[2], os.getpid(),
                request["address"], SIZE, lease, digest_identity(self.original),
            )
            self.log("owner_allocation", region=asdict(local), vmm_exportable=True,
                     allocation_id=request["allocation_id"], context_fingerprint=local.context)
            initial_name = "source.bin" if self.role == "P" else "destination-0.bin"
            initial = self.images[initial_name]
            self.native.initialize(local.va, initial)
            raw = self.native.readback(local.va, SIZE)
            if self.role == "D":
                receipt = verify_image(raw, initial, 0)
                (self.case / "destination-0.bin").write_bytes(raw)
                self.log("destination_verified", **receipt)
            else:
                if raw != initial:
                    raise RuntimeError("P original source initialization did not read back")
                self.log("source_ready", nbytes=SIZE, sha256=digest(raw))

            topology = self.native.load_topology(self.original[2])
            other_role = "D" if self.role == "P" else "P"
            other = wire.exchange("owner", {"region": asdict(local), "topology": topology,
                                            "allocation_id": request["allocation_id"]})
            remote = peer_region(other["region"], other_role)
            documents = (topology, other["topology"])
            if self.role == "D":
                documents = documents[::-1]
            pod, p_ep, d_ep = pair_endpoints(*documents)
            own_ep, other_ep = (p_ep, d_ep) if self.role == "P" else (d_ep, p_ep)
            local_descriptor = self.native.select(self.original[1], self.original[2], own_ep.eid)
            peer_descriptor = wire.exchange("endpoint", local_descriptor.hex())
            remote_descriptor = bytes.fromhex(peer_descriptor)
            if len(remote_descriptor) != self.native.endpoint_size or self.native.context() != self.original:
                raise ValueError("wrong descriptor ABI or changed owner context")
            # Exact, current endpoint descriptors remain in the role case on A5.
            (self.case / "endpoint-selection.private.json").write_text(json.dumps(
                {"pod": pod, "local": asdict(own_ep), "peer": asdict(other_ep),
                 "local_native_blob": local_descriptor.hex(), "peer_native_blob": peer_descriptor},
                indent=2) + "\n",
            )
            self.log("ctp_endpoint_matched", superpod=pod, plane=own_ep.plane,
                     local_eid_sha256=digest(bytes.fromhex(own_ep.eid)),
                     peer_eid_sha256=digest(bytes.fromhex(other_ep.eid)), uniquely_selected=True)

            session = DirectSession(self.config["session"])
            for region in (local, remote):
                session.register(region)
            link = Link(self.native, self.role, local_descriptor, remote_descriptor,
                        self.config["server_ip"], self.config["hixl_port"])
            link.open()
            link.register(local)
            sent = {"resource": digest_identity(asdict(local)),
                    "endpoint_hash": digest(local_descriptor), "nbytes": local.size}
            if self.role == "D":
                link.arm()
            check_receipt(wire.exchange("registered", sent),
                          {"resource": digest_identity(asdict(remote)),
                           "endpoint_hash": digest(remote_descriptor), "nbytes": remote.size})
            access = session.grant(envelope("src"), envelope("dst"))
            self.log("uflow_registration", own_resource=asdict(session.bindings[self.role]),
                     access=asdict(access), bound_before_put=True, connection_scope=self.config["session"])
            for batch in BATCHES:
                session.check_segments(access, batch)

            connection = {"links": 1}
            if self.role == "P":
                link.arm()
                link.confirm_remote(remote)
                check_receipt(wire.exchange("connected", connection), connection)
                session.connected(access)
            else:
                check_receipt(wire.recv("connected"), connection)
                session.connected(access)
                # P cannot submit a batch until D has acknowledged the connection.
                peer_can_submit = True
                wire.send("connected", connection)
            self.log("link_ready", connections=session.connects, selected_path=TRANSPORT)

            for index, batch in enumerate(BATCHES, 1):
                if self.role == "P":
                    self.put_batch(link, session, access, local, remote, index, batch)
                else:
                    self.receive_batch(session, access, local, index, batch)
            if self.role == "P":
                if self.native.readback(local.va, SIZE) != initial:
                    raise RuntimeError("P source changed during PUT")
                self.log("source_after", bytes_verified=SIZE, sha256=digest(initial))
                session.begin_retire()
                link.close()
                wire.send("source_detached", {"batches": len(BATCHES)})
                check_receipt(wire.recv("target_detached"), {"batches": len(BATCHES)})
            else:
                check_receipt(wire.recv("source_detached"), {"batches": len(BATCHES)})
                peer_can_submit = False
                session.begin_retire()
                link.close()
                wire.send("target_detached", {"batches": len(BATCHES)})
            self.log("native_drained", state=session.state, published_version=session.published)
            self.pipe.send({"state": "drained", "session": session,
                            "peer_allocation_id": other["allocation_id"], "peer_lease": remote.lease})
        except BaseException as error:
            state = session.state if session else "before_grant"
            self.log("owner_failure", state=state, error_type=type(error).__name__,
                     error=str(error), peer_can_submit=peer_can_submit)
            safe = not peer_can_submit and state not in ("in_flight", "unknown")
            if safe and link:
                try:
                    link.close()
                except Exception as retire_error:
                    safe = False
                    self.log("native_close_unconfirmed", error=str(retire_error))
            self.pipe.send({"state": "failed_drained" if safe else "live_unknown",
                            "error": str(error)})
        finally:
            # This closes only the host control socket. No native cleanup lives here.
            wire.close()

    def put_batch(self, link, session, access, source, target, index, batch):
        allowed = session.begin(access, index, batch)
        submission = {"batch": index, "segments": [asdict(segment) for segment in allowed]}
        self.wire.send("begin", submission)
        self.log("native_submit", **submission, source_va=source.va, destination_va=target.va)
        try:
            link.put(source, target, allowed)
        except Exception:
            session.native_completion(index, confirmed=False)
            raise
        event = session.native_completion(index, confirmed=True)
        receipt = {"batch": index, "bytes": event.bytes_done, "status": event.status}
        self.log("native_complete", **receipt, completion_kind=event.completion_kind)
        self.wire.send("native_done", receipt)
        verified = self.wire.recv("verified")
        expected = self.images[f"destination-{index}.bin"]
        check_receipt(verified, verify_image(expected, expected, index))
        session.visible(index, verified=True)
        self.log("publish", batch=index, destination_sha256=verified["sha256"])

    def receive_batch(self, session, access, target, index, batch):
        check_receipt(self.wire.recv("begin"),
                      {"batch": index, "segments": [asdict(segment) for segment in batch]})
        session.begin(access, index, batch)
        check_receipt(self.wire.recv("native_done"),
                      {"batch": index, "bytes": sum(s.size for s in batch), "status": "complete"})
        session.native_completion(index, confirmed=True)
        raw = self.native.readback(target.va, SIZE)
        (self.case / f"destination-{index}.bin").write_bytes(raw)
        try:
            receipt = verify_image(raw, self.images[f"destination-{index}.bin"], index)
        except ValueError:
            session.visible(index, verified=False)
            raise
        session.visible(index, verified=True)
        self.log("destination_verified", **receipt, original_va=target.va)
        self.wire.send("verified", receipt)

    def close(self):
        self.thread.join(4)
        if self.thread.is_alive():
            raise RuntimeError("rank service still running during worker close")
        self.pipe.close()


def run(case, *, library, input_directory, device):
    from _task_interface import DataType
    from simpler.worker import Worker

    case = Path(case)
    config = json.loads((case / "pair.private.json").read_text())
    config["device"] = device
    if config["role"] not in ROLE_HOSTS:
        raise ValueError("invalid role")
    log = Sink(case / "launcher-events.jsonl", config["role"])
    images = read_images(input_directory)
    wire = connect_wire(config, case)
    log("paired", task_device=device)
    parent, child = Pipe()
    factory = functools.partial(
        RankService, pipe=child, config=config, case=case, library=library,
        images=images, wire=wire,
    )
    worker = Worker(
        level=3, platform="a5", runtime="tensormap_and_ringbuffer",
        device_ids=[device], num_sub_workers=0, chip_service_factories={0: factory},
    )
    worker.init()
    child.close()
    buffer = worker.alloc_child_tensor(0, (SIZE,), DataType.UINT8, exportable=True)
    try:
        exported = worker.export_buffer(buffer)
    except Exception:
        parent.send({"command": "stop"})
        if parent.poll(5):
            parent.recv()
        worker.free(buffer)
        worker.close()
        raise
    lease_id = f"{config['session']}/{config['role']}/export"
    allocation_id = digest_identity(repr(buffer.identity))
    log("export_lease_acquired", lease=lease_id, allocation_id=allocation_id,
        nbytes=buffer.nbytes, original_va=int(buffer.base), backend_kind=str(buffer.backend_kind))
    parent.send({"command": "transfer", "address": int(buffer.base),
                 "lease": lease_id, "allocation_id": allocation_id})
    if not parent.poll(OWNER_TIMEOUT):
        log("native_retirement_unknown", reason="owner response deadline", lease=lease_id)
        # Keep the live native lease until the job's bounded process termination.
        while True:
            time.sleep(10)
    result = parent.recv()
    if result["state"] not in ("drained", "failed_drained"):
        log("native_retirement_unknown", reason=result, lease=lease_id)
        while True:
            time.sleep(10)
    worker.release_export(exported)
    log("export_lease_released", lease=lease_id)
    worker.free(buffer)
    log("original_allocation_freed", allocation_id=allocation_id)
    worker.close()
    log("rank_closed", status=result["state"])
    if result["state"] != "drained":
        raise RuntimeError(result["error"])
    peer_released = wire.exchange("allocation_released",
                                  {"allocation_id": allocation_id, "lease": lease_id})
    check_receipt(peer_released, {"allocation_id": result["peer_allocation_id"],
                                  "lease": result["peer_lease"]})
    session = result["session"]
    session.owner_closed("P")
    session.owner_closed("D")
    log("uflow_retired", state=session.state, generation=session.generation,
        published_version=session.published, open_handles=len(session.handles),
        connections=session.connects, per_put_uflow_rpc=0)
    wire.close()
    parent.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", type=Path, required=True)
    parser.add_argument("--library", type=Path, required=True)
    parser.add_argument("--input-directory", type=Path, required=True)
    parser.add_argument("--device", type=int, required=True)
    args = parser.parse_args()
    assigned = os.environ.get("TASK_DEVICE", "")
    if not assigned.isdecimal() or int(assigned) != args.device:
        parser.error("requires exactly one TaskQueue assigned device")
    run(args.case, library=args.library, input_directory=args.input_directory, device=args.device)
