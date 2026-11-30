"""One region owner, using the UFlow binding and range lease contracts.

This Demo endpoint is private to a test run. Each owner alone admits and
publishes work on its physical backing. The catalog view joins two owners'
descriptions, without introducing a second authority or another backing.
"""

import argparse
from dataclasses import dataclass, field
import hashlib
import hmac
import json
import os
from pathlib import Path
import secrets
import socket
import socketserver
import threading
import time
import uuid

ALIGN = 65536
DATA_BYTES = 4 * ALIGN
BACKING_BYTES = DATA_BYTES + 2 * ALIGN
GUARD = bytes((index * 13 + 157) & 255 for index in range(ALIGN))
MAX_LINE = 8192
NATIVE_SESSION_MS = 880000
PROTOCOL = "uflow-run08-a5-ddr/2"
CLIENT_AUTHORITY = {"writer": "rw", "reader": "r", "fault": "rw", "device": "rw"}


class Rejected(Exception):
    """Rejected before admission or before mutation."""


def require(condition, error):
    if not condition:
        raise Rejected(error)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def actor_key(key, actor):
    return hmac.digest(key, actor.encode("ascii"), "sha256").hex()


def signed(key, message):
    raw = json.dumps(message, separators=(",", ":"), sort_keys=True).encode("ascii")
    return hmac.digest(bytes.fromhex(key), raw, "sha256").hex()


def emit(event, **fields):
    print(json.dumps({"event": event, "time_ns": time.time_ns(), **fields}, sort_keys=True), flush=True)


def birth():
    return int(Path("/proc/self/stat").read_text().rsplit(")", 1)[1].split()[19])


class SimplerBacking:
    """Borrow the CPU view of the owner Buffer without initializing an NPU."""

    def __init__(self, node):
        from simpler.buffer import create_host_shared_buffer

        self.handle = create_host_shared_buffer(
            BACKING_BYTES, secrets.token_bytes(8), 1, f"run08/{node}"
        )
        try:
            self.path = Path("/dev/shm") / self.handle.shm.name
            info = self.path.stat()
            self.identity = {
                "allocator": "simpler.buffer.create_host_shared_buffer",
                "medium": "ddr",
                "backend": "POSIX_SHM",
                "device": info.st_dev,
                "inode": info.st_ino,
                "allocated_bytes": info.st_size,
                "owner_pid": os.getpid(),
                "owner_birth": birth(),
            }
            require(info.st_size == BACKING_BYTES, "backing_size")
            self.view[:] = GUARD + bytes(DATA_BYTES) + GUARD
        except BaseException:
            self.handle.close()
            raise

    @property
    def view(self):
        return self.handle.shm.buf

    def close(self):
        self.handle.close()
        require(not self.path.exists(), "backing_not_unlinked")

    def preserve(self):
        # Explicitly transfer the named tmpfs allocation to this run's
        # quarantine before this process exits. The normal close path unlinks it.
        from multiprocessing import resource_tracker

        shm = self.handle.shm
        resource_tracker.unregister(shm._name, "shared_memory")
        shm.close()
        info = self.path.stat()
        require((info.st_dev, info.st_ino) == (self.identity["device"], self.identity["inode"]),
                "quarantined_backing_changed")


@dataclass
class Session:
    actor: str
    binding: dict
    deadline: float
    closed: bool = False


@dataclass
class Lease:
    identity: dict
    state: str = "Active"
    pending: bool = False
    host_fault_copy_finished: bool = False
    host_registration: object = None

    @property
    def lo(self):
        return self.identity["offset"]

    @property
    def hi(self):
        return self.lo + self.identity["nbytes"]

    @property
    def write(self):
        return self.identity["mode"] == "w"


@dataclass
class Region:
    """The 64 KiB granularity and terminal semantics mirror pool_ranges.rs."""

    slots: list = field(default_factory=lambda: [(0, "", "Uncommitted")] * (DATA_BYTES // ALIGN))
    leases: dict = field(default_factory=dict)
    next_version: int = 0

    @staticmethod
    def interval(offset, nbytes):
        require(
            type(offset) is int and type(nbytes) is int
            and 0 <= offset < DATA_BYTES and 0 < nbytes <= DATA_BYTES - offset
            and offset % ALIGN == 0 and nbytes % ALIGN == 0,
            "subrange_bounds_or_alignment",
        )
        return offset // ALIGN, (offset + nbytes) // ALIGN

    def acquire(self, session, sequence, offset, nbytes, mode):
        lo, hi = self.interval(offset, nbytes)
        require(mode in ("r", "w") and mode in session.binding["access_mode"], "binding_rights")
        require(len(self.leases) < 1024, "lease_limit")
        for lease in self.leases.values():
            if lease.state != "Closed" and offset < lease.hi and lease.lo < offset + nbytes:
                require(
                    not (lease.state == "Unknown" or mode == "w" or lease.write),
                    "overlapping_range_lease_conflict",
                )
        version, content = 0, ""
        if mode == "r":
            versions = set(self.slots[lo:hi])
            require(len(versions) == 1, "read_requires_one_committed_version")
            version, content, state = versions.pop()
            require(state == "Committed" and version > 0, "read_requires_one_committed_version")
        identity = {
            "lease_id": secrets.token_hex(16),
            "lease_generation": sequence,
            "client_session": session.binding["client_session"],
            "block_id": session.binding["block_id"],
            "generation": session.binding["generation"],
            "offset": offset,
            "nbytes": nbytes,
            "mode": mode,
            "content_version": version,
            "content_id": content,
        }
        self.leases[identity["lease_id"]] = Lease(identity)
        return identity

    def validate(self, session, identity):
        require(isinstance(identity, dict), "full_lease_identity_required")
        lease = self.leases.get(str(identity.get("lease_id")))
        require(
            lease is not None and lease.identity == identity
            and identity["client_session"] == session.binding["client_session"],
            "stale_full_lease_identity",
        )
        require(lease.state == "Active", "lease_not_active")
        return lease

    def publish(self, lease, content):
        lo, hi = self.interval(lease.lo, lease.identity["nbytes"])
        require(lease.state == "Active" and lease.write, "active_write_required")
        self.next_version += 1
        self.slots[lo:hi] = [(self.next_version, content, "Committed")] * (hi - lo)
        lease.state = "Closed"
        lease.pending = False
        return self.next_version

    def unknown(self, lease):
        lo, hi = self.interval(lease.lo, lease.identity["nbytes"])
        lease.state = "Unknown"
        if lease.write:
            self.slots[lo:hi] = [(0, "", "Unknown")] * (hi - lo)

    def release(self, lease):
        require(lease.state == "Active" and not lease.pending, "confirmed_completion_required")
        lease.state = "Closed"

    def invalidate_drained_host_fault(self):
        for lease in self.leases.values():
            if lease.state == "Unknown" and lease.host_fault_copy_finished and not lease.pending:
                lo, hi = self.interval(lease.lo, lease.identity["nbytes"])
                self.slots[lo:hi] = [(0, "", "Invalid")] * (hi - lo)
                lease.state = "Closed"

    def snapshot(self):
        return [
            {"offset": index * ALIGN, "nbytes": ALIGN, "content_version": version,
             "content_id": content, "state": state}
            for index, (version, content, state) in enumerate(self.slots)
        ]


class Authority:
    def __init__(self, config, backing):
        self.config = config
        self.backing = backing
        self.region = Region()
        self.sessions = {}
        self.operation_sequence = 0
        self.session = uuid.uuid4().hex
        self.generation = 1
        self.node = config["node"]
        self.block = 1 if self.node == "A" else 2
        self.stop = threading.Event()
        self.deadline = 0
        self.lock = threading.Lock()
        self.native = None
        self.host_ub = None
        self.preserve_backing = False

    def describe(self):
        return {
            "pool_id": self.config["pool_id"], "pool_epoch": self.config["pool_epoch"],
            "pool_physical_bytes": 2 * BACKING_BYTES, "pool_leaseable_bytes": 2 * DATA_BYTES,
            "region": self.node, "node_id": self.config["host"], "hostname": socket.gethostname(),
            "block_id": self.block, "generation": self.generation,
            "placement_id": self.block, "binding_id": self.block,
            "binding_generation": self.generation, "provider_session_id": self.session,
            "allowed_offset_bytes": 0, "allowed_bytes": DATA_BYTES,
            "backing": self.backing.identity,
            "host_ub": self.host_ub.identity if self.host_ub is not None else None,
        }

    def validate_session(self, request, actor):
        binding = request.get("binding")
        require(isinstance(binding, dict), "binding_required")
        session = self.sessions.get(str(binding.get("client_session")))
        require(
            session is not None and session.binding == binding and session.actor == actor
            and not session.closed and session.deadline > time.monotonic(),
            "stale_or_expired_binding",
        )
        return session

    def reap_expired(self):
        for session in self.sessions.values():
            if not session.closed and session.deadline <= time.monotonic():
                self.close_session(session)

    def close_session(self, session):
        for lease in self.region.leases.values():
            if lease.state == "Active" and lease.identity["client_session"] == session.binding["client_session"]:
                if lease.pending:
                    self.region.unknown(lease)
                else:
                    self.region.release(lease)
        session.closed = True

    def guards(self):
        return self.backing.view[:ALIGN] == GUARD and self.backing.view[-ALIGN:] == GUARD

    def audit(self):
        return {
            "backing": self.backing.identity,
            "guard_ok": self.guards(),
            "guard_sha256": sha(GUARD),
            "data_sha256": sha(self.backing.view[ALIGN:-ALIGN]),
            "segments": self.region.snapshot(),
            "active_leases": sum(lease.state == "Active" for lease in self.region.leases.values()),
            "unknown_leases": sum(lease.state == "Unknown" for lease in self.region.leases.values()),
        }

    def open(self, request, actor):
        ttl = request.get("ttl_ms", 60000)
        max_ttl = 900000 if actor == "device" else 180000
        require(type(ttl) is int and 1 <= ttl <= max_ttl and len(self.sessions) < 128, "session_limit")
        session_id = uuid.uuid4().hex
        binding = {
            "pool_id": self.config["pool_id"], "pool_epoch": self.config["pool_epoch"],
            "block_id": self.block, "generation": self.generation,
            "source_binding_id": self.block, "source_binding_generation": self.generation,
            "access_binding_id": self.operation_sequence, "access_binding_generation": 1,
            "provider_session_id": self.session, "client_session": session_id,
            "access_mode": CLIENT_AUTHORITY[actor],
            "allowed_offset_bytes": 0, "allowed_bytes": DATA_BYTES,
        }
        self.sessions[session_id] = Session(actor, binding, time.monotonic() + ttl / 1000)
        return binding

    def dispatch(self, request, actor, peer):
        op = request.get("op")
        require(isinstance(op, str), "operation_required")
        with self.lock:
            require(not self.stop.is_set(), "owner_draining")
            self.operation_sequence += 1
            sequence = self.operation_sequence
            self.reap_expired()
            try:
                data = self.operate(op, request, actor, peer)
            except (Rejected, RuntimeError) as error:
                emit("owner_reject", region=self.node, peer=peer, actor=actor,
                     op=op[:64], seq=sequence, reason=str(error))
                return {"ok": False, "error": str(error), "seq": sequence}
            emit("owner_operation", region=self.node, peer=peer, actor=actor, op=op,
                 seq=sequence, version=data.get("content_version"), offset=data.get("offset"))
            return {"ok": True, "seq": sequence, "result": data}

    def operate(self, op, request, actor, peer):
        if op == "describe":
            return self.describe()
        if actor == "control":
            if op == "audit":
                return self.audit()
            if op == "keepalive":
                now = time.monotonic()
                require(now < self.deadline, "owner_time_budget_exhausted")
                if request.get("binding") is not None:
                    session = self.validate_session(request, "device")
                    require(self.native is not None and all(
                        lease.identity["client_session"] == session.binding["client_session"]
                        for lease in self.native), "native_grant_required")
                    session.deadline = now + NATIVE_SESSION_MS / 1000
                self.deadline = now + self.config["max_seconds"]
                return {}
            if op == "invalidate_drained_host_fault":
                self.region.invalidate_drained_host_fault()
                return self.audit()
            if op == "stop":
                proof = self.audit()
                require(not proof["active_leases"] and not proof["unknown_leases"], "live_or_unknown_lease")
                self.stop.set()
                return proof
            if op == "stop_and_preserve_native_unknown":
                require(self.native is not None and any(lease.pending for lease in self.native),
                        "no_uncertain_native_obligation")
                for lease in self.native:
                    self.region.unknown(lease)
                self.preserve_backing = True
                self.stop.set()
                return self.audit()
            raise Rejected("control_operation")
        if op == "open":
            return self.open(request, actor)
        session = self.validate_session(request, actor)
        if op == "close":
            self.close_session(session)
            return {}
        if op == "acquire":
            return self.region.acquire(
                session, self.operation_sequence, request.get("offset"),
                request.get("nbytes"), request.get("mode"),
            )
        if actor == "device" and op in ("native_prepare", "native_finish"):
            return self.native_operation(op, request, session)
        lease = self.region.validate(session, request.get("lease"))
        if op == "release":
            self.region.release(lease)
            return {}
        if op in ("host_begin", "host_finish") and actor != "device":
            return self.host_operation(op, request, actor, peer, lease)
        raise Rejected("unknown_operation")

    def host_operation(self, op, request, actor, peer, lease):
        if op == "host_begin":
            nbytes = request.get("nbytes")
            require(type(nbytes) is int and nbytes == lease.hi - lease.lo, "host_transfer_extent")
            require(type(request.get("write")) is bool and request["write"] == lease.write,
                    "host_transfer_access")
            require(not lease.pending, "host_transfer_already_pending")
            if peer == self.config.get("address"):
                grant = {"local_path": str(self.backing.path), "backing": self.backing.identity,
                         "data_offset": ALIGN}
            else:
                from host_ub import address

                require(self.host_ub is not None, "host_ub_not_ready")
                lease.host_registration, desc = self.host_ub.register(
                    address(self.backing.view, ALIGN + lease.lo), nbytes, lease.write, export=True)
                grant = {"ub_grant": desc}
            lease.pending = True
            return grant

        require(lease.pending, "host_transfer_grant_required")
        discard = request.get("discard", False)
        require(type(discard) is bool and (not discard or actor == "fault" and lease.write),
                "invalid_host_completion")
        digest = sha(self.backing.view[ALIGN + lease.lo:ALIGN + lease.hi])
        require(digest == request.get("sha256"), "host_owner_readback_failed")
        if lease.host_registration is not None:
            self.host_ub.unregister(lease.host_registration)
            lease.host_registration = None
        lease.pending = False
        if discard:
            lease.host_fault_copy_finished = True
            self.region.unknown(lease)
            return {"state": "Unknown", "offset": lease.lo}
        version = self.region.publish(lease, digest) if lease.write else lease.identity["content_version"]
        return {"content_version": version, "offset": lease.lo, "sha256": digest,
                "completion_state": "complete"}

    def native_operation(self, op, request, session):
        require(self.node == "B", "device_registration_is_only_on_region_B")
        read = self.region.validate(session, request.get("source_lease"))
        write = self.region.validate(session, request.get("target_lease"))
        require(not read.write and write.write and read.lo == 0 and read.hi == ALIGN
                and write.lo == 2 * ALIGN and write.hi == 3 * ALIGN, "exact_device_windows_required")
        if op == "native_prepare":
            require(self.native is None and not read.pending and not write.pending, "native_grant_exists")
            self.native = (read, write)
            read.pending = write.pending = True
            return {**self.backing.identity, "local_path": str(self.backing.path)}
        require(self.native == (read, write) and read.pending and write.pending, "native_grant_required")
        evidence = request.get("evidence_sha256")
        require(type(evidence) is str and len(evidence) == 64 and all(c in "0123456789abcdef" for c in evidence),
                "native_result_evidence_required")
        disposition = request.get("disposition")
        if disposition == "abort_before_store":
            require(self.guards() and self.audit()["data_sha256"] == request.get("full_sha256"),
                    "pre_store_backing_changed")
            read.pending = write.pending = False
            self.region.release(read)
            self.region.release(write)
            self.native = None
            return {"completion_state": "failed", "published": False, "native_evidence_sha256": evidence}
        require(disposition == "store_complete", "device_unknown_requires_quarantine")
        require(self.guards() and self.audit()["data_sha256"] == request.get("full_sha256"),
                "native_owner_readback_failed")
        stored = sha(self.backing.view[ALIGN + write.lo:ALIGN + write.hi])
        reward = self.region.publish(write, stored)
        read.pending = False
        self.region.release(read)
        self.native = None
        return {"content_version": reward, "completion_state": "complete", "completion_kind": "ub_completion",
                "native_evidence_sha256": evidence, "offset": write.lo, "nbytes": write.hi - write.lo,
                "original_owner_sha256": self.audit()["data_sha256"], "guard_ok": self.guards(),
                "backing": self.backing.identity}


class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        self.connection.settimeout(4)
        key = nonce = None
        try:
            line = self.rfile.readline(MAX_LINE + 1)
            require(len(line) <= MAX_LINE and line.endswith(b"\n"), "wire_extent")
            request = json.loads(line)
            require(isinstance(request, dict) and request.get("protocol") == PROTOCOL, "wire_protocol")
            actor, signature, nonce = request.get("actor"), request.pop("signature", None), request.get("nonce")
            require(isinstance(actor, str) and isinstance(signature, str) and isinstance(nonce, str)
                    and len(nonce) == 32 and len(signature) == 64, "authorization")
            peer = self.client_address[0]
            require(peer in self.server.allowed_peers, "peer_address")
            key = self.server.keys.get(actor)
            require(key is not None and hmac.compare_digest(signature, signed(key, request)), "authorization")
            with self.server.nonce_lock:
                require(nonce not in self.server.nonces and len(self.server.nonces) < 8192, "replay_or_request_limit")
                self.server.nonces.add(nonce)
            response = self.server.authority.dispatch(request, actor, peer)
        except (Rejected, ValueError, TimeoutError, UnicodeError):
            response = {"ok": False, "error": "invalid_or_unauthorized_request"}
        if key is not None:
            response["nonce"] = nonce
            response["signature"] = signed(key, response)
        self.wfile.write(json.dumps(response, separators=(",", ":")).encode("ascii") + b"\n")


class ControlServer(socketserver.ThreadingTCPServer):
    daemon_threads = False
    request_queue_size = 16

    def __init__(self, address, authority, config):
        self.authority = authority
        self.allowed_peers = set(config["peer_ipv4"])
        self.keys = {
            actor: actor_key(bytes.fromhex(config["session_secret"]), actor)
            for actor in (*CLIENT_AUTHORITY, "control")
        }
        self.limit = threading.BoundedSemaphore(16)
        self.nonces = set()
        self.nonce_lock = threading.Lock()
        super().__init__(address, Handler)

    def process_request(self, request, client_address):
        if self.limit.acquire(blocking=False):
            try:
                super().process_request(request, client_address)
            except BaseException:
                self.limit.release()
                raise
        else:
            self.shutdown_request(request)

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.limit.release()


def serve(config):
    from host_ub import Endpoint

    backing = SimplerBacking(config["node"])
    authority = Authority(config, backing)
    ub = None
    try:
        ub = Endpoint(config["ub_device"], receiver=True)
        authority.host_ub = ub
        with ControlServer((config["address"], 0), authority, config) as server:
            server.timeout = 0.15
            authority.deadline = time.monotonic() + config["max_seconds"]
            emit("owner_ready", **authority.describe(), port=server.server_address[1])
            while not authority.stop.is_set() and time.monotonic() < authority.deadline:
                server.handle_request()
        proof = authority.audit()
        emit("owner_drained", normal=authority.stop.is_set() and not authority.preserve_backing, **proof)
        require(authority.stop.is_set(), "owner_time_budget_exhausted")
    finally:
        pending = any(lease.pending or lease.state == "Unknown" for lease in authority.region.leases.values())
        try:
            if ub is not None and not pending:
                ub.close()
        except BaseException:
            authority.preserve_backing = True
            raise
        finally:
            if authority.preserve_backing or pending:
                backing.preserve()
                emit("backing_quarantined", region=authority.node, path=str(backing.path),
                     published=False, **backing.identity)
            else:
                backing.close()
                emit("backing_retired", region=authority.node, unlinked=True, **backing.identity)


def rpc(address, actor, auth, op, **fields):
    nonce = secrets.token_hex(16)
    req = {"protocol": PROTOCOL, "actor": actor, "nonce": nonce, "op": op, **fields}
    req["signature"] = signed(auth, req)
    message = json.dumps(req, separators=(",", ":")).encode("ascii") + b"\n"
    require(len(message) <= MAX_LINE, "wire_extent")
    with socket.create_connection(tuple(address), timeout=6) as conn:
        conn.sendall(message)
        with conn.makefile("rb") as stream:
            response = stream.readline(MAX_LINE + 1)
    require(len(response) <= MAX_LINE and response.endswith(b"\n"), "invalid_owner_reply")
    result = json.loads(response)
    signature = result.pop("signature", None)
    require(isinstance(signature, str) and result.get("nonce") == nonce
            and hmac.compare_digest(signature, signed(auth, result)), "unauthenticated_owner_reply")
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("owner",))
    parser.parse_args()
    config = json.loads(input())
    serve(config)


if __name__ == "__main__":
    main()
