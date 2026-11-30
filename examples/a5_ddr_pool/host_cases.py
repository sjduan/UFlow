"""Independent Host client processes and deterministic byte validation."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import os
import socket
import threading
import time

from host_ub import HostIO
from pool import ALIGN, BACKING_BYTES, DATA_BYTES, NATIVE_SESSION_MS, emit, rpc, sha


def check(value, message):
    if not value:
        raise AssertionError(message)


class Client:
    def __init__(self, config, node, actor):
        self.config = config
        self.node = node
        self.actor = actor
        self.binding = None

    def call(self, op, error=None, **fields):
        result = rpc(
            self.config["owners"][self.node]["address"], self.actor,
            self.config["keys"][self.actor], op, **fields,
        )
        emit("client_operation", node=self.config["node"], region=self.node, pid=os.getpid(),
             actor=self.actor, op=op, seq=result.get("seq"), ok=result["ok"], error=result.get("error"))
        if error is not None:
            check(not result["ok"] and result["error"] == error, f"{op}: expected {error}, got {result.get('error')}")
            return None
        check(result["ok"], f"{op}: {result.get('error')}")
        return result["result"]

    @contextmanager
    def session(self, ttl_ms=60000):
        self.binding = self.call("open", ttl_ms=ttl_ms)
        try:
            yield self
        finally:
            if self.binding is not None:
                self.call("close", binding=self.binding)
                self.binding = None

    def acquire(self, offset, nbytes, mode, error=None):
        return self.call("acquire", error=error, binding=self.binding, offset=offset,
                         nbytes=nbytes, mode=mode)

    def use(self, op, lease, **kwargs):
        return self.call(op, binding=self.binding, lease=lease, **kwargs)

    def transfer(self, lease, data=None, discard=False):
        write = data is not None
        size = len(data) if write else lease["nbytes"]
        grant = self.use("host_begin", lease, nbytes=size, write=write)
        received, transport = self.config["io"].copy(grant, lease["offset"], size, data)
        digest = sha(data if write else received)
        result = self.use("host_finish", lease, sha256=digest, discard=discard)
        emit("host_transfer_completed", node=self.config["node"], region=self.node,
             operation="put" if write else "get", transport=transport, nbytes=size,
             offset=lease["offset"], sha256=digest, discarded=discard)
        return received, result

    def write(self, lease, data, discard=False):
        return self.transfer(lease, data, discard)[1]

    def read(self, lease):
        data, result = self.transfer(lease)
        check(result["content_version"] == lease["content_version"], "version changed under read lease")
        check(sha(data) == result["sha256"], "read bytes disagree with owner checksum")
        return data


def pattern(seed, extent):
    return bytes(((index * 53 + seed * 97) ^ (index >> 5) ^ (index >> 12)) & 255
                 for index in range(extent))


def expected(region, modified):
    seed = 5 if region == "A" else 11
    data = bytearray(pattern(seed, DATA_BYTES))
    if modified:
        for lane, delta in ((1, 19), (2, 31)):
            start = lane * ALIGN + 192
            end = (lane + 1) * ALIGN - 320
            data[start:end] = pattern(seed + delta, end - start)
    return bytes(data)


def compare_full(client, expected_data):
    actual = bytearray()
    versions = []
    for offset in range(0, DATA_BYTES, ALIGN):
        lease = client.acquire(offset, ALIGN, "r")
        versions.append(lease["content_version"])
        actual.extend(client.read(lease))
        client.use("release", lease)
    check(actual == expected_data, "whole-region bytes or untouched bytes changed")
    return versions, sha(actual)


def audit(config, region, expected_data):
    proof = Client(config, region, "control").call("audit")
    check(proof["guard_ok"], f"{region} guard damaged")
    check(proof["data_sha256"] == sha(expected_data), f"{region} original backing checksum differs")
    check(proof["backing"] == config["owners"][region]["description"]["backing"], "original backing replaced")
    return proof


def directory(config):
    views = [Client(config, region, "reader").call("describe") for region in ("A", "B")]
    pool_ids = {(v["pool_id"], v["pool_epoch"]) for v in views}
    check(len(pool_ids) == 1, "pool identity differs")
    check(len({(v["hostname"], v["backing"]["device"], v["backing"]["inode"]) for v in views}) == 2,
          "physical owner identities collide")
    total = sum(v["backing"]["allocated_bytes"] for v in views)
    check(total == 2 * BACKING_BYTES and all(v["pool_physical_bytes"] == total for v in views), "pool double counting")
    check(sum(v["allowed_bytes"] for v in views) == 2 * DATA_BYTES, "leaseable bytes differ")
    emit("catalog_view", client_node=config["node"], hostname=socket.gethostname(), views=views,
         pool_physical_bytes=total, live_backings=2, backing_copies=0)


def produce(config, region):
    client = Client(config, region, "writer")
    data = expected(region, modified=False)
    with client.session():
        lease = client.acquire(0, DATA_BYTES, "w")
        client.write(lease, data)
    proof = audit(config, region, data)
    emit("producer_complete", region=region, pid=os.getpid(), proof=proof)


def rewrite(config, region):
    original = expected(region, modified=False)
    replaced = expected(region, modified=True)
    reader = Client(config, region, "reader")
    writer = Client(config, region, "writer")
    writer2 = Client(config, region, "writer")
    with reader.session(), writer.session(), writer2.session():
        left = reader.acquire(ALIGN, ALIGN, "r")
        right = writer.acquire(ALIGN, ALIGN, "r")
        check(left["content_version"] == right["content_version"], "readers disagree")
        check(reader.read(left) == writer.read(right) == original[ALIGN:2 * ALIGN], "multiple readers return wrong data")
        writer2.acquire(ALIGN, ALIGN, "w", error="overlapping_range_lease_conflict")
        reader.acquire(0, ALIGN, "w", error="binding_rights")
        reader.use("release", left)
        writer.use("release", right)
        _, before = compare_full(reader, original)
        low = writer.acquire(ALIGN, ALIGN, "w")
        high = writer2.acquire(2 * ALIGN, ALIGN, "w")
        reader.acquire(2 * ALIGN, ALIGN, "r", error="overlapping_range_lease_conflict")
        writer.acquire(ALIGN, ALIGN, "w", error="overlapping_range_lease_conflict")
        barrier = threading.Barrier(2, timeout=5)

        def publish(client, lease, offset):
            barrier.wait()
            start = time.monotonic_ns()
            receipt = client.write(lease, replaced[offset:offset + ALIGN])
            return {"offset": offset, "start_ns": start, "end_ns": time.monotonic_ns(), "receipt": receipt}

        with ThreadPoolExecutor(max_workers=2) as workers:
            jobs = [workers.submit(publish, writer, low, ALIGN),
                    workers.submit(publish, writer2, high, 2 * ALIGN)]
            concurrent = [job.result() for job in jobs]
        versions, after = compare_full(reader, replaced)
        check(versions[0] == versions[3] and len(set(versions)) == 3, "unchanged ranges advanced")
    emit("rewrite_complete", region=region, pid=os.getpid(), input_sha256=before,
         output_sha256=after, disjoint_leases=concurrent, versions=versions,
         proof=audit(config, region, replaced))


def verify(config, region):
    client = Client(config, region, "reader")
    expected_data = expected(region, modified=True)
    with client.session():
        versions, digest = compare_full(client, expected_data)
    emit("fresh_client_verified", region=region, pid=os.getpid(), versions=versions,
         data_sha256=digest, proof=audit(config, region, expected_data))


def negative(config, region):
    original = expected(region, modified=True)
    before = audit(config, region, original)
    writer = Client(config, region, "writer")
    reader = Client(config, region, "reader")
    fault = Client(config, region, "fault")
    with writer.session(), reader.session():
        writer.acquire(DATA_BYTES, ALIGN, "r", error="subrange_bounds_or_alignment")
        writer.acquire(1, ALIGN, "w", error="subrange_bounds_or_alignment")
        reader.acquire(0, ALIGN, "w", error="binding_rights")
        lease = writer.acquire(0, ALIGN, "w")
        writer.use("host_begin", {**lease, "generation": lease["generation"] + 1},
                   error="stale_full_lease_identity")
        writer.use("host_begin", lease, nbytes=11, write=True, error="host_transfer_extent")
        writer.use("release", lease)
        writer.use("host_begin", lease, error="lease_not_active")
        with Client(config, region, "writer").session(100) as expired:
            time.sleep(0.18)
            expired.acquire(0, ALIGN, "w", error="stale_or_expired_binding")
            expired.binding = None
    check(before == audit(config, region, original), "failed write published or changed backing")
    with fault.session(), writer.session(), reader.session():
        lease = fault.acquire(3 * ALIGN, ALIGN, "w")
        result = fault.write(lease, bytes([0xAF]) * 64 + original[3 * ALIGN + 64:], discard=True)
        check(result["state"] == "Unknown", "unconfirmed write was published")
        reader.acquire(3 * ALIGN, ALIGN, "r", error="overlapping_range_lease_conflict")
        writer.acquire(3 * ALIGN, ALIGN, "w", error="overlapping_range_lease_conflict")
        fault.use("release", lease, error="lease_not_active")
        control = Client(config, region, "control")
        control.call("stop", error="live_or_unknown_lease")
        quarantine = control.call("audit")
        check(quarantine["unknown_leases"] == 1 and quarantine["segments"][3]["state"] == "Unknown"
              and quarantine["guard_ok"], "unknown write obligation lost")
        unrelated = reader.acquire(0, ALIGN, "r")
        check(reader.read(unrelated) == original[:ALIGN], "unaffected range became unavailable")
        reader.use("release", unrelated)
        emit("unknown_held", region=region, proof=quarantine)
    # The test discards a confirmed write to exercise isolation before invalidation.
    retired = Client(config, region, "control").call("invalidate_drained_host_fault")
    check(retired["segments"][3]["state"] == "Invalid" and not retired["unknown_leases"], "invalid content was published")
    emit("host_fault_invalidated", region=region, proof=retired)


def native_control(config, region):
    device = Client(config, region, "device")
    phase = config["phase"]
    if phase == "prepare":
        device.binding = device.call("open", ttl_ms=NATIVE_SESSION_MS)
        source = device.acquire(0, ALIGN, "r")
        target = device.acquire(2 * ALIGN, ALIGN, "w")
        grant = {"binding": device.binding, "source_lease": source, "target_lease": target}
        backing = device.call("native_prepare", **grant)
        emit("native_reservation", grant=grant, backing=backing)
    elif phase == "finish":
        proof = device.call("native_finish", **config["grant"], **config["receipt"])
        device.call("close", binding=config["grant"]["binding"])
        emit("native_owner_result", proof=proof)
    elif phase == "quarantine":
        proof = Client(config, region, "control").call("stop_and_preserve_native_unknown")
        emit("native_owner_quarantine", proof=proof)
    elif phase == "keepalive":
        Client(config, region, "control").call("keepalive", binding=config.get("binding"))
        emit("native_owner_keepalive", region=region)
    else:
        raise ValueError("unknown native control phase")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("directory", "produce", "rewrite", "verify", "negative", "close", "native_control"))
    parser.add_argument("region", choices=("A", "B"))
    args = parser.parse_args()
    config = json.loads(input())
    emit("client_start", node=config["node"], region=args.region, action=args.action,
         hostname=socket.gethostname(), pid=os.getpid())
    if args.action == "directory":
        directory(config)
    elif args.action == "close":
        emit("owner_stop_ack", region=args.region, proof=Client(config, args.region, "control").call("stop"))
    elif args.action == "native_control":
        native_control(config, args.region)
    else:
        with HostIO(config["ub_device"], DATA_BYTES) as io:
            config["io"] = io
            globals()[args.action](config, args.region)
    emit("case_pass", action=args.action, region=args.region, pid=os.getpid())


if __name__ == "__main__":
    main()
