"""CPU checks of the transition from a Host lease to a native obligation."""
import unittest
from unittest.mock import patch

from pool import ALIGN, BACKING_BYTES, GUARD, NATIVE_SESSION_MS, Authority, Rejected, sha


class TestBacking:
    identity = {"device": 1, "inode": 17, "allocated_bytes": BACKING_BYTES}
    path = "/dev/shm/fixture"

    def __init__(self):
        self.view = bytearray(GUARD + bytes(4 * ALIGN) + GUARD)


class DeviceAuthorityTests(unittest.TestCase):
    def setUp(self):
        self.authority = Authority({"node": "B", "host": "fixture", "pool_id": "P", "pool_epoch": "E"}, TestBacking())
        writer = self.client("writer")
        full = self.operation("writer", "acquire", writer, offset=0, nbytes=4 * ALIGN, mode="w")
        self.authority.region.publish(self.authority.region.leases[full["lease_id"]], "initial")
        self.device = self.client("device")
        self.read = self.operation("device", "acquire", self.device, offset=0, nbytes=ALIGN, mode="r")
        self.write = self.operation("device", "acquire", self.device, offset=2 * ALIGN, nbytes=ALIGN, mode="w")
        self.grant = {"source_lease": self.read, "target_lease": self.write}
        self.operation("device", "native_prepare", self.device, **self.grant)

    def client(self, actor):
        return self.operation(actor, "open")

    def operation(self, actor, op, binding=None, **params):
        response = self.authority.dispatch({"op": op, "binding": binding, **params}, actor, "fixture")
        if not response["ok"]:
            raise Rejected(response["error"])
        return response["result"]

    def finish(self, disposition, expected):
        return self.operation(
            "device", "native_finish", self.device, **self.grant,
            disposition=disposition, full_sha256=expected, evidence_sha256=sha(b"fixture receipt"),
        )

    def test_pending_native_lease_prevents_concurrent_admission_or_release(self):
        reader = self.client("reader")
        with self.assertRaisesRegex(Rejected, "overlapping_range_lease_conflict"):
            self.operation("reader", "acquire", reader, offset=2 * ALIGN, nbytes=ALIGN, mode="r")
        with self.assertRaisesRegex(Rejected, "confirmed_completion_required"):
            self.operation("device", "release", self.device, lease=self.write)
        with self.assertRaisesRegex(Rejected, "live_or_unknown_lease"):
            self.operation("control", "stop")

    def test_native_abort_preserves_the_committed_version(self):
        old = self.authority.audit()
        receipt = self.finish("abort_before_store", old["data_sha256"])
        self.assertFalse(receipt["published"])
        self.assertEqual(old["segments"], self.authority.audit()["segments"])
        self.assertEqual(self.authority.audit()["active_leases"], 0)

    def test_native_readback_must_match_before_commit(self):
        self.authority.backing.view[3 * ALIGN + 512] = 0x5A
        with self.assertRaisesRegex(Rejected, "native_owner_readback_failed"):
            self.finish("store_complete", sha(bytes(4 * ALIGN)))
        self.assertEqual(self.authority.audit()["segments"][2]["content_version"], 1)
        new = self.authority.audit()["data_sha256"]
        receipt = self.finish("store_complete", new)
        self.assertEqual(receipt["content_version"], 2)
        self.assertEqual(receipt["completion_kind"], "ub_completion")
        self.assertEqual(self.authority.audit()["segments"][0]["content_version"], 1)

    def test_expired_native_session_preserves_affected_range(self):
        self.authority.sessions[self.device["client_session"]].deadline = 0
        proof = self.operation("control", "audit")
        self.assertEqual(proof["unknown_leases"], 2)
        self.assertEqual(proof["segments"][2]["state"], "Unknown")
        with self.assertRaisesRegex(Rejected, "live_or_unknown_lease"):
            self.operation("control", "stop")
        self.operation("control", "stop_and_preserve_native_unknown")
        self.assertTrue(self.authority.preserve_backing)

    def test_queue_keepalive_renews_only_a_live_native_grant(self):
        self.authority.config["max_seconds"] = 1050
        self.authority.deadline = 110
        session = self.authority.sessions[self.device["client_session"]]
        session.deadline = 108
        with patch("pool.time.monotonic", return_value=100):
            self.operation("control", "keepalive", self.device)
        self.assertEqual(self.authority.deadline, 1150)
        self.assertEqual(session.deadline, 100 + NATIVE_SESSION_MS / 1000)
        with patch("pool.time.monotonic", return_value=session.deadline + 1):
            with self.assertRaisesRegex(Rejected, "stale_or_expired_binding"):
                self.operation("control", "keepalive", self.device)


class HostAuthorityTests(unittest.TestCase):
    def setUp(self):
        self.authority = Authority({"node": "A", "host": "fixture", "pool_id": "P", "pool_epoch": "E",
                                    "address": "fixture"}, TestBacking())
        self.binding = self.operation("open")["result"]
        self.lease = self.operation("acquire", offset=0, nbytes=ALIGN, mode="w")["result"]

    def operation(self, op, **params):
        return self.authority.dispatch({"op": op, "binding": getattr(self, "binding", None), **params},
                                       "writer", "fixture")

    def test_tcp_payload_operation_cannot_write_and_commit_requires_owner_digest(self):
        old = self.authority.audit()["data_sha256"]
        response = self.operation("write", lease=self.lease, payload="legacy")
        self.assertEqual(response["error"], "unknown_operation")
        self.assertEqual(self.authority.audit()["data_sha256"], old)
        self.assertTrue(self.operation("host_begin", lease=self.lease, nbytes=ALIGN, write=True)["ok"])
        self.assertEqual(self.operation("release", lease=self.lease)["error"], "confirmed_completion_required")
        data = b"a" * ALIGN
        self.authority.backing.view[ALIGN:2 * ALIGN] = data
        response = self.operation("host_finish", lease=self.lease, sha256=sha(b"incorrect"))
        self.assertEqual(response["error"], "host_owner_readback_failed")
        self.assertEqual(self.authority.audit()["segments"][0]["state"], "Uncommitted")
        response = self.operation("host_finish", lease=self.lease, sha256=sha(data))
        self.assertEqual(response["result"]["content_version"], 1)
        self.assertEqual(self.authority.audit()["segments"][0]["state"], "Committed")

    def test_lost_host_completion_blocks_range_reuse(self):
        self.assertTrue(self.operation("host_begin", lease=self.lease, nbytes=ALIGN, write=True)["ok"])
        self.assertTrue(self.operation("close")["ok"])
        proof = self.authority.audit()
        self.assertEqual(proof["unknown_leases"], 1)
        self.assertEqual(proof["segments"][0]["state"], "Unknown")
        self.binding = self.operation("open")["result"]
        response = self.operation("acquire", offset=0, nbytes=ALIGN, mode="w")
        self.assertEqual(response["error"], "overlapping_range_lease_conflict")


if __name__ == "__main__":
    unittest.main()
