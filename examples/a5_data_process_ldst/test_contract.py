import copy
import unittest

from cases import HOST, DEVICE, digest, image
from contract import Catalog, check_grants
from pool import ALIGN, Rejected, Session


HOST_PATH = {"transport": "host_ub_ctp", "operands": {"r": "cpu_va", "w": "urma_mr"}}
DEVICE_PATH = {"transport": "device_ub_ctp", "operands": {"r": "device_va", "w": "hcomm_mr"}}
ACTOR = {"node": "a5dt-1", "session": "fixture", "generation": 1, "pid": 113}
OWNERS = {"Addr": {"fingerprint": "original-A-DDR", "generation": 1},
          "Bddr": {"fingerprint": "original-B-DDR", "generation": 1},
          "Ahbm": {"fingerprint": "original-A-HBM", "generation": 1, "device_index": 1}}


class DataContract(unittest.TestCase):
    def setUp(self):
        self.a = Catalog("A", "fixture", {k: v for k, v in OWNERS.items() if k.startswith("A")})
        self.b = Catalog("B", "fixture", {"Bddr": OWNERS["Bddr"]})

    def test_copy_keeps_version_and_visibility_follows_owner_verification(self):
        move = HOST[0]
        before = len(self.a.snapshot())
        ga = self.a.admit(move, ACTOR, HOST_PATH)
        gb = self.b.admit(move, ACTOR, HOST_PATH)
        self.assertEqual(len(self.a.snapshot()), before)
        self.assertEqual(self.b.snapshot(), [])
        check_grants(move, ga + gb, ACTOR, OWNERS, HOST_PATH)
        with self.assertRaises(ValueError):
            self.b.publish(move, {"bytes_done": move.target.size}, {})
        fact = {"Bddr": {"sha256": digest(image("Bddr", HOST[:1]))}}
        self.a.publish(move, {"bytes_done": move.target.size}, fact)
        result, = self.b.publish(move, {"bytes_done": move.target.size}, fact)
        self.assertEqual(result["content_version"], 1)
        self.assertEqual(result["placement"]["nbytes"], move.target.size)
        self.assertEqual(result["placement"]["state"], "Committed")

    def test_original_ddr_round_trip_publishes_only_exact_interval(self):
        move = DEVICE[3]
        ga = self.a.admit(move, ACTOR, DEVICE_PATH)
        gb = self.b.admit(move, ACTOR, DEVICE_PATH)
        check_grants(move, ga + gb, ACTOR, OWNERS, DEVICE_PATH)
        record, = self.b.publish(move, {"bytes_done": 1024}, {"Bddr": "verified"})
        self.assertEqual(record["placement"]["nbytes"], 1024)
        self.assertEqual(record["resource"]["allowed_offset_bytes"], 131584)
        self.assertEqual(self.b._source(DEVICE[4].source)[0].placement_id, record["placement"]["placement_id"])

    def test_mutated_right_and_epoch_rejected_before_submission(self):
        move = HOST[0]
        grants = self.a.admit(move, ACTOR, HOST_PATH) + self.b.admit(move, ACTOR, HOST_PATH)
        for field, value in (("allowed_bytes", ALIGN + 1), ("access_binding_generation", 2),
                             ("access_mode", "read"), ("transport_kind", "wrong_address_kind")):
            wrong = copy.deepcopy(grants)
            wrong[1]["access"][field] = value
            with self.assertRaises(ValueError):
                check_grants(move, wrong, ACTOR, OWNERS, HOST_PATH)
        self.a.abort(move)
        with self.assertRaises(ValueError):
            self.a.admit(move, {**ACTOR, "generation": 2}, HOST_PATH)

    def test_unknown_write_cannot_publish_or_retry(self):
        move = HOST[0]
        self.b.admit(move, ACTOR, HOST_PATH)
        self.b.quarantine(move)
        self.assertEqual(self.b.snapshot(), [])
        with self.assertRaises(ValueError):
            self.b.admit(move, ACTOR, HOST_PATH)
        with self.assertRaises(ValueError):
            self.b.publish(move, {"bytes_done": move.target.size}, {"Bddr": "verified"})

    def test_owner_arbiter_rejects_overlap_and_allows_disjoint_leases(self):
        move = HOST[0]
        self.b.admit(move, ACTOR, HOST_PATH)
        region = self.b.regions["Bddr"]
        session = Session("other", {"access_mode": "w", "client_session": "other",
                                    "block_id": 2, "generation": 1}, 100)
        with self.assertRaises(Rejected):
            region.acquire(session, 10, 0, ALIGN, "w")
        self.assertEqual(region.acquire(session, 11, ALIGN, ALIGN, "w")["offset"], ALIGN)

    def test_read_only_lease_and_out_of_bounds_rejected(self):
        region = self.a.regions["Addr"]
        session = Session("reader", {"access_mode": "r", "client_session": "reader",
                                     "block_id": 3, "generation": 1}, 100)
        with self.assertRaises(Rejected):
            region.acquire(session, 12, 0, ALIGN, "w")
        with self.assertRaises(Rejected):
            region.acquire(session, 13, 4 * ALIGN, ALIGN, "r")


if __name__ == "__main__":
    unittest.main()
