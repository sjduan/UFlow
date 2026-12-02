import copy
from contextlib import redirect_stdout
import io
import json
import unittest

from cases import HOST, DEVICE, PLAN, digest, image
from contract import Catalog, check_grants
from pool import ALIGN, Rejected, Session
from run_step import run_step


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

    def test_verified_completion_is_reported_and_published(self):
        move = HOST[0]
        path = {**HOST_PATH, "engine": "liburma", "completion": "urma_jfc"}
        peer = self.b.admit(move, ACTOR, path)
        proofs = {name: {"owner": OWNERS[name]["fingerprint"], "sha256": digest(image(name, (move,)))}
                  for name in ("Addr", "Bddr")}

        class Wire:
            def checkpoint(self, label, data):
                return {"grants": peer, "authorized": True, "receipt": None,
                        "visible": {"Bddr": proofs["Bddr"]}}[label.rsplit("-", 1)[1]]

        events = io.StringIO()
        with redirect_stdout(events):
            result = run_step(Wire(), "A", self.a, move, {"A": ACTOR}, OWNERS, path,
                              lambda: {"api": "urma_write"}, lambda name, _: proofs[name])
        self.assertEqual(result["completion"]["event"]["status"], "complete")
        self.assertEqual([json.loads(mark)["event"] for mark in events.getvalue().splitlines()],
                         ["authorized", "native_complete", "published"])

    def test_native_failure_reaches_peer_before_quarantine(self):
        move = HOST[0]
        path = {**HOST_PATH, "engine": "liburma", "completion": "urma_jfc"}
        catalogs = {"A": self.a, "B": self.b}
        grants = {node: catalog.admit(move, ACTOR, path) for node, catalog in catalogs.items()}
        for catalog in catalogs.values():
            catalog.abort(move)
        fault = {}

        class Wire:
            def __init__(self, node):
                self.node = node
                self.peer_grants = grants["B" if node == "A" else "A"]

            def checkpoint(self, label, data):
                step = label.rsplit("-", 1)[1]
                if step == "receipt" and self.node == "A":
                    fault.update(data)
                    return None
                return {"grants": self.peer_grants, "authorized": True, "receipt": fault}[step]

        def fail():
            raise RuntimeError("device completion unknown")

        for node in catalogs:
            with redirect_stdout(io.StringIO()), self.assertRaisesRegex(RuntimeError, "device completion unknown"):
                run_step(Wire(node), node, catalogs[node], move, {"A": ACTOR},
                         OWNERS, path, fail, self.fail)
            self.assertTrue(catalogs[node].unknown)
            self.assertFalse(catalogs[node].completed)

    def test_all_hops_keep_one_object_version(self):
        owners = {**OWNERS, "Bhbm": {"fingerprint": "original-B-HBM", "generation": 1, "device_index": 1}}
        catalogs = {node: Catalog(node, "fixture", {k: v for k, v in owners.items() if k[0] == node})
                    for node in "AB"}
        buffers = {key: bytearray(image(key, ())) for key in owners}
        for index, move in enumerate(PLAN):
            path = HOST_PATH if move in HOST else DEVICE_PATH
            actor = {**ACTOR, "node": f"a5dt-{1 if move.executor == 'A' else 2}"}
            grants = [g for catalog in catalogs.values() for g in catalog.admit(move, actor, path)]
            check_grants(move, grants, actor, owners, path)
            src, dst = move.source, move.target
            payload = buffers[src.resource][ALIGN + src.offset:ALIGN + src.end]
            self.assertEqual(payload, src.payload)
            buffers[dst.resource][ALIGN + dst.offset:ALIGN + dst.end] = payload
            after = PLAN[:index + 1]
            for name in buffers:
                self.assertEqual(buffers[name], image(name, after))
            proof = {key: digest(buffers[key]) for key in (src.resource, dst.resource)}
            for catalog in catalogs.values():
                catalog.publish(move, {"bytes_done": dst.size}, proof)
                self.assertTrue(all(place["version"] == 1 for place in catalog.snapshot()))


if __name__ == "__main__":
    unittest.main()
