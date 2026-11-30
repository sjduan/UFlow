"""Submission and retirement regressions for the Demo 2 owner contract."""
from dataclasses import replace
from pathlib import Path
import tempfile
import unittest

from case_data import BATCHES, SIZE, TOTAL, envelope, prepare, read_images, verify_image
from uflow_session import DirectSession, RankRegion, Segment

P = RankRegion("P", "p-host", 0, 4321, 0x100000, SIZE, "p-native-lease", "p-original-context")
D = RankRegion("D", "d-host", 1, 1234, 0x100000, SIZE, "d-native-lease", "d-original-context")


def setup():
    session = DirectSession("test-case")
    session.register(P)
    session.register(D)
    grant = session.grant(envelope("src"), envelope("dst"))
    session.connected(grant)
    return session, grant


class OwnerContract(unittest.TestCase):
    def test_positive_two_batches_with_one_link_and_original_regions(self):
        session, grant = setup()
        self.assertEqual(session.regions["P"].identity, P.identity)
        self.assertEqual(session.regions["D"].identity, D.identity)
        self.assertEqual(grant.target.allowed_offset_bytes, 64)
        self.assertEqual(grant.target.source_binding_id, session.bindings["D"].binding_id)
        self.assertEqual(grant.target.accessor_node_id, P.host)
        self.assertEqual(grant.target.access_mode, "write")
        self.assertEqual(grant.source.access_mode, "read")
        for batch_id, segments in enumerate(BATCHES, 1):
            session.begin(grant, batch_id, segments)
            with self.assertRaises(ValueError):
                session.visible(batch_id, verified=True)
            event = session.native_completion(batch_id, confirmed=True)
            self.assertEqual(session.published, batch_id - 1)
            self.assertEqual(event.status, "complete")
            session.visible(batch_id, verified=True)
        self.assertEqual((session.connects, session.published), (1, 2))
        self.assertEqual(sum(event.bytes_done for event in session.events), TOTAL)

    def test_invalid_regions_cannot_create_a_grant(self):
        session = DirectSession("test")
        for bad in (replace(P, size=0), replace(P, device=True), replace(P, lease=""),
                    replace(P, va=(1 << 64) - SIZE + 1)):
            with self.subTest(region=bad), self.assertRaises(ValueError):
                session.register(bad)
        session.register(P)
        for bad in (P, replace(D, host=P.host)):
            with self.subTest(region=bad), self.assertRaises(ValueError):
                session.register(bad)
        with self.assertRaises(ValueError):
            session.grant((0, SIZE), (0, SIZE))

    def test_invalid_ranges_cannot_reach_submit(self):
        session, grant = setup()
        invalid = ((Segment(127, 64, 1),), (Segment(128, 63, 1),),
                   (Segment(128, 11831, 2),), (Segment(11903, 64, 2),),
                   (Segment(128, 64, 0),), (Segment(128, 64, True),),
                   (Segment(128, (1 << 64) - 1, 10),),
                   (Segment(128, 64, 64), Segment(512, 127, 64)), ())
        for segments in invalid:
            with self.subTest(segments=segments), self.assertRaises(ValueError):
                session.begin(grant, 1, segments)
        self.assertEqual((session.state, session.events, session.published), ("ready", [], 0))

    def test_wrong_session_stale_generation_and_mutated_binding_rejected(self):
        session, grant = setup()
        for impostor in (replace(grant, generation=2), replace(grant, session="previous-case"),
                         replace(grant, target=replace(grant.target, source_binding_generation=2)),
                         replace(grant, target=replace(grant.target, allowed_bytes=SIZE))):
            with self.subTest(impostor=impostor), self.assertRaises(ValueError):
                session.begin(impostor, 1, BATCHES[0])
        with self.assertRaises(ValueError):
            session.connected(grant)
        with self.assertRaises(ValueError):
            session.begin(grant, 2, BATCHES[1])
        self.assertEqual(session.connects, 1)
        self.assertIsNone(session.active)

    def test_unknown_keeps_allocations_leased_and_blocks_publish_reuse_and_retirement(self):
        session, grant = setup()
        session.begin(grant, 1, BATCHES[0])
        with self.assertRaises(ValueError):
            session.begin_retire()
        with self.assertRaises(ValueError):
            session.native_completion(2, confirmed=True)
        event = session.native_completion(1, confirmed=False)
        self.assertEqual((event.status, event.bytes_done), ("unknown", 0))
        for action in (lambda: session.visible(1, verified=True), session.begin_retire,
                       lambda: session.begin(grant, 1, BATCHES[0]), lambda: session.owner_closed("P")):
            with self.assertRaises(ValueError):
                action()
        self.assertEqual(session.handles.keys(), {"P", "D"})
        self.assertEqual((session.state, session.published), ("unknown", 0))

    def test_native_complete_with_bad_readback_is_not_published_and_can_drain(self):
        session, grant = setup()
        session.begin(grant, 1, BATCHES[0])
        session.native_completion(1, confirmed=True)
        session.visible(1, verified=False)
        self.assertEqual((session.state, session.published), ("invalid", 0))
        session.begin_retire()
        session.owner_closed("P")
        self.assertEqual(session.handles.keys(), {"D"})
        with self.assertRaises(ValueError):
            session.begin(grant, 1, BATCHES[0])
        session.owner_closed("D")
        self.assertEqual((session.state, session.generation, session.handles), ("retired", 2, {}))
        with self.assertRaises(ValueError):
            session.check_segments(grant, BATCHES[0])


class DestinationOracle(unittest.TestCase):
    def test_each_full_image_rejects_changed_guard_or_early_second_batch(self):
        with tempfile.TemporaryDirectory() as temp:
            prepare(Path(temp))
            versions = read_images(temp)
            self.assertEqual(verify_image(versions["destination-1.bin"], versions["destination-1.bin"], 1)
                             ["guard_bytes"], SIZE - 4288)
            self.assertEqual(verify_image(versions["destination-2.bin"], versions["destination-2.bin"], 2)
                             ["written_bytes"], TOTAL)
            for filename in ("destination-1.bin", "destination-2.bin"):
                bad = bytearray(versions[filename])
                bad[-1] ^= 1
                with self.assertRaises(ValueError):
                    verify_image(bad, versions[filename], 1)
            with self.assertRaises(ValueError):
                verify_image(versions["destination-2.bin"], versions["destination-1.bin"], 1)


if __name__ == "__main__":
    unittest.main()
