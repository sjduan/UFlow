"""Regression checks for retiring a paired attempt that never got a card."""
from pathlib import Path
from subprocess import CompletedProcess, TimeoutExpired
from tempfile import TemporaryDirectory
from unittest import TestCase, main
from unittest.mock import Mock, patch

from device_run import Pair, TERMINAL


def response(body=b"", code=0):
    return CompletedProcess([], code, body, b"")


class DeviceQueueTests(TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.pair = Pair("native-fixture", "device-fixture", Path(directory.name), "mapped-host", {}, "aiv")
        self.pair.tickets["B"] = "task_20261130_121050_123"
        self.pair.submitted["B"] = 1
        self.pair.prepared_cases.update(("A", "B"))

    def test_cancelled_pending_ticket_cleans_both_prepared_cases(self):
        def call(node, label, argv, **kwargs):
            if label == "status":
                return response(b"not_found\n", 1)
            if label == "card-proof":
                return response(b'{"remaining_card_locks": []}')
            if label == "allocation":
                return response(code=1)
            return response()

        self.pair.statuses["B"] = "pending"
        self.pair.call = Mock(side_effect=call)
        self.pair.retire()

        self.assertEqual(self.pair.closed["A"]["state"], "not_submitted")
        self.assertEqual(self.pair.closed["B"]["state"], "expired_unallocated")
        self.assertTrue(self.pair.closed["B"]["card_locks_returned"])
        self.assertFalse(self.pair.allocations)
        for node in ("A", "B"):
            self.assertTrue(self.pair.closed[node]["session_input_removed"])
        cleanup = {args[0]: args[2] for args, _ in self.pair.call.call_args_list if args[1] == "round-cleanup"}
        self.assertNotIn("--ticket", cleanup["A"])
        self.assertEqual(cleanup["B"][-2:], ["--ticket", self.pair.tickets["B"]])

    def test_missing_ticket_after_running_is_not_terminal(self):
        self.pair.call = Mock(side_effect=[response(b"running\n"), response(b"not_found\n", 1)])
        self.assertEqual(self.pair.status("B"), "running")
        self.assertNotIn(self.pair.status("B"), TERMINAL)
        self.assertEqual(self.pair.call.call_count, 2)

    def test_allocation_marker_blocks_unallocated_classification(self):
        self.pair.call = Mock(side_effect=[response(b"not_found\n", 1), response(code=1)])
        self.assertNotIn(self.pair.status("B"), TERMINAL)

    def test_submitting_a_task_uses_unlimited_queue_time(self):
        self.pair.call = Mock(side_effect=[response(b"task_20261130_121050_123\n"), response()])
        self.pair.submit("B")
        argv = self.pair.call.call_args_list[0].args[2]
        self.assertEqual(argv[argv.index("--timeout") + 1], "0")

    def test_pending_queue_keeps_owners_alive_and_retries_status_timeout(self):
        self.pair.allocation = Mock(side_effect=[TimeoutExpired("ssh", 40), False, True])
        self.pair.status = Mock(return_value="pending")
        keepalive = Mock()
        with patch("device_run.time.monotonic", side_effect=[0, 135, 135, 170]):
            self.assertTrue(self.pair.wait_allocation_B(keepalive))
        keepalive.assert_called_once_with()
        self.pair.allocation.assert_called_with("B", wait_seconds=25)


if __name__ == "__main__":
    main()
