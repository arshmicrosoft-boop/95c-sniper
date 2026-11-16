import unittest
from types import SimpleNamespace

from polymarket.errors import OrderHeartbeatMismatchError

from poly5m.order_heartbeat import OrderHeartbeatGuard


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


class OrderHeartbeatTests(unittest.TestCase):
    def test_sends_serialized_heartbeat_only_when_due(self):
        clock = FakeClock()
        calls = []

        class Client:
            def send_order_heartbeat(self, *, heartbeat_id):
                calls.append(heartbeat_id)
                return SimpleNamespace(heartbeat_id=f"id-{len(calls)}")

        guard = OrderHeartbeatGuard(clock=clock)
        client = Client()
        self.assertTrue(guard.tick(client))
        clock.now = 3.9
        self.assertTrue(guard.tick(client))
        clock.now = 4.0
        self.assertTrue(guard.tick(client))
        self.assertEqual(calls, ["", "id-1"])
        self.assertEqual(guard.heartbeat_id, "id-2")

    def test_recovers_once_from_stale_heartbeat_id(self):
        clock = FakeClock()
        calls = []

        class Client:
            def send_order_heartbeat(self, *, heartbeat_id):
                calls.append(heartbeat_id)
                if len(calls) == 1:
                    raise OrderHeartbeatMismatchError("server-expected")
                return SimpleNamespace(heartbeat_id="next")

        guard = OrderHeartbeatGuard(clock=clock)
        self.assertTrue(guard.tick(Client()))
        self.assertEqual(calls, ["", "server-expected"])
        self.assertEqual(guard.heartbeat_id, "next")

    def test_deadline_miss_latches_failure_without_sending_again(self):
        clock = FakeClock()
        calls = []

        class Client:
            def send_order_heartbeat(self, *, heartbeat_id):
                calls.append(heartbeat_id)
                return SimpleNamespace(heartbeat_id="id")

        client = Client()
        guard = OrderHeartbeatGuard(clock=clock)
        self.assertTrue(guard.tick(client))
        clock.now = 7.01
        self.assertFalse(guard.tick(client))
        self.assertFalse(guard.tick(client))
        self.assertEqual(calls, [""])
        self.assertIn("deadline", guard.failure_reason)

    def test_transport_error_latches_failure(self):
        class Client:
            def send_order_heartbeat(self, *, heartbeat_id):
                raise TimeoutError("network timeout")

        guard = OrderHeartbeatGuard(clock=FakeClock())
        self.assertFalse(guard.tick(Client()))
        self.assertFalse(guard.healthy)
        self.assertIn("TimeoutError", guard.failure_reason)

    def test_slow_heartbeat_acknowledgement_fails_closed(self):
        clock = FakeClock()

        class Client:
            def send_order_heartbeat(self, *, heartbeat_id):
                clock.now += 7.1
                return SimpleNamespace(heartbeat_id="id")

        guard = OrderHeartbeatGuard(clock=clock)
        self.assertFalse(guard.tick(Client()))
        self.assertIn("deadline", guard.failure_reason)

    def test_rejects_invalid_timing_configuration(self):
        with self.assertRaises(ValueError):
            OrderHeartbeatGuard(interval_sec=7, max_gap_sec=7)


if __name__ == "__main__":
    unittest.main()
