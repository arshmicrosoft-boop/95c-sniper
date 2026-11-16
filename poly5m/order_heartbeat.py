"""Fail-closed liveness guard for Polymarket's API-key order heartbeat."""

from __future__ import annotations

import time
from collections.abc import Callable

from polymarket.errors import OrderHeartbeatMismatchError


class OrderHeartbeatGuard:
    """Send serialized heartbeats and permanently fail closed after a gap.

    The heartbeat must be driven by the order-management loop itself. A
    separate thread could keep the server-side watchdog alive while that loop
    is stalled and unable to manage or cancel orders.
    """

    def __init__(
        self,
        interval_sec: float = 4.0,
        max_gap_sec: float = 7.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if interval_sec <= 0 or max_gap_sec <= interval_sec:
            raise ValueError("heartbeat max gap must exceed a positive interval")
        self.interval_sec = float(interval_sec)
        self.max_gap_sec = float(max_gap_sec)
        self._clock = clock
        self.heartbeat_id = ""
        self.last_accepted_at: float | None = None
        self.failure_reason: str | None = None

    @property
    def healthy(self) -> bool:
        return self.failure_reason is None

    def _fail(self, reason: str) -> bool:
        self.failure_reason = reason
        return False

    def tick(self, client) -> bool:
        """Send when due; return False permanently after any safety failure."""
        if self.failure_reason:
            return False

        now = self._clock()
        if self.last_accepted_at is not None:
            age = now - self.last_accepted_at
            if age > self.max_gap_sec:
                return self._fail("main loop missed the heartbeat safety deadline")
            if age < self.interval_sec:
                return True

        sent_at = now
        try:
            try:
                response = client.send_order_heartbeat(heartbeat_id=self.heartbeat_id)
            except OrderHeartbeatMismatchError as exc:
                # A process restart or a lost prior response can leave our ID
                # stale. The SDK exposes the server's expected ID explicitly.
                response = client.send_order_heartbeat(heartbeat_id=exc.heartbeat_id)
        except Exception as exc:
            return self._fail(f"heartbeat request failed ({type(exc).__name__})")

        accepted_at = self._clock()
        if accepted_at - sent_at > self.max_gap_sec:
            return self._fail("heartbeat request exceeded the safety deadline")
        if (self.last_accepted_at is not None
                and accepted_at - self.last_accepted_at > self.max_gap_sec):
            return self._fail("heartbeat acknowledgement arrived after the safety deadline")

        next_id = getattr(response, "heartbeat_id", None)
        if not isinstance(next_id, str) or not next_id:
            return self._fail("heartbeat response did not include a valid ID")
        self.heartbeat_id = next_id
        self.last_accepted_at = accepted_at
        return True
