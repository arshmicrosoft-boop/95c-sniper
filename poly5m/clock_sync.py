"""Calibrate Polymarket CLOB event timestamps against the local wall clock.

The public CLOB /time endpoint reports integer epoch seconds. The snapshot
therefore includes both request transit time and up to one second of timestamp
quantization in its uncertainty. Callers should use the lower bound
(``corrected_ms - uncertainty_ms``) when deciding whether an event occurred
after an order became live.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass

import requests

CLOB_TIME_URL = "https://clob.polymarket.com/time"


@dataclass(frozen=True)
class ClockSnapshot:
    offset_ms: int
    uncertainty_ms: int
    sampled_at_ms: int
    rtt_ms: int


class ServerClockSync:
    def __init__(self, session=None, max_age_sec: float = 90.0,
                 sample_count: int = 5):
        self.session = session or requests.Session()
        self.max_age_sec = float(max_age_sec)
        self.sample_count = max(1, int(sample_count))
        self._lock = threading.Lock()
        self._snapshot: ClockSnapshot | None = None

    @staticmethod
    def _parse_server_ms(payload) -> int:
        if isinstance(payload, dict):
            for key in ("time", "timestamp", "server_time"):
                if key in payload:
                    payload = payload[key]
                    break
        value = int(float(payload))
        return value * 1000 if abs(value) < 100_000_000_000 else value

    def sync(self) -> ClockSnapshot:
        intervals = []
        samples = []
        for _ in range(self.sample_count):
            before = time.time_ns() // 1_000_000
            response = self.session.get(CLOB_TIME_URL, timeout=5)
            response.raise_for_status()
            try:
                payload = response.json()
            except ValueError:
                payload = response.text.strip()
            after = time.time_ns() // 1_000_000
            server_ms = self._parse_server_ms(payload)
            rtt_ms = max(0, int(after - before))
            midpoint_ms = (before + after) // 2
            samples.append((server_ms - midpoint_ms, rtt_ms, int(after)))
            # The integer /time value is the server's floored second. The
            # request's server-side timestamp was produced somewhere between
            # local send and receive, giving a valid offset interval.
            intervals.append((server_ms - after, server_ms + 999 - before))

        lower = max(interval[0] for interval in intervals)
        upper = min(interval[1] for interval in intervals)
        if lower <= upper:
            offset_ms = int((lower + upper) // 2)
            uncertainty_ms = int((upper - lower + 1) // 2 + 5)
            best_rtt = min(sample[1] for sample in samples)
            sampled_at_ms = samples[-1][2]
        else:
            # Inconsistent intervals can occur if a load balancer routes
            # /time to hosts with different clocks. Keep the broadest safe
            # single-sample bound and let callers fail closed on its age.
            offset_ms, best_rtt, sampled_at_ms = min(samples, key=lambda row: row[1])
            uncertainty_ms = int(best_rtt / 2 + 1000)
        snapshot = ClockSnapshot(offset_ms, uncertainty_ms, sampled_at_ms, best_rtt)
        with self._lock:
            self._snapshot = snapshot
        return snapshot

    def snapshot(self, now_ms: int | None = None) -> ClockSnapshot | None:
        now = int(time.time() * 1000) if now_ms is None else int(now_ms)
        with self._lock:
            current = self._snapshot
        if current is None or now - current.sampled_at_ms > self.max_age_sec * 1000:
            return None
        return current

    def to_local_ms(self, server_event_ms: int, now_ms: int | None = None) -> int | None:
        current = self.snapshot(now_ms)
        if current is None:
            return None
        return int(server_event_ms - current.offset_ms)

    def close(self) -> None:
        self.session.close()
