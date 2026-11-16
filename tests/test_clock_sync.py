import unittest
from unittest.mock import patch

from poly5m.clock_sync import ServerClockSync


class _Response:
    status_code = 200
    text = "1700000000"

    def raise_for_status(self):
        pass

    def json(self):
        return 1_700_000_000


class _Session:
    def get(self, url, timeout):
        self.url = url
        self.timeout = timeout
        return _Response()

    def close(self):
        pass


class ServerClockSyncTests(unittest.TestCase):
    def test_sync_calculates_offset_and_quantization_uncertainty(self):
        sync = ServerClockSync(session=_Session(), sample_count=1)
        with patch("poly5m.clock_sync.time.time_ns", side_effect=[
            1_700_000_005_000_000_000, 1_700_000_005_200_000_000
        ]):
            snapshot = sync.sync()
        self.assertEqual(snapshot.offset_ms, -4601)
        self.assertEqual(snapshot.rtt_ms, 200)
        self.assertEqual(snapshot.uncertainty_ms, 605)
        self.assertEqual(sync.to_local_ms(1_700_000_000_000,
                                          snapshot.sampled_at_ms),
                         1_700_000_004_601)

    def test_stale_calibration_is_not_used(self):
        sync = ServerClockSync(session=_Session(), max_age_sec=1, sample_count=1)
        with patch("poly5m.clock_sync.time.time_ns", side_effect=[
            1_700_000_000_000_000_000, 1_700_000_000_001_000_000
        ]):
            snapshot = sync.sync()
        self.assertIsNone(sync.snapshot(snapshot.sampled_at_ms + 1001))
        self.assertIsNone(sync.to_local_ms(1_700_000_000_000,
                                           snapshot.sampled_at_ms + 1001))

    def test_repeated_samples_intersect_clock_offset_bounds(self):
        class TwoSamples(_Session):
            def __init__(self):
                self.values = iter([1_700_000_000, 1_700_000_000])

            def get(self, url, timeout):
                response = _Response()
                response.json = lambda: next(self.values)
                return response

        sync = ServerClockSync(session=TwoSamples(), sample_count=2)
        with patch("poly5m.clock_sync.time.time_ns", side_effect=[
            1_700_000_000_500_000_000, 1_700_000_000_520_000_000,
            1_700_000_000_700_000_000, 1_700_000_000_720_000_000,
        ]):
            snapshot = sync.sync()
        self.assertEqual(snapshot.offset_ms, -111)
        self.assertEqual(snapshot.uncertainty_ms, 415)


if __name__ == "__main__":
    unittest.main()
