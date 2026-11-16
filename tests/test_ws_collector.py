import json
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from poly5m.ws_collector import (
    BookState,
    TradeDeduper,
    WindowCounters,
    _qualification_counts,
    _handle_message,
    _to_ms,
    event_time_ms,
)


class _Sink:
    def __init__(self):
        self.rows = []

    def offer(self, row):
        self.rows.append(row)


class _Clock:
    def __init__(self, offset_ms, uncertainty_ms=1000):
        self.value = SimpleNamespace(offset_ms=offset_ms,
                                     uncertainty_ms=uncertainty_ms)

    def snapshot(self, now_ms=None):
        return self.value

    def to_local_ms(self, source_ms, now_ms=None):
        return source_ms - self.value.offset_ms


class CollectorTimestampTests(unittest.TestCase):
    def test_qualification_counts_distinct_windows_not_markets(self):
        markets = {
            f"asset-{index}": {
                "meta": {"start_ms": 1_700_000_000_000},
                "quality": {"qualified": True},
            }
            for index in range(5)
        }
        self.assertEqual(_qualification_counts(markets), (5, 1))

    def test_only_reconnects_during_the_entry_window_disqualify_signal_data(self):
        counters = WindowCounters()
        window_start = 1_700_000_000
        counters.note_reconnect(window_start + 20, window_start)
        self.assertEqual(counters.in_market_reconnects, 1)
        self.assertEqual(counters.entry_window_reconnects, 0)
        counters.note_reconnect(window_start + 245, window_start)
        self.assertEqual(counters.in_market_reconnects, 2)
        self.assertEqual(counters.entry_window_reconnects, 1)

    def test_event_time_is_local_arrival_and_source_timestamp_is_separate(self):
        local_ms = 1_700_000_000_000
        source_ms = local_ms - 20_000
        self.assertEqual(event_time_ms({"timestamp": str(source_ms)}, local_ms),
                         (local_ms, -20_000))
        self.assertEqual(_to_ms(local_ms // 1000), local_ms)
        self.assertEqual(_to_ms(str(local_ms)), local_ms)

    def test_trade_source_clock_is_normalized_to_local_clock(self):
        local_ms = 1_700_000_000_000
        exchange_ms = local_ms - 20_000
        sink = _Sink()
        with patch("poly5m.ws_collector.now_ms", return_value=local_ms):
            _handle_message(
                json.dumps({
                    "event_type": "last_trade_price",
                    "asset_id": "token",
                    "price": "0.95",
                    "size": "2",
                    "side": "SELL",
                    "timestamp": str(exchange_ms),
                }),
                {"token": "btc-updown-5m-test"}, sink, BookState(),
                WindowCounters(), TradeDeduper(), set(), _Clock(-20_000),
            )
        self.assertEqual(len(sink.rows), 1)
        row = sink.rows[0]
        self.assertEqual(row["received_ms"], local_ms)
        self.assertEqual(row["local_ms"], local_ms)
        self.assertEqual(row["exchange_ms"], local_ms)
        self.assertEqual(row["source_exchange_ms"], exchange_ms)
        self.assertEqual(row["clock_offset_ms"], -20_000)
        self.assertTrue(row["clock_synced"])

    def test_uncalibrated_trade_clock_fails_closed(self):
        local_ms = 1_700_000_000_000
        sink = _Sink()
        with patch("poly5m.ws_collector.now_ms", return_value=local_ms):
            _handle_message(json.dumps({
                "event_type": "last_trade_price", "asset_id": "token",
                "price": "0.95", "size": "2", "side": "SELL",
                "timestamp": str(local_ms - 20_000),
            }), {"token": "btc-updown-5m-test"}, sink, BookState(),
                WindowCounters(), TradeDeduper(), set())
        self.assertIsNone(sink.rows[0]["exchange_ms"])
        self.assertFalse(sink.rows[0]["clock_synced"])

    def test_clock_uncertainty_is_included_in_freshness_bound(self):
        local_ms = 1_700_000_000_000
        counters = WindowCounters()
        with patch("poly5m.ws_collector.now_ms", return_value=local_ms):
            _handle_message(json.dumps({
                "event_type": "last_trade_price", "asset_id": "token",
                "price": "0.95", "size": "2", "side": "SELL",
                "timestamp": str(local_ms - 100),
            }), {"token": "btc-updown-5m-test"}, _Sink(), BookState(),
                counters, TradeDeduper(), set(), _Clock(-100, uncertainty_ms=1000))
        self.assertEqual(counters.fresh_trades, 1)
        self.assertEqual(counters.stale_trades, 0)

    def test_missing_exchange_timestamp_is_retained_as_missing(self):
        local_ms = 1_700_000_000_000
        sink = _Sink()
        with patch("poly5m.ws_collector.now_ms", return_value=local_ms):
            _handle_message(
                json.dumps({
                    "event_type": "last_trade_price",
                    "asset_id": "token",
                    "price": "0.95",
                    "size": "2",
                    "side": "SELL",
                }),
                {"token": "btc-updown-5m-test"}, sink, BookState(),
                WindowCounters(), TradeDeduper(), set(),
            )
        self.assertIsNone(sink.rows[0]["exchange_ms"])

    def test_unfiltered_price_changes_update_complete_book_state(self):
        books = BookState()
        counters = WindowCounters()
        _handle_message(
            json.dumps({
                "event_type": "price_change",
                "price_changes": [{
                    "asset_id": "token", "side": "BUY", "price": "0.50", "size": "4",
                }],
            }),
            {"token": "btc-updown-5m-test"}, _Sink(), books,
            counters, TradeDeduper(), set(),
        )
        self.assertEqual(books._bids["token"][0.5], 4.0)
        self.assertEqual(counters.changes, 1)

    def test_nested_sdk_event_schema_is_unwrapped(self):
        local_ms = 1_700_000_000_000
        exchange_ms = local_ms - 100
        sink = _Sink()
        counters = WindowCounters()
        with patch("poly5m.ws_collector.now_ms", return_value=local_ms):
            _handle_message(
                json.dumps({
                    "topic": "market",
                    "type": "last_trade_price",
                    "payload": {
                        "assetId": "token",
                        "price": "0.95",
                        "size": "2",
                        "side": "SELL",
                        "timestamp": str(exchange_ms),
                        "transactionHash": "0xabc",
                    },
                }),
                {"token": "btc-updown-5m-test"}, sink, BookState(),
                counters, TradeDeduper(), set(), _Clock(-100, uncertainty_ms=0),
            )
        self.assertEqual(counters.trades, 1)
        self.assertEqual(counters.fresh_trades, 1)
        self.assertEqual(sink.rows[0]["exchange_ms"], local_ms)


if __name__ == "__main__":
    unittest.main()
