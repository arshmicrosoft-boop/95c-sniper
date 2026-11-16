import unittest
import copy

from backtest.backtest import run_backtest
from backtest.backtest_rigorous import (
    assess_oos_evidence,
    passes_drawdown_gate,
    passes_lead_gate,
    validate_oos_period,
)


def dataset_with_signal(*, up_bid=0.94, down_bid=0.04, signal_at_ms=None,
                        initial_trade_size=100):
    start = 1_700_000_000_000
    end = start + 300_000
    signal_at_ms = signal_at_ms or start + 239_000
    events = [
        {
            "received_ms": signal_at_ms,
            "local_ms": signal_at_ms,
            "event": {
                "event_type": "book",
                "asset_id": "up-token",
                "bids": [{"price": str(up_bid), "size": "3"}],
                "asks": [{"price": "0.95", "size": "20"}],
            },
        },
        {
            "received_ms": signal_at_ms,
            "local_ms": signal_at_ms,
            "event": {
                "event_type": "book",
                "asset_id": "down-token",
                "bids": [{"price": str(down_bid), "size": "5"}],
                "asks": [{"price": "0.06", "size": "20"}],
            },
        },
        {
            "received_ms": start + 240_500,
            "local_ms": start + 240_500,
            "exchange_ms": start + 240_500,
            "clock_synced": True,
            "clock_uncertainty_ms": 0,
            "event": {
                "event_type": "last_trade_price",
                "asset_id": "up-token",
                "price": "0.93",
            "size": str(initial_trade_size),
                "side": "SELL",
            },
        },
        {
            "received_ms": end + 60_000,
            "local_ms": end + 60_000,
            "event": {
                "event_type": "market_resolved",
                "winning_asset_id": "up-token",
            },
        },
    ]
    return {
        "market-1": {
            "meta": {
                "slug": "market-1",
                "start_ms": start,
                "end_ms": end,
                "asset_ids": {"UP": "up-token", "DOWN": "down-token"},
            },
            "events": events,
            "binance": [],
            "quality": {"qualified": True, "clock_synced": True},
        }
    }


class BacktestStrategyParityTests(unittest.TestCase):
    def test_oos_period_must_be_later_and_disjoint(self):
        train = {"a": {"meta": {"start_ms": 100}}, "b": {"meta": {"start_ms": 200}}}
        later = {"c": {"meta": {"start_ms": 300}}}
        overlap = {"b": {"meta": {"start_ms": 200}}}
        earlier = {"d": {"meta": {"start_ms": 150}}}
        self.assertTrue(validate_oos_period(train, later)[0])
        self.assertFalse(validate_oos_period(train, overlap)[0])
        self.assertFalse(validate_oos_period(train, earlier)[0])

    def test_lead_gate_never_passes_with_no_counter_lead_sample(self):
        metrics = {
            "lead_rate": 1.0,
            "wr": 1.0,
            "counter_lead_n": 0,
            "counter_lead_wr": None,
        }
        self.assertFalse(passes_lead_gate(metrics))
        metrics.update(lead_rate=0.4)
        self.assertTrue(passes_lead_gate(metrics))
        metrics.update(lead_rate=1.0, counter_lead_n=10, counter_lead_wr=0.6)
        self.assertTrue(passes_lead_gate(metrics))

    def test_drawdown_gate_rejects_triggered_worst_case_kill_switch(self):
        metrics = {
            "n": 2,
            "max_dd": 0.0,
            "max_worst_case_dd": 6.2,
            "kill_switch": True,
        }
        self.assertFalse(passes_drawdown_gate(metrics))
        metrics.update(max_worst_case_dd=5.9, kill_switch=False)
        self.assertTrue(passes_drawdown_gate(metrics))
        metrics.update(kill_switch=True)
        self.assertFalse(passes_drawdown_gate(metrics))

    def test_oos_gate_requires_separate_later_sample_and_sufficient_evidence(self):
        self.assertEqual(
            assess_oos_evidence(None, later_and_disjoint=False)[0],
            "INSUFFICIENT",
        )
        tiny = {"n": 1, "sample_windows": 1, "positive_windows": 4}
        self.assertEqual(
            assess_oos_evidence(tiny, later_and_disjoint=True)[0],
            "INSUFFICIENT",
        )
        sufficient = {"n": 48, "sample_windows": 48, "positive_windows": 3}
        self.assertEqual(
            assess_oos_evidence(sufficient, later_and_disjoint=True)[0],
            "PASS",
        )
        sufficient["positive_windows"] = 2
        self.assertEqual(
            assess_oos_evidence(sufficient, later_and_disjoint=True)[0],
            "FAIL",
        )

    def test_default_filters_and_early_price_cap_match_live_strategy(self):
        result = run_backtest("unused", dataset=dataset_with_signal())
        trade = next(row for row in result if "net_pnl" in row)
        self.assertEqual(trade["price"], 0.93)
        self.assertEqual(trade["side"], "UP")
        self.assertTrue(trade["won"])

    def test_backtest_respects_configured_order_notional_and_hard_cap(self):
        data = dataset_with_signal()
        result = run_backtest(
            "unused", dataset=data,
            target_notional_usd=5.0,
            max_order_notional_usd=5.1,
            max_total_exposure=10.0,
        )
        trade = next(row for row in result if "net_pnl" in row)
        self.assertEqual(trade["shares"], 5.38)
        self.assertLessEqual(trade["shares"] * trade["price"], 5.1)

        capped = run_backtest(
            "unused", dataset=data,
            target_notional_usd=5.0,
            max_order_notional_usd=5.0,
        )
        summary = next(row for row in capped if "_markets_with_orders" in row)
        self.assertEqual(summary["_markets_with_orders"], 0)

    def test_low_decided_bid_is_rejected_by_live_floor(self):
        result = run_backtest("unused", dataset=dataset_with_signal(up_bid=0.80))
        summary = next(row for row in result if "_markets_with_orders" in row)
        self.assertEqual(summary["_markets_with_orders"], 0)

    def test_high_opposite_bid_rejects_signal(self):
        result = run_backtest("unused", dataset=dataset_with_signal(down_bid=0.10))
        summary = next(row for row in result if "_markets_with_orders" in row)
        self.assertEqual(summary["_markets_with_orders"], 0)

    def test_no_new_order_inside_soft_entry_cutoff(self):
        start = 1_700_000_000_000
        result = run_backtest(
            "unused",
            dataset=dataset_with_signal(signal_at_ms=start + 288_000),
        )
        summary = next(row for row in result if "_markets_with_orders" in row)
        self.assertEqual(summary["_markets_with_orders"], 0)

    def test_sharp_ask_drop_pauses_new_replay_entry_for_one_poll(self):
        data = dataset_with_signal()
        market = data["market-1"]
        start = market["meta"]["start_ms"]
        market["events"][0]["event"]["asks"] = [
            {"price": "0.97", "size": "20"},
        ]
        changed_book = copy.deepcopy(market["events"][0])
        changed_book["local_ms"] = start + 240_000
        changed_book["received_ms"] = start + 240_000
        changed_book["event"]["asks"] = [{"price": "0.95", "size": "20"}]
        market["events"].append(changed_book)

        result = run_backtest("unused", dataset=data)
        summary = next(row for row in result if "_markets_with_orders" in row)
        self.assertEqual(summary["_markets_with_orders"], 1)
        self.assertEqual(summary["_markets_with_fills"], 0)

    def test_unqualified_market_data_is_excluded_by_default(self):
        data = dataset_with_signal()
        data["market-1"]["quality"] = {"qualified": False}
        result = run_backtest("unused", dataset=data)
        summary = next(row for row in result if "_markets_skipped_unqualified" in row)
        self.assertEqual(summary["_markets_skipped_unqualified"], 1)
        self.assertEqual(summary["_markets_with_orders"], 0)

    def test_stale_exchange_trade_cannot_fill_order(self):
        data = dataset_with_signal()
        trade = data["market-1"]["events"][2]
        trade["exchange_ms"] -= 10_000
        result = run_backtest("unused", dataset=data)
        summary = next(row for row in result if "_markets_with_orders" in row)
        self.assertEqual(summary["_markets_with_fills"], 0)

    def test_trade_at_cancel_completion_cannot_fill_after_cutoff(self):
        data = dataset_with_signal(initial_trade_size=1)
        market = data["market-1"]
        cutoff_completion_ms = market["meta"]["end_ms"] - 10_000 + 150
        market["events"].append({
            "received_ms": cutoff_completion_ms,
            "local_ms": cutoff_completion_ms,
            "exchange_ms": cutoff_completion_ms,
            "clock_synced": True,
            "clock_uncertainty_ms": 0,
            "event": {
                "event_type": "last_trade_price",
                "asset_id": "up-token",
                "price": "0.93",
                "size": "10",
                "side": "SELL",
            },
        })
        result = run_backtest("unused", dataset=data, latency_ms=150)
        summary = next(row for row in result if "_markets_with_orders" in row)
        self.assertEqual(summary["_markets_with_orders"], 1)
        self.assertEqual(summary["_markets_with_fills"], 0)

    def test_global_exposure_cap_applies_across_coins_in_same_window(self):
        data = dataset_with_signal()
        second = copy.deepcopy(data["market-1"])
        second["meta"]["slug"] = "market-2"
        second["meta"]["symbol"] = "ETH"
        second["meta"]["asset_ids"] = {"UP": "eth-up", "DOWN": "eth-down"}
        for row in second["events"]:
            event = row["event"]
            if event.get("asset_id") == "up-token":
                event["asset_id"] = "eth-up"
            elif event.get("asset_id") == "down-token":
                event["asset_id"] = "eth-down"
            if event.get("winning_asset_id") == "up-token":
                event["winning_asset_id"] = "eth-up"
        data["market-2"] = second
        result = run_backtest("unused", dataset=data)
        summary = next(row for row in result if "_markets_with_orders" in row)
        self.assertEqual(summary["_markets_with_orders"], 1)
        self.assertEqual(summary["_markets_with_fills"], 1)
        self.assertEqual(summary["_capital_skips"], 1)
        self.assertFalse(summary["_kill_switch"])
        self.assertLess(summary["_max_worst_case_dd"], 6.0)


if __name__ == "__main__":
    unittest.main()
