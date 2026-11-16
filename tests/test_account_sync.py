import importlib.util
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("sniper_under_test_sync", ROOT / "5min_95_bid_sniper.py")
sniper = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(sniper)


class AccountSyncTests(unittest.TestCase):
    def test_maker_order_fill_and_resolution_are_joined(self):
        sniper.DRY_RUN = False
        class Journal:
            def orders_requiring_reconciliation(self): return {
                "order-7": ("condition-7", "token-up"),
                "order-7b": ("condition-7", "token-up"),
            }
            def conditions_requiring_reconciliation(self): return ("condition-7",)
            def ingest_trade(self, *args): self.trades.append(args)
            trades = []
            def record_resolution(self, *args): self.resolution = args; return True
        maker = SimpleNamespace(order_id="order-7", asset_id="token-up", side="BUY", price=Decimal(".95"), matched_amount=Decimal("3"), fee_rate_bps=Decimal("25"))
        maker_reprice = SimpleNamespace(order_id="order-7b", asset_id="token-up", side="BUY", price=Decimal(".95"), matched_amount=Decimal("2"), fee_rate_bps=Decimal("25"))
        trade = SimpleNamespace(id="trade-1", maker_orders=(maker, maker_reprice), taker_order_id="other", asset_id="token-down", condition_id="condition-7", side="SELL", price=Decimal(".05"), size=Decimal("5"), fee_rate_bps=Decimal("0"), status="CONFIRMED", matched_at=datetime.now(timezone.utc), updated_at=datetime.now(timezone.utc))
        page = SimpleNamespace(items=(trade,), limit_reached=False, has_more=False, next_cursor=None)
        resolution = SimpleNamespace(condition_id="condition-7", status=SimpleNamespace(value="resolved"), payouts=(Decimal("1"), Decimal("0")), resolved_at=datetime.now(timezone.utc))
        calls = []
        def list_trades(**kw):
            calls.append(kw)
            return iter((page,))
        client = SimpleNamespace(list_account_trades=list_trades, get_resolutions=lambda **kw: (resolution,))
        journal = Journal()
        with patch.object(sniper, "_build_client", return_value=client), patch.object(sniper, "_accounting_journal", return_value=journal), patch.object(sniper, "_refresh_live_exposure") as refresh:
            self.assertTrue(sniper._sync_accounting_journal())
        self.assertEqual(calls, [{"market": "condition-7"}])
        self.assertEqual(len(journal.trades), 2)
        self.assertEqual({row[1] for row in journal.trades}, {"order-7", "order-7b"})
        self.assertEqual({row[4] for row in journal.trades}, {"BUY"})
        self.assertEqual(sorted(row[6] for row in journal.trades), [2.0, 3.0])
        self.assertEqual({row[7] for row in journal.trades}, {0.0})
        self.assertEqual(journal.resolution[:2], ("condition-7", "resolved"))
        refresh.assert_called_once_with(client, journal)

    def test_live_exposure_refresh_requires_complete_account_snapshots(self):
        sniper.DRY_RUN = False
        order = SimpleNamespace(id="order-9", status="LIVE", price=Decimal(".90"), original_size=Decimal("5"))
        page = SimpleNamespace(items=(order,), limit_reached=False, has_more=False, next_cursor=None)
        client = SimpleNamespace(list_open_orders=lambda: iter((page,)))
        journal = SimpleNamespace(
            tracked_orders=lambda: {"order-9": ("condition-9", "token-a")},
            unresolved_position_costs=lambda: {"token-a": 2.0},
        )
        replacement = {}
        with patch.object(sniper, "_account_positions_by_token", return_value={"token-a": {"cost": 3.0}}), patch.object(
            sniper, "_snapshot_order_costs", return_value={"position:token-stale": 1.0, "timeout:unknown": 4.75}
        ), patch.object(sniper, "_replace_order_costs", side_effect=lambda value: replacement.update(value)):
            total = sniper._refresh_live_exposure(client, journal)
        self.assertEqual(replacement["position:token-a"], 3.0)
        self.assertEqual(replacement["order-9"], 4.5)
        self.assertEqual(replacement["timeout:unknown"], 4.75)
        self.assertNotIn("position:token-stale", replacement)
        self.assertEqual(total, 12.25)

        incomplete = SimpleNamespace(items=(), limit_reached=True, has_more=True, next_cursor="next")
        client.list_open_orders = lambda: iter((incomplete,))
        with patch.object(sniper, "_account_positions_by_token", return_value={}):
            with self.assertRaisesRegex(RuntimeError, "pagination is incomplete"):
                sniper._refresh_live_exposure(client, journal)

        unknown_page = SimpleNamespace(
            items=(SimpleNamespace(id="order-x", status="MYSTERY", price=Decimal(".9"), original_size=Decimal("5")),),
            limit_reached=False, has_more=False, next_cursor=None,
        )
        client.list_open_orders = lambda: iter((unknown_page,))
        with patch.object(sniper, "_account_positions_by_token", return_value={}):
            with self.assertRaisesRegex(RuntimeError, "unknown status"):
                sniper._refresh_live_exposure(client, journal)

    def test_positions_snapshot_rejects_nonfinite_size(self):
        sniper.DRY_RUN = False
        page = SimpleNamespace(
            items=(SimpleNamespace(asset_id="token-a", current_size=float("nan"), total_cost_usdc=Decimal("1")),),
            limit_reached=False, has_more=False, next_cursor=None,
        )
        client = SimpleNamespace(list_positions=lambda **kwargs: iter((page,)))
        with patch.dict("os.environ", {sniper.PUBLIC_KEY_ENV_NAME: "0x" + "1" * 40}), patch.object(
            sniper, "_build_client", return_value=client,
        ):
            self.assertIsNone(sniper._account_positions_by_token())

    def test_sync_rejects_truncated_trade_pages(self):
        sniper.DRY_RUN = False
        journal = SimpleNamespace(
            orders_requiring_reconciliation=lambda: {"order-8": ("condition-8", "token-up")},
            conditions_requiring_reconciliation=lambda: (),
        )
        page = SimpleNamespace(items=(), limit_reached=True, has_more=True, next_cursor="next")
        client = SimpleNamespace(list_account_trades=lambda **kw: iter((page,)))
        with patch.object(sniper, "_build_client", return_value=client), patch.object(sniper, "_accounting_journal", return_value=journal):
            with self.assertRaisesRegex(RuntimeError, "pagination incomplete"):
                sniper._sync_accounting_journal()


if __name__ == "__main__":
    unittest.main()
