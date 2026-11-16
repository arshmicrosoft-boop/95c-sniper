import sqlite3
import tempfile
import unittest
from pathlib import Path

from accounting import AccountingJournal


class AccountingJournalTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.journal = AccountingJournal(Path(self.tmp.name) / "accounting.sqlite3")
        self.since = "2026-01-01T00:00:00+00:00"

    def tearDown(self):
        self.tmp.cleanup()

    def add_trade(self, outcome_index=0, status="CONFIRMED"):
        self.journal.record_order("order-1", "condition-1", "asset-1", outcome_index, "BUY", .8, 5)
        self.journal.ingest_trade(
            "trade-1", "order-1", "condition-1", "asset-1", "BUY", .8, 5,
            100, status, "2026-01-01T00:01:00+00:00", "2026-01-01T00:02:00+00:00",
        )

    def test_confirmed_trade_uses_asset_outcome_and_fee(self):
        self.add_trade(outcome_index=1)
        self.journal.record_resolution("condition-1", "resolved", (1, 0), "2026-01-01T00:03:00Z")
        self.assertAlmostEqual(self.journal.session_realized_pnl(self.since), -4.04)

    def test_unresolved_trade_or_market_fails_closed(self):
        self.add_trade()
        with self.assertRaisesRegex(RuntimeError, "not authoritative"):
            self.journal.session_realized_pnl(self.since)

    def test_nonterminal_resolution_is_not_recorded(self):
        self.assertFalse(self.journal.record_resolution("condition-1", "proposed", (1, 0), None))

    def test_invalid_binary_payout_is_rejected(self):
        self.assertFalse(self.journal.record_resolution("condition-1", "resolved", (.7, .7), None))

    def test_trade_lifecycle_update_is_idempotent(self):
        self.add_trade(status="MATCHED")
        self.journal.ingest_trade(
            "trade-1", "order-1", "condition-1", "asset-1", "BUY", .8, 5,
            100, "CONFIRMED", "2026-01-01T00:01:00+00:00", "2026-01-01T00:02:00+00:00",
        )
        self.journal.record_resolution("condition-1", "resolved", (1, 0), None)
        self.assertAlmostEqual(self.journal.session_realized_pnl(self.since), .96)

    def test_session_epoch_survives_journal_reopen(self):
        first = self.journal.get_or_create_session_start()
        reopened = AccountingJournal(self.journal.path)
        self.assertEqual(reopened.get_or_create_session_start(), first)

    def test_unresolved_position_basis_remains_reserved_until_resolution(self):
        self.add_trade()
        self.assertAlmostEqual(self.journal.unresolved_position_costs()["asset-1"], 4.04)
        self.journal.record_resolution("condition-1", "resolved", (1, 0), None)
        self.assertEqual(self.journal.unresolved_position_costs(), {})

    def test_pending_trade_stays_reserved_through_confirmation_until_resolution(self):
        self.add_trade(status="MATCHED")
        self.assertAlmostEqual(self.journal.unresolved_position_costs()["asset-1"], 4.04)
        self.journal.ingest_trade(
            "trade-1", "order-1", "condition-1", "asset-1", "BUY", .8, 5,
            100, "CONFIRMED", "2026-01-01T00:01:00+00:00", "2026-01-01T00:02:00+00:00",
        )
        self.assertAlmostEqual(self.journal.unresolved_position_costs()["asset-1"], 4.04)
        self.journal.record_resolution("condition-1", "resolved", (1, 0), None)
        self.assertEqual(self.journal.unresolved_position_costs(), {})

    def test_reconciliation_stops_polling_resolved_terminal_history(self):
        self.journal.record_order("old-order", "old-condition", "old-asset", 0, "BUY", .95, 5)
        self.journal.ingest_trade(
            "old-trade", "old-order", "old-condition", "old-asset", "BUY", .95, 5,
            0, "CONFIRMED", "2026-01-01T00:01:00+00:00", "2026-01-01T00:02:00+00:00",
        )
        self.journal.record_resolution("old-condition", "resolved", (1, 0), None)
        self.journal.record_order("active-order", "active-condition", "active-asset", 0, "BUY", .95, 5)
        self.assertEqual(
            self.journal.orders_requiring_reconciliation(),
            {"active-order": ("active-condition", "active-asset")},
        )
        self.assertEqual(self.journal.conditions_requiring_reconciliation(), ("active-condition",))

    def test_reconciliation_keeps_resolved_market_with_pending_trade(self):
        self.journal.record_order("order-pending", "condition-pending", "asset-pending", 0, "BUY", .95, 5)
        self.journal.ingest_trade(
            "trade-pending", "order-pending", "condition-pending", "asset-pending", "BUY", .95, 5,
            0, "MATCHED", "2026-01-01T00:01:00+00:00", "2026-01-01T00:02:00+00:00",
        )
        self.journal.record_resolution("condition-pending", "resolved", (1, 0), None)
        self.assertIn("order-pending", self.journal.orders_requiring_reconciliation())
        self.assertEqual(self.journal.conditions_requiring_reconciliation(), ("condition-pending",))

    def test_one_taker_trade_can_account_for_multiple_maker_orders(self):
        for order_id in ("order-a", "order-b"):
            self.journal.record_order(order_id, "condition-shared", "asset-up", 0, "BUY", .95, 5)
        for order_id, size in (("order-a", 3), ("order-b", 2)):
            self.journal.ingest_trade(
                "shared-taker-trade", order_id, "condition-shared", "asset-up", "BUY", .95, size,
                0, "CONFIRMED", "2026-01-01T00:01:00+00:00", "2026-01-01T00:02:00+00:00",
            )
        self.journal.record_resolution("condition-shared", "resolved", (1, 0), None)
        self.assertAlmostEqual(self.journal.session_realized_pnl(self.since), .25)

    def test_migrates_trade_id_only_primary_key_without_losing_rows(self):
        legacy_path = Path(self.tmp.name) / "legacy.sqlite3"
        db = sqlite3.connect(legacy_path)
        try:
            db.execute(
                """CREATE TABLE trades (
                    trade_id TEXT PRIMARY KEY, order_id TEXT NOT NULL,
                    condition_id TEXT NOT NULL, asset_id TEXT NOT NULL,
                    side TEXT NOT NULL, price REAL NOT NULL, size REAL NOT NULL,
                    fee_rate_bps REAL NOT NULL, status TEXT NOT NULL,
                    matched_at TEXT NOT NULL, updated_at TEXT NOT NULL
                )"""
            )
            db.execute(
                "INSERT INTO trades VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                ("trade-x", "order-a", "condition-x", "asset-x", "BUY", .95, 3, 0,
                 "CONFIRMED", "2026-01-01T00:01:00+00:00", "2026-01-01T00:02:00+00:00"),
            )
            db.commit()
        finally:
            db.close()
        migrated = AccountingJournal(legacy_path)
        migrated.ingest_trade(
            "trade-x", "order-b", "condition-x", "asset-x", "BUY", .95, 2,
            0, "CONFIRMED", "2026-01-01T00:01:00+00:00", "2026-01-01T00:02:00+00:00",
        )
        db = sqlite3.connect(legacy_path)
        try:
            rows = db.execute("SELECT trade_id,order_id FROM trades ORDER BY order_id").fetchall()
            primary_key_columns = [
                row[1] for row in sorted(
                    (row for row in db.execute("PRAGMA table_info(trades)") if row[5]),
                    key=lambda row: row[5],
                )
            ]
        finally:
            db.close()
        self.assertEqual(rows, [("trade-x", "order-a"), ("trade-x", "order-b")])
        self.assertEqual(primary_key_columns, ["trade_id", "order_id"])


if __name__ == "__main__":
    unittest.main()
