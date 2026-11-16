"""Durable, idempotent trade and resolution journal for the sniper.

This module deliberately records only authoritative account trade rows and
official resolved payouts. It does not infer fills from order status or quotes.
"""

from __future__ import annotations

import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable


class AccountingJournal:
    def __init__(self, path: str | Path):
        self.path = str(path)
        self._lock = threading.RLock()
        with self._connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("PRAGMA synchronous=FULL")
            db.executescript(
                """
                CREATE TABLE IF NOT EXISTS orders (
                    order_id TEXT PRIMARY KEY,
                    condition_id TEXT NOT NULL,
                    asset_id TEXT NOT NULL,
                    outcome_index INTEGER NOT NULL CHECK(outcome_index IN (0,1)),
                    side TEXT NOT NULL,
                    price REAL NOT NULL,
                    submitted_size REAL NOT NULL,
                    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS trades (
                    trade_id TEXT NOT NULL,
                    order_id TEXT NOT NULL,
                    condition_id TEXT NOT NULL,
                    asset_id TEXT NOT NULL,
                    side TEXT NOT NULL,
                    price REAL NOT NULL,
                    size REAL NOT NULL,
                    fee_rate_bps REAL NOT NULL,
                    status TEXT NOT NULL,
                    matched_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (trade_id, order_id)
                );
                CREATE TABLE IF NOT EXISTS resolutions (
                    condition_id TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    payout_up REAL NOT NULL,
                    payout_down REAL NOT NULL,
                    resolved_at TEXT
                );
                CREATE TABLE IF NOT EXISTS metadata (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                """
            )
            trade_pk = [
                row["name"] for row in sorted(
                    (row for row in db.execute("PRAGMA table_info(trades)").fetchall() if row["pk"]),
                    key=lambda row: row["pk"],
                )
            ]
            if trade_pk == ["trade_id"]:
                # Older journal versions keyed a CLOB taker event only by its
                # trade ID. One taker print may match multiple of our maker
                # orders, so migrate to a (trade, order) key without losing
                # existing history.
                db.executescript(
                    """
                    ALTER TABLE trades RENAME TO trades_legacy_trade_id_pk;
                    CREATE TABLE trades (
                        trade_id TEXT NOT NULL,
                        order_id TEXT NOT NULL,
                        condition_id TEXT NOT NULL,
                        asset_id TEXT NOT NULL,
                        side TEXT NOT NULL,
                        price REAL NOT NULL,
                        size REAL NOT NULL,
                        fee_rate_bps REAL NOT NULL,
                        status TEXT NOT NULL,
                        matched_at TEXT NOT NULL,
                        updated_at TEXT NOT NULL,
                        PRIMARY KEY (trade_id, order_id)
                    );
                    INSERT INTO trades SELECT * FROM trades_legacy_trade_id_pk;
                    DROP TABLE trades_legacy_trade_id_pk;
                    """
                )

    @contextmanager
    def _connect(self):
        db = sqlite3.connect(self.path, timeout=10, isolation_level="IMMEDIATE")
        db.row_factory = sqlite3.Row
        try:
            yield db
            db.commit()
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def record_order(self, order_id: str, condition_id: str, asset_id: str,
                     outcome_index: int, side: str, price: float, size: float) -> None:
        if outcome_index not in (0, 1):
            raise ValueError("binary outcome_index must be 0 or 1")
        with self._lock, self._connect() as db:
            db.execute(
                "INSERT INTO orders(order_id,condition_id,asset_id,outcome_index,side,price,submitted_size) "
                "VALUES(?,?,?,?,?,?,?) ON CONFLICT(order_id) DO NOTHING",
                (order_id, condition_id, asset_id, outcome_index, side.upper(), price, size),
            )

    def ingest_trade(self, trade_id: str, order_id: str, condition_id: str,
                     asset_id: str, side: str, price: float, size: float,
                     fee_rate_bps: float, status: str, matched_at: str,
                     updated_at: str) -> None:
        """Upsert lifecycle updates by trade ID; only CONFIRMED counts as settled."""
        with self._lock, self._connect() as db:
            db.execute(
                """INSERT INTO trades VALUES(?,?,?,?,?,?,?,?,?,?,?)
                   ON CONFLICT(trade_id,order_id) DO UPDATE SET
                   status=excluded.status, fee_rate_bps=excluded.fee_rate_bps,
                   price=excluded.price, size=excluded.size,
                   updated_at=excluded.updated_at""",
                (trade_id, order_id, condition_id, asset_id, side.upper(), price,
                 size, fee_rate_bps, status.upper(), matched_at, updated_at),
            )

    def record_resolution(self, condition_id: str, status: str,
                          payouts: Iterable[float] | None, resolved_at: str | None) -> bool:
        values = tuple(payouts or ())
        if status.lower() != "resolved" or len(values) != 2:
            return False
        up, down = float(values[0]), float(values[1])
        if not all(0 <= v <= 1 for v in (up, down)) or abs(up + down - 1.0) > 1e-6:
            return False
        with self._lock, self._connect() as db:
            db.execute(
                """INSERT INTO resolutions VALUES(?,?,?,?,?)
                   ON CONFLICT(condition_id) DO UPDATE SET status=excluded.status,
                   payout_up=excluded.payout_up,payout_down=excluded.payout_down,
                   resolved_at=excluded.resolved_at""",
                (condition_id, status.lower(), up, down, resolved_at),
            )
        return True

    @staticmethod
    def _parse_iso(value):
        """Parse an ISO-8601 (or epoch) timestamp into a UTC-aware datetime.

        String comparison of ISO timestamps is fragile: it depends on identical
        formatting (timezone suffix, fractional seconds, naive vs aware). Parsing
        both sides into datetimes makes the comparison robust to those
        differences while still ordering correctly.
        """
        from datetime import datetime, timezone
        if isinstance(value, datetime):
            parsed = value
        elif isinstance(value, str):
            text = value.strip()
            if text.isdecimal():
                return datetime.fromtimestamp(int(text) / 1000.0, tz=timezone.utc)
            parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        else:
            raise ValueError(f"unsupported timestamp value: {value!r}")
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)

    def session_realized_pnl(self, since: str) -> float:
        """Compute realized PnL for bot orders confirmed after ISO timestamp.

        Fees are taken from the trade row as bps of notional. A resolved payout
        is credited per share only after an official resolution is recorded.

        Pending (non-CONFIRMED, non-FAILED) lifecycle rows are skipped rather
        than raising: their capital stays reserved in the exposure ledger, so
        risk is still bounded, and raising on every in-flight confirmation
        used to halt the session for the entire confirmation window.
        """
        from datetime import datetime, timezone
        since_dt = self._parse_iso(since)
        with self._lock, self._connect() as db:
            rows = db.execute(
                """SELECT t.side,t.price,t.size,t.fee_rate_bps,t.status,t.matched_at,
                          o.asset_id,o.condition_id,o.outcome_index,r.payout_up,r.payout_down
                   FROM trades t JOIN orders o ON o.order_id=t.order_id
                   LEFT JOIN resolutions r ON r.condition_id=o.condition_id"""
            ).fetchall()
        pnl = 0.0
        for row in rows:
            if row["status"] == "FAILED":
                continue
            if row["status"] != "CONFIRMED":
                # Pending lifecycle: not authoritative yet; basis stays reserved.
                continue
            try:
                matched_dt = self._parse_iso(row["matched_at"])
            except (TypeError, ValueError):
                continue
            if matched_dt < since_dt:
                continue
            if row["payout_up"] is None:
                raise RuntimeError("trade or resolution is not authoritative yet")
            cost = row["price"] * row["size"]
            fee = cost * row["fee_rate_bps"] / 10000.0
            payout = row["payout_up"] if row["outcome_index"] == 0 else row["payout_down"]
            pnl += row["size"] * payout - cost - fee
        return pnl

    def tracked_orders(self) -> dict[str, tuple[str, str]]:
        with self._lock, self._connect() as db:
            rows = db.execute("SELECT order_id,condition_id,asset_id FROM orders").fetchall()
        return {row["order_id"]: (row["condition_id"], row["asset_id"]) for row in rows}

    def orders_requiring_reconciliation(self) -> dict[str, tuple[str, str]]:
        """Return orders in unresolved markets or with a nonterminal trade.

        Once a market has an official resolution and every known trade is in a
        terminal state, its order history cannot affect current exposure or
        session PnL. Excluding it prevents reconciliation traffic from growing
        with every historical 5-minute window.
        """
        with self._lock, self._connect() as db:
            rows = db.execute(
                """SELECT o.order_id,o.condition_id,o.asset_id
                   FROM orders o
                   WHERE NOT EXISTS (
                       SELECT 1 FROM resolutions r
                       WHERE r.condition_id=o.condition_id AND r.status='resolved'
                   ) OR EXISTS (
                       SELECT 1 FROM trades t
                       WHERE t.order_id=o.order_id
                         AND t.status NOT IN ('CONFIRMED','FAILED')
                   )"""
            ).fetchall()
        return {row["order_id"]: (row["condition_id"], row["asset_id"]) for row in rows}

    def tracked_conditions(self) -> tuple[str, ...]:
        with self._lock, self._connect() as db:
            rows = db.execute("SELECT DISTINCT condition_id FROM orders").fetchall()
        return tuple(row["condition_id"] for row in rows)

    def conditions_requiring_reconciliation(self) -> tuple[str, ...]:
        """Return only markets whose trade or resolution lifecycle is open."""
        with self._lock, self._connect() as db:
            rows = db.execute(
                """SELECT DISTINCT o.condition_id
                   FROM orders o
                   WHERE NOT EXISTS (
                       SELECT 1 FROM resolutions r
                       WHERE r.condition_id=o.condition_id AND r.status='resolved'
                   ) OR EXISTS (
                       SELECT 1 FROM trades t
                       WHERE t.condition_id=o.condition_id
                         AND t.status NOT IN ('CONFIRMED','FAILED')
                   )"""
            ).fetchall()
        return tuple(row["condition_id"] for row in rows)

    def unresolved_position_costs(self) -> dict[str, float]:
        """Return pending/unresolved BUY basis that must remain reserved.

        Pending trade lifecycles remain reserved until confirmed or failed.
        Confirmed fills remain reserved until official resolution and are then
        represented by the account position snapshot, since winning collateral
        can remain unredeemed.
        """
        with self._lock, self._connect() as db:
            rows = db.execute(
                """SELECT o.asset_id,
                          SUM(t.price*t.size + t.price*t.size*t.fee_rate_bps/10000.0) AS basis
                   FROM trades t
                   JOIN orders o ON o.order_id=t.order_id
                   LEFT JOIN resolutions r ON r.condition_id=o.condition_id
                   WHERE t.side='BUY' AND t.status!='FAILED'
                     AND (t.status!='CONFIRMED' OR r.condition_id IS NULL OR r.status!='resolved')
                   GROUP BY o.asset_id"""
            ).fetchall()
        return {str(row["asset_id"]): float(row["basis"] or 0.0) for row in rows}

    def get_or_create_session_start(self) -> str:
        """Persist the accounting epoch so process restarts cannot reset loss limits."""
        with self._lock, self._connect() as db:
            row = db.execute(
                "SELECT value FROM metadata WHERE key='session_start_utc'"
            ).fetchone()
            if row:
                return str(row["value"])
            value = datetime.now(timezone.utc).isoformat()
            db.execute(
                "INSERT INTO metadata(key,value) VALUES('session_start_utc',?)", (value,)
            )
            return value

