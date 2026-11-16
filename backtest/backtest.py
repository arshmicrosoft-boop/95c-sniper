"""Record real Binance/Polymarket data and replay the 95-cent maker strategy."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import heapq
import json
import math
import os
import random
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

GAMMA = "https://gamma-api.polymarket.com"
PM_WS = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
BINANCE_WS = "wss://stream.binance.com:9443/ws/btcusdt@kline_1s"
PM_REPLAY_EVENTS = {"book", "price_change", "last_trade_price", "market_resolved"}
MARKET_SECONDS = 300
DEFAULT_THRESHOLD = 0.95
DEFAULT_CAP = 0.95
DEFAULT_WINDOW = 60
DEFAULT_STOP = 10
DEFAULT_SOFT_CUTOFF = 15
DEFAULT_RECHECK = 1
DEFAULT_MIN_DECIDED_BID_GAP = 0.07
DEFAULT_MAX_OPPOSITE_BID = 0.08
DEFAULT_EARLY_CAP = 0.93
DEFAULT_BET_USD = 1.0
DEFAULT_MIN_SHARES = 5.0
DEFAULT_LATENCY_MS = 150


def _event_timestamp_ms(value):
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        stamp = int(value)
        return stamp * 1000 if stamp < 100_000_000_000 else stamp
    text = str(value).strip()
    if not text:
        return None
    if text.isdigit():
        stamp = int(text)
        return stamp * 1000 if stamp < 100_000_000_000 else stamp
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return int(parsed.timestamp() * 1000)


def load_dataset(path):
    markets = {}
    quality_by_window = {}
    binance = []
    snapshot_size = path.stat().st_size
    with path.open("rb") as fp:
        while fp.tell() < snapshot_size:
            raw_line = fp.readline()
            if not raw_line.endswith(b"\n"):
                break
            try:
                row = json.loads(raw_line)
            except json.JSONDecodeError:
                continue
            if row.get("kind") == "market":
                markets[row["slug"]] = {"meta": row, "events": [], "binance": []}
            elif row.get("kind") == "window_quality":
                quality_by_window[row.get("window_start_ms")] = row
            elif row.get("kind") == "polymarket_event":
                slug = row.get("market_slug")
                if slug:
                    markets.setdefault(slug, {"meta": {"slug": slug}, "events": [], "binance": []})["events"].append(row)
            elif row.get("kind") == "binance_candle":
                binance.append(row)
    binance.sort(key=lambda x: x.get("event_ms", 0))
    binance_times = [x.get("event_ms", 0) for x in binance]
    import bisect
    for entry in markets.values():
        meta = entry["meta"]
        entry["quality"] = quality_by_window.get(meta.get("start_ms"))
        if not meta.get("start_ms") or not meta.get("asset_ids"):
            continue
        symbol = str(meta.get("symbol") or "").upper()
        lo = bisect.bisect_left(binance_times, meta["start_ms"] - 60_000)
        hi = bisect.bisect_right(binance_times, meta["end_ms"] + 60_000)
        entry["binance"] = [
            row for row in binance[lo:hi]
            if str(row.get("symbol") or "").upper() == symbol
        ]
    return markets


def binance_window_prices(entry):
    meta = entry["meta"]
    trades = sorted(entry.get("binance", []), key=lambda x: x.get("event_ms", 0))
    start = end = None
    for candle in trades:
        if candle["event_ms"] <= meta["start_ms"]:
            start = candle["close"]
        if candle["event_ms"] <= meta["end_ms"]:
            end = candle["close"]
    return start, end


def fee_per_share(price, notional_rate=0.0):
    return price * notional_rate


def wilson_interval(wins, total, z=1.959963984540054):
    if total == 0:
        return None, None
    p = wins / total
    denom = 1 + z * z / total
    center = (p + z * z / (2 * total)) / denom
    half = z * math.sqrt((p * (1 - p) + z * z / (4 * total)) / total) / denom
    return max(0.0, center - half), min(1.0, center + half)


def run_backtest(path, latency_ms=DEFAULT_LATENCY_MS, slip_multiplier=1.0,
                 fee_rate=0.0, fill_rate=1.0, seed=41, bankroll=10.0, days=14,
                 threshold=DEFAULT_THRESHOLD, cap=DEFAULT_CAP, dataset=None,
                 extra_cost_per_share=0.0, min_decided_bid=None,
                 max_opposite_bid=DEFAULT_MAX_OPPOSITE_BID,
                 early_window_max_buy_price=DEFAULT_EARLY_CAP,
                 entry_window_sec=DEFAULT_WINDOW,
                 soft_entry_cutoff_sec=DEFAULT_SOFT_CUTOFF,
                 stop_threshold_sec=DEFAULT_STOP,
                 recheck_interval_sec=DEFAULT_RECHECK, stride=1,
                 require_qualified_data=True, max_trade_age_ms=5000,
                 max_total_exposure=5.0,
                 target_notional_usd=DEFAULT_BET_USD,
                 max_order_notional_usd=5.0):
    if stride < 1:
        raise ValueError("stride must be >= 1")
    if (not math.isfinite(target_notional_usd) or target_notional_usd <= 0
            or not math.isfinite(max_order_notional_usd) or max_order_notional_usd <= 0):
        raise ValueError("order notional settings must be finite and positive")
    markets = dataset if dataset is not None else load_dataset(path)
    dated = [v["meta"].get("start_ms", 0) for v in markets.values() if v["meta"].get("start_ms")]
    if dated and days:
        cutoff = max(dated) - days * 86_400_000
        markets = {k: v for k, v in markets.items() if v["meta"].get("start_ms", 0) >= cutoff}
    if stride > 1:
        windows = sorted({v["meta"].get("start_ms") for v in markets.values()
                          if v["meta"].get("start_ms")})
        retained_windows = set(windows[::stride])
        markets = {k: v for k, v in markets.items()
                   if v["meta"].get("start_ms") in retained_windows}
    ordered = sorted(markets.values(), key=lambda v: v["meta"].get("start_ms", 0))
    cash = bankroll
    peak = bankroll
    capital_skips = 0
    kill_switch = False
    kill_switch_reason = None
    max_worst_case_dd = 0.0
    markets_with_orders = 0
    markets_with_fills = 0
    markets_with_resolution = 0
    markets_skipped_unqualified = 0
    trades = []
    for i, entry in enumerate(ordered):
        if peak - cash >= 6.0:
            kill_switch = True
            break
        meta = entry["meta"]
        quality = entry.get("quality") or {}
        if require_qualified_data and (
            not quality.get("qualified", False)
            or not quality.get("clock_synced", False)
        ):
            markets_skipped_unqualified += 1
            continue
        if not meta.get("start_ms") or not meta.get("asset_ids"):
            continue
        # parse events into book state
        assets = meta["asset_ids"]
        asset_to_side = {str(v): k for k, v in assets.items()}
        bids = {"UP": {}, "DOWN": {}}
        asks = {"UP": {}, "DOWN": {}}
        winner = None
        resolution_ms = None
        # collect events sorted
        evs = sorted(entry["events"], key=lambda r: r.get("local_ms", r.get("received_ms", 0)))
        # decision points every recheck
        start_ms = meta["start_ms"]
        end_ms = meta["end_ms"]
        # We'll iterate events + decisions via simple loop
        selected = None
        order = None
        pending = False
        entered = False
        ask_drop_until_ms = {"UP": 0, "DOWN": 0}
        trade = None
        order_attempts = 0
        fill_checks = 0
        # build event list with decisions (per user's improved lifecycle)
        market_events = []
        seq = 0
        for row in evs:
            market_events.append((row.get("local_ms", row.get("received_ms", 0)), 0, seq, "pm", row))
            seq += 1
        for t in range(
            start_ms + (300 - entry_window_sec) * 1000,
            end_ms - stop_threshold_sec * 1000 + 1,
            recheck_interval_sec * 1000,
        ):
            market_events.append((t, 1, seq, "dec", None))
            seq += 1
        # Schedule the same hard cancellation cutoff used by the live bot.
        market_events.append((end_ms - stop_threshold_sec * 1000, 1, seq, "cutoff", None))
        seq += 1

        import heapq

        heapq.heapify(market_events)
        rng = random.Random(seed + i)

        def bbo(side_name):
            bl, al = bids[side_name], asks[side_name]
            if not bl and not al:
                return None
            best_b = max(bl) if bl else None
            best_a = min(al) if al else None
            return best_b, best_a

        min_bid = (
            max(0.0, threshold - DEFAULT_MIN_DECIDED_BID_GAP)
            if min_decided_bid is None else min_decided_bid
        )

        def compute_target(side_name, time_ms):
            quote_tuple = bbo(side_name) if side_name else None
            if not quote_tuple:
                return None
            best_b, best_a = quote_tuple
            other_side = "DOWN" if side_name == "UP" else "UP"
            opposite = bbo(other_side)
            opposite_bid = opposite[0] if opposite else None
            if best_b is None or best_b < min_bid:
                return None
            if opposite_bid is not None and opposite_bid > max_opposite_bid:
                return None
            if best_a is None:
                if best_b < min_bid:
                    return None
                best_a = 1.00
            elif best_a < threshold:
                return None
            max_maker = round(best_a - 0.01, 3)
            time_left = max(0.0, (end_ms - time_ms) / 1000.0)
            time_cap = min(cap, early_window_max_buy_price) if time_left > 30 else cap
            target = min(best_b, max_maker, time_cap)
            return round(target, 3) if target >= 0.01 else None

        while market_events:
            t, _, _, kind, payload = heapq.heappop(market_events)
            if t < start_ms or (t > end_ms and kind != "pm"):
                continue
            if kind == "pm":
                row = payload
                ev = row.get("event", {})
                p = (
                    ev
                    if not isinstance(ev.get("payload"), dict)
                    else ev.get("payload")
                )
                etype = ev.get("event_type") or ev.get("type") or ""
                asset = str(p.get("asset_id", p.get("assetId", "")))
                side = asset_to_side.get(asset)
                if side:
                    if etype == "book":
                        old_ask = min(asks[side]) if asks[side] else None
                        bids[side] = {
                            float(x["price"]): float(x["size"])
                            for x in p.get("bids", [])
                            if float(x.get("size", 0)) > 0
                        }
                        asks[side] = {
                            float(x["price"]): float(x["size"])
                            for x in p.get("asks", [])
                            if float(x.get("size", 0)) > 0
                        }
                        new_ask = min(asks[side]) if asks[side] else None
                        if (old_ask is not None and new_ask is not None
                                and new_ask <= old_ask - 0.02 + 1e-9):
                            ask_drop_until_ms[side] = t + recheck_interval_sec * 1000
                    elif etype == "price_change":
                        changes = p.get(
                            "price_changes", p.get("priceChanges", [])
                        )
                        if not changes:
                            changes = [p]
                        for ch in changes:
                            a = str(ch.get("asset_id", ch.get("assetId", "")))
                            s = asset_to_side.get(a)
                            if not s:
                                continue
                            book = (
                                bids[s]
                                if str(ch.get("side", "")).upper() == "BUY"
                                else asks[s]
                            )
                            price = float(ch["price"])
                            size = float(ch.get("size", 0) or 0)
                            if size > 0:
                                book[price] = size
                            else:
                                book.pop(price, None)
                if (
                    etype == "last_trade_price"
                    and order is not None
                    and not entered
                ):
                    asset = str(p.get("asset_id", p.get("assetId", "")))
                    side = asset_to_side.get(asset)
                    taker_side = str(p.get("side", "")).upper()
                    price = float(p.get("price", 0) or 0)
                    qty = float(p.get("size", 0) or 0)
                    exchange_ms = row.get("exchange_ms")
                    uncertainty_ms = int(row.get("clock_uncertainty_ms") or 0)
                    received_ms = row.get("local_ms", row.get("received_ms", 0))
                    if (
                        row.get("clock_synced", False)
                        and
                        side == order["side"]
                        and taker_side == "SELL"
                        and t < order.get("cancel_effective_ms", float("inf"))
                        and t >= order["live_ms"]
                        and exchange_ms is not None
                        and exchange_ms - uncertainty_ms >= order["live_ms"]
                        and received_ms >= order["live_ms"]
                        and 0 <= received_ms - exchange_ms + uncertainty_ms <= max_trade_age_ms
                    ):
                        queue_before = order["queue"]
                        if price > order["price"]:
                            order["queue"] = max(0.0, order["queue"] - qty)
                        elif price < order["price"]:
                            order["queue"] = 0.0
                            queue_before = 0.0
                        elif price == order["price"]:
                            order["queue"] = max(0.0, order["queue"] - qty)
                        if price <= order["price"] and order["queue"] <= 1e-9:
                            fill_checks += 1
                            if rng.random() <= fill_rate:
                                filled = min(
                                    order["shares"] - order.get("filled", 0.0),
                                    max(0.0, qty - queue_before),
                                )
                                if filled > 0:
                                    if trade is None:
                                        trade = {
                                            "side": order["side"],
                                            "price": order["price"],
                                            "shares": 0.0,
                                            "fill_ms": t,
                                            "queue_ahead_at_submit": order[
                                                "queue_initial"
                                            ],
                                        }
                                    trade["shares"] += filled
                                    trade["fill_ms"] = t
                                    order["filled"] = (
                                        order.get("filled", 0.0) + filled
                                    )
                                    entered = True
                                    # Cancel any partial-fill remainder after latency_ms
                                    if (
                                        order["filled"]
                                        >= order["shares"] - 1e-9
                                    ):
                                        order = None
                                    else:
                                        order["cancel_effective_ms"] = t + latency_ms
                                        heapq.heappush(
                                            market_events,
                                            (
                                                t + latency_ms,
                                                2,
                                                seq,
                                                "act",
                                                ("cancel", None),
                                            ),
                                        )
                                        seq += 1
                elif etype == "market_resolved":
                    winner = str(
                        p.get("winning_asset_id", p.get("winningAssetId", ""))
                    )
                    resolution_ms = t
            elif kind == "cutoff":
                if order is not None and not pending:
                    pending = True
                    order["cancel_pending"] = True
                    order["cancel_effective_ms"] = t + latency_ms
                    heapq.heappush(
                        market_events,
                        (t + latency_ms, 2, seq, "act", ("cancel", None)),
                    )
                    seq += 1
            elif kind == "dec":
                if (
                    entered
                    or pending
                    or not (start_ms + (300 - entry_window_sec) * 1000 <= t < end_ms - stop_threshold_sec * 1000)
                ):
                    continue
                up = bbo("UP")
                down = bbo("DOWN")
                qualifying = []
                if (up and up[0] is not None and up[0] >= min_bid
                        and up[1] is not None and up[1] >= threshold
                        and (down is None or down[0] is None or down[0] <= max_opposite_bid)):
                    qualifying.append(("UP", up[1]))
                if (down and down[0] is not None and down[0] >= min_bid
                        and down[1] is not None and down[1] >= threshold
                        and (up is None or up[0] is None or up[0] <= max_opposite_bid)):
                    qualifying.append(("DOWN", down[1]))
                selected = max(qualifying, key=lambda x: x[1])[0] if qualifying else None
                time_left = max(0.0, (end_ms - t) / 1000.0)
                desired = compute_target(selected, t)
                if order is not None:
                    if (
                        selected is None
                        or order["side"] != selected
                        or desired is None
                        or abs(order["price"] - desired) > 0.005
                    ):
                        if not order.get("cancel_pending"):
                            order["cancel_pending"] = True
                            order["cancel_effective_ms"] = t + latency_ms
                            pending = True
                            heapq.heappush(
                                market_events,
                                (t + latency_ms, 2, seq, "act", ("cancel", desired)),
                            )
                            seq += 1
                    continue
                if desired is not None and time_left > soft_entry_cutoff_sec:
                    pending = True
                    heapq.heappush(
                        market_events,
                        (t + latency_ms, 2, seq, "act", ("submit", desired)),
                    )
                    seq += 1
            elif kind == "act":
                pending = False
                action, price = payload
                if action == "cancel":
                    order = None
                    if price is None:
                        selected = None
                    elif not entered and t < end_ms - stop_threshold_sec * 1000:
                        pending = True
                        heapq.heappush(
                            market_events,
                            (t + 150, 2, seq, "act", ("submit", price)),
                        )
                        seq += 1
                elif action == "submit":
                    if entered or t >= end_ms - stop_threshold_sec * 1000 or price is None:
                        continue
                    if selected and t < ask_drop_until_ms[selected]:
                        continue
                    quote = bbo(selected) if selected else None
                    rechecked_price = compute_target(selected, t)
                    if rechecked_price is None or abs(rechecked_price - price) > 0.005:
                        continue
                    shares = max(
                        DEFAULT_MIN_SHARES,
                        math.ceil((target_notional_usd / price) * 100) / 100.0,
                    )
                    if price * shares > max_order_notional_usd + 1e-9:
                        continue
                    if (
                        quote
                        and quote[1] is not None
                        and quote[1] <= price
                    ):
                        order_attempts += 1
                        continue
                    queue = sum(
                        size
                        for px, size in bids[selected].items()
                        if px >= price
                    )
                    order = {
                        "side": selected,
                        "price": price,
                        "shares": shares,
                        "queue": queue,
                        "queue_initial": queue,
                        "live_ms": t,
                        "filled": 0.0,
                    }
                    order_attempts += 1
        # end while

        markets_with_orders += order_attempts > 0
        markets_with_resolution += winner is not None
        if not trade or not winner or resolution_ms is None:
            continue
        side_asset = assets.get(trade["side"])
        won = str(side_asset) == str(winner)
        start_btc, end_btc = binance_window_prices(entry)
        slippage = max(0.001, (latency_ms / 1000.0) * 0.0045) * slip_multiplier
        fee = fee_per_share(trade["price"], fee_rate)
        cost = trade["shares"] * (trade["price"] + fee + slippage + extra_cost_per_share)
        payout = trade["shares"] * (1.0 if won else 0.0)
        trade.update({"won": won, "net_pnl": payout - cost, "cost": cost,
                      "fees": fee * trade["shares"], "slippage": slippage * trade["shares"],
                      "binance_start": start_btc, "binance_end": end_btc,
                      "binance_up": (end_btc >= start_btc) if (start_btc is not None and end_btc is not None) else None,
                      "shares": trade["shares"], "entry_price": trade["price"],
                      "start_ms": meta["start_ms"],
                      "resolution_ms": resolution_ms})
        trades.append(trade)

    # Settle positions only when their recorded market resolution arrived, and
    # keep their notional reserved across overlapping windows. This enforces
    # the live global exposure cap rather than giving every coin a fresh wallet.
    candidates = sorted(trades, key=lambda t: (t["fill_ms"], t["start_ms"], t["side"]))
    trades = []
    active = []
    active_cost = 0.0
    for candidate in candidates:
        settling = [position for position in active
                    if position["resolution_ms"] <= candidate["fill_ms"]]
        for position in settling:
            cash += position["net_pnl"]
            active_cost -= position["cost"]
            active.remove(position)
        peak = max(peak, cash)
        if peak - cash >= 6.0:
            kill_switch = True
            kill_switch_reason = kill_switch_reason or "realized drawdown reached $6.00"
        if kill_switch:
            capital_skips += 1
            continue
        # Capacity-rejected candidates are not orders the strategy could place;
        # they must not trip the portfolio loss kill-switch.
        if (candidate["cost"] > max_total_exposure
                or active_cost + candidate["cost"] > max_total_exposure
                or active_cost + candidate["cost"] > cash):
            capital_skips += 1
            continue
        projected_worst_cash = cash - active_cost - candidate["cost"]
        projected_worst_case_dd = peak - max(0.0, projected_worst_cash)
        max_worst_case_dd = max(max_worst_case_dd, projected_worst_case_dd)
        if projected_worst_case_dd >= 6.0:
            kill_switch = True
            kill_switch_reason = kill_switch_reason or (
                "projected worst-case loss on committed exposure reached $6.00"
            )
            capital_skips += 1
            continue
        active.append(candidate)
        active_cost += candidate["cost"]
        trades.append(candidate)
    for position in sorted(active, key=lambda t: t["resolution_ms"]):
        cash += position["net_pnl"]
        peak = max(peak, cash)
        max_worst_case_dd = max(max_worst_case_dd, peak - cash)
        if peak - cash >= 6.0:
            kill_switch = True
            kill_switch_reason = kill_switch_reason or "realized drawdown reached $6.00"
    markets_with_fills = len(trades)
    markets_with_orders = max(0, markets_with_orders - capital_skips)
    trades.sort(key=lambda t: (t["start_ms"], t["fill_ms"]))
    trades.append({"_bankroll_end": cash, "_capital_skips": capital_skips,
                   "_max_worst_case_dd": max_worst_case_dd,
                   "_kill_switch_reason": kill_switch_reason,
                   "_markets_skipped_unqualified": markets_skipped_unqualified,
                   "_markets_total": len(ordered),
                   "_markets_with_orders": markets_with_orders,
                   "_markets_with_fills": markets_with_fills,
                   "_markets_with_resolution": markets_with_resolution,
                   "_kill_switch": kill_switch or peak - cash >= 6.0})
    return trades


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    rec = sub.add_parser("record")
    rec.add_argument("--output", default="data/market_data.jsonl")
    rec.add_argument("--assets", default="", help="comma list, e.g. BTC,ETH (default all)")
    rec.add_argument("--duration", type=float, default=0.0, help="seconds (0 = forever)")
    rec.add_argument("--bucket", type=float, default=1.0, help="book snapshot cadence in seconds")
    rec.add_argument("--max-mb", type=float, default=20000.0, help="stop cleanly after this many MB")
    rep = sub.add_parser("report")
    rep.add_argument("--input", default="data/market_data.jsonl")
    rep.add_argument("--latency-ms", type=int, default=DEFAULT_LATENCY_MS)
    rep.add_argument("--days", type=int, default=14)
    rep.add_argument("--seed", type=int, default=41)
    rep.add_argument("--trades-out", default="results/trades.csv")
    args = parser.parse_args()
    if args.command == "record":
        sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
        from poly5m.ws_collector import record

        record(args.output, args.assets, args.duration, 45.0, args.bucket, args.max_mb)
    else:
        print("Report: run backtest_rigorous.py instead.")


if __name__ == "__main__":
    main()
