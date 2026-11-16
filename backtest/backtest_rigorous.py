"""Rigorous gate-check backtest for the 95-cent sniper.

Runs baseline + stress + fill-rate stress + threshold plateau on recorded
Polymarket CLOB data and prints PASS/FAIL for every gate in backtesting.md.
Settlement uses Polymarket's recorded winning token (Chainlink), not Binance.
"""

from __future__ import annotations

import argparse
import json
import math
import random
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import backtest as bt

BREAKEVEN = 0.95
BANKROLL = 10.0
KILL_SWITCH = 6.0
MIN_EVIDENCE_TRADES = 48
MIN_EVIDENCE_WINDOWS = 48


def assess_oos_evidence(metrics, *, later_and_disjoint):
    """Return a fail-closed OOS gate status and an auditable reason."""
    if not later_and_disjoint:
        return "INSUFFICIENT", "a separate later, non-overlapping OOS dataset is required"
    if metrics is None:
        return "INSUFFICIENT", "OOS replay metrics are unavailable"
    if (metrics.get("n", 0) < MIN_EVIDENCE_TRADES
            or metrics.get("sample_windows", 0) < MIN_EVIDENCE_WINDOWS):
        return "INSUFFICIENT", (
            f"OOS trades={metrics.get('n', 0)}; "
            f"windows={metrics.get('sample_windows', 0)}; requires "
            f">={MIN_EVIDENCE_TRADES} trades and >= {MIN_EVIDENCE_WINDOWS} windows"
        )
    positives = metrics.get("positive_windows", 0)
    return ("PASS" if positives >= 3 else "FAIL",
            f"{positives}/4 positive OOS quartiles")


def validate_oos_period(train_dataset, oos_dataset):
    train_starts = {
        entry["meta"].get("start_ms") for entry in train_dataset.values()
        if entry["meta"].get("start_ms") is not None
    }
    oos_starts = [
        entry["meta"].get("start_ms") for entry in oos_dataset.values()
        if entry["meta"].get("start_ms") is not None
    ]
    if not oos_starts:
        return False, "OOS file contains no dated market windows"
    if not train_starts:
        return False, "training file contains no dated market windows"
    overlap = train_starts.intersection(oos_starts)
    if overlap:
        return False, f"OOS file overlaps training data ({len(overlap)} shared windows)"
    if min(oos_starts) <= max(train_starts):
        return False, "OOS data is not strictly later than the training period"
    return True, "separate, later, non-overlapping period verified"


def passes_lead_gate(metrics):
    return (
        metrics["lead_rate"] is not None and metrics["lead_rate"] < 0.5
    ) or (
        metrics["wr"] > 0.54
        and metrics["counter_lead_n"] > 0
        and metrics["counter_lead_wr"] is not None
        and metrics["counter_lead_wr"] >= 0.5
    )


def passes_drawdown_gate(metrics, limit=KILL_SWITCH):
    """Require both realized and committed worst-case drawdown to stay below limit."""
    return (
        metrics.get("n", 0) > 0
        and metrics.get("max_dd", float("inf")) < limit
        and metrics.get("max_worst_case_dd", float("inf")) < limit
        and not metrics.get("kill_switch", True)
    )


def bootstrap_wr_ci(trades, iters=10000, seed=7):
    rng = random.Random(seed)
    by_window = {}
    for trade in trades:
        by_window.setdefault(trade["start_ms"], []).append(bool(trade["won"]))
    windows = list(by_window.values())
    if not windows:
        return None, None
    samples = []
    for _ in range(iters):
        sample = [rng.choice(windows) for _ in range(len(windows))]
        wins = sum(sum(window) for window in sample)
        total = sum(len(window) for window in sample)
        samples.append(wins / total if total else 0.0)
    samples.sort()
    return samples[int(0.025 * iters)], samples[int(0.975 * iters)]


def summarize_extra(trades, aux):
    t = [x for x in trades if "net_pnl" in x]
    n = len(t)
    wins = sum(bool(x["won"]) for x in t)
    wr = wins / n if n else 0.0
    inverted_wr = (n - wins) / n if n else 0.0
    # lead rate = agreement with Binance direction among trades with that info
    with_bin = [x for x in t if x.get("binance_up") is not None]
    lead_rate = (sum((x["side"] == "UP") == x["binance_up"] for x in with_bin) / len(with_bin)) if with_bin else None
    # counter-lead trades: selected side disagrees with Binance direction
    counter = [x for x in with_bin if (x["side"] == "UP") != x["binance_up"]]
    counter_wr = (sum(bool(x["won"]) for x in counter) / len(counter)) if counter else None
    # bootstrap CI
    blo, bhi = bootstrap_wr_ci(t)
    # block sign-flip (reuse bt)
    by_window = {}
    for trade in sorted(t, key=lambda row: row["start_ms"]):
        by_window.setdefault(trade["start_ms"], 0.0)
        by_window[trade["start_ms"]] += 1.0 if trade["won"] else -1.0
    window_starts = sorted(by_window)
    outcomes = [by_window[key] for key in window_starts]
    block_z, block_p = None, None
    if len(outcomes) >= 48:
        bs = 12
        blocks = [sum(outcomes[i:i + bs]) for i in range(0, len(outcomes) - bs + 1, bs)]
        observed = sum(blocks)
        rng = random.Random(781)
        perm = [sum(v * rng.choice((-1, 1)) for v in blocks) for _ in range(10000)]
        extreme = sum(abs(v) >= abs(observed) for v in perm)
        block_p = (extreme + 1) / 10001
        var = sum(v * v for v in perm) / len(perm)
        block_z = observed / math.sqrt(var) if var > 0 else 0.0
    # Walk-forward partitions keep all assets from one 5-minute interval together.
    ordered = sorted(t, key=lambda x: x["start_ms"])
    by_start_trades = {}
    for trade in ordered:
        by_start_trades.setdefault(trade["start_ms"], []).append(trade)
    start_groups = [by_start_trades[start] for start in sorted(by_start_trades)]
    wf = None
    if len(start_groups) >= 4:
        windows = [
            [trade for group in start_groups[i * len(start_groups) // 4:(i + 1) * len(start_groups) // 4]
             for trade in group]
            for i in range(4)
        ]
        wf = []
        for i, w in enumerate(windows, 1):
            net = sum(x["net_pnl"] for x in w)
            winsw = sum(bool(x["won"]) for x in w)
            wf.append({"w": i, "n": len(w), "wins": winsw, "wr": winsw / len(w) if w else 0.0, "net": net})
    positive_windows = sum(1 for w in (wf or []) if w["net"] > 0)
    mean_pnl = (sum(w["net"] for w in (wf or [])) / len(wf)) if wf else 0.0
    decay = ((mean_pnl - (wf[-1]["net"] if wf else 0)) / abs(mean_pnl)) if (wf and mean_pnl > 0) else None
    # Losing streak and drawdown use the aggregate result per 5-minute timestamp;
    # this avoids arbitrary ordering among simultaneous crypto outcomes.
    window_pnl = {
        start: sum(row["net_pnl"] for row in rows)
        for start, rows in by_start_trades.items()
    }
    streak = max_streak = 0
    for start in sorted(window_pnl):
        streak = 0 if window_pnl[start] >= 0 else streak + 1
        max_streak = max(max_streak, streak)
    # max dd
    equity = peak = max_dd = 0.0
    for start in sorted(window_pnl):
        equity += window_pnl[start]
        peak = max(peak, equity)
        max_dd = max(max_dd, peak - equity)
    return {
        "n": n, "wins": wins, "losses": n - wins, "wr": wr,
        "sample_windows": len(start_groups),
        "net_pnl": sum(x["net_pnl"] for x in t),
        "fees": sum(x["fees"] for x in t),
        "slippage": sum(x["slippage"] for x in t),
        "max_dd": max_dd, "max_lose_streak": max_streak,
        "inverted_wr": inverted_wr,
        "lead_rate": lead_rate,
        "counter_lead_wr": counter_wr,
        "counter_lead_n": len(counter),
        "bootstrap_lo": blo, "bootstrap_hi": bhi,
        "block_z": block_z, "block_p": block_p,
        "walk_forward": wf, "positive_windows": positive_windows,
        "decay": decay,
        "capital_skips": aux.get("_capital_skips", 0),
        "max_worst_case_dd": aux.get("_max_worst_case_dd", 0.0),
        "kill_switch_reason": aux.get("_kill_switch_reason"),
        "markets_total": aux.get("_markets_total", aux.get("_markets_with_orders", 0) + aux.get("_capital_skips", 0)),
        "markets_traded": aux.get("_markets_with_fills", aux.get("_markets_traded", 0)),
        "markets_resolved": aux.get("_markets_with_resolution", 0),
        "markets_skipped_unqualified": aux.get("_markets_skipped_unqualified", 0),
        "fill_rate": (aux.get("_markets_with_fills", 0) / aux.get("_markets_with_orders", 1)) if aux.get("_markets_with_orders") else None,
        "kill_switch": aux.get("_kill_switch", False),
        "bankroll_end": aux.get("_bankroll_end", BANKROLL),
    }


def run_all(args):
    data_path = Path(args.input)
    if not data_path.exists():
        print(f"ERROR: data file not found: {data_path}")
        print("Record real CLOB data first: python backtest.py record --output data/market_data.jsonl")
        sys.exit(1)

    dataset = bt.load_dataset(data_path)
    replay_sizing = {
        "target_notional_usd": args.target_notional_usd,
        "max_order_notional_usd": args.max_order_notional_usd,
    }

    def replay(*replay_args, **replay_kwargs):
        replay_kwargs.update(replay_sizing)
        return bt.run_backtest(*replay_args, **replay_kwargs)
    oos_path = Path(args.oos_input) if args.oos_input else None
    oos_dataset = None
    oos_metrics = None
    oos_validation_note = "No separate later OOS dataset supplied"
    oos_is_later_and_disjoint = False
    if oos_path is not None:
        if not oos_path.exists():
            print(f"ERROR: OOS data file not found: {oos_path}")
            sys.exit(1)
        if oos_path.resolve() == data_path.resolve():
            print("ERROR: --oos-input must be a separate file from --input")
            sys.exit(2)
        oos_dataset = bt.load_dataset(oos_path)
        oos_is_later_and_disjoint, oos_validation_note = validate_oos_period(
            dataset, oos_dataset,
        )

    # Baseline
    base_trades = replay(data_path, args.latency_ms, 1.0, 0.0, 1.0, args.seed,
                         days=args.days, dataset=dataset)
    base_aux = next((x for x in base_trades if "_bankroll_end" in x), {})
    base_m = summarize_extra(base_trades, base_aux)

    if oos_dataset is not None and oos_is_later_and_disjoint:
        oos_trades = replay(
            oos_path, args.latency_ms, 1.0, 0.0, 1.0, args.seed,
            days=args.days, dataset=oos_dataset,
        )
        oos_aux = next((x for x in oos_trades if "_bankroll_end" in x), {})
        oos_metrics = summarize_extra(oos_trades, oos_aux)

    strided_trades = replay(
        data_path, args.latency_ms, 1.0, 0.0, 1.0, args.seed,
        days=args.days, dataset=dataset, stride=args.stride,
    )
    strided_aux = next((x for x in strided_trades if "_bankroll_end" in x), {})
    strided_m = summarize_extra(strided_trades, strided_aux)

    # Stress: latency+500, slip x2, 25bp fee, fill rate -20%
    stress_trades = replay(data_path, args.latency_ms + 500, 2.0, 0.0025, 0.8, args.seed,
                           days=args.days, dataset=dataset)
    stress_aux = next((x for x in stress_trades if "_bankroll_end" in x), {})
    stress_m = summarize_extra(stress_trades, stress_aux)

    # Fill-rate stress: 50% fills (gate 8)
    # run_backtest doesn't expose fill_rate param in signature? it does: fill_rate
    fill50_trades = replay(data_path, args.latency_ms, 1.0, 0.0, 0.5, args.seed,
                           days=args.days, dataset=dataset)
    fill50_aux = next((x for x in fill50_trades if "_bankroll_end" in x), {})
    fill50_m = summarize_extra(fill50_trades, fill50_aux)

    # Threshold plateau sweep
    prices = [round(x / 100, 2) for x in range(55, 100, 5)]
    sweep = []
    for p in prices:
        tr = replay(data_path, args.latency_ms, 1.0, 0.0, 1.0, args.seed,
                    days=args.days, threshold=p, cap=p, dataset=dataset)
        m = summarize_extra(tr, next((x for x in tr if "_bankroll_end" in x), {}))
        sweep.append((p, m))

    # ---- Print report ----
    print("=" * 78)
    print("RIGOROUS 95-CENT SNIPER BACKTEST — REAL RECORDED CLOB DATA")
    print("=" * 78)
    print(
        f"Input: {data_path} | days={args.days} | seed={args.seed} "
        f"| latency={args.latency_ms}ms | target=${args.target_notional_usd:.2f} "
        f"| max order=${args.max_order_notional_usd:.2f}"
    )
    print(f"Recorded markets: {len(dataset)} | with resolution: {sum(1 for v in dataset.values() if any((r.get('event',{}).get('event_type') or r.get('event',{}).get('type'))=='market_resolved' for r in v['events']))}")
    print()

    def show(label, m):
        print(f"--- {label} ---")
        print(f"Trades: {m['n']} | Wins: {m['wins']} | Losses: {m['losses']} | WR: {m['wr']:.2%}")
        print(f"Net PnL: ${m['net_pnl']:+.4f} | Fees: ${m['fees']:.4f} | Slippage: ${m['slippage']:.4f}")
        print(f"Closed-trade DD: ${m['max_dd']:.4f} | Worst-case exposure DD: ${m['max_worst_case_dd']:.4f} | Max lose streak: {m['max_lose_streak']} | Capital skips: {m['capital_skips']}")
        print(f"Inverted (placebo) WR: {m['inverted_wr']:.2%}")
        lr = "n/a" if m['lead_rate'] is None else f"{m['lead_rate']:.2%}"
        cl = "n/a" if m['counter_lead_wr'] is None else f"{m['counter_lead_wr']:.2%}"
        print(f"Lead rate (Binance agreement): {lr} | counter-lead n={m['counter_lead_n']} WR={cl}")
        print(f"Bootstrap 95% CI: [{m['bootstrap_lo']:.2%}, {m['bootstrap_hi']:.2%}]" if m['bootstrap_lo'] is not None else "Bootstrap CI: n/a")
        print(f"Block sign-flip: Z={m['block_z']:.3f} p={m['block_p']:.4f}" if m['block_p'] is not None else "Block sign-flip: unavailable (<48 trades)")
        if m['walk_forward']:
            print("Walk-forward (chronological quartiles):")
            for w in m['walk_forward']:
                print(f"  W{w['w']}: n={w['n']:4d} wins={w['wins']:4d} WR={w['wr']:.2%} net=${w['net']:+.4f}")
            print(f"  Positive windows: {m['positive_windows']}/4 | decay: {m['decay']:.2%}" if m['decay'] is not None else f"  Positive windows: {m['positive_windows']}/4")
        print(f"Fill rate: {m['fill_rate']:.2%}" if m['fill_rate'] is not None else "Fill rate: n/a")
        print(f"Markets: {m['markets_total']} input | {m['markets_skipped_unqualified']} skipped (unqualified) | "
              f"{m['markets_traded']} filled")
        print(f"Kill-switch triggered: {'YES' if m['kill_switch'] else 'no'} | Ending cash: ${m['bankroll_end']:.4f}")
        if m["kill_switch_reason"]:
            print(f"Kill-switch reason: {m['kill_switch_reason']}")
        print()

    show("BASELINE (maker fee=0, queue-modeled fills)", base_m)
    show("STRESS (latency+500ms, slip x2, 25bp fee, fill rate -20%)", stress_m)
    show("FILL-RATE STRESS (50% fills)", fill50_m)
    if oos_metrics is not None:
        show("INDEPENDENT OOS (fixed baseline settings)", oos_metrics)
    else:
        print(f"Independent OOS: unavailable ({oos_validation_note})\n")

    print("--- THRESHOLD PLATEAU (maker fee=0) ---")
    print(f"{'price':>6} {'trades':>7} {'wins':>6} {'WR':>7} {'fillRate':>9} {'netPnL':>10} {'maxDD':>8}")
    for p, m in sweep:
        fr = "n/a" if m.get('fill_rate') is None else f"{m['fill_rate']:.0%}"
        print(f"{p:>6.2f} {m['n']:>7d} {m['wins']:>6d} {m['wr']:>6.2%} {fr:>9} ${m['net_pnl']:>8.2f} ${m['max_dd']:>6.2f}")
    print()

    # Conservative cost stress: +0.5c and +1.0c effective entry cost per share
    print("--- COST STRESS SWEEP (+0.5c / +1.0c per share) ---")
    print(f"{'price':>6} {'netPnL@0c':>11} {'netPnL@+0.5c':>13} {'netPnL@+1.0c':>13} {'pos@+1.0c':>10}")
    for p, _ in sweep:
        tr0 = replay(data_path, args.latency_ms, 1.0, 0.0, 1.0, args.seed,
                     days=args.days, threshold=p, cap=p, dataset=dataset,
                     extra_cost_per_share=0.0)
        tr5 = replay(data_path, args.latency_ms, 1.0, 0.0, 1.0, args.seed,
                     days=args.days, threshold=p, cap=p, dataset=dataset,
                     extra_cost_per_share=0.005)
        tr10 = replay(data_path, args.latency_ms, 1.0, 0.0, 1.0, args.seed,
                      days=args.days, threshold=p, cap=p, dataset=dataset,
                      extra_cost_per_share=0.010)
        m0 = summarize_extra(tr0, next((x for x in tr0 if "_bankroll_end" in x), {}))
        m5 = summarize_extra(tr5, next((x for x in tr5 if "_bankroll_end" in x), {}))
        m10 = summarize_extra(tr10, next((x for x in tr10 if "_bankroll_end" in x), {}))
        pos = "YES" if m10['net_pnl'] > 0 else "NO"
        print(f"{p:>6.2f} ${m0['net_pnl']:>9.2f} ${m5['net_pnl']:>11.2f} ${m10['net_pnl']:>11.2f} {pos:>10}")
    print()

    # ---- GATES ----
    print("=" * 78)
    print("QUALIFICATION GATES (backtesting.md)")
    print("=" * 78)
    gates = []

    def gate(name, cond, note=""):
        status = "PASS" if cond else "FAIL"
        gates.append((name, status, note))
        print(f"[{status}] {name}" + (f"  -- {note}" if note else ""))

    def evidence_gate(name, cond, note=""):
        status = ("PASS" if cond else "FAIL") if evidence_sufficient else "INSUFFICIENT"
        gates.append((name, status, note))
        print(f"[{status}] {name}" + (f"  -- {note}" if note else ""))

    evidence_sufficient = (
        base_m["n"] >= MIN_EVIDENCE_TRADES
        and base_m["sample_windows"] >= MIN_EVIDENCE_WINDOWS
    )

    evidence_gate(
        "0. Minimum evidence (>=48 qualified trades across >=48 windows)",
        base_m["n"] >= 48 and base_m["sample_windows"] >= 48,
        f"trades={base_m['n']}; windows={base_m['sample_windows']}",
    )

    # This must use a separate later dataset, never training-period quartiles.
    oos_status, oos_note = assess_oos_evidence(
        oos_metrics, later_and_disjoint=oos_is_later_and_disjoint,
    )
    if oos_status == "PASS":
        gate("1. Positive net PnL in >=3/4 independent OOS quartiles", True, oos_note)
    elif oos_status == "FAIL":
        gate("1. Positive net PnL in >=3/4 independent OOS quartiles", False, oos_note)
    else:
        gates.append(("1. Positive net PnL in >=3/4 independent OOS quartiles", "INSUFFICIENT", oos_note))
        print(f"[INSUFFICIENT] 1. Positive net PnL in >=3/4 independent OOS quartiles  -- {oos_note}")

    # 2. Block sign-flip significant
    if base_m["block_p"] is None:
        evidence_gate("2. Block sign-flip p < 0.05", False, "unavailable (<48 trades)")
    else:
        evidence_gate("2. Block sign-flip p < 0.05", base_m["block_p"] < 0.05,
                      f"p={base_m['block_p']:.4f}")

    # 3. Lead rate < 50% OR continuation WR > 54% with counter-lead WR >= 50%
    evidence_gate("3. Lead rate <50% OR (WR>54% & counter-lead WR>=50%)",
                  passes_lead_gate(base_m),
                  f"lead={base_m['lead_rate']}, WR={base_m['wr']:.2%}, "
                  f"counter-lead n={base_m['counter_lead_n']} WR={base_m['counter_lead_wr']}")

    # 4. Inverted (placebo) WR significantly lower than base (< 40%)
    evidence_gate("4. Inverted/placebo WR < 40%", base_m["n"] > 0 and base_m["inverted_wr"] < 0.40,
                  f"inverted WR={base_m['inverted_wr']:.2%}")

    # 5. Survive stress with positive net PnL
    evidence_gate("5. Survive cost stress (slip x2 + 25bp + latency+500 + fill -20%)",
                  stress_m["n"] > 0 and stress_m["net_pnl"] > 0,
                  f"stress net=${stress_m['net_pnl']:+.4f}")

    # 6. Max DD <= $6 kill-switch
    risk_dd_ok = passes_drawdown_gate(base_m)
    evidence_gate(
        "6. Closed and worst-case exposure drawdown stay below $6; no kill-switch",
        risk_dd_ok,
        f"closedDD=${base_m['max_dd']:.4f}; "
        f"worstCaseDD=${base_m['max_worst_case_dd']:.4f}; "
        f"killSwitch={'YES' if base_m['kill_switch'] else 'no'}",
    )

    # 7. Parameter plateau (not isolated spike)
    profitable_neighbors = sum(1 for p, m in sweep if p >= 0.70 and m["net_pnl"] > 0)
    evidence_gate("7. Parameter plateau (>=4 of 0.70-0.95 profitable)",
                  profitable_neighbors >= 4,
                  f"{profitable_neighbors}/6 profitable in 0.70-0.95")

    # 8. Fill rate 50% still profitable
    evidence_gate("8. Fill rate 50% still profitable", fill50_m["n"] > 0 and fill50_m["net_pnl"] > 0,
                  f"50%-fill net=${fill50_m['net_pnl']:+.4f}")

    # 9. Overlap < 30% — single strategy, N/A
    gates.append(("9. Cross-strategy overlap < 30%", "N/A", "single strategy"))
    print("[N/A] 9. Cross-strategy overlap < 30%  -- single strategy")

    stride_wr_delta = abs(base_m["wr"] - strided_m["wr"])
    stride_ok = (
        strided_m["n"] > 0
        and
        strided_m["net_pnl"] > 0
        and stride_wr_delta <= 0.05
        and strided_m["max_dd"] <= KILL_SWITCH
    )
    evidence_gate(
        "10. Strided time windows reproduce the baseline conclusion",
        stride_ok and strided_m["n"] >= 24 and strided_m["sample_windows"] >= 24,
        f"stride={args.stride}; windows={strided_m['sample_windows']}; "
        f"net=${strided_m['net_pnl']:+.2f}; WR delta={stride_wr_delta:.2%}; "
        f"maxDD=${strided_m['max_dd']:.2f}",
    )

    # Additional: bootstrap CI lower > breakeven
    if base_m["bootstrap_lo"] is not None:
        evidence_gate("A. Bootstrap CI lower > breakeven (95%)",
                      base_m["bootstrap_lo"] > BREAKEVEN,
                      f"CI lower={base_m['bootstrap_lo']:.2%}")
    else:
        evidence_gate("A. Bootstrap CI lower > breakeven (95%)", False, "unavailable (no trades)")

    # Additional: max lose streak <= 3
    evidence_gate("B. Max lose streak <= 3", base_m["n"] > 0 and base_m["max_lose_streak"] <= 3,
                  f"streak={base_m['max_lose_streak']}")

    # Additional: walk-forward decay <= 25%
    if base_m["decay"] is not None:
        evidence_gate("C. Walk-forward decay <= 25%", base_m["decay"] <= 0.25,
                      f"decay={base_m['decay']:.2%}")
    else:
        evidence_gate("C. Walk-forward decay <= 25%", False, "unavailable (fewer than four sample windows)")

    print()
    blocking = [g for g in gates if g[1] not in ("PASS", "N/A")]
    denominator = sum(1 for gate_row in gates if gate_row[1] != "N/A")
    passed = sum(1 for gate_row in gates if gate_row[1] == "PASS")
    insufficient = sum(1 for gate_row in gates if gate_row[1] == "INSUFFICIENT")
    print(f"Gates: {passed}/{denominator} PASS; {insufficient} insufficient")
    if blocking:
        print("BLOCKING GATES:")
        for name, status, note in blocking:
            print(f"  - [{status}] {name} ({note})")
        print("VERDICT: FAIL — not ready for live.")
    else:
        print("DATASET GATES: PASS — this does not certify the live bot or authorize live trading.")

    # save
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps({
        "baseline": base_m, "strided": {"stride": args.stride, **strided_m},
        "execution_config": {
            "target_notional_usd": args.target_notional_usd,
            "max_order_notional_usd": args.max_order_notional_usd,
            "latency_ms": args.latency_ms,
            "bankroll_usd": BANKROLL,
        },
        "oos": {"input": str(oos_path) if oos_path else None,
                "validation": oos_validation_note, "metrics": oos_metrics},
        "stress": stress_m, "fill50": fill50_m,
        "sweep": [{"price": p, **m} for p, m in sweep],
        "gates": [{"name": g[0], "status": g[1], "note": g[2]} for g in gates],
        "verdict": "DATASET_GATES_PASS" if not blocking else "DATASET_GATES_FAIL",
        "live_ready": False,
    }, indent=2, default=str))
    print(f"\nFull report saved: {out.resolve()}")


def main():
    parser = argparse.ArgumentParser(description="Rigorous gate-check backtest on recorded Polymarket CLOB data.")
    parser.add_argument("--input", default="data/market_data.jsonl")
    parser.add_argument("--oos-input", default=None,
                        help="separate, later, non-overlapping recorded CLOB dataset for independent validation")
    parser.add_argument("--days", type=int, default=14)
    parser.add_argument("--seed", type=int, default=41)
    parser.add_argument("--latency-ms", type=int, default=150)
    parser.add_argument("--target-notional-usd", type=float, default=1.0,
                        help="desired order notional before the exchange minimum-share floor")
    parser.add_argument("--max-order-notional-usd", type=float, default=5.0,
                        help="reject orders whose minimum-size-adjusted notional exceeds this cap")
    parser.add_argument("--stride", type=int, default=2,
                        help="use every Nth 5-minute start time for the independence check (default: 2)")
    parser.add_argument("--out", default="results/rigorous_report.json")
    args = parser.parse_args()
    run_all(args)


if __name__ == "__main__":
    main()
