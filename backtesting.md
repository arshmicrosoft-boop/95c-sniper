# Backtest and live-readiness standard

This document defines the qualification checks printed by
`backtest/backtest_rigorous.py`. A passing backtest is necessary, but it does not
by itself enable live orders. The script intentionally hard-disables live order
submission until the strategy and operational safety checks below are satisfied.

## Data requirements

- Use recorded Polymarket CLOB order books and timestamped trades for the exact
  BTC, ETH, SOL, XRP, and DOGE 5-minute markets being evaluated.
- Use official market resolution to score winners. Binance spot candles may be
  used as an independent lead/lag feature; they are not a substitute for CLOB
  history, fills, or Polymarket settlement.
- Keep immutable training snapshots. Select parameters on training data only.
- Collect a separate 7–14 day OOS file after the training period. It must be
  strictly later and share no market windows with training data.
- Keep all assets in the same 5-minute window together for bootstrap,
  walk-forward, drawdown, and strided comparisons.
- Treat queue-aware replay fills as estimates. A fill requires a fresh,
  timestamped SELL print at or below the resting bid after simulated submit
  latency and after visible queue ahead is consumed. A book price crossing
  alone is not a fill.

## Qualification gates

The rigorous runner must report every gate as `PASS`; `INSUFFICIENT`, `FAIL`,
or missing evidence blocks live readiness. The single-strategy overlap check is
reported as `N/A` and is not counted in the pass denominator.

| Gate | Requirement |
| --- | --- |
| Minimum evidence | At least 48 qualified filled trades across at least 48 distinct 5-minute windows. |
| Independent OOS | At least 48 OOS trades across 48 windows, in a strictly later non-overlapping period, and positive net PnL in at least 3 of 4 chronological OOS quartiles. |
| Block sign-flip | p-value below 0.05 using the runner's 12-window blocks. |
| Binance lead check | Lead rate below 50%, or win rate above 54% with counter-lead win rate at least 50%. |
| Inverted placebo | Inverted win rate below 40%. |
| Cost/latency stress | Positive net PnL with doubled slippage, 25 bp fee, 500 ms extra latency, and 20% fewer fills. |
| Drawdown | Closed-trade and worst-case committed-exposure drawdown each remain strictly below the $6 kill-switch; the replay must not trigger that switch. |
| Parameter plateau | At least 4 of the 6 thresholds from $0.70 through $0.95 are profitable on training data. |
| Fill-rate stress | Positive net PnL when the simulated fill rate is cut to 50%. |
| Strided sample | Every-other-window sample has positive net PnL, at least 24 trades/windows, win-rate delta at most 5 percentage points, and drawdown at most $6. |
| Bootstrap interval | Cluster bootstrap 95% win-rate lower bound exceeds the configured breakeven rate (95% at a $0.95 entry with zero fee). |
| Losing streak | Maximum consecutive losing 5-minute windows is at most 3. |
| Walk-forward decay | Four chronological training quartiles are available and the runner's measured decay is at most 25%. |

Do not tune against OOS results. If a gate is missing because the sample is too
small, gather more data; do not treat `INSUFFICIENT` as a pass.

## Run the evaluator

From the repository root in PowerShell, first make an immutable snapshot of the
training recorder output. Use a distinct filename for every snapshot and never
overwrite a file used by a prior report:

```powershell
$stamp = Get-Date -Format 'yyyy-MM-dd_HHmmss'
Copy-Item .\data\market_data_train_YYYY-MM-DD.jsonl ".\data\market_data_train_snapshot_$stamp.jsonl"
```

Run the complete training evaluation and, only when a later OOS dataset exists,
include it explicitly:

```powershell
python .\backtest\backtest_rigorous.py `
  --input .\data\market_data_train_snapshot.jsonl `
  --oos-input .\data\market_data_oos.jsonl `
  --days 14 `
  --out .\results\rigorous_report.json
```

The runner must print the input path, sample sizes, baseline and stress metrics,
threshold sweep, and every qualification gate. Keep the JSON report beside the
snapshot and record the exact filenames in `backtest/BACKTEST_AUDIT.md`.

## Additional live operational checks

Before live orders can be considered, all of the following must also be
verified against current code and the production account:

- The bot reconciles complete balances, positions, and paginated open orders at
  startup and after uncertain submit/cancel outcomes.
- Filled positions, open bids, and ambiguous orders remain reserved across
  market-window rollover and process restart; exposure does not reset just
  because a 5-minute window ends.
- Actual fills, fees, settlements, and realized PnL are durably recorded and
  reconciled with authoritative account data. The session-loss limit uses that
  data and halts entries on uncertainty.
- Orders cannot remain live after their target market closes, including when
  the process crashes or loses network access. A best-effort cancel or
  process-local timer does not satisfy this requirement.
- The actual exchange package and production order semantics are pinned and
  contract-tested. A mocked SDK response or local-server example is not proof
  that production accepts the intended expiration.
- The dashboard and risk controls run independently of slow book/strike HTTP
  calls. Order submission, cancellation, and kill-switch paths have regression
  coverage.
- At least two consecutive weeks of current-source dry-run observations match
  the replay's market selection, order logic, fill model, and resolution rules.
- `DRY_RUN=true` remains the committed/default configuration until the
  empirical and operational gates above all pass in a reviewed release.

## Current state

The latest replay and known blockers are recorded in
[`backtest/BACKTEST_AUDIT.md`](backtest/BACKTEST_AUDIT.md). A failed or
undersized current sample is a no-go, even if a historical report claimed a
high win rate.
