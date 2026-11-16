# Backtest Audit — Reconciliation, Fill Model, and Validation Plan

## Status and use

This audit describes limitations in the replay model; it does not validate a strategy or qualify the live bot. A rolling recorded CLOB dataset exists, but it is still far too small for qualification and there is no separate later OOS dataset. The bot remains hard-locked to dry-run.

**Latest rigorous replay performed (2026-11-13 12:05 local):** immutable snapshot `data/market_data_train_snapshot_2026-11-13_1204.jsonl` is 109.8 MB. The 0.95 baseline remains **7 trades across 6 windows: 6 wins, 1 loss, 85.71% WR, -$3.9605 net PnL, 6.31% modeled fill rate**, and **$9.41 worst-case exposure drawdown**, which triggered the simulated $6 kill switch. The additional capture since 11:35 added no matched trades and diluted fill rate. The threshold plateau remains unprofitable, and no separate OOS dataset exists. The evaluator reports **0/13 gates passed; DATASET_GATES_FAIL — not ready for live**. The result remains insufficient and contradicts the old claimed profitability. The recorder is still running; evaluate future data as later immutable snapshots and keep OOS separate.

## 1. Historical 0.95 headline vs. sweep row

An old report contains two inconsistent 0.95 summaries: 1,236 trades / 98.54% WR / +$228.49 in a headline and 1,149 trades / 97.48% WR / +$151.54 in a sweep row. Neither number is supported by the current recorded-data snapshot, and the historical input dataset is not present for reproducing those figures. Do not present either as a validated result. Use a newly generated report tied to its exact input file; the latest snapshot result is recorded above and is explicitly insufficient evidence.

## 2. How modeled queue fills work (`run_backtest` in `backtest.py`)

- **Signal:** within the final 60 seconds, the selected side must satisfy the configured ask threshold, decided-side bid floor, and opposite-side bid ceiling. The strongest qualifying ask wins.
- **Target and size:** target price follows `compute_target`; desired notional is raised to the exchange minimum share count, then rejected if it exceeds the configured hard order cap.
- **Queue:** visible depth at or above the target price is counted as queue ahead when the order becomes live.
- **Fill:** only a timestamped, clock-synchronized Polymarket SELL print for the selected token, after the order is live and before cancellation completes, can match. Prints at or below the limit consume queue. A book-only price move cannot create a fill. Stressed replays can additionally apply a stochastic fill-rate multiplier.
- **Cutoffs:** no new submissions inside the 15-second soft cutoff; cancellation begins at the 10-second hard cutoff and fills during configured cancel latency remain possible only before cancellation becomes effective.
- **Ask-drop guard:** a >=2c ask drop pauses a new submission for one replay poll.

**Limits:** visible depth cannot reveal hidden orders or precise queue priority. Latency, cancellation, and stochastic fill-rate parameters are approximations, not a counterfactual exchange queue. A replay cannot prove that a specific maker order would have filled, so replay fill rates and PnL remain estimates.

## 3. Out-of-sample validation (not yet run — no later dataset available)

Required: a separate, later 7–14 day recorded CLOB dataset (`data/market_data_oos.jsonl`) not used
for any parameter selection. Keep the training period in a separate file and run:

    python backtest/backtest_rigorous.py --input data/market_data_train.jsonl --oos-input data/market_data_oos.jsonl --days 14 --out results/rigorous_report.json

The evaluator requires OOS windows to be strictly later and non-overlapping, and requires at least
48 qualified trades across 48 windows before it can pass the OOS gate. Do not tune the threshold on
this period. The threshold sweep is reported on training data; OOS is evaluated only at the fixed
baseline settings.

## 4. Cost stress (implemented)

`run_backtest` now accepts `extra_cost_per_share` (dollars/share) added to entry cost. The rigorous
script prints a COST STRESS SWEEP for +0.5¢ and +1.0¢ per share across all thresholds, plus
win rate and whether net PnL stays positive. Re-run after obtaining data.

## 5. Fill rate reported separately (implemented)

The sweep table now includes a `fillRate` column (fills / orders). Compare fill rate to win rate:
a high win rate with low fill rate is not deployable edge.

## 6. Independence check (implemented; evidence still required)

5-minute windows are contiguous and may share underlying autocorrelation. To check, re-run the
sweep on a strided subset (e.g., every other window, or windows spaced >= 10 min apart) and
compare win rate / PnL / drawdown. The rigorous evaluator supports `--stride N` and reports the strided result alongside the baseline. A passing implementation test is not evidence that the strategy passes; the recorded dataset must still contain enough independent trades for the comparison.

## 7. Minimum evidence before moving from dry-run to live

Do NOT recommend a live threshold until ALL of the following hold on out-of-sample data:

1. Net PnL > 0 under +1.0¢/share cost stress for at least 3 of the 9 thresholds in 0.70–0.80.
2. Fill rate reported and >= 60% at the chosen threshold.
3. Win rate bootstrap 95% CI lower bound > breakeven at chosen threshold.
4. Max drawdown <= $6 kill-switch on the OOS period.
5. Max lose streak <= 3.
6. Walk-forward: >= 3 of 4 quartiles positive net PnL, decay <= 25%.
7. Block sign-flip p < 0.05 (signal not noise).
8. Inverted (placebo) WR < 40%.
9. Cost-stress (+1.0¢) still positive.
10. No overlapping-window inflation: strided subset reproduces the conclusion.
11. Queue-aware fill model: bid at best bid or better, explicit queue priority, no post-cutoff fills,
    no fills when price jumps through without a print.
12. At least 2 consecutive weeks of dry-run live (paper) data matching backtest assumptions.

Until then: keep the bot in dry-run. Treat 0.70–0.80 as the investigation range, not a setting.

## 8. Live order-lifetime blocker

The repository pins `polymarket-client==0.18.0`. Its limit-order helper requires the encoded GTD expiration timestamp at least 180 seconds ahead; the bot adds 30 seconds of headroom. Polymarket's 60-second GTD security threshold means an order intended to expire at market close must encode `market_close + 60`. That requires posting with at least 150 seconds left in the 300-second market, while this strategy enters only in the final 60 seconds. `_safe_market_gtd_expiration()` includes that threshold and fails closed in the entry window. The heartbeat watchdog is API-key-wide and its timeout cancel is best-effort, so it is not a substitute for an exchange-enforced order lifetime. Live order placement remains hard-disabled; do not remove that lock to work around this blocker.

An alternate path was investigated but not adopted: Polymarket's [legacy `py-clob-client-v2` repository](https://github.com/Polymarket/py-clob-client-v2) contains a short-GTD example, but the project now marks that package deprecated and directs users to the unified SDK. The example uses a local CLOB host, so it does not prove that the production service accepts a short-lived order. Polymarket's [order-pattern guidance](https://github.com/Polymarket/agent-skills/blob/main/order-patterns.md) documents the 60-second security threshold and `now + 60 + N` encoding. Keep the production order-lifetime gate until the supported unified SDK or an officially verified production path can encode and confirm expiry at market close; do not bypass SDK validation based only on the legacy example.

## 9. Runtime and dashboard observations

- The earlier bot launched at 10:36 local used stale source. Its log was preserved as `logs/sniper_session_stale_2026-11-13_1144.log`; its paper state was process-local and it has been stopped. That old log has second-resolution timestamps and no process IDs, so same-second order/critical messages do not prove event ordering.
- A current-source dry run started at 11:58:01 (PID 13440) and ended at about 12:00:56. Its PID-tagged log shows 6 simulated BUY submissions, no matched fills, and no risk-halt events. Its shutdown scoreboard showed 4 signals, 6 order attempts, 0 fills, and 132 no-signal polls. This is a short paper session, not the required two-week observation.
- The shutdown dashboard exposed a metric error: `signal→order 150%` counted repeated reprices in its numerator. Current source labels this as `orders/signal` and displays a ratio, while `fill/order` remains the fill percentage.
- The current paper process was restarted at 12:02:46 (PID 13740) with `--dry-run`; its startup record confirms the PID. `.env` remains `DRY_RUN=true`. It reads public market data and keeps paper orders in process memory only; it does not submit signed account orders.
