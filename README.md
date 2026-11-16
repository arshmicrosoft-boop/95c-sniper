# 🎯 Polymarket 5-Minute Poly-Bid Sniper

> **A patient, post-only maker bot for BTC/ETH/SOL/XRP/DOGE 5-minute UP/DOWN markets.**
> Decided sides only. No chasing. No market orders. Ever.

[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)](#requirements)
[![Live mode locked](https://img.shields.io/badge/live-mode%20locked-red.svg)](#safety--qualification-gates)
[![Dry Run Default](https://img.shields.io/badge/dry--run-default-yellow.svg)](#safety)

---

## 🧠 Strategy in 60 seconds

Polymarket runs 5-minute BTC/ETH/SOL/XRP/DOGE UP/DOWN markets. Most of the time they're a coin flip. In the **final 60 seconds**, one side usually "decides" — its best ask climbs past **$0.95**. That's our signal.

We **do not** market-buy at 96¢. We **rest a passive BUY limit on the bid**, capped at **$0.95**, and let the book come to us. If filled at 95¢ and the side resolves to $1.00, that's **~5.26%** per win, maker-fee-free.

- One entry per market, per coin. Hold to expiry.
- Stand down if the side stops being decided (ask drops below 0.95).
- Stop opening bids at 15s remaining; cancel resting orders at 10s remaining.
- Dry-run does not claim fills, win rate, or PnL without trade-print and official-resolution data.
- Reconcile positions and open orders through Polymarket's current unified SDK (Data API v2); never double-submit.
- Live order placement stays hard-disabled until confirmed fills, official resolution, and realized loss limits are durably reconciled.

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                        5min_95_bid_sniper.py                        │
│  ┌──────────────┐  ┌──────────────┐  ┌────────────────────────┐     │
│  │ Market       │  │ Concurrent   │  │ Per-Coin State Machine │     │
│  │ Discovery    │→ │ Book Poller  │→ │  (favored side, order, │     │
│  │ (Gamma API)  │  │ (ThreadPool) │  │   entered, fills)      │     │
│  └──────────────┘  └──────────────┘  └────────────────────────┘     │
│         │                  │                      │                 │
│         ▼                  ▼                      ▼                 │
│   ┌──────────┐      ┌──────────┐         ┌──────────────┐           │
│  │ CLOB REST│      │ Order    │         │ Exposure Cap │           │
│  │ (books)  │      │ Manager  │         │ (global $)   │           │
│  └──────────┘      └──────────┘         └──────────────┘           │
└─────────────────────────────────────────────────────────────────────┘
         │                                    │
         ▼                                    ▼
   ┌──────────┐                       ┌──────────────┐
   │ nice_funcs│ (sizing, token IDs)   │  .env creds  │
   └──────────┘                       └──────────────┘
```

### Concurrency model
- **ThreadPoolExecutor** (`BOOK_WORKERS`) polls every discovered coin's UP/DOWN books in parallel.
- **Per-coin state dicts** (`market_states`, `market_books`) — no shared mutable order state across coins.
- **Global exposure cap** (`MAX_TOTAL_EXPOSURE_USD`) guards total resting notional across all coins.
- **Market rollover** cancels all unfilled orders atomically before re-discovering.

### Order lifecycle
```
IDLE → decided side detected → rest bid (post-only, GTD with expiry)
  → re-check every 1s → price drift? cancel+resubmit
  → fill detected from the CLOB order status → ENTERED (hold to expiry)
  → 15s no-new-entry → 10s cancel resting → CUTOFF
  → market rollover → cancel each known order ID → carry held-position exposure
```

### Safety layers
1. **Dry run default** — `DRY_RUN=true` unless explicitly disabled. No orders sent.
2. **Post-only** — every order is `post_only=True`; never crosses the spread.
3. **Price cap** — never bids above `MAX_BUY_PRICE` (default 95¢).
4. **Exposure cap** — resting plus filled notional ≤ `MAX_TOTAL_EXPOSURE_USD` (default $5), carried across market windows. A filled position stays reserved until authoritative inventory reconciliation proves the collateral is available again; this intentionally can stop further entries.
5. **Timeout-assumed-live** — if a POST times out, treat as potentially live and block duplicates.
6. **Cancel-and-confirm** — only release a reservation after the unified SDK confirms the exact order ID was canceled and the order status is terminal; `NOT_FOUND` remains unresolved.
7. **One entry per market** — `entered` flag prevents re-entry.
8. **Order lifetime is a live blocker** — Polymarket applies a 60-second GTD security threshold, so an order intended to expire at market close must encode an expiration timestamp 60 seconds after close. The pinned SDK requires that timestamp to be at least 180 seconds ahead, and the bot reserves another 30 seconds of headroom. That requires posting with at least 150 seconds remaining, but this strategy only enters in the final 60 seconds. The bot refuses live orders rather than allowing them to survive the market close. The API-key heartbeat is only a best-effort cancel-all backstop and does not replace a verified order-lifetime design.

---

## 📁 Project structure

```
poly/
├── 5min_95_bid_sniper.py   # live multi-coin bot (main entry point)
├── nice_funcs.py           # calculate_shares, get_token_id
├── backtest/
│   ├── backtest.py         # recorded-CLOB replay engine (queue-aware)
│   ├── backtest_rigorous.py# qualification harness with independent OOS gate
│   ├── real_data.py        # Binance kline + BS book model (model-based)
│   └── sniper_backtest.py  # Strike-Cross + 95c sniper (model-based)
├── requirements.txt
├── .env.example
└── README.md
```

---

## ⚙️ Configuration

Edit `.env` (copy from `.env.example`):

```dotenv
PRIVATE_KEY_AUG14=0xYOUR_PRIVATE_KEY
PUBLIC_KEY_AUG14=0xYOUR_POLYMARKET_WALLET_ADDRESS
API_KEY_AUG14=
API_SECRET_AUG14=
PASSPHRASE_AUG14=
DRY_RUN=true
TARGET_NOTIONAL_USD=1.0
MAX_ORDER_NOTIONAL_USD=5.0
MAX_TOTAL_EXPOSURE_USD=5.0
MAX_SESSION_LOSS_USD=8.0
MAX_POSITION_LOSS_USD=4.50
SOFT_ENTRY_CUTOFF_SEC=15
STOP_THRESHOLD_SEC=10
```

The repository pins `polymarket-client` (the current unified SDK). Older `py-clob-client-v2` and `web3` packages are not used by this bot.

Strategy constants in `5min_95_bid_sniper.py`:

| Setting | Default | Meaning |
|---|---:|---|
| `TARGET_NOTIONAL_USD` | `$1.00` | Desired notional before minimum-share rounding; actual order can be larger |
| `MAX_ORDER_NOTIONAL_USD` | `$5.00` | Hard maximum notional for one order; excess is rejected |
| `ENTRY_THRESHOLD` | `0.95` | Ask must be ≥ this to be "decided" |
| `MAX_BUY_PRICE` | `0.95` | Hard cap on bid price |
| `ENTRY_WINDOW_SEC` | `60` | Only act in final 60s |
| `SOFT_ENTRY_CUTOFF_SEC` | `15` | Stop opening new orders below this; existing orders are still managed |
| `STOP_THRESHOLD_SEC` | `10` | Cancel resting orders at/below this threshold |
| `ORDER_UPDATE_INTERVAL` | `1` | Re-check cadence (seconds) |
| `SIGNATURE_TYPE` | `2` | Must match the funded wallet; default is the configured AUG14 Safe wallet |
| `MAX_TOTAL_EXPOSURE_USD` | `5.0` | Global resting plus filled exposure cap |
| `MAX_SESSION_LOSS_USD` | `8.0` | Session loss ceiling; remaining loss capacity also caps resting and filled exposure |
| `MAX_POSITION_LOSS_USD` | `4.50` | Marked-loss alert/halt for new entries; does not exit held positions |

## Recorded-data qualification

The recorder writes local receive time separately from the exchange event time. Replay only credits a maker fill when a fresh SELL print occurred after the simulated order became live. It also applies one shared bankroll and the configured global exposure ceiling across overlapping crypto markets.

By default, replay uses only windows marked `qualified` by the recorder. A window qualifies only when all requested markets were discovered and resolved, no rows were dropped, no WebSocket reconnect occurred during the strategy's final 60-second entry window, and at least 90% of trade prints have usable timestamps after CLOB server-clock calibration. The recorder stores both the raw source time and the corrected local-clock time, plus the calibration offset and uncertainty. Freshness includes the uncertainty bound and requires that a print could not be more than five seconds old; simulated fills additionally require the print to be certainly later than order-live time. The report lists excluded windows. This intentionally makes stale or incomplete data reduce the sample instead of silently producing optimistic fills.

Capture a training period and a later, separate out-of-sample period (allow up to 20 GB for each 14-day file; actual size depends on event volume):

```powershell
# Record the training period first.
.\.venv\Scripts\python.exe poly5m\ws_collector.py --out data\market_data_train.jsonl --duration 1209600 --drain 600 --max-mb 20000
# After training finishes, record a later holdout period with no parameter tuning.
.\.venv\Scripts\python.exe poly5m\ws_collector.py --out data\market_data_oos.jsonl --duration 1209600 --drain 600 --max-mb 20000
```

Use `market_data_train.jsonl` for training/threshold investigation, then record
`market_data_oos.jsonl` later without tuning on it. The evaluator rejects the
same file, overlapping windows, and OOS data that is not strictly later:

```powershell
.\.venv\Scripts\python.exe poly5m\ws_collector.py --verify data\market_data_train.jsonl
.\.venv\Scripts\python.exe poly5m\ws_collector.py --verify data\market_data_oos.jsonl
.\.venv\Scripts\python.exe backtest\backtest_rigorous.py --input data\market_data_train.jsonl --oos-input data\market_data_oos.jsonl --days 14
```

---

## 🚀 Run

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
Copy-Item .env.example .env   # then edit .env
.\.venv\Scripts\python.exe .\5min_95_bid_sniper.py
```

Use the same `.venv` Python for every command; installing dependencies into a different global Python will not make them available to this bot. Press `Ctrl+C` to stop. In dry-run, simulated orders are canceled in memory. The dashboard shows per-coin books, phase, session stats, recent events, and a `SOURCE CHANGED - RESTART TO LOAD` warning if the sniper or a local safety module changes while it is running. Restarting a dry-run process clears its memory-only orders and counters.

---

## 📊 Backtesting

Two paths — pick by accuracy need:

### A. Recorded CLOB replay (real, recommended)
```powershell
python .\backtest\backtest.py record --output .\data\market_data.jsonl
python .\backtest\backtest_rigorous.py --input .\data\market_data.jsonl --days 30
```
- Captures real books, trades, and `market_resolved` (Chainlink settlement). The recorder
  is implemented in `poly5m/ws_collector.py` (WS market stream + Binance candles).
- Book snapshots are coalesced to 1s and filtered to the levels the strategy reads
  (bids >= 0.85, asks <= 0.15, plus the touch), so a 14-day file is ~8 GB rather
  than the ~90 GB the raw tape would be. Use `--bucket 2.0` or `--max-mb` to trade
  resolution for size.
- Queue-aware fills, latency, cancel-confirm, fees, slippage.
- Qualification gates cover sample size, independent OOS results, walk-forward, block sign-flip, bootstrap CI, placebo, stress, drawdown, fill-rate sensitivity, and parameter stability.

### B. Model-based (Binance + Black-Scholes, indicative only)
```powershell
python .\backtest\sniper_backtest.py
```
Fast, but uses Binance TWAP settlement and synthetic books — **not** real Polymarket data.

---

## 🛡️ Safety & qualification gates

**Live mode is locked in code.** `DRY_RUN=false` exits before account actions. Durable order/trade/resolution accounting and fail-closed reconciliation code exist, but they have not been verified end to end against an authenticated production account, crash recovery, and actual settlement timing. Dry-run monitors public books and trades and manages simulated orders in memory; simulated fills remain estimates and do not prove exchange execution. No recorded out-of-sample result currently qualifies this implementation for live trading.

Backtest gates are necessary but not sufficient for live use. The backtest report is a dataset-level result only; it cannot certify the live bot or unlock live order placement. The live lock also requires verified account reconciliation, durable fill/fee/settlement accounting, and enforced loss limits.

Use the exact qualification criteria maintained in [`backtesting.md`](backtesting.md). Keep that document aligned with the qualification harness; missing or insufficient evidence is never a pass.
---

## Historical backtest figures

Older versions of this README listed a 30-day result of 98.54% win rate and `PASS / READY`. Those figures are unverified and must not be used as evidence that this bot or its current filters are profitable. The live filters, paper-fill behavior, and historical backtest assumptions are not equivalent. In dry-run, an order is eligible to fill only while the public trade stream is connected, after a timestamped SELL print arrives at or below the bid and the estimated visible queue has cleared. The default model waits 250 ms after simulated submission and also includes the CLOB clock calibration uncertainty before accepting a print as subsequent to the order. It ignores prints that cannot be shown fresh within five seconds. Missing or stale timestamps are ignored; a stream gap marks resting paper orders unknown and halts entries. This remains an approximation: public trade prints do not reveal the bot's exact queue position or prove a fill. Dry-run scores a held paper position only after Gamma returns a closed market with a one-hot binary outcome; cached books never create a settlement result. Simulated collateral is released only after that result is verified. A defensible performance result requires recorded CLOB data, conservative queue-aware execution, and official resolved outcomes for each market.

---

## 📜 License & disclaimer

Educational/research software. Live mode is intentionally disabled pending authoritative fill and settlement accounting. Keep `DRY_RUN=true`; never commit `.env`.
