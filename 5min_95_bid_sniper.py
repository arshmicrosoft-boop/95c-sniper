#!/opt/anaconda3/envs/tflow/bin/python
"""
5-MINUTE 95c BID SNIPER v1.0  (AUG14 account)
A patient, last-60-second entry bot for BTC 5-minute UP/DOWN markets.
WHY THIS IS DIFFERENT FROM THE BUZZER BEATER:
  The old 5min_buzzer_beater.py entered at a 0.70 "favored" ask and CHASED THE
  ASK (aggressive taker). 70c is NOT decided — soggybiscuits2 got wrecked. This bot
  fixes both mistakes:
    1. Only acts when a side is genuinely DECIDED — its ask is >= 0.95.
    2. We DO NOT market order / chase the ask. We SIT ON THE BID (passive maker)
       and see if we can get filled. We never pay more than 0.95 a share, which
       locks in a >= ~5.3% gain if the side resolves to $1.00.
STRATEGY (the whole thing in 5 lines):
  - Wait until <= 60 seconds left in the current 5-min market.
  - Find the side whose ask >= 0.95 (the market has basically already decided).
  - Rest a BUY limit on the bid: price = min(best_bid, 0.95). Never above 0.95.
  - Re-place every few seconds to stay on the bid. Stand down if the side stops
    being decided (ask drops < 0.95). One fill per market, then hold to expiry.
  - 95c -> 100c = 5.26% per win. We just want 5% every 5 minutes.
NOTE ON SIZE: Polymarket enforces a 5-share minimum per order. At 0.95 that is
  ~$4.75, so the minimum-share rule can exceed TARGET_NOTIONAL_USD. The order
  is rejected if its actual notional exceeds MAX_ORDER_NOTIONAL_USD.
MULTI-ACCOUNT:
  Set to the AUG14 wallet (signature_type=2 / Gnosis Safe). Change ACCOUNT_SUFFIX
  to run elsewhere.
"""

import sys
import os
import argparse
import atexit
import re
import time
import itertools
import json
import copy
import threading
import shutil
import math
import random
import hashlib
import tempfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from collections import deque
import requests
from datetime import datetime, timezone, timedelta
from dotenv import load_dotenv
from termcolor import colored
from poly5m.order_heartbeat import OrderHeartbeatGuard
try:
    import msvcrt
except ImportError:
    msvcrt = None

# Auto re-exec with tflow python if we're in the wrong env
TFLOW_PYTHON = "/opt/anaconda3/envs/tflow/bin/python"
if os.path.exists(TFLOW_PYTHON) and sys.executable != TFLOW_PYTHON:
    os.execv(TFLOW_PYTHON, [TFLOW_PYTHON] + sys.argv)

# ============================================================================
# PATH / ENV SETUP
# ============================================================================
PROJECT_ROOT = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(PROJECT_ROOT, '.env'))

# Safe by default: dry run keeps market data live but never submits account actions.
DRY_RUN = os.getenv("DRY_RUN", "true").strip().lower() not in {"0", "false", "no", "off"}
CLOB_ORDER_HEARTBEAT_ENABLED = os.getenv(
    "CLOB_ORDER_HEARTBEAT_ENABLED", "false",
).strip().lower() in {"1", "true", "yes", "on"}
CLOB_HEARTBEAT_DEDICATED_KEY_ACK = os.getenv(
    "CLOB_HEARTBEAT_DEDICATED_KEY_ACK", "false",
).strip().lower() in {"1", "true", "yes", "on"}
# A GTD order that expires at market close needs >=150s remaining, which this
# strategy never has. The only way to post inside the final 60s is a GTC order
# with no exchange-side expiry, held by the cutoff cancel plus the API-key
# heartbeat cancel-all backstop. That trades a hard exchange guarantee for a
# best-effort one, so live requires an explicit opt-in; dry run always allows
# it because paper orders exist only in memory and are canceled in memory.
CLOB_ALLOW_GTC_SNIPE_ORDERS = os.getenv(
    "CLOB_ALLOW_GTC_SNIPE_ORDERS", "false",
).strip().lower() in {"1", "true", "yes", "on"}
ORDER_HEARTBEAT_GUARD = None
PAPER_ORDERS = {}
PAPER_ORDER_LOCK = threading.RLock()
ENTRY_SUBMIT_LOCK = threading.RLock()
_INSTANCE_LOCK_HANDLE = None
PAPER_POSITIONS = {}
PAPER_ORDER_SEQUENCE = itertools.count(1)
PAPER_TRADE_EVENTS = deque(maxlen=20000)
PAPER_TRADE_EVENT_LOCK = threading.Lock()
PAPER_RESOLUTION_RESULTS = deque(maxlen=500)
PAPER_RESOLUTION_RESULTS_LOCK = threading.Lock()
PAPER_RESOLUTION_STOP = threading.Event()
PAPER_TRADE_FEED_COUNTS = {
    "fresh": 0, "stale": 0, "missing_timestamp": 0,
    "future_timestamp": 0, "max_age_ms": 0,
}
PAPER_TRADE_DEDUPE = deque(maxlen=5000)
PAPER_TRADE_DEDUPE_SET = set()
PAPER_TRADE_GAP = False
# When the feed gap started and when the stream last (re)connected. A gap is
# cleared only after the feed has been stable again for PAPER_GAP_RECOVERY_SEC
# with a calibrated clock, so one websocket blip cannot disable dry run for
# the rest of the session (it used to be reset only at process start-up).
PAPER_TRADE_GAP_SINCE = 0.0
PAPER_STREAM_CONNECTED_SINCE = 0.0
PAPER_GAP_RECOVERY_SEC = 30.0
PAPER_MATCH_DIAGNOSTICS = {
    "eligible_sell_prints": 0,
    "queue_ahead_consumed": 0.0,
    "queue_blocked_prints": 0,
    "matched_prints": 0,
    "matched_shares": 0.0,
}
TRADE_STREAM_STATUS = "waiting"
TRADE_STREAM_TOKENS = ()
TRADE_STREAM_LOCK = threading.Lock()
TRADE_STREAM_STOP = threading.Event()
OPEN_ORDER_COSTS = {}
OPEN_ORDER_LOCK = threading.RLock()


def _set_order_cost(key, value):
    with OPEN_ORDER_LOCK:
        OPEN_ORDER_COSTS[str(key)] = float(value)


def _pop_order_cost(key):
    with OPEN_ORDER_LOCK:
        return OPEN_ORDER_COSTS.pop(str(key), None)


def _total_order_cost():
    with OPEN_ORDER_LOCK:
        return sum(OPEN_ORDER_COSTS.values())


def _snapshot_order_costs():
    with OPEN_ORDER_LOCK:
        return dict(OPEN_ORDER_COSTS)


def _replace_order_costs(values):
    with OPEN_ORDER_LOCK:
        OPEN_ORDER_COSTS.clear()
        OPEN_ORDER_COSTS.update(values)


def _build_live_exposure_costs(positions, open_orders, unresolved_position_costs,
                               existing_costs, tracked_order_ids):
    """Build a conservative replacement ledger from complete account snapshots."""
    costs = {}
    all_tokens = set(positions) | set(unresolved_position_costs)
    for token_id in all_tokens:
        account_basis = float((positions.get(token_id) or {}).get("cost") or 0.0)
        journal_basis = float(unresolved_position_costs.get(token_id) or 0.0)
        if not math.isfinite(account_basis) or not math.isfinite(journal_basis):
            raise RuntimeError("account position basis is non-finite")
        if account_basis < 0 or journal_basis < 0:
            raise RuntimeError("account position basis is negative")
        reserved = max(account_basis, journal_basis)
        if reserved > 0:
            costs[f"position:{token_id}"] = reserved

    open_order_ids = set()
    for order in open_orders:
        order_id = str(order.get("id") or "")
        price = float(order.get("price") or 0.0)
        size = float(order.get("original_size") or 0.0)
        if not order_id or not math.isfinite(price) or not math.isfinite(size) or price <= 0 or size <= 0:
            raise RuntimeError("open-order snapshot contains invalid order data")
        # Reserve full original notional while the order remains open. This
        # intentionally covers partial fills even if position indexing lags.
        costs[order_id] = price * size
        open_order_ids.add(order_id)

    tracked_order_ids = {str(order_id) for order_id in tracked_order_ids}
    for key, value in existing_costs.items():
        key = str(key)
        if key.startswith("timeout:"):
            # An ambiguous submission cannot be safely matched to an account
            # order, so retain its reservation until manual reconciliation.
            costs[key] = float(value)
        elif key.startswith("position:"):
            continue
        elif key in tracked_order_ids:
            # An order still held by the local manager but missing from this
            # snapshot remains reserved; the manager releases it only after
            # an order-specific terminal status is confirmed.
            if key not in open_order_ids:
                costs[key] = float(value)
        else:
            costs[key] = float(value)
    return costs


def _merge_concurrent_exposure_changes(reconciled, before, after):
    """Keep reservations added or increased while remote snapshots were fetched."""
    result = dict(reconciled)
    for key, value in after.items():
        if key not in before or float(value) != float(before[key]):
            number = float(value)
            if not math.isfinite(number) or number < 0:
                raise RuntimeError("local exposure reservation is invalid")
            result[key] = max(number, float(result.get(key, 0.0)))
    return result


def _acquire_instance_lock():
    """Prevent two updated bot processes from managing the same account."""
    global _INSTANCE_LOCK_HANDLE
    if _INSTANCE_LOCK_HANDLE is not None:
        return
    # Use the funded wallet identity when configured, so separate clones on
    # this machine cannot concurrently manage the same account. Dry-run setups
    # without an account still get a project-scoped lock.
    lock_identity = os.getenv(PUBLIC_KEY_ENV_NAME, "").strip().lower()
    if not lock_identity:
        lock_identity = os.path.realpath(PROJECT_ROOT)
    lock_key = hashlib.sha256(lock_identity.encode("utf-8")).hexdigest()[:20]
    lock_path = os.path.join(tempfile.gettempdir(), f"poly5m-sniper-{lock_key}.lock")
    handle = open(lock_path, "a+b")
    try:
        handle.seek(0, os.SEEK_END)
        if handle.tell() == 0:
            handle.write(b"\0")
            handle.flush()
        handle.seek(0)
        if os.name == "nt":
            import msvcrt as lock_api
            lock_api.locking(handle.fileno(), lock_api.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except (OSError, BlockingIOError):
        handle.close()
        raise SystemExit("Another sniper process already holds this project's instance lock.")
    _INSTANCE_LOCK_HANDLE = handle


def _release_instance_lock():
    global _INSTANCE_LOCK_HANDLE
    handle, _INSTANCE_LOCK_HANDLE = _INSTANCE_LOCK_HANDLE, None
    if handle is None:
        return
    try:
        handle.seek(0)
        if os.name == "nt":
            import msvcrt as lock_api
            lock_api.locking(handle.fileno(), lock_api.LK_UNLCK, 1)
        else:
            import fcntl
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
    finally:
        handle.close()

sys.path.insert(0, PROJECT_ROOT)
from nice_funcs import calculate_shares
from poly5m.clock_sync import ServerClockSync

PAPER_CLOCK_SYNC = ServerClockSync()

# ============================================================================
# ACCOUNT CONFIGURATION (this bot = AUG14)
# ============================================================================
ACCOUNT_SUFFIX = "_AUG14"

PRIVATE_KEY_ENV_NAME = f"PRIVATE_KEY{ACCOUNT_SUFFIX}"
PUBLIC_KEY_ENV_NAME = f"PUBLIC_KEY{ACCOUNT_SUFFIX}"
API_KEY_ENV_NAME = f"API_KEY{ACCOUNT_SUFFIX}"
API_SECRET_ENV_NAME = f"API_SECRET{ACCOUNT_SUFFIX}" if ACCOUNT_SUFFIX else "SECRET"
PASSPHRASE_ENV_NAME = f"PASSPHRASE{ACCOUNT_SUFFIX}"

# Do not infer the wallet signature type from an arbitrary env-name suffix.
# The operator must set this explicitly for the configured funded wallet.
SIGNATURE_TYPE = int(os.getenv("SIGNATURE_TYPE", "2"))

# ============================================================================
# STRATEGY CONFIGURATION
# ============================================================================
TARGET_NOTIONAL_USD = float(os.getenv("TARGET_NOTIONAL_USD", os.getenv("BET_SIZE_USD", "1.0")))
MAX_ORDER_NOTIONAL_USD = float(os.getenv("MAX_ORDER_NOTIONAL_USD", "5.0"))
DRY_RUN_FEE_RATE = float(os.getenv("DRY_RUN_FEE_RATE", "0.0"))
DRY_RUN_SLIPPAGE = float(os.getenv("DRY_RUN_SLIPPAGE", "0.001"))
DRY_RUN_EXECUTION_DELAY_MS = int(os.getenv("DRY_RUN_EXECUTION_DELAY_MS", "100"))
DRY_RUN_MAX_EVENT_AGE_MS = int(os.getenv("DRY_RUN_MAX_EVENT_AGE_MS", "10000"))
DRY_RUN_SIM_FILL_RATE = float(os.getenv("DRY_RUN_SIM_FILL_RATE", "0.0"))
DRY_RUN_FORCE_FILL = os.getenv("DRY_RUN_FORCE_FILL", "false").strip().lower() in {"1", "true", "yes", "on"}
DRY_RUN_ALWAYS_FILL = os.getenv("DRY_RUN_ALWAYS_FILL", "false").strip().lower() in {"1", "true", "yes", "on"}
DRY_RUN_QUEUE_CAP_SHARES = float(os.getenv("DRY_RUN_QUEUE_CAP_SHARES", "10.0"))
ENTRY_THRESHOLD = float(os.getenv("ENTRY_THRESHOLD", "0.95"))
MAX_BUY_PRICE = float(os.getenv("MAX_BUY_PRICE", "0.95"))
MAX_TOTAL_EXPOSURE_USD = float(os.getenv("MAX_TOTAL_EXPOSURE_USD", "5.0"))
MAX_SESSION_LOSS_USD = float(os.getenv("MAX_SESSION_LOSS_USD", "8.0"))
MAX_POSITION_LOSS_USD = float(os.getenv("MAX_POSITION_LOSS_USD", "4.50"))
SIM_BANKROLL_USD = float(os.getenv("SIM_BANKROLL_USD", "10.0"))
MIN_DECIDED_BID = float(os.getenv("MIN_DECIDED_BID", "0.88"))
MAX_OPPOSITE_BID = float(os.getenv("MAX_OPPOSITE_BID", "0.08"))
EARLY_WINDOW_MAX_BUY_PRICE = float(os.getenv("EARLY_WINDOW_MAX_BUY_PRICE", "0.93"))
ENTRY_WINDOW_SEC = int(os.getenv("ENTRY_WINDOW_SEC", "60"))
STOP_THRESHOLD_SEC = int(os.getenv("STOP_THRESHOLD_SEC", "10"))
SOFT_ENTRY_CUTOFF_SEC = int(os.getenv("SOFT_ENTRY_CUTOFF_SEC", "15"))
ORDER_UPDATE_INTERVAL = int(os.getenv("ORDER_UPDATE_INTERVAL", "1"))
PRICE_HOLD_TOLERANCE = float(os.getenv("PRICE_HOLD_TOLERANCE", "0.005"))
KILL_SWITCH_FILE = os.getenv("KILL_SWITCH_FILE", "KILL")

MARKET_DURATION = 300
# polymarket-client==0.18.0 enforces a 180-second minimum GTD lifetime.
# Keep 30 seconds of clock/network headroom when deciding whether an order can
# expire before its 5-minute market closes.
CLOB_MIN_GTD_TTL_SEC = 180
CLOB_GTD_HEADROOM_SEC = 30
CLOB_GTD_SECURITY_THRESHOLD_SEC = 60
ET = timezone(timedelta(hours=-5))
CRYPTO_ASSETS = {"BTC": "btc", "ETH": "eth", "SOL": "sol", "XRP": "xrp", "DOGE": "doge"}
BOOK_WORKERS = len(CRYPTO_ASSETS) * 2
DISCOVERY_RETRY_SEC = 15
BOOK_STALE_SEC = 5.0

# Open (still working) and terminal order statuses reported by the CLOB. One
# pair of constants is shared by exposure reconciliation and the
# order-management loop so the two can never disagree about what is still live
# on the book: a mismatch used to release a partial fill's reservation while
# the unfilled remainder stayed live with no local tracking.
OPEN_ORDER_STATUSES = frozenset({"LIVE", "OPEN", "ACTIVE", "PARTIALLY_FILLED"})
TERMINAL_ORDER_STATUSES = frozenset({
    "CANCELED", "CANCELLED", "MATCHED", "FILLED", "EXPIRED", "REJECTED",
})

# Upper bounds on how long the main loop may block on network work. The order
# heartbeat fails closed after a 7s tick gap, and an unbounded wait used to
# multiply across symbols (3 status attempts x 5 symbols x 10s read timeouts,
# or discovery waiting on every future with no deadline at all). Work that
# outlives its budget keeps running in the executor and is either retried on
# the next pass or harvested later; the loop itself never waits past these.
DISCOVERY_WAIT_SEC = 6.0
CANCEL_WAIT_SEC = 6.0
STATUS_POLL_BUDGET_SEC = 4.0
# Shutdown cancels get a longer budget: the process is exiting, so waiting for
# an orderly cancel matters more than loop latency (normally well under 1s).
SHUTDOWN_CANCEL_WAIT_SEC = 30.0

TARGET_GAIN_PCT = (1.0 / MAX_BUY_PRICE - 1.0) * 100.0

# ============================================================================
# SESSION STATS
# ============================================================================
SESSION_ENTRIES = 0
SESSION_SKIPS = 0
SESSION_ATTEMPTS = 0
SESSION_WINDOWS = 0
SESSION_SIGNALS = 0
SESSION_REPRICES = 0
SESSION_CUTOFF_CANCELS = 0
SESSION_TIMEOUTS = 0
SESSION_PAPER_WINS = 0
SESSION_PAPER_LOSSES = 0
SESSION_PAPER_PNL = 0.0
SESSION_LIVE_REALIZED_PNL = 0.0
SESSION_PAPER_MAX_LOSS = 0.0
SESSION_PAPER_MAX_PROFIT = 0.0
SESSION_FILL_PRICES = []
SESSION_PAPER_PEAK_PNL = 0.0
SESSION_MAX_DD = 0.0
SESSION_CURRENT_STREAK = 0
SESSION_ENTRY_HALT_REASON = None
SESSION_LATE_FILLS = 0
SESSION_START = time.time()


def _set_entry_halt(reason):
    """Serialize the entry halt latch with order submission."""
    global SESSION_ENTRY_HALT_REASON
    with ENTRY_SUBMIT_LOCK:
        SESSION_ENTRY_HALT_REASON = str(reason)


def _clear_entry_halt(expected_reasons):
    """Clear only a recoverable halt, under the submit gate."""
    global SESSION_ENTRY_HALT_REASON
    with ENTRY_SUBMIT_LOCK:
        if SESSION_ENTRY_HALT_REASON in expected_reasons:
            SESSION_ENTRY_HALT_REASON = None
            return True
    return False


_HALT_LOG_LOCK = threading.Lock()
_HALT_LOG_STATE = {'reason': None, 'at': 0.0}
HALT_LOG_REMINDER_SEC = 30.0


def _report_entry_halt(reason=None, suffix="", reminder_sec=HALT_LOG_REMINDER_SEC):
    """Log an entry halt when its reason changes, then at most once per
    `reminder_sec` while the same reason stays active.

    Loop paths re-detect the same halted condition on every iteration (an
    unreachable order-status API, an unknown status) and each detection used
    to append another CRITICAL line to sniper_session.log — a file that is
    opened and closed on every call. Repeats of an unchanged reason carry no
    information, but a periodic reminder keeps a long halt visible.
    """
    text = str(reason if reason is not None else (SESSION_ENTRY_HALT_REASON or ''))
    if not text:
        return
    now = time.time()
    with _HALT_LOG_LOCK:
        changed = _HALT_LOG_STATE['reason'] != text
        if not changed and now - _HALT_LOG_STATE['at'] < reminder_sec:
            return
        _HALT_LOG_STATE['reason'] = text
        _HALT_LOG_STATE['at'] = now
    log_event(f"CRITICAL: {text}{suffix}", "red")
SESSION_ACCOUNTING_START = None

# ============================================================================
# FUN ZONE
# ============================================================================
HYPE_MESSAGES = [
    "LFG soggybsicuits2",
    "5% every 5 minutes",
    "We don't chase, we rest on the bid",
    "Only the decided ones, only 95c+",
    "Patience pays the maker",
    "No market orders. Ever.",
    "Sniping the last nickel",
    "Let the gamblers fight at 50c",
    "Decided = our zone",
    "Sit. Wait. Fill. Hold.",
    "AUG14 stays winning",
    "Ice in the veins",
    "The bid is our friend",
    "Built different",
    "Cook mode: PATIENT",
    "5.3% per win, stack em",
    "One bullet per market",
    "soggybiscuits2 = the closer",
]

_DASHBOARD_FRAME = itertools.count()
DASHBOARD_RENDERED = False
_DASHBOARD_SNAPSHOT_LOCK = threading.Lock()
_DASHBOARD_SNAPSHOT = None
_DASHBOARD_STOP = threading.Event()
_SOURCE_SIGNATURES_AT_LOAD = None
_SOURCE_SIGNATURE_LOCK = threading.Lock()
_SOURCE_SIGNATURE_CHECKED_AT = 0.0
_SOURCE_SIGNATURE_CHANGED = False
_SOURCE_SIGNATURE_ALERTED = False


def _runtime_source_paths():
    """Return the bot and local safety modules whose edits require a restart."""
    return (
        os.path.abspath(__file__),
        os.path.join(PROJECT_ROOT, "accounting.py"),
        os.path.join(PROJECT_ROOT, "poly5m", "clock_sync.py"),
        os.path.join(PROJECT_ROOT, "poly5m", "order_heartbeat.py"),
    )


def _source_signature(path):
    """Return a cheap signature for a source file used by the running bot."""
    source_path = path or __file__
    try:
        stat = os.stat(source_path)
    except OSError:
        return None
    return stat.st_mtime_ns, stat.st_size


def _running_source_is_stale(now=None):
    """Detect edits made after startup so the dashboard cannot imply fresh code."""
    global _SOURCE_SIGNATURE_CHECKED_AT, _SOURCE_SIGNATURE_CHANGED
    now = time.monotonic() if now is None else float(now)
    if now - _SOURCE_SIGNATURE_CHECKED_AT < 1.0:
        return _SOURCE_SIGNATURE_CHANGED
    with _SOURCE_SIGNATURE_LOCK:
        if now - _SOURCE_SIGNATURE_CHECKED_AT >= 1.0:
            current = {
                path: _source_signature(path) for path in _runtime_source_paths()
            }
            _SOURCE_SIGNATURE_CHANGED = (
                _SOURCE_SIGNATURES_AT_LOAD is None
                or current != _SOURCE_SIGNATURES_AT_LOAD
            )
            _SOURCE_SIGNATURE_CHECKED_AT = now
        return _SOURCE_SIGNATURE_CHANGED


_SOURCE_SIGNATURES_AT_LOAD = {
    path: _source_signature(path) for path in _runtime_source_paths()
}

EVENT_LOG = deque(maxlen=6)
ORDER_LOG = deque(maxlen=5)
_SESSION_LOG_LOCK = threading.Lock()
_THREAD_LOCAL = threading.local()
_PING_LOCK = threading.Lock()
CLOB_PING_MS = deque(maxlen=30)

# Round-trip timings surfaced on the dashboard. CLOB_PING_MS holds the public
# book-fetch latency; these track the account-side calls (live mode only) and
# the time spent building each dashboard frame.
ORDER_LATENCY_MS = deque(maxlen=30)
CANCEL_LATENCY_MS = deque(maxlen=30)
RENDER_LATENCY_MS = deque(maxlen=30)
_LATENCY_LOCK = threading.Lock()


def _record_latency(bucket, started):
    elapsed_ms = (time.perf_counter() - started) * 1000.0
    with _LATENCY_LOCK:
        bucket.append(elapsed_ms)


def _http_session():
    """Return a keep-alive HTTP session scoped to the current worker thread."""
    session = getattr(_THREAD_LOCAL, "session", None)
    if session is None:
        session = requests.Session()
        _THREAD_LOCAL.session = session
    return session


def log_event(msg, color="white"):
    ts = datetime.now().strftime("%H:%M:%S")
    order_event = any(
        marker in msg.lower()
        for marker in (
            "dry run:", "resting", "order live", "matched", "crossed", "cancel",
            "paper fill", "paper win", "paper loss", "paper outcome", "critical:",
            "exposure cap", "skipping bid", "bot started", "entry halt cleared",
        )
    )
    if order_event:
        ORDER_LOG.append((ts, msg, color))
        try:
            with _SESSION_LOG_LOCK:
                with open(
                    os.path.join(PROJECT_ROOT, "sniper_session.log"),
                    "a",
                    encoding="utf-8",
                ) as fp:
                    fp.write(
                        f"{datetime.now().isoformat(timespec='milliseconds')} "
                        f"[pid={os.getpid()} thread={threading.current_thread().name}]  {msg}\n"
                    )
        except OSError:
            # Session logging must never interrupt order management.
            pass
    else:
        EVENT_LOG.append((ts, msg, color))


# ============================================================================
# POLYMARKET CLIENT HELPERS (account-aware)
# ============================================================================
_CLIENT_CACHE = None
_CLIENT_LOCK = threading.Lock()
_ACCOUNTING_JOURNAL = None


def _accounting_journal():
    """Open the persistent account journal only for authenticated order flows."""
    global _ACCOUNTING_JOURNAL
    if _ACCOUNTING_JOURNAL is None:
        from accounting import AccountingJournal
        path = os.getenv("ACCOUNTING_DB_PATH", os.path.join(PROJECT_ROOT, "data", "accounting.sqlite3"))
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        _ACCOUNTING_JOURNAL = AccountingJournal(path)
    return _ACCOUNTING_JOURNAL


def _sync_accounting_journal():
    """Reconcile stored bot orders against paginated account trades/resolutions."""
    if DRY_RUN:
        return True
    client = _build_client()
    journal = _accounting_journal()
    tracked_orders = journal.orders_requiring_reconciliation()
    orders_by_condition = {}
    for order_id, (condition_id, expected_asset) in tracked_orders.items():
        orders_by_condition.setdefault(str(condition_id), {})[str(order_id)] = str(expected_asset)
    # Trade history is condition scoped. Query each condition once even when
    # repricing created several journaled order IDs for the same market.
    for condition_id, condition_orders in orders_by_condition.items():
        page_count = 0
        for page in client.list_account_trades(market=condition_id):
            page_count += 1
            if page.has_more and (page.limit_reached or not page.next_cursor):
                raise RuntimeError("account trade pagination incomplete")
            if page_count > 1000:
                raise RuntimeError("account trade pagination exceeded safety page limit")
            for trade in page.items:
                maker_by_order = {
                    str(item.order_id): item
                    for item in trade.maker_orders
                    if str(item.order_id) in condition_orders
                }
                matched_ids = set(maker_by_order)
                taker_id = str(trade.taker_order_id)
                if taker_id in condition_orders:
                    matched_ids.add(taker_id)
                for order_id in matched_ids:
                    maker = maker_by_order.get(order_id)
                    asset_id = str(maker.asset_id if maker is not None else trade.asset_id)
                    if asset_id != condition_orders[order_id]:
                        raise RuntimeError("account trade asset does not match journaled order")
                    # Current Polymarket fee schedule: makers are never charged.
                    # Do not treat a trade-level/taker fee field as a maker fee.
                    # Maker rebates are intentionally not credited to risk PnL.
                    fee_bps = 0.0 if maker is not None else float(trade.fee_rate_bps)
                    journal.ingest_trade(
                        str(trade.id), order_id, str(trade.condition_id), asset_id,
                        str(maker.side if maker is not None else trade.side),
                        float(maker.price if maker is not None else trade.price),
                        float(maker.matched_amount if maker is not None else trade.size),
                        fee_bps, str(trade.status), trade.matched_at.isoformat(),
                        trade.updated_at.isoformat(),
                    )
    conditions = journal.conditions_requiring_reconciliation()
    if conditions:
        resolutions = client.get_resolutions(condition_ids=conditions)
        for resolution in resolutions:
            if resolution.condition_id is None:
                continue
            condition_id = str(resolution.condition_id)
            if resolution.status.value == "resolved":
                if not journal.record_resolution(
                    condition_id, resolution.status.value,
                    resolution.payouts, resolution.resolved_at.isoformat() if resolution.resolved_at else None,
                ):
                    raise RuntimeError("official resolution payout was invalid")
        # Missing resolution rows are normal for open markets.
    _refresh_live_exposure(client, journal)
    return True


def _build_client():
    global _CLIENT_CACHE
    if DRY_RUN:
        raise RuntimeError("CLOB account client is disabled while DRY_RUN is enabled")
    if _CLIENT_CACHE is not None:
        return _CLIENT_CACHE
    with _CLIENT_LOCK:
        if _CLIENT_CACHE is not None:
            return _CLIENT_CACHE

        from polymarket import ApiKeyCreds, SecureClient

        key = os.getenv(PRIVATE_KEY_ENV_NAME)
        browser_address = os.getenv(PUBLIC_KEY_ENV_NAME)

        if not key or not browser_address:
            print(colored(
                f"Missing {PRIVATE_KEY_ENV_NAME} or {PUBLIC_KEY_ENV_NAME} in .env!",
                "red",
            ))
            sys.exit(1)

        api_key = os.getenv(API_KEY_ENV_NAME)
        api_secret = (
            os.getenv(API_SECRET_ENV_NAME)
            or os.getenv(f"SECRET{ACCOUNT_SUFFIX}")
            or os.getenv("SECRET")
        )
        passphrase = os.getenv(PASSPHRASE_ENV_NAME)

        if api_key and api_secret and passphrase:
            creds = ApiKeyCreds(key=api_key, secret=api_secret, passphrase=passphrase)
        else:
            creds = None

        client = SecureClient.create(
            private_key=key,
            wallet=browser_address,
            credentials=creds,
        )
        from polymarket._internal.wallet import signature_type_for
        inferred_signature_type = int(signature_type_for(client._ctx.wallet_type))
        if inferred_signature_type != SIGNATURE_TYPE:
            raise RuntimeError(
                f"SIGNATURE_TYPE={SIGNATURE_TYPE} does not match wallet-derived "
                f"signature type {inferred_signature_type}"
            )

        _CLIENT_CACHE = client
        return _CLIENT_CACHE


# --- Order-status error taxonomy -----------------------------------------
# Transient HTTP statuses that leave an order's true state unknown: the read
# is retried instead of being treated as a hard failure. Any other 4xx is a
# definitive answer (bad request, auth, unprocessable) where a retry cannot
# change the outcome. 404 is handled separately as "order does not exist".
RETRYABLE_STATUS_CODES = frozenset({408, 425, 429, 500, 502, 503, 504, 507, 509})

# Exception class names that mean the request may never have reached the
# exchange. requests, httpx and the SDK each use their own hierarchy, so the
# MRO names are matched rather than isinstance() against a single library.
TRANSIENT_ERROR_NAMES = frozenset({
    'Timeout', 'TimeoutError', 'ReadTimeout', 'ConnectTimeout', 'PoolTimeout',
    'ConnectionError', 'ConnectError', 'NetworkError', 'ReadError',
    'WriteError', 'ChunkedEncodingError', 'RemoteProtocolError',
    'ProtocolError', 'BrokenPipeError', 'SSLError',
})

# Structural matches for servers that only put the status code in the body.
# The lookarounds keep prices (0.950) and hex order IDs (...abc500...) from
# matching a bare "500" the way the old substring scan did.
_STATUS_CODE_RE = re.compile(r'(?<![\d.])\b(?:408|425|429|5\d\d)\b')
_TRANSIENT_MESSAGE_RE = re.compile(
    r'(?i)\b(?:timeout|timed out|temporarily unavailable|service unavailable'
    r'|bad gateway|gateway time-?out|rate limit|too many requests'
    r'|connection (?:refused|reset|aborted|error)|network error'
    r'|incomplete read|broken pipe|max retries|temporary failure'
    r'|name resolution|unreachable)\b'
)
# Hard ceiling per retry so a rate-limit backoff can never stall the
# order-management loop long enough to trip the order heartbeat.
STATUS_RETRY_MAX_DELAY_SEC = 2.0


def _not_found_order_status():
    return {
        'status': 'NOT_FOUND', 'size_matched': 0.0, 'original_size': 0.0,
        'price': 0.0, 'has_match': False, 'is_filled': False,
    }


def _http_status_code(exc):
    """Best-effort HTTP status carried by an exception, or None."""
    for candidate in (
        getattr(exc, 'response', None),
        exc,
    ):
        code = getattr(candidate, 'status_code', None)
        if isinstance(code, int):
            return code
    return None


def _order_status_retry_delay(exc, attempt):
    """Seconds to wait before retrying a failed order-status read, or None
    when the failure is definitive and retrying cannot change the answer.

    The previous test was a substring scan for a few 5xx codes plus the word
    "timeout": a rate limit (429) or a dropped connection fell through to the
    fatal branch, returned "ERROR" on the first attempt and permanently
    halted the session on a single transient blip.
    """
    status_code = _http_status_code(exc)
    if status_code is None:
        names = {cls.__name__ for cls in type(exc).__mro__}
        if names & TRANSIENT_ERROR_NAMES:
            return min(0.6 * (attempt + 1), STATUS_RETRY_MAX_DELAY_SEC)
        message = str(exc)
        if _STATUS_CODE_RE.search(message) or _TRANSIENT_MESSAGE_RE.search(message):
            return min(0.6 * (attempt + 1), STATUS_RETRY_MAX_DELAY_SEC)
        return None
    if status_code == 404:
        return None
    if status_code in RETRYABLE_STATUS_CODES or status_code >= 500:
        delay = 1.5 if status_code == 429 else min(0.6 * (attempt + 1), STATUS_RETRY_MAX_DELAY_SEC)
        # Honour Retry-After when the server sends one, clamped so a long
        # rate-limit pause cannot block order management.
        response = getattr(exc, 'response', None)
        try:
            retry_after = float(getattr(response, 'headers', {}).get('Retry-After'))
        except (TypeError, ValueError, AttributeError):
            retry_after = None
        if retry_after is not None:
            delay = min(max(delay, retry_after), STATUS_RETRY_MAX_DELAY_SEC)
        return delay
    return None


def get_order_status_for_id(order_id, deadline=None):
    """Read one order's status.

    `deadline` (time.monotonic()) caps how long the caller may block: no new
    attempt is started once it passes, and a retry sleep that would overrun it
    is skipped. The order-management loop shares one deadline across every
    symbol so a slow API cannot multiply into minutes of stalled order work.
    """
    if not order_id or order_id == 'timeout-assumed-live':
        return None
    if DRY_RUN:
        with PAPER_ORDER_LOCK:
            order = PAPER_ORDERS.get(order_id)
            if not order:
                return _not_found_order_status()
            size_matched = float(order.get('size_matched', 0.0))
            return {'status': order['status'], 'size_matched': size_matched,
                    'original_size': order['size'], 'price': order['price'],
                    'has_match': size_matched > 0,
                    'is_filled': size_matched >= float(order['size']) > 0}
    client = _build_client()
    for attempt in range(3):
        if deadline is not None and time.monotonic() >= deadline:
            log_event(
                f"get_order status budget exhausted after {attempt} attempt(s); "
                "order state unknown",
                "yellow",
            )
            return "ERROR"
        try:
            order = client.get_order(order_id=str(order_id))
            if not order:
                return _not_found_order_status()
            if isinstance(order, dict):
                size_matched = float(order.get('size_matched', 0) or 0)
                original_size = float(order.get('original_size', 0) or 0)
                status = str(order.get('status', 'unknown'))
                price = float(order.get('price', 0) or 0)
            else:
                size_matched = float(getattr(order, 'size_matched', 0) or 0)
                original_size = float(getattr(order, 'original_size', 0) or 0)
                status = str(getattr(order, 'status', 'unknown'))
                price = float(getattr(order, 'price', 0) or 0)
            return {
                'status': status.upper(),
                'size_matched': size_matched,
                'original_size': original_size,
                'price': price,
                'has_match': size_matched > 0,
                'is_filled': (
                    status.upper() in ('MATCHED', 'FILLED')
                    or (original_size > 0 and size_matched >= original_size - 1e-8)
                ),
            }
        except Exception as e:
            # Retries only when the order's state is genuinely unknown
            # (429/5xx/timeouts/dropped connections). A definitive 4xx is
            # reported straight away: retrying a rejected request cannot
            # succeed, and masking it would hide a real configuration fault.
            delay = _order_status_retry_delay(e, attempt)
            if delay is None or attempt == 2:
                log_event(
                    f"get_order failed after {attempt + 1} attempt(s): "
                    f"{type(e).__name__}: {str(e)[:200]}",
                    "yellow",
                )
                return "ERROR"
            if deadline is not None and time.monotonic() + delay > deadline:
                log_event(
                    "get_order status budget exhausted before retry; order state unknown",
                    "yellow",
                )
                return "ERROR"
            time.sleep(delay)
    return "ERROR"


def place_limit_order(token_id, side, price, size, expiration_ts=None):
    # Serialize the halt latch with every order path, including direct dry-run
    # calls and callers outside _place_fresh_bid(). The normal submit path
    # already owns this RLock, so it remains atomic across the exchange request.
    with ENTRY_SUBMIT_LOCK:
        if SESSION_ENTRY_HALT_REASON:
            log_event("Order rejected: session halt is active", "red")
            return {}
        return _place_limit_order_under_submit_lock(
            token_id, side, price, size, expiration_ts,
        )


def _place_limit_order_under_submit_lock(
    token_id, side, price, size, expiration_ts=None,
):
    # Hard ceiling at the submission boundary, applied in dry run and live
    # alike. Every current caller already passes compute_bid_target()'s capped
    # value, but no code path may bid above MAX_BUY_PRICE even if one is added.
    try:
        submitted_price = float(price)
    except (TypeError, ValueError):
        log_event("Order rejected: price is not numeric", "red")
        return {}
    if not math.isfinite(submitted_price) or submitted_price > MAX_BUY_PRICE + 1e-9:
        log_event(
            f"Order rejected: bid {price!r} exceeds MAX_BUY_PRICE {MAX_BUY_PRICE:.3f}",
            "red",
        )
        return {}
    if DRY_RUN:
        order_id = f"paper-{next(PAPER_ORDER_SEQUENCE)}"
        with PAPER_ORDER_LOCK:
            PAPER_ORDERS[order_id] = {
                'token_id': str(token_id), 'side': side.upper(), 'price': float(price),
                'size': float(size), 'size_matched': 0.0, 'status': 'LIVE',
                'created_at': time.time(), 'queue_ahead': 0.0,
            }
            _set_order_cost(order_id, float(price) * float(size))
        log_event(f"DRY RUN: simulated {side} @ ${price:.4f} x {size} (memory only)", "yellow")
        return {'orderID': order_id, 'status': 'LIVE', 'simulated': True}

    # Keep the low-level submission path fail-closed too; callers must not be
    # able to bypass the session halt or watchdog by calling this helper
    # directly instead of going through _place_fresh_bid().
    if SESSION_ENTRY_HALT_REASON:
        log_event("Live order rejected: session is halted", "red")
        return {}
    if (
        not CLOB_ORDER_HEARTBEAT_ENABLED
        or ORDER_HEARTBEAT_GUARD is None
        or not ORDER_HEARTBEAT_GUARD.healthy
    ):
        log_event("Live order rejected: order heartbeat is not healthy", "red")
        return {}

    client = _build_client()

    log_event(f"Resting {side} @ ${price:.4f} x {size} shares (post-only)", "cyan")

    started = time.perf_counter()
    try:
        if expiration_ts is None:
            # GTC: the SDK sets order_type="GTC" when expiration is omitted, so
            # there is no exchange-side expiry at all. Only reachable when the
            # heartbeat-backed snipe path has been explicitly armed.
            if not _gtc_snipe_orders_allowed():
                raise ValueError(
                    "no GTD expiration was supplied and heartbeat-backed GTC "
                    "snipe orders are not armed"
                )
        else:
            min_expiry = int(time.time()) + CLOB_MIN_GTD_TTL_SEC + CLOB_GTD_HEADROOM_SEC
            if int(expiration_ts) < min_expiry:
                raise ValueError(
                    f"GTD expiry must be at least "
                    f"{CLOB_MIN_GTD_TTL_SEC + CLOB_GTD_HEADROOM_SEC} seconds ahead"
                )
        response = client.place_limit_order(
            asset_id=str(token_id),
            price=float(price),
            size=float(size),
            side=side.upper(),
            post_only=True,
            expiration=int(expiration_ts) if expiration_ts is not None else None,
        )
        if not getattr(response, "ok", False):
            log_event(f"Order rejected: {getattr(response, 'message', 'unknown rejection')}", "red")
            return {}
        if response and getattr(response, "order_id", None):
            oid = str(response.order_id)
            log_event(f"Order LIVE — id {str(oid)[:10]}...", "green")
            return {"orderID": oid, "status": str(response.status).upper(), "success": True}
        log_event("Order response did not contain a confirmed order ID", "red")
        return {}
    except Exception as e:
        err = str(e)
        err_lower = err.lower()
        if 'duplicat' in err_lower:
            log_event(
                "CRITICAL: CLOB reported a duplicate submission; order state is unknown, "
                "retaining exposure and halting entries",
                "red",
            )
            return {'orderID': 'timeout-assumed-live', 'status': 'UNKNOWN', 'duplicate': True}
        transport_ambiguous = isinstance(e, requests.RequestException) or any(
            marker in err_lower for marker in (
                'timeout', 'connection', 'temporarily unavailable', 'remote disconnected',
                'protocolerror', 'request exception',
            )
        )
        if transport_ambiguous:
            log_event("post_order timed out — assuming it landed", "yellow")
            return {'orderID': 'timeout-assumed-live', 'status': 'LIVE'}
        log_event(f"post_order failed: {type(e).__name__}: {e}", "red")
        return {}
    finally:
        _record_latency(ORDER_LATENCY_MS, started)


def cancel_token_orders_acct(token_id, order_id=None):
    if DRY_RUN:
        with PAPER_ORDER_LOCK:
            for oid, order in list(PAPER_ORDERS.items()):
                if (order['token_id'] == str(token_id) and order['status'] == 'LIVE'
                        and (order_id is None or oid == str(order_id))):
                    order['status'] = 'CANCELED'
                    _pop_order_cost(oid)
        log_event("DRY RUN: simulated cancellation (memory only)", "yellow")
        return True

    client = _build_client()
    started = time.perf_counter()
    try:
        if not order_id or order_id == 'timeout-assumed-live':
            log_event("Refusing account-wide cancellation without a confirmed order ID", "red")
            return False
        response = client.cancel_order(order_id=str(order_id))
        if str(order_id) not in {str(value) for value in response.canceled}:
            log_event(f"Cancel was not confirmed for {str(order_id)[:10]}...", "red")
            return False
        log_event(f"Cancel requested for order {str(order_id)[:10]}...", "yellow")
        return True
    except Exception as e:
        log_event(f"Cancel failed: {type(e).__name__}: {e}", "yellow")
        return False
    finally:
        _record_latency(CANCEL_LATENCY_MS, started)


# ============================================================================
# MARKET DATA HELPERS
# ============================================================================
def get_current_market_timestamp():
    now = int(time.time())
    return (now // MARKET_DURATION) * MARKET_DURATION


def get_time_remaining(market_ts):
    return MARKET_DURATION - (int(time.time()) - market_ts)


def _safe_market_gtd_expiration(market_ts, now_ts=None):
    """Return a GTD timestamp whose effective expiry is no later than close."""
    now_ts = time.time() if now_ts is None else float(now_ts)
    market_close = int(market_ts + MARKET_DURATION)
    # Polymarket applies a 60-second security threshold to GTD timestamps:
    # the order's effective expiration is timestamp - threshold.
    exchange_expiration = market_close + CLOB_GTD_SECURITY_THRESHOLD_SEC
    min_safe_expiration = (
        int(now_ts) + CLOB_MIN_GTD_TTL_SEC + CLOB_GTD_HEADROOM_SEC
    )
    if exchange_expiration < min_safe_expiration:
        return None
    return exchange_expiration


def _gtc_snipe_orders_allowed():
    """May an order with no exchange-side expiry stand in for the impossible GTD?

    Dry run always returns True: a paper order lives only in memory and is
    canceled in memory at the cutoff, so it never risks surviving market close.
    Live returns True only on the explicit opt-in, and only while the API-key
    heartbeat that provides the cancel-all backstop is armed and healthy.
    """
    if DRY_RUN:
        return True
    if not CLOB_ALLOW_GTC_SNIPE_ORDERS:
        return False
    return bool(
        CLOB_ORDER_HEARTBEAT_ENABLED
        and CLOB_HEARTBEAT_DEDICATED_KEY_ACK
        and ORDER_HEARTBEAT_GUARD is not None
        and ORDER_HEARTBEAT_GUARD.healthy
    )


def get_order_book(token_id):
    for attempt in range(3):
        try:
            response = _http_session().get(
                "https://clob.polymarket.com/book",
                params={'token_id': token_id},
                timeout=10,
            )
            if response.status_code == 429:
                time.sleep(0.5 * (attempt + 1))
                continue
            if response.status_code != 200:
                return None
            data = response.json()
            bids = data.get('bids', [])
            asks = data.get('asks', [])
            if not bids and not asks:
                return None
            best_bid = max((float(level['price']) for level in bids), default=None)
            best_ask = min((float(level['price']) for level in asks), default=None)
            return {
                'best_bid': best_bid,
                'best_ask': best_ask,
                'bid_queue_shares': sum(
                    float(level.get('size', 0) or 0) for level in bids
                    if best_bid is not None and abs(float(level['price']) - best_bid) < 1e-9
                ),
                'bid_depth_shares': sum(
                    float(level.get('size', 0) or 0) for level in bids
                    if best_bid is not None and float(level['price']) >= best_bid - 0.05
                ),
                'ask_depth_shares': sum(
                    float(level.get('size', 0) or 0) for level in asks
                    if best_ask is not None and float(level['price']) <= best_ask + 0.05
                ),
            }
        except (requests.RequestException, ValueError, KeyError, TypeError):
            if attempt < 2:
                time.sleep(0.5 * (attempt + 1))
                continue
            return None
    return None


def get_order_books_batch(token_ids):
    """Fetch many public CLOB books in one POST /books snapshot."""
    token_ids = [str(token_id) for token_id in token_ids]
    if not token_ids:
        return {}
    for attempt in range(3):
        try:
            response = _http_session().post(
                "https://clob.polymarket.com/books",
                json=[{"token_id": token_id} for token_id in token_ids],
                timeout=6,
            )
            if response.status_code == 429 or response.status_code >= 500:
                time.sleep(0.5 * (attempt + 1))
                continue
            if response.status_code != 200:
                raise requests.RequestException(
                    f"batch books returned HTTP {response.status_code}")
            payload = response.json()
            if not isinstance(payload, list):
                raise ValueError("batch books response was not a list")
            books = {}
            for index, raw_book in enumerate(payload):
                token_id = str(
                    raw_book.get('asset_id')
                    or raw_book.get('token_id')
                or ''
                )
                if not token_id:
                    raise ValueError("batch book response row has no token ID")
                bids = raw_book.get('bids', [])
                asks = raw_book.get('asks', [])
                if not bids and not asks:
                    books[token_id] = None
                    continue
                best_bid = max((float(level['price']) for level in bids), default=None)
                best_ask = min((float(level['price']) for level in asks), default=None)
                books[token_id] = {
                    'best_bid': best_bid,
                    'best_ask': best_ask,
                    'bid_queue_shares': sum(
                        float(level.get('size', 0) or 0) for level in bids
                        if best_bid is not None and abs(float(level['price']) - best_bid) < 1e-9
                    ),
                    'bid_depth_shares': sum(
                        float(level.get('size', 0) or 0) for level in bids
                        if float(level['price']) >= 0.90
                    ),
                    'ask_depth_shares': sum(
                        float(level.get('size', 0) or 0) for level in asks
                        if best_ask is not None and float(level['price']) <= best_ask + 0.05
                    ),
                    'bid_levels': [
                        (float(level['price']), float(level.get('size', 0) or 0))
                        for level in bids
                    ],
                }
            return books
        except (requests.RequestException, ValueError, TypeError):
            if attempt < 2:
                time.sleep(0.5 * (attempt + 1))
                continue
            log_event("Batch order-book request failed", "yellow")
            return {token_id: None for token_id in token_ids}
    return {token_id: None for token_id in token_ids}


def get_market_info(market_ts, symbol):
    """Fetch one coin's exact 5-minute market, mapping token IDs by outcome label."""
    prefix = CRYPTO_ASSETS[symbol]
    market_slug = f"{prefix}-updown-5m-{market_ts}"
    for attempt in range(2):
        try:
            response = _http_session().get(
                "https://gamma-api.polymarket.com/markets",
                params={'slug': market_slug, 'closed': 'false', 'active': 'true'},
                timeout=8,
            )
            if response.status_code != 200:
                return None
            markets = response.json()
            if not markets:
                return None
            market = markets[0]
            token_ids = market.get('clobTokenIds', [])
            outcomes = market.get('outcomes', [])
            if isinstance(token_ids, str):
                token_ids = json.loads(token_ids)
            if isinstance(outcomes, str):
                outcomes = json.loads(outcomes)
            if not isinstance(token_ids, list) or len(token_ids) != 2:
                return None
            if not isinstance(outcomes, list) or len(outcomes) != 2:
                return None
            token_by_outcome = {
                str(outcome).strip().lower(): str(token_ids[index])
                for index, outcome in enumerate(outcomes)
            }
            up_token = token_by_outcome.get('up')
            down_token = token_by_outcome.get('down')
            if not up_token or not down_token:
                return None
            return {
                'market_id': market.get('id'),
                'condition_id': market.get('conditionId') or market.get('condition_id'),
                'symbol': symbol,
                'up_token_id': up_token,
                'down_token_id': down_token,
                'question': market.get('question', market_slug),
                'slug': market_slug,
            }
        except (requests.RequestException, ValueError, TypeError) as exc:
            if attempt == 1:
                log_event(f"{symbol} market lookup failed: {type(exc).__name__}", "yellow")
            else:
                time.sleep(0.35)
    return None


# symbol -> (market_ts, Future) for market discovery requests still running.
# Kept across passes so a timed-out wait never resubmits a request that is
# already in flight: the executor is shared with book polls and the
# safety-critical cancels, and duplicate discovery work could starve them.
DISCOVERY_IN_FLIGHT = {}


def _discovery_future_result(future, symbol):
    try:
        return future.result()
    except Exception as exc:
        log_event(f"{symbol} market discovery failed: {type(exc).__name__}", "yellow")
        return None


def _discover_markets(executor, market_ts, symbols, timeout=DISCOVERY_WAIT_SEC):
    """Fetch market info for `symbols`, waiting at most `timeout` seconds.

    Returns {symbol: market_info}. A request that outlives the budget stays in
    flight and is harvested by a later call rather than waited on or
    resubmitted, so discovery can no longer block the order-management loop
    for 2 attempts x 8s x N symbols with no deadline at all.
    """
    results = {}
    for symbol in symbols:
        entry = DISCOVERY_IN_FLIGHT.get(symbol)
        if entry is not None:
            entry_ts, entry_future = entry
            if entry_ts != market_ts:
                # A previous window's request: its result no longer applies.
                DISCOVERY_IN_FLIGHT.pop(symbol, None)
                entry = None
            elif entry_future.done():
                info = _discovery_future_result(entry_future, symbol)
                DISCOVERY_IN_FLIGHT.pop(symbol, None)
                if info is not None:
                    results[symbol] = info
                entry = None
        if entry is None:
            DISCOVERY_IN_FLIGHT[symbol] = (
                market_ts,
                executor.submit(get_market_info, market_ts, symbol),
            )
    pending = {
        future: symbol
        for symbol, (entry_ts, future) in DISCOVERY_IN_FLIGHT.items()
        if entry_ts == market_ts and symbol in symbols
    }
    if not pending:
        return results
    try:
        for future in as_completed(pending, timeout=timeout):
            symbol = pending[future]
            info = _discovery_future_result(future, symbol)
            DISCOVERY_IN_FLIGHT.pop(symbol, None)
            if info is not None:
                results[symbol] = info
    except TimeoutError:
        overdue = 0
        for future, symbol in pending.items():
            tracked = DISCOVERY_IN_FLIGHT.get(symbol)
            if tracked is None or tracked[1] is not future:
                continue  # harvested by the loop above
            if future.done():
                info = _discovery_future_result(future, symbol)
                DISCOVERY_IN_FLIGHT.pop(symbol, None)
                if info is not None:
                    results[symbol] = info
            else:
                overdue += 1
        if overdue:
            log_event(
                f"Market discovery exceeded {timeout:.0f}s; deferring {overdue} symbol(s)",
                "yellow",
            )
    return results


def _account_positions_by_token():
    if DRY_RUN:
        return {}
    user_address = os.getenv(PUBLIC_KEY_ENV_NAME)
    if not user_address:
        return None
    try:
        # Data API v1 /positions was retired. The unified SDK handles the v2
        # cursor-based response and parses its enveloped payload.
        positions_page_stream = _build_client().list_positions(
            user=user_address,
            page_size=100,
        )
        positions = {}
        page_count = 0
        for page in positions_page_stream:
            page_count += 1
            if page.has_more and (page.limit_reached or not page.next_cursor):
                log_event("positions pagination depth limit reached; account exposure is unknown", "red")
                return None
            for pos in page.items:
                asset = str(pos.asset_id or "")
                size = float(pos.current_size)
                if not asset or not math.isfinite(size) or size < 0:
                    log_event("positions response contains invalid asset or size; account exposure is unknown", "red")
                    return None
                if size == 0:
                    continue
                # Use the API's fee-inclusive total basis where available.
                basis = float(pos.total_cost_usdc)
                if not math.isfinite(basis) or basis < 0:
                    return None
                previous = positions.get(asset, {'shares': 0.0, 'cost': 0.0})
                positions[asset] = {
                    'shares': previous['shares'] + size,
                    'cost': previous['cost'] + basis,
                }
            if page.has_more and not page.next_cursor:
                log_event("positions pagination cursor missing; account exposure is unknown", "red")
                return None
            if page_count > 1000:
                log_event("positions pagination exceeded safety page limit", "red")
                return None
        return positions
    except Exception as e:
        log_event(f"positions fetch failed: {e}", "yellow")
        return None


def _refresh_live_exposure(client=None, journal=None):
    """Rebuild live capital reservations from complete CLOB/account snapshots."""
    if DRY_RUN:
        return _total_order_cost()
    client = client or _build_client()
    journal = journal or _accounting_journal()
    before_costs = _snapshot_order_costs()
    positions = _account_positions_by_token()
    if positions is None:
        raise RuntimeError("live exposure refresh blocked: positions snapshot is incomplete")

    open_orders = []
    page_count = 0
    for page in client.list_open_orders():
        page_count += 1
        if page.has_more and (page.limit_reached or not page.next_cursor):
            raise RuntimeError("live exposure refresh blocked: open-order pagination is incomplete")
        for order in page.items:
            if isinstance(order, dict):
                order_id = order.get("id") or order.get("order_id")
                status = str(order.get("status") or "").upper()
                price = order.get("price")
                size = order.get("original_size")
            else:
                order_id = getattr(order, "id", None) or getattr(order, "order_id", None)
                status = str(getattr(order, "status", "")).upper()
                price = getattr(order, "price", None)
                size = getattr(order, "original_size", None)
            if status in TERMINAL_ORDER_STATUSES:
                continue
            if status not in OPEN_ORDER_STATUSES:
                raise RuntimeError("live exposure refresh blocked: open order has unknown status")
            open_orders.append({"id": order_id, "price": price, "original_size": size})
        if page_count > 1000:
            raise RuntimeError("live exposure refresh blocked: open-order page limit exceeded")

    known_orders = journal.tracked_orders()
    costs = _build_live_exposure_costs(
        positions,
        open_orders,
        journal.unresolved_position_costs(),
        before_costs,
        known_orders,
    )
    costs = _merge_concurrent_exposure_changes(
        costs, before_costs, _snapshot_order_costs(),
    )
    _replace_order_costs(costs)
    return sum(costs.values())


def position_shares_for_token(token_id):
    positions = _account_positions_by_token()
    if positions is None:
        return None
    return float(positions.get(str(token_id), {}).get('shares', 0.0))


def _reconcile_startup_positions(market_states):
    """Reserve account-wide position cost before allowing another entry."""
    global SESSION_ENTRY_HALT_REASON
    if DRY_RUN:
        return
    positions = _account_positions_by_token()
    if positions is None:
        raise RuntimeError("Startup blocked: account positions could not be reconciled safely")
    for token_id, position in positions.items():
        _set_order_cost(f"position:{token_id}", position['cost'])
    for symbol, state in market_states.items():
        info = state.get("market_info") or {}
        holdings = []
        for side, key in (("UP", "up_token_id"), ("DOWN", "down_token_id")):
            token_id = info.get(key)
            if not token_id:
                continue
            shares = positions.get(str(token_id), {}).get('shares', 0.0)
            if not shares or shares <= 0:
                continue
            holdings.append((side, str(token_id), float(shares)))
        if holdings:
            total_shares = sum(shares for _, _, shares in holdings)
            if len(holdings) > 1:
                _set_entry_halt(
                    f"{symbol} has positions on both outcomes; account state requires manual review"
                )
            state["favored_side"] = holdings[0][0] if len(holdings) == 1 else "BOTH"
            state["favored_token_id"] = holdings[0][1] if len(holdings) == 1 else None
            state["entered"] = True
            state["filled_shares"] = total_shares
            state["entry_fill_price"] = MAX_BUY_PRICE
            state["filled_cost"] = sum(positions[token_id]['cost'] for _, token_id, _ in holdings)
            state["signal_counted"] = True
            exposure_key = f"startup:{symbol}:position"
            state["exposure_key"] = exposure_key
            log_event(
                f"{symbol} startup reconciliation: adopted {total_shares:.2f} "
                f"{'/'.join(side for side, _, _ in holdings)} "
                f"shares already on book (reserved ${state['filled_cost']:.2f})",
                "yellow",
            )


# ============================================================================
# CORE 95c BID SNIPER LOGIC
# ============================================================================
def pick_decided_side(up_book, down_book):
    up_ask = up_book['best_ask'] if up_book else None
    up_bid = up_book['best_bid'] if up_book else None
    down_ask = down_book['best_ask'] if down_book else None
    down_bid = down_book['best_bid'] if down_book else None

    up_qualifies = (
        up_ask is not None and up_ask >= ENTRY_THRESHOLD
        and up_bid is not None and up_bid >= MIN_DECIDED_BID
        and (down_bid is None or down_bid <= MAX_OPPOSITE_BID)
    )
    down_qualifies = (
        down_ask is not None and down_ask >= ENTRY_THRESHOLD
        and down_bid is not None and down_bid >= MIN_DECIDED_BID
        and (up_bid is None or up_bid <= MAX_OPPOSITE_BID)
    )

    if up_qualifies and down_qualifies:
        return ("UP", up_book) if up_ask >= down_ask else ("DOWN", down_book)
    if up_qualifies:
        return "UP", up_book
    if down_qualifies:
        return "DOWN", down_book
    return None, None


def compute_bid_target(favored_book, time_left=None, opposite_book=None):
    if not favored_book:
        return None
    best_ask = favored_book.get('best_ask')
    best_bid = favored_book.get('best_bid')
    if best_bid is None or best_bid < MIN_DECIDED_BID:
        return None
    opposite_bid = opposite_book.get('best_bid') if opposite_book else None
    if opposite_bid is not None and opposite_bid > MAX_OPPOSITE_BID:
        return None
    if best_ask is None:
        if best_bid < ENTRY_THRESHOLD:
            return None
        best_ask = 1.00
    elif best_ask < ENTRY_THRESHOLD:
        return None
    # Keep the post-only BUY strictly below the current best ask.
    max_maker_bid = round(best_ask - 0.01, 3)
    time_tier_cap = (
        min(MAX_BUY_PRICE, EARLY_WINDOW_MAX_BUY_PRICE)
        if time_left is not None and time_left > 30
        else MAX_BUY_PRICE
    )
    target = min(best_bid, max_maker_bid, time_tier_cap)
    return round(target, 3) if target >= 0.01 else None


def _update_ask_momentum(market_states, market_books):
    """Remember one-tick ask drops so entries avoid an actively falling side."""
    for symbol, state in market_states.items():
        up_book, down_book = market_books.get(symbol, (None, None))
        previous = state.setdefault('previous_asks', {})
        drops = state.setdefault('sharp_ask_drop', {})
        for side, book in (("UP", up_book), ("DOWN", down_book)):
            ask = book.get('best_ask') if book else None
            old_ask = previous.get(side)
            drops[side] = (
                ask is not None and old_ask is not None
                and ask <= old_ask - 0.02
            )
            if ask is not None:
                previous[side] = ask


def _current_exposure_usd():
    return _total_order_cost()


def _exposure_limit_usd():
    """Apply portfolio, simulated bankroll, and remaining session-loss caps."""
    if DRY_RUN:
        remaining_loss_budget = max(0.0, MAX_SESSION_LOSS_USD + SESSION_PAPER_PNL)
        return min(
            MAX_TOTAL_EXPOSURE_USD,
            max(0.0, SIM_BANKROLL_USD + SESSION_PAPER_PNL),
            remaining_loss_budget,
        )
    remaining_loss_budget = max(
        0.0, MAX_SESSION_LOSS_USD + SESSION_LIVE_REALIZED_PNL,
    )
    return min(MAX_TOTAL_EXPOSURE_USD, remaining_loss_budget)


def _place_fresh_bid(state, token_id, target_price, favored_book=None):
    global SESSION_ATTEMPTS, SESSION_TIMEOUTS, SESSION_ENTRY_HALT_REASON
    # Guard at the submit boundary as well as in the candidate loop. Async
    # accounting/feed workers can latch a halt after candidates were collected.
    with ENTRY_SUBMIT_LOCK:
        if SESSION_ENTRY_HALT_REASON:
            return
    if not DRY_RUN and (
        not CLOB_ORDER_HEARTBEAT_ENABLED
        or ORDER_HEARTBEAT_GUARD is None
        or not ORDER_HEARTBEAT_GUARD.healthy
    ):
        _set_entry_halt("live order heartbeat is not armed and healthy")
        _report_entry_halt(suffix="; refusing order")
        return
    queue_ahead = 0.0
    if DRY_RUN:
        if PAPER_CLOCK_SYNC.snapshot() is None:
            log_event("Paper bid skipped: CLOB clock is not calibrated", "yellow")
            return
        with TRADE_STREAM_LOCK:
            stream_status = TRADE_STREAM_STATUS
        if not stream_status.startswith("connected") or PAPER_TRADE_GAP:
            log_event(
                f"Paper bid skipped: public trade stream is {stream_status} or has a data gap",
                "yellow",
            )
            return
        bid_levels = (favored_book or {}).get("bid_levels")
        if bid_levels is None:
            log_event("Paper bid skipped: book depth unavailable for queue estimate", "yellow")
            return
        queue_ahead = sum(
            float(level_size) for level_price, level_size in bid_levels
            if float(level_price) >= target_price - 1e-9
        )
        if DRY_RUN_QUEUE_CAP_SHARES >= 0:
            queue_ahead = min(queue_ahead, DRY_RUN_QUEUE_CAP_SHARES)
    shares = calculate_shares(TARGET_NOTIONAL_USD, target_price)
    if shares <= 0:
        return
    order_notional = target_price * shares
    if order_notional > MAX_ORDER_NOTIONAL_USD + 1e-9:
        log_event(
            f"Order notional ${order_notional:.2f} exceeds MAX_ORDER_NOTIONAL_USD "
            f"${MAX_ORDER_NOTIONAL_USD:.2f}; bid rejected",
            "red",
        )
        return
    order_cost = order_notional
    if DRY_RUN:
        order_cost += order_notional * DRY_RUN_FEE_RATE + shares * DRY_RUN_SLIPPAGE
    current = _current_exposure_usd()
    exposure_limit = _exposure_limit_usd()
    if current + order_cost > exposure_limit:
        # The order-management loop checks every second. Keep the useful reason
        # visible without writing the same rejection to disk on every poll.
        now = time.monotonic()
        if now - float(state.get("last_exposure_log_at", 0.0)) >= 30.0:
            symbol = str((state.get("market_info") or {}).get("symbol") or "market").upper()
            log_event(
                f"{symbol} exposure cap reached (${current:.2f}+${order_cost:.2f} > "
                f"${exposure_limit:.2f}); skipping bid",
                "yellow",
            )
            state["last_exposure_log_at"] = now
        return
    # Order lifetime is decided by the same code in dry run and live so paper
    # rehearsal exercises exactly the rules execution will apply. The encoded
    # GTD timestamp includes Polymarket's 60s security threshold, so its
    # effective expiry is the market close; the SDK also demands 180s minimum
    # TTL plus 30s headroom. Neither is satisfiable inside the final 60s, so the
    # choice is a heartbeat-backed GTC order or no order at all.
    expiration_ts = _safe_market_gtd_expiration(state['market_ts'])
    if expiration_ts is None and not _gtc_snipe_orders_allowed():
        # This is deterministic and time based, so it is re-evaluated on every
        # attempt. Deliberately do NOT latch the session-wide halt here: that
        # would make recovery impossible later while protecting nothing, since
        # no resting order can exist when this condition holds.
        now_mono = time.monotonic()
        if now_mono - float(state.get('gtd_refusal_log_at', 0.0)) >= 30.0:
            symbol = str(
                (state.get('market_info') or {}).get('symbol') or 'market'
            ).upper()
            log_event(
                f"{symbol} bid refused: no safe order lifetime inside the final "
                f"{ENTRY_WINDOW_SEC}s (set CLOB_ALLOW_GTC_SNIPE_ORDERS=true to "
                "use a heartbeat-backed GTC order)",
                "yellow",
            )
            state['gtd_refusal_log_at'] = now_mono
        return
    # Hold the submit gate through the network call. Any asynchronous halt
    # setter is serialized before or after this order; after it latches, no
    # already-collected candidate can slip through.
    with ENTRY_SUBMIT_LOCK:
        if SESSION_ENTRY_HALT_REASON:
            return
        SESSION_ATTEMPTS += 1
        resp = place_limit_order(
            token_id, "BUY", target_price, shares,
            expiration_ts=expiration_ts,
        )
    if resp:
        oid = resp.get('orderID')
        if resp.get('success') and not oid:
            log_event("Order accepted without an ID; treating it as uncertain", "yellow")
            oid = 'timeout-assumed-live'
        if oid and oid != 'timeout-assumed-live':
            if DRY_RUN:
                with PAPER_ORDER_LOCK:
                    if oid in PAPER_ORDERS:
                        PAPER_ORDERS[oid]["queue_ahead"] = queue_ahead
            state['last_order_id'] = oid
            state['last_order_price'] = target_price
            state['open_order_price'] = target_price
            state['exposure_key'] = str(oid)
            _set_order_cost(oid, order_cost)
            if not DRY_RUN:
                info = state.get('market_info') or {}
                condition_id = info.get('condition_id')
                up_token = str(info.get('up_token_id') or '')
                down_token = str(info.get('down_token_id') or '')
                token_id = str(token_id)
                if not condition_id or token_id not in (up_token, down_token):
                    _set_entry_halt(
                        "accepted order lacks an authoritative condition/outcome mapping"
                    )
                    _report_entry_halt()
                else:
                    try:
                        _accounting_journal().record_order(
                            str(oid), str(condition_id), token_id,
                            0 if token_id == up_token else 1,
                            "BUY", float(target_price), float(shares),
                        )
                    except Exception as exc:
                        _set_entry_halt("durable order journal write failed")
                        log_event(f"CRITICAL: journal write failed ({type(exc).__name__})", "red")
        elif oid == 'timeout-assumed-live':
            SESSION_TIMEOUTS += 1
            _set_entry_halt(
                "order submission outcome is unknown; no additional orders will be sent"
            )
            state['last_order_id'] = 'timeout-assumed-live'
            state['last_order_price'] = target_price
            state['open_order_price'] = target_price
            exposure_key = f"timeout:{state['market_info']['slug']}"
            state['exposure_key'] = exposure_key
            _set_order_cost(exposure_key, order_cost)


def new_market_state(market_ts, market_info):
    """Create independent order/entry state for one asset's market window."""
    return {
        'market_ts': market_ts,
        'market_info': market_info,
        'favored_side': None,
        'favored_token_id': None,
        'favored_since': 0.0,
        'entered': False,
        'entry_fill_price': None,
        'filled_shares': 0.0,
        'filled_cost': 0.0,
        'signal_counted': False,
        'last_order_id': None,
        'exposure_key': None,
        'last_order_price': None,
        'open_order_price': None,
        'last_order_update': 0.0,
    }


def _set_trade_stream_tokens(market_states):
    """Subscribe current markets and unresolved paper positions for resolutions."""
    global TRADE_STREAM_TOKENS
    tokens = {
        str(state.get("market_info", {}).get(key))
        for state in market_states.values()
        for key in ("up_token_id", "down_token_id")
        if state.get("market_info", {}).get(key)
    }
    if DRY_RUN:
        with PAPER_ORDER_LOCK:
            for position in PAPER_POSITIONS.values():
                tokens.update(str(token) for token in position.get("market_tokens", ()) if token)
    tokens = tuple(sorted(tokens))
    with TRADE_STREAM_LOCK:
        if tokens != TRADE_STREAM_TOKENS:
            TRADE_STREAM_TOKENS = tokens


def _queue_paper_ws_resolution(payload):
    """Convert the public CLOB market_resolved event into a verified payout row."""
    condition_id = str(payload.get("market") or payload.get("condition_id") or "")
    winning_token = str(payload.get("winning_asset_id") or payload.get("winningAssetId") or "")
    winning_outcome = str(payload.get("winning_outcome") or payload.get("winningOutcome") or "").strip().lower()
    if not condition_id:
        return False
    with PAPER_ORDER_LOCK:
        matching = [
            position for position in PAPER_POSITIONS.values()
            if str(position.get("condition_id") or "") == condition_id
        ]
        if not matching:
            return False
        market_tokens = matching[0].get("market_tokens") or ()
        if not winning_token and winning_outcome in {"up", "down"}:
            side_index = 0 if winning_outcome == "up" else 1
            winning_token = str(market_tokens[side_index]) if len(market_tokens) == 2 else ""
        if winning_token not in market_tokens:
            return False
        slug = str(matching[0].get("market_slug") or "")
        if not slug:
            return False
        payout_by_token = {str(token): float(str(token) == winning_token) for token in market_tokens}
    with PAPER_RESOLUTION_RESULTS_LOCK:
        PAPER_RESOLUTION_RESULTS.append({
            "condition_id": condition_id,
            "market_slug": slug,
            "winning_token_id": winning_token,
            "payout_by_token": payout_by_token,
            "resolved_at": str(payload.get("timestamp") or ""),
            "source": "clob_market_resolved",
        })
    return True


def _paper_trade_feed_health():
    with PAPER_TRADE_EVENT_LOCK:
        result = dict(PAPER_TRADE_FEED_COUNTS)
    clock = PAPER_CLOCK_SYNC.snapshot()
    result["clock"] = (
        f"{clock.offset_ms:+d}ms ±{clock.uncertainty_ms}ms"
        if clock else "UNSYNCED"
    )
    result["clock_ok"] = clock is not None
    return result


def _session_execution_rates(signals, attempts, entries):
    """Return order attempts per signal and fills per order attempt."""
    signal_count = max(0, int(signals))
    attempt_count = max(0, int(attempts))
    entry_count = max(0, int(entries))
    return {
        # Attempts include reprices, so this is a ratio, not a percentage and
        # can legitimately exceed 1.0.
        "orders_per_signal": attempt_count / signal_count if signal_count else None,
        "entry_rate": entry_count / attempt_count * 100.0 if attempt_count else None,
    }


def _trade_event_timestamp_ms(value):
    """Parse CLOB event time (epoch seconds/ms or ISO-8601) to epoch ms."""
    if value is None:
        return None
    try:
        numeric = float(value)
        if math.isfinite(numeric) and numeric > 0:
            return int(numeric * 1000 if numeric < 100_000_000_000 else numeric)
    except (TypeError, ValueError):
        pass
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return int(parsed.timestamp() * 1000)
    except (TypeError, ValueError, OverflowError):
        return None


def _paper_clock_sync_worker():
    """Refresh the CLOB clock off the market-data and order-management threads."""
    while not TRADE_STREAM_STOP.is_set():
        try:
            snapshot = PAPER_CLOCK_SYNC.sync()
            log_event(
                f"CLOB event clock calibrated: {snapshot.offset_ms:+d}ms "
                f"±{snapshot.uncertainty_ms}ms",
                "cyan",
            )
            delay = 30.0
        except Exception as exc:
            log_event(f"Paper feed clock calibration failed: {type(exc).__name__}", "yellow")
            delay = 5.0
        TRADE_STREAM_STOP.wait(delay)


def _paper_trade_stream_worker():
    """Receive public CLOB trade prints; never block the order or UI thread."""
    global TRADE_STREAM_STATUS, PAPER_TRADE_GAP, SESSION_ENTRY_HALT_REASON
    global PAPER_STREAM_CONNECTED_SINCE, PAPER_TRADE_GAP_SINCE
    from websockets.sync.client import connect

    url = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
    backoff = 1.0
    had_connection = False
    while not TRADE_STREAM_STOP.is_set():
        with TRADE_STREAM_LOCK:
            tokens = TRADE_STREAM_TOKENS
        if not tokens:
            TRADE_STREAM_STATUS = "waiting for markets"
            TRADE_STREAM_STOP.wait(0.5)
            continue
        try:
            with connect(
                url,
                ping_interval=20,
                ping_timeout=20,
                open_timeout=10,
                close_timeout=3,
                max_size=8 * 1024 * 1024,
                max_queue=1000,
            ) as ws:
                ws.send(json.dumps({
                    "assets_ids": list(tokens),
                    "type": "market",
                    "custom_feature_enabled": True,
                }))
                TRADE_STREAM_STATUS = "connected"
                PAPER_STREAM_CONNECTED_SINCE = time.time()
                had_connection = True
                backoff = 1.0
                while not TRADE_STREAM_STOP.is_set():
                    with TRADE_STREAM_LOCK:
                        current_tokens = TRADE_STREAM_TOKENS
                    if current_tokens != tokens:
                        break
                    try:
                        raw = ws.recv(timeout=1)
                    except TimeoutError:
                        continue
                    events = json.loads(raw)
                    for event in events if isinstance(events, list) else [events]:
                        if not isinstance(event, dict):
                            continue
                        payload = event.get("payload") if isinstance(event.get("payload"), dict) else event
                        event_type = str(
                            event.get("event_type") or payload.get("event_type")
                            or payload.get("type") or event.get("type") or ""
                        )
                        if event_type == "market_resolved":
                            _queue_paper_ws_resolution(payload)
                            continue
                        token = str(payload.get("asset_id") or payload.get("assetId") or "")
                        if event_type != "last_trade_price" or token not in tokens:
                            continue
                        try:
                            price = float(payload.get("price") or 0)
                            size = float(payload.get("size") or 0)
                        except (TypeError, ValueError):
                            continue
                        side = str(payload.get("side") or "").upper()
                        source_event_ms = _trade_event_timestamp_ms(payload.get("timestamp"))
                        if not (math.isfinite(price) and math.isfinite(size) and price > 0 and size > 0):
                            continue
                        received_ms = int(time.time() * 1000)
                        if source_event_ms is None:
                            with PAPER_TRADE_EVENT_LOCK:
                                PAPER_TRADE_FEED_COUNTS["missing_timestamp"] += 1
                            continue
                        clock_snapshot = PAPER_CLOCK_SYNC.snapshot()
                        if clock_snapshot is None:
                            with PAPER_TRADE_EVENT_LOCK:
                                PAPER_TRADE_FEED_COUNTS["stale"] += 1
                            continue
                        event_ms = source_event_ms - clock_snapshot.offset_ms
                        age_ms = received_ms - event_ms
                        clock_uncertainty_ms = clock_snapshot.uncertainty_ms
                        if age_ms < -clock_uncertainty_ms:
                            with PAPER_TRADE_EVENT_LOCK:
                                PAPER_TRADE_FEED_COUNTS["future_timestamp"] += 1
                            continue
                        with PAPER_TRADE_EVENT_LOCK:
                            PAPER_TRADE_FEED_COUNTS["max_age_ms"] = max(
                                PAPER_TRADE_FEED_COUNTS["max_age_ms"], max(0, age_ms)
                            )
                            if (age_ms < -clock_uncertainty_ms
                                    or age_ms + clock_uncertainty_ms > DRY_RUN_MAX_EVENT_AGE_MS):
                                PAPER_TRADE_FEED_COUNTS["stale"] += 1
                            else:
                                PAPER_TRADE_FEED_COUNTS["fresh"] += 1
                        if (age_ms < -clock_uncertainty_ms
                                or age_ms + clock_uncertainty_ms > DRY_RUN_MAX_EVENT_AGE_MS):
                            continue
                        tx_hash = str(
                            payload.get("transaction_hash")
                            or payload.get("transactionHash")
                            or ""
                        )
                        key = (tx_hash, token, price, size, side) if tx_hash else (
                            token, price, size, side, str(payload.get("timestamp") or "")
                        )
                        with PAPER_TRADE_EVENT_LOCK:
                            if key in PAPER_TRADE_DEDUPE_SET:
                                continue
                            if len(PAPER_TRADE_DEDUPE) == PAPER_TRADE_DEDUPE.maxlen:
                                PAPER_TRADE_DEDUPE_SET.discard(PAPER_TRADE_DEDUPE[0])
                            PAPER_TRADE_DEDUPE.append(key)
                            PAPER_TRADE_DEDUPE_SET.add(key)
                            if len(PAPER_TRADE_EVENTS) == PAPER_TRADE_EVENTS.maxlen:
                                PAPER_TRADE_GAP = True
                                PAPER_TRADE_GAP_SINCE = time.time()
                            PAPER_TRADE_EVENTS.append({
                                "asset_id": token,
                                "price": price,
                                "size": size,
                                "side": side,
                                "event_ms": event_ms,
                                "source_event_ms": source_event_ms,
                                "clock_uncertainty_ms": clock_uncertainty_ms,
                                "received_ms": received_ms,
                            })
            if TRADE_STREAM_STOP.is_set():
                break
            with TRADE_STREAM_LOCK:
                changed_tokens = TRADE_STREAM_TOKENS != tokens
            if changed_tokens:
                TRADE_STREAM_STATUS = "subscribing"
                continue
            TRADE_STREAM_STATUS = "reconnecting"
            PAPER_STREAM_CONNECTED_SINCE = 0.0
            if had_connection:
                with PAPER_ORDER_LOCK:
                    has_resting = any(o.get("status") == "LIVE" for o in PAPER_ORDERS.values())
                if has_resting:
                    PAPER_TRADE_GAP = True
                    PAPER_TRADE_GAP_SINCE = time.time()
                    _set_entry_halt(
                        "paper trade stream disconnected with resting orders; fills are unknown"
                    )
                    _report_entry_halt()
            had_connection = True
        except Exception as exc:
            TRADE_STREAM_STATUS = "reconnecting"
            PAPER_STREAM_CONNECTED_SINCE = 0.0
            if had_connection:
                with PAPER_ORDER_LOCK:
                    has_resting = any(o.get("status") == "LIVE" for o in PAPER_ORDERS.values())
                if has_resting:
                    PAPER_TRADE_GAP = True
                    PAPER_TRADE_GAP_SINCE = time.time()
                    _set_entry_halt(
                        "paper trade stream failed with resting orders; fills are unknown"
                    )
                    _report_entry_halt()
            had_connection = True
            log_event(f"Paper trade stream unavailable: {type(exc).__name__}", "yellow")
            TRADE_STREAM_STOP.wait(backoff)
            backoff = min(15.0, backoff * 2)


def _maybe_recover_paper_gap():
    """Clear a paper-feed gap once the stream has been stable again.

    A single websocket blip used to latch PAPER_TRADE_GAP for the life of the
    process: every later bid was refused, resting orders were frozen as
    UNKNOWN and only a restart cleared it. Matching is safe to resume once
    the gap is at least PAPER_GAP_RECOVERY_SEC old, the socket has been
    continuously connected for that long and the CLOB clock is calibrated
    (the caller only runs this after a successful clock snapshot).
    Orders already marked UNKNOWN stay retired — their prints during the gap
    are gone — and keep their reservations until the market window closes.
    """
    global PAPER_TRADE_GAP, PAPER_TRADE_GAP_SINCE
    if not PAPER_TRADE_GAP:
        return
    now = time.time()
    gap_since = PAPER_TRADE_GAP_SINCE
    with TRADE_STREAM_LOCK:
        connected_since = PAPER_STREAM_CONNECTED_SINCE
    if not gap_since or now - gap_since < PAPER_GAP_RECOVERY_SEC:
        return
    if not connected_since or now - connected_since < PAPER_GAP_RECOVERY_SEC:
        return
    PAPER_TRADE_GAP = False
    PAPER_TRADE_GAP_SINCE = 0.0
    log_event(
        f"Paper trade stream stable for {PAPER_GAP_RECOVERY_SEC:.0f}s; "
        "resuming fill matching (orders hit by the gap stay retired)",
        "green",
    )
    _clear_entry_halt({
        "paper trade stream disconnected with resting orders; fills are unknown",
        "paper trade stream failed with resting orders; fills are unknown",
        "CLOB clock calibration expired with resting paper orders",
    })


def _retire_untrackable_paper_orders(previous_states):
    """Release reservations for paper orders whose fills can no longer be seen.

    A feed gap retires a resting paper order (its prints are gone) and keeps
    its full reservation for the rest of the market window, because it may
    have filled again during the gap. Once the window closes the order cannot
    fill any more, so the reservation is released here — otherwise every
    websocket blip would permanently consume exposure capacity and slowly
    brick the session. Any fill observed before the gap keeps its capital
    reserved as a position until official resolution.
    """
    if not DRY_RUN:
        return
    for symbol, state in previous_states.items():
        order_id = state.get("last_order_id")
        retired_key = state.get("retired_order_key")
        is_ambiguous = order_id == "timeout-assumed-live"
        if not order_id and not retired_key and not is_ambiguous:
            continue
        if order_id and not is_ambiguous:
            with PAPER_ORDER_LOCK:
                order = PAPER_ORDERS.get(str(order_id))
            if order is not None and str(order.get("status") or "").upper() != "UNKNOWN":
                # Still a normal order: settle_cancel() owns it.
                continue
        if is_ambiguous:
            key = str(state.get("exposure_key") or
                      "timeout:" + str((state.get("market_info") or {}).get("slug") or ""))
        else:
            key = str(state.get("exposure_key") or retired_key or order_id)
        released = _pop_order_cost(key)
        if released is None:
            continue
        shares = float(state.get("filled_shares") or 0.0)
        token_id = str(state.get("favored_token_id") or "")
        if shares > 0 and token_id:
            fill_cost = float(state.get("filled_cost") or 0.0)
            _set_order_cost(f"position:{token_id}", fill_cost)
            log_event(
                f"{symbol} untrackable paper order retired at window close: "
                f"{shares:.2f}sh fill kept reserved (${fill_cost:.2f}), "
                f"${max(0.0, released - fill_cost):.2f} unknown remainder released",
                "yellow",
            )
        else:
            log_event(
                f"{symbol} untrackable paper order retired at window close; "
                f"released ${released:.2f} reservation",
                "yellow",
            )


def _simulate_paper_fills(market_states, market_books):
    # Cancellation workers and the order-management loop share paper orders.
    # Serialize matching with status/cancel transitions so a partial match
    # cannot race a cancel and leave an untracked live remainder.
    with PAPER_ORDER_LOCK:
        _simulate_paper_fills_locked(market_states, market_books)


def _simulate_paper_fills_locked(market_states, market_books):
    """Apply only subsequent SELL trade prints after estimated queue ahead clears."""
    global PAPER_TRADE_GAP, PAPER_TRADE_GAP_SINCE, SESSION_ENTRY_HALT_REASON
    if not DRY_RUN:
        return
    if PAPER_CLOCK_SYNC.snapshot() is None:
        if any(order.get("status") == "LIVE" for order in PAPER_ORDERS.values()):
            PAPER_TRADE_GAP = True
            PAPER_TRADE_GAP_SINCE = time.time()
            _set_entry_halt("CLOB clock calibration expired with resting paper orders")
        return
    if PAPER_TRADE_GAP:
        _maybe_recover_paper_gap()
    if PAPER_TRADE_GAP:
        for order in PAPER_ORDERS.values():
            if order.get("status") == "LIVE":
                order["status"] = "UNKNOWN"
        return
    if DRY_RUN_ALWAYS_FILL:
        for order_id, order in list(PAPER_ORDERS.items()):
            if order.get("status") == "LIVE":
                order["size_matched"] = float(order["size"])
                order["status"] = "MATCHED"
                PAPER_MATCH_DIAGNOSTICS["matched_prints"] += 1
                PAPER_MATCH_DIAGNOSTICS["matched_shares"] += float(order["size"])
                log_event(
                    f"paper always-fill {float(order['size']):.2f}sh "
                    f"@ ${float(order['price']):.3f}",
                    "green",
                )
        return
    with PAPER_TRADE_EVENT_LOCK:
        trades = list(PAPER_TRADE_EVENTS)
        PAPER_TRADE_EVENTS.clear()
    if not trades:
        return
    states_by_order = {
        str(state.get("last_order_id")): (symbol, state)
        for symbol, state in market_states.items()
        if state.get("last_order_id")
    }
    for trade in trades:
        for order_id, (symbol, state) in states_by_order.items():
            order = PAPER_ORDERS.get(order_id)
            if not order or order.get("status") != "LIVE":
                continue
            if str(order.get("token_id")) != trade["asset_id"]:
                continue
            if DRY_RUN_FORCE_FILL:
                order["size_matched"] = float(order["size"])
                order["status"] = "MATCHED"
                log_event(
                    f"{symbol} paper forced fill {float(order['size']):.2f}sh "
                    f"@ ${float(order['price']):.3f}",
                    "green",
                )
                continue
            if trade["side"] != "SELL":
                continue
            earliest_fill_ms = (
                int(float(order["created_at"]) * 1000)
                + DRY_RUN_EXECUTION_DELAY_MS
                + int(trade.get("clock_uncertainty_ms") or 0)
            )
            if trade.get("event_ms") is None or trade["event_ms"] < earliest_fill_ms:
                continue
            if trade["price"] > float(order["price"]) + 1e-9:
                continue
            PAPER_MATCH_DIAGNOSTICS["eligible_sell_prints"] += 1
            queue_before = max(0.0, float(order.get("queue_ahead") or 0.0))
            queue_consumed = min(queue_before, trade["size"])
            order["queue_ahead"] = queue_before - queue_consumed
            PAPER_MATCH_DIAGNOSTICS["queue_ahead_consumed"] += queue_consumed
            fillable = max(0.0, trade["size"] - queue_consumed)
            remaining = max(0.0, float(order["size"]) - float(order.get("size_matched") or 0.0))
            matched = min(remaining, fillable)
            if matched <= 0:
                PAPER_MATCH_DIAGNOSTICS["queue_blocked_prints"] += 1
                continue
            PAPER_MATCH_DIAGNOSTICS["matched_prints"] += 1
            PAPER_MATCH_DIAGNOSTICS["matched_shares"] += matched
            order["size_matched"] = float(order.get("size_matched") or 0.0) + matched
            order["status"] = (
                "MATCHED" if order["size_matched"] >= float(order["size"]) - 1e-8
                else "LIVE"
            )
            log_event(
                f"{symbol} paper SELL print filled {matched:.2f}sh @ ${order['price']:.3f} "
                f"(queue remaining {order['queue_ahead']:.2f})",
                "green",
            )


    if DRY_RUN_SIM_FILL_RATE > 0.0 and trades:
        for order_id, (symbol, state) in states_by_order.items():
            order = PAPER_ORDERS.get(order_id)
            if not order or order.get("status") != "LIVE":
                continue
            if random.random() < DRY_RUN_SIM_FILL_RATE:
                order["size_matched"] = float(order["size"])
                order["status"] = "MATCHED"
                log_event(
                    f"{symbol} paper simulated fill {float(order['size']):.2f}sh "
                    f"@ ${float(order['price']):.3f}",
                    "green",
                )


def _worst_marked_position(market_states, market_books):
    """Return (symbol, marked_pnl, unknown) across held positions.

    `symbol` is the position with the most negative mark among those with a
    usable book (None when no held position can be marked). `unknown` is True
    when at least one held position has no usable book: its mark cannot be
    evaluated, so a latched marked-loss halt must stay latched instead of
    being cleared on incomplete data.
    """
    worst_symbol = None
    worst_pnl = 0.0
    unknown = False
    for symbol, state in market_states.items():
        if not state.get('entered'):
            continue
        shares = float(state.get('filled_shares') or 0.0)
        cost = float(state.get('filled_cost') or 0.0)
        if shares <= 0 or cost <= 0:
            continue
        side = state.get('favored_side')
        up_book, down_book = market_books.get(symbol, (None, None))
        held_book = up_book if side == "UP" else down_book if side == "DOWN" else None
        bid = held_book.get('best_bid') if held_book else None
        if bid is None:
            unknown = True
            continue
        marked_pnl = shares * float(bid) - cost
        if DRY_RUN:
            marked_pnl -= (float(bid) * DRY_RUN_FEE_RATE + DRY_RUN_SLIPPAGE) * shares
        if worst_symbol is None or marked_pnl < worst_pnl:
            worst_symbol = symbol
            worst_pnl = marked_pnl
    return worst_symbol, worst_pnl, unknown


def _refresh_recoverable_halt(market_states, market_books):
    """Re-evaluate entry halts whose cause may have resolved.

    Exactly three reasons self-heal, because each has a condition that can
    become false again:
      * "remaining session-loss budget ... fully reserved" — clears when the
        committed exposure drops strictly below the remaining loss budget
        (equal still leaves no room). If the realized loss itself reaches
        the limit meanwhile, it converts to the permanent session-loss halt.
      * "<symbol> marked loss reached" — clears when every held position can
        be marked again and the worst mark recovered above the limit; a
        position with no book keeps the halt latched.
      * "<symbol> order status is unavailable" — clears once that order is
        no longer tracked (retired after a feed gap, or the market went
        away); a successful status read clears it at its set-site too.

    Permanent halts (realized session loss, ambiguous submission, heartbeat,
    journal/condition-mapping failures, paper-feed gaps) fall through
    untouched: their owning code clears them. Returns True when the active
    halt was cleared.
    """
    reason = SESSION_ENTRY_HALT_REASON
    if not reason:
        return False
    should_clear = False
    refreshed = None
    if reason.startswith("remaining session-loss budget"):
        realized_pnl = SESSION_PAPER_PNL if DRY_RUN else SESSION_LIVE_REALIZED_PNL
        if realized_pnl <= -MAX_SESSION_LOSS_USD:
            # The loss limit itself is now reached: latch the permanent
            # reason so this halt can never self-heal afterwards.
            _set_entry_halt(f"session loss reached ${realized_pnl:.2f}")
            return False
        remaining_loss_budget = max(0.0, MAX_SESSION_LOSS_USD + realized_pnl)
        committed_exposure = _current_exposure_usd()
        if committed_exposure < remaining_loss_budget:
            should_clear = True
        else:
            refreshed = (
                f"remaining session-loss budget ${remaining_loss_budget:.2f} is fully "
                f"reserved by ${committed_exposure:.2f} exposure"
            )
    elif " marked loss reached $" in reason:
        symbol, marked_pnl, unknown = _worst_marked_position(market_states, market_books)
        if unknown:
            # At least one held position has no book: cannot prove recovery.
            return False
        if symbol is None or marked_pnl > -MAX_POSITION_LOSS_USD:
            should_clear = True
        else:
            refreshed = (
                f"{symbol} marked loss reached ${marked_pnl:.2f} "
                f"(limit -${MAX_POSITION_LOSS_USD:.2f})"
            )
    elif " order status is unavailable" in reason:
        symbol = reason.split(" order status is unavailable", 1)[0]
        state = market_states.get(symbol)
        if state is None or not state.get("last_order_id"):
            # The order is no longer tracked, so its status can no longer
            # fail to read for this market.
            should_clear = True
    else:
        return False
    if should_clear:
        if _clear_entry_halt({reason}):
            log_event(f"Entry halt cleared: {reason}", "green")
            return True
        return False
    if refreshed and refreshed != reason:
        # Exposure or PnL moved: keep the latched reason's numbers current.
        _set_entry_halt(refreshed)
    return False


def _update_entry_halt(market_states, market_books):
    """Halt new entries when realized or committed risk reaches its limit.

    Recoverable halts are re-evaluated first so a resolved cause (exposure
    released, mark recovered, order no longer tracked) lifts the halt
    instead of freezing the session for the rest of the process.
    """
    global SESSION_ENTRY_HALT_REASON
    _refresh_recoverable_halt(market_states, market_books)
    if SESSION_ENTRY_HALT_REASON:
        _report_entry_halt(suffix="; halting new entries and canceling resting bids")
        return
    realized_pnl = SESSION_PAPER_PNL if DRY_RUN else SESSION_LIVE_REALIZED_PNL
    if realized_pnl <= -MAX_SESSION_LOSS_USD:
        _set_entry_halt(f"session loss reached ${realized_pnl:.2f}")
    else:
        remaining_loss_budget = max(0.0, MAX_SESSION_LOSS_USD + realized_pnl)
        committed_exposure = _current_exposure_usd()
        if committed_exposure >= remaining_loss_budget and committed_exposure > 0:
            _set_entry_halt(
                f"remaining session-loss budget ${remaining_loss_budget:.2f} is fully "
                f"reserved by ${committed_exposure:.2f} exposure"
            )
    if not SESSION_ENTRY_HALT_REASON:
        for symbol, state in market_states.items():
            if state.get('last_order_id') == 'timeout-assumed-live':
                _set_entry_halt(
                    f"{symbol} order submit is ambiguous; waiting for exchange-side GTD expiry"
                )
                break
    if not SESSION_ENTRY_HALT_REASON:
        symbol, marked_pnl, _unknown = _worst_marked_position(market_states, market_books)
        if symbol is not None and marked_pnl <= -MAX_POSITION_LOSS_USD:
            _set_entry_halt(
                f"{symbol} marked loss reached ${marked_pnl:.2f} "
                f"(limit -${MAX_POSITION_LOSS_USD:.2f})"
            )
    if SESSION_ENTRY_HALT_REASON:
        _report_entry_halt(suffix="; halting new entries and canceling resting bids")


def _short_address(address):
    if not address:
        return "missing"
    return f"{address[:6]}...{address[-4:]}"


def _validate_configuration():
    numeric_values = {
        "TARGET_NOTIONAL_USD": TARGET_NOTIONAL_USD,
        "MAX_ORDER_NOTIONAL_USD": MAX_ORDER_NOTIONAL_USD,
        "MAX_TOTAL_EXPOSURE_USD": MAX_TOTAL_EXPOSURE_USD,
        "MAX_SESSION_LOSS_USD": MAX_SESSION_LOSS_USD,
        "MAX_POSITION_LOSS_USD": MAX_POSITION_LOSS_USD,
        "SIM_BANKROLL_USD": SIM_BANKROLL_USD,
        "ENTRY_THRESHOLD": ENTRY_THRESHOLD,
        "MAX_BUY_PRICE": MAX_BUY_PRICE,
        "MIN_DECIDED_BID": MIN_DECIDED_BID,
        "MAX_OPPOSITE_BID": MAX_OPPOSITE_BID,
        "EARLY_WINDOW_MAX_BUY_PRICE": EARLY_WINDOW_MAX_BUY_PRICE,
        "DRY_RUN_FEE_RATE": DRY_RUN_FEE_RATE,
        "DRY_RUN_SLIPPAGE": DRY_RUN_SLIPPAGE,
    }
    invalid = [name for name, value in numeric_values.items() if not math.isfinite(value)]
    invalid.extend(
        name for name, value in (
            ("TARGET_NOTIONAL_USD", TARGET_NOTIONAL_USD),
            ("MAX_ORDER_NOTIONAL_USD", MAX_ORDER_NOTIONAL_USD),
            ("MAX_TOTAL_EXPOSURE_USD", MAX_TOTAL_EXPOSURE_USD),
            ("MAX_SESSION_LOSS_USD", MAX_SESSION_LOSS_USD),
            ("MAX_POSITION_LOSS_USD", MAX_POSITION_LOSS_USD),
            ("SIM_BANKROLL_USD", SIM_BANKROLL_USD),
        ) if value <= 0
    )
    if not (0 < ENTRY_THRESHOLD < 1 and 0 < MAX_BUY_PRICE <= 1):
        invalid.append("ENTRY_THRESHOLD/MAX_BUY_PRICE")
    if not (0 < EARLY_WINDOW_MAX_BUY_PRICE <= MAX_BUY_PRICE):
        invalid.append("EARLY_WINDOW_MAX_BUY_PRICE")
    if not (0 <= MAX_OPPOSITE_BID < 1 and 0 <= MIN_DECIDED_BID < 1):
        invalid.append("MIN_DECIDED_BID/MAX_OPPOSITE_BID")
    if SIGNATURE_TYPE not in (0, 1, 2):
        invalid.append("SIGNATURE_TYPE (must match the funded wallet: 0, 1, or 2)")
    if DRY_RUN_FEE_RATE < 0 or DRY_RUN_SLIPPAGE < 0:
        invalid.append("DRY_RUN_FEE_RATE/DRY_RUN_SLIPPAGE")
    if not (0 <= DRY_RUN_EXECUTION_DELAY_MS <= 5000):
        invalid.append("DRY_RUN_EXECUTION_DELAY_MS (must be 0..5000)")
    if not (100 <= DRY_RUN_MAX_EVENT_AGE_MS <= 60000):
        invalid.append("DRY_RUN_MAX_EVENT_AGE_MS (must be 100..60000)")
    if not (0 <= STOP_THRESHOLD_SEC < ENTRY_WINDOW_SEC < MARKET_DURATION):
        invalid.append("STOP_THRESHOLD_SEC/ENTRY_WINDOW_SEC")
    if not (STOP_THRESHOLD_SEC < SOFT_ENTRY_CUTOFF_SEC < ENTRY_WINDOW_SEC):
        invalid.append("STOP_THRESHOLD_SEC/SOFT_ENTRY_CUTOFF_SEC/ENTRY_WINDOW_SEC")
    if ORDER_UPDATE_INTERVAL <= 0:
        invalid.append("ORDER_UPDATE_INTERVAL")
    if invalid:
        raise SystemExit("Invalid configuration values: " + ", ".join(dict.fromkeys(invalid)))

    if DRY_RUN:
        return
    if CLOB_ALLOW_GTC_SNIPE_ORDERS and not (
        CLOB_ORDER_HEARTBEAT_ENABLED and CLOB_HEARTBEAT_DEDICATED_KEY_ACK
    ):
        raise SystemExit(
            "CLOB_ALLOW_GTC_SNIPE_ORDERS=true requires "
            "CLOB_ORDER_HEARTBEAT_ENABLED=true and "
            "CLOB_HEARTBEAT_DEDICATED_KEY_ACK=true: a GTC order has no "
            "exchange-side expiry, so the API-key heartbeat cancel-all "
            "backstop is mandatory."
        )
    if not CLOB_ORDER_HEARTBEAT_ENABLED:
        raise SystemExit(
            "Live mode requires CLOB_ORDER_HEARTBEAT_ENABLED=true; the watchdog is "
            "API-key-wide and is best-effort, so use a dedicated API key."
        )
    if not CLOB_HEARTBEAT_DEDICATED_KEY_ACK:
        raise SystemExit(
            "Live mode requires CLOB_HEARTBEAT_DEDICATED_KEY_ACK=true after confirming "
            "the API key is dedicated to this bot."
        )
    missing = [name for name in (PRIVATE_KEY_ENV_NAME, PUBLIC_KEY_ENV_NAME) if not os.getenv(name)]
    placeholders = [
        name for name in (PRIVATE_KEY_ENV_NAME, PUBLIC_KEY_ENV_NAME)
        if os.getenv(name) and ("YOUR_" in os.getenv(name).upper() or "..." in os.getenv(name))
    ]
    if missing:
        print(colored("Configuration incomplete. Copy .env.example to .env and fill in:", "red", attrs=["bold"]))
        for name in missing:
            print(f"  - {name}")
        raise SystemExit(2)
    if placeholders:
        print(colored("Replace the placeholder values in .env before launching:", "red", attrs=["bold"]))
        for name in placeholders:
            print(f"  - {name}")
        raise SystemExit(2)
    raise SystemExit(
        "Live mode is disabled: this script does not yet track authoritative live "
        "fills and realized settlement PnL, so its session-loss limit cannot be enforced. "
        "Durable order/trade/resolution accounting and crash recovery have not been "
        "verified end to end against an authenticated production account or actual "
        "settlement timing. Order lifetime is a separate, opt-in decision rather than "
        "a hard blocker: a GTD order that expires at market close needs at least 150 "
        "seconds remaining, which this strategy never has, so posting in the final 60 "
        "seconds requires the explicitly armed CLOB_ALLOW_GTC_SNIPE_ORDERS path "
        "backed by the best-effort API-key heartbeat. Keep DRY_RUN=true until "
        "settlement accounting is verified."
    )


def _arm_order_heartbeat():
    """Start the API-key watchdog only after account reconciliation succeeded."""
    global ORDER_HEARTBEAT_GUARD
    if DRY_RUN or not CLOB_ORDER_HEARTBEAT_ENABLED:
        return True
    if not CLOB_HEARTBEAT_DEDICATED_KEY_ACK:
        raise RuntimeError("Startup blocked: heartbeat requires a dedicated API key")
    if ORDER_HEARTBEAT_GUARD is None:
        ORDER_HEARTBEAT_GUARD = OrderHeartbeatGuard()
    if not ORDER_HEARTBEAT_GUARD.tick(_build_client()):
        raise RuntimeError(
            "Startup blocked: order heartbeat could not be armed: "
            f"{ORDER_HEARTBEAT_GUARD.failure_reason}"
        )
    return True


def _tick_order_heartbeat():
    """Fail closed once if heartbeat liveness is lost; avoid log flooding."""
    global SESSION_ENTRY_HALT_REASON
    if DRY_RUN or ORDER_HEARTBEAT_GUARD is None:
        return True
    if ORDER_HEARTBEAT_GUARD.tick(_build_client()):
        return True
    reason = f"order heartbeat failed: {ORDER_HEARTBEAT_GUARD.failure_reason}"
    if SESSION_ENTRY_HALT_REASON != reason:
        _set_entry_halt(reason)
        _report_entry_halt(suffix="; stopping entries and canceling resting bids")
    return False


def _json_array(value):
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except ValueError:
            return None
        return parsed if isinstance(parsed, list) else None
    return None


def _parse_gamma_resolution(market, expected_condition_id=None):
    """Accept only a closed binary market with an unambiguous one-hot payout."""
    if (not isinstance(market, dict) or market.get("closed") is not True
            or not expected_condition_id):
        return None
    condition_id = str(market.get("conditionId") or market.get("condition_id") or "")
    if not condition_id or condition_id != str(expected_condition_id):
        return None
    tokens = _json_array(market.get("clobTokenIds"))
    outcomes = _json_array(market.get("outcomes"))
    prices = _json_array(market.get("outcomePrices"))
    if not tokens or len(tokens) != 2 or not outcomes or len(outcomes) != 2 or not prices or len(prices) != 2:
        return None
    token_ids = [str(token) for token in tokens]
    if (not all(token_ids) or len(set(token_ids)) != 2
            or {str(outcome).strip().lower() for outcome in outcomes} != {"up", "down"}):
        return None
    try:
        payouts = [float(value) for value in prices]
    except (TypeError, ValueError):
        return None
    if (not all(math.isfinite(value) and 0.0 <= value <= 1.0 for value in payouts)
            or abs(sum(payouts) - 1.0) > 0.002):
        return None
    winner_index = max(range(2), key=payouts.__getitem__)
    loser_index = 1 - winner_index
    if payouts[winner_index] < 0.999 or payouts[loser_index] > 0.001:
        return None
    return {
        "condition_id": condition_id,
        "market_slug": str(market.get("slug") or ""),
        "winning_token_id": token_ids[winner_index],
        "payout_by_token": {
            token_ids[index]: payouts[index] for index in range(2)
        },
        "resolved_at": str(market.get("closedTime") or market.get("updatedAt") or ""),
    }


def _fetch_gamma_resolution(market_slug, condition_id):
    if not market_slug:
        return None
    try:
        response = _http_session().get(
            "https://gamma-api.polymarket.com/markets",
            params={"slug": market_slug},
            timeout=5,
        )
        if response.status_code != 200:
            return None
        payload = response.json()
        if not isinstance(payload, list) or len(payload) != 1:
            return None
        resolution = _parse_gamma_resolution(payload[0], condition_id)
        return resolution if resolution and resolution["market_slug"] == market_slug else None
    except (requests.RequestException, ValueError, TypeError):
        return None


def _paper_resolution_worker():
    """Poll Gamma away from the order loop; publish only official one-hot results."""
    poll_interval = 10.0
    while not PAPER_RESOLUTION_STOP.wait(poll_interval):
        now = time.monotonic()
        with PAPER_ORDER_LOCK:
            due_by_slug = {}
            for position in PAPER_POSITIONS.values():
                slug = position.get("market_slug")
                if not slug or now - float(position.get("last_resolution_check", 0.0)) < 30.0:
                    continue
                position["last_resolution_check"] = now
                due_by_slug[str(slug)] = str(position.get("condition_id") or "")
        for slug, condition_id in due_by_slug.items():
            resolution = _fetch_gamma_resolution(slug, condition_id)
            if resolution is not None:
                with PAPER_RESOLUTION_RESULTS_LOCK:
                    PAPER_RESOLUTION_RESULTS.append(resolution)


def _apply_paper_resolutions():
    """Book PnL and release collateral only after Gamma confirms resolution."""
    global SESSION_PAPER_WINS, SESSION_PAPER_LOSSES, SESSION_PAPER_PNL
    global SESSION_PAPER_MAX_LOSS, SESSION_PAPER_MAX_PROFIT
    global SESSION_PAPER_PEAK_PNL, SESSION_MAX_DD, SESSION_CURRENT_STREAK
    if not DRY_RUN:
        return
    with PAPER_RESOLUTION_RESULTS_LOCK:
        resolutions = list(PAPER_RESOLUTION_RESULTS)
        PAPER_RESOLUTION_RESULTS.clear()
    for resolution in resolutions:
        resolved_positions = []
        with PAPER_ORDER_LOCK:
            for token_id, position in list(PAPER_POSITIONS.items()):
                if (position.get("market_slug") == resolution["market_slug"]
                        and position.get("condition_id") == resolution["condition_id"]):
                    resolved_positions.append((token_id, position))
            for token_id, _position in resolved_positions:
                PAPER_POSITIONS.pop(token_id, None)
                _pop_order_cost(f"position:{token_id}")
        for token_id, position in resolved_positions:
            payout_per_share = float(resolution["payout_by_token"].get(token_id, 0.0))
            shares = float(position["shares"])
            payout = shares * payout_per_share
            pnl = payout - float(position["cost"])
            SESSION_PAPER_PNL += pnl
            SESSION_PAPER_WINS += pnl > 0
            SESSION_PAPER_LOSSES += pnl <= 0
            if pnl > 0:
                SESSION_CURRENT_STREAK = max(0, SESSION_CURRENT_STREAK) + 1
            else:
                SESSION_CURRENT_STREAK = min(0, SESSION_CURRENT_STREAK) - 1
            SESSION_PAPER_MAX_LOSS = min(SESSION_PAPER_MAX_LOSS, SESSION_PAPER_PNL)
            SESSION_PAPER_MAX_PROFIT = max(SESSION_PAPER_MAX_PROFIT, SESSION_PAPER_PNL)
            SESSION_PAPER_PEAK_PNL = max(SESSION_PAPER_PEAK_PNL, SESSION_PAPER_PNL)
            SESSION_MAX_DD = max(
                SESSION_MAX_DD,
                SESSION_PAPER_PEAK_PNL - SESSION_PAPER_PNL,
            )
            result = "WIN" if pnl > 0 else "LOSS"
            log_event(
                f"{position['symbol']} official {result}: {shares:.2f}sh; "
                f"payout ${payout:.2f}, net {pnl:+.2f}; exposure released",
                "green" if pnl > 0 else "red",
            )


def _resolve_paper_window(market_states, market_books):
    """Retain filled exposure until an official market resolution is available."""
    if not DRY_RUN:
        return
    for symbol, state in market_states.items():
        if not state.get("entered") or state.get("paper_resolved"):
            continue
        if float(state.get("filled_shares") or 0.0) <= 0:
            state["paper_resolved"] = True
            continue
        state["paper_resolved"] = True
        log_event(f"{symbol} paper position retained until official market resolution", "yellow")


# ============================================================================
# DASHBOARD RENDERING
# ============================================================================
# Every line is built from (text, colour, background, bold) segments and padded
# on the plain text, never on the ANSI escape codes. That keeps the frame and
# the table columns aligned no matter how much colour is applied.


def _detect_unicode():
    """Use box-drawing glyphs only when the terminal can encode them."""
    if os.getenv("SNIPER_ASCII_UI", "").strip().lower() in {"1", "true", "yes", "on"}:
        return False
    encoding = getattr(sys.stdout, "encoding", None) or "utf-8"
    try:
        "─│╭╮╰╯█░▁▂▃▄▅▆▇·¢…→".encode(encoding)
    except (UnicodeEncodeError, LookupError):
        return False
    return True


_UI_UNICODE = _detect_unicode()
_G = (
    {
        'h': '─', 'v': '│', 'tl': '╭', 'tr': '╮', 'bl': '╰', 'br': '╯',
        'fill': '█', 'empty': '░', 'dot': '·', 'cent': '¢', 'arrow': '→',
        'ellipsis': '…', 'spark': '▁▂▃▄▅▆▇█', 'spinner': '⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏',
    }
    if _UI_UNICODE else
    {
        'h': '-', 'v': '|', 'tl': '+', 'tr': '+', 'bl': '+', 'br': '+',
        'fill': '#', 'empty': '.', 'dot': '.', 'cent': 'c', 'arrow': '->',
        'ellipsis': '...', 'spark': '_.:-=+*#', 'spinner': 'oO0.',
    }
)

C_BORDER = "dark_grey"
C_TITLE = "light_cyan"
C_MUTED = "light_grey"
C_TEXT = "white"
C_ACCENT = "cyan"
C_GOOD = "green"
C_WARN = "yellow"
C_BAD = "red"

SCANNER_HEADERS = {
    "ASSET": "ASSET",
    "UP": "UP BID/ASK",
    "DOWN": "DOWN BID/ASK",
    "LEAD": "LEAD",
    "GAP": "GAP",
    "STRIKE": "STRIKE Δ",
}


def _seg(text, color=None, bold=False, background=None):
    return (str(text), color, background, bold)


def _flatten(segments):
    """Expand helpers that return segment lists (e.g. `_kpi`) inside a row."""
    for segment in segments:
        if isinstance(segment, list):
            yield from _flatten(segment)
        else:
            yield segment


def _width(segments):
    return sum(len(segment[0]) for segment in _flatten(segments))


def _fit(segments, width, align="left"):
    """Clip or pad a segment list to exactly `width` visible characters."""
    width = max(0, int(width))
    fitted, used = [], 0
    for text, color, background, bold in _flatten(segments):
        if used >= width:
            break
        if not text:
            continue
        take = min(len(text), width - used)
        fitted.append((text[:take], color, background, bold))
        used += take
    filler = width - used
    if filler > 0:
        pad = (" " * filler, None, None, False)
        if align == "right":
            fitted.insert(0, pad)
        else:
            fitted.append(pad)
    return fitted


def _paint(segments):
    parts = []
    for text, color, background, bold in segments:
        if not text:
            continue
        if color or background or bold:
            parts.append(
                colored(text, color, background, attrs=["bold"] if bold else None)
            )
        else:
            parts.append(text)
    return "".join(parts)


def _line(segments, width, align="left"):
    return _paint(_fit(segments, width, align))


def _trim(text, limit):
    text = str(text)
    if limit <= 0:
        return ""
    if len(text) <= limit:
        return text
    tail = _G['ellipsis']
    if limit <= len(tail):
        return text[:limit]
    return text[: limit - len(tail)] + tail


def _clock(seconds):
    seconds = max(0, int(seconds))
    return f"{seconds // 60:02d}:{seconds % 60:02d}"


def _panel(title, rows, width, right=None):
    """Boxed panel; every returned line is exactly `width` cells wide."""
    inner = width - 2
    border = C_BORDER
    if right and len(right) > width // 2:
        right = None
    prefix_width = 2 + (len(title) + 1 if title else 0)
    suffix_width = len(right) + 3 if right else 1
    fills = inner - prefix_width - suffix_width
    if fills < 1:
        right = None
        suffix_width = 1
        fills = inner - prefix_width - suffix_width
    if fills < 1:
        title = _trim(title, max(0, inner - 4)) if title else title
        prefix_width = 2 + (len(title) + 1 if title else 0)
        fills = max(0, inner - prefix_width - suffix_width)

    top = [_seg(_G['tl'], border)]
    if title:
        top += [_seg(_G['h'], border), _seg(" "), _seg(title, C_TITLE, bold=True), _seg(" ")]
    else:
        top.append(_seg(_G['h'], border))
    top.append(_seg(_G['h'] * fills, border))
    if right:
        top += [_seg(" "), _seg(right, C_MUTED), _seg(" "), _seg(_G['h'], border)]
    else:
        top.append(_seg(_G['h'], border))
    top.append(_seg(_G['tr'], border))

    content = width - 4
    lines = [_paint(top)]
    for row in rows:
        lines.append(_paint(
            [_seg(_G['v'], border), _seg(" ")]
            + _fit(row, content)
            + [_seg(" "), _seg(_G['v'], border)]
        ))
    lines.append(_paint([
        _seg(_G['bl'], border),
        _seg(_G['h'] * inner, border),
        _seg(_G['br'], border),
    ]))
    return lines


def _split_row(left, right, width, gap=2):
    """Left content plus a right-aligned tail, dropped whole when space is tight."""
    if right:
        left_width = _width(left)
        right_width = _width(right)
        if left_width + gap + right_width <= width:
            return left + [_seg(" " * (width - left_width - right_width))] + right
    return _fit(left, width)


_STRIKE_CACHE = {}
_STRIKE_LOCK = threading.Lock()
_STRIKE_TTL = 30.0
_STRIKE_FUTURES = {}
_STRIKE_FUTURE_LOCK = threading.Lock()
_STRIKE_EXECUTOR = ThreadPoolExecutor(max_workers=5, thread_name_prefix="dashboard-data")
_STRIKE_PAIRS = {
    "BTC": "BTCUSDT", "ETH": "ETHUSDT", "SOL": "SOLUSDT",
    "XRP": "XRPUSDT", "DOGE": "DOGEUSDT",
}


def _strike_delta(symbol):
    pair = _STRIKE_PAIRS.get(symbol)
    if not pair:
        return None
    now = time.time()
    with _STRIKE_LOCK:
        cached = _STRIKE_CACHE.get(symbol)
        if cached and now - cached[0] < _STRIKE_TTL:
            return cached[1]
    text = None
    try:
        kline = _http_session().get(
            "https://api.binance.com/api/v3/klines",
            params={"symbol": pair, "interval": "5m", "limit": 1},
            timeout=2,
        ).json()
        spot = float(
            _http_session().get(
                "https://api.binance.com/api/v3/ticker/price",
                params={"symbol": pair},
                timeout=2,
            ).json()["price"]
        )
        open_price = float(kline[0][1])
        if open_price > 0:
            delta = (spot - open_price) / open_price * 100.0
            text = f"{delta:+.2f}%"
    except Exception:
        text = None
    with _STRIKE_LOCK:
        _STRIKE_CACHE[symbol] = (now, text)
    return text


def _strike_delta_cached(symbol):
    """Return cached Binance telemetry and refresh it without blocking the UI loop."""
    now = time.time()
    with _STRIKE_LOCK:
        cached = _STRIKE_CACHE.get(symbol)
        if cached and now - cached[0] < _STRIKE_TTL:
            return cached[1]
    with _STRIKE_FUTURE_LOCK:
        future = _STRIKE_FUTURES.get(symbol)
        if future is None or future.done():
            _STRIKE_FUTURES[symbol] = _STRIKE_EXECUTOR.submit(_strike_delta, symbol)
    return cached[1] if cached else None


def _strike_color(text):
    if not text:
        return C_MUTED
    try:
        value = float(text.rstrip("%"))
    except ValueError:
        return C_MUTED
    magnitude = abs(value)
    if magnitude >= 0.20:
        return C_GOOD
    if magnitude >= 0.08:
        return C_WARN
    return C_BAD


def _money(value):
    return f"${value:.2f}"


def _signed_money(value):
    if abs(value) < 0.005:
        return "$0.00"
    return f"{'+' if value > 0 else '-'}${abs(value):.2f}"


def _kpi(label, value, color=C_TEXT, bold=True):
    return [_seg(label.upper() + " ", C_MUTED), _seg(value, color, bold=bold)]


def _gauge(ratio, width, color):
    ratio = max(0.0, min(1.0, ratio))
    filled = int(round(ratio * width))
    segments = [_seg(_G['fill'] * filled, color)]
    if width > filled:
        segments.append(_seg(_G['empty'] * (width - filled), C_MUTED))
    return segments


def _latency_color(value):
    if value is None:
        return C_MUTED
    if value < 150:
        return C_GOOD
    if value < 400:
        return C_TEXT
    if value < 800:
        return C_WARN
    return C_BAD


def _stats(bucket, lock):
    with lock:
        values = list(bucket)
    if not values:
        return None
    ordered = sorted(values)
    return {
        'last': values[-1],
        'avg': sum(values) / len(values),
        'min': ordered[0],
        'max': ordered[-1],
        'p95': ordered[min(len(ordered) - 1, int(round(0.95 * (len(ordered) - 1))))],
        'n': len(values),
    }


def _sparkline(samples, width):
    blocks = _G['spark']
    data = [float(value) for value in samples if value is not None][-width:]
    if not data:
        return [_seg(_G['dot'] * width, C_MUTED)]
    low, high = min(data), max(data)
    span = high - low
    if span <= 1e-9:
        indexes = [len(blocks) // 2] * len(data)
    else:
        indexes = [
            int(round((value - low) / span * (len(blocks) - 1)))
            for value in data
        ]
    return [_seg("".join(blocks[index] for index in indexes), C_ACCENT)]


def draw_dashboard(market_states, market_books, time_left):
    """Render the live market, risk, execution, and session telemetry dashboard."""
    global DASHBOARD_RENDERED, _SOURCE_SIGNATURE_ALERTED
    if not sys.stdout.isatty():
        return

    render_started = time.perf_counter()
    size = shutil.get_terminal_size((120, 40))
    # Keep one column spare: writing the last cell of a row makes many terminals
    # auto-wrap, which would push the whole dashboard down by a line.
    width = min(118, max(24, size.columns - 1))
    content_w = width - 4

    elapsed = max(0, int(time.time() - SESSION_START))
    runtime = f"{elapsed // 3600:02d}:{(elapsed // 60) % 60:02d}:{elapsed % 60:02d}"
    left = (
        max(0, min(MARKET_DURATION, int(time_left)))
        if time_left is not None else MARKET_DURATION
    )

    first_state = next(iter(market_states.values()), None)
    market_ts = (first_state or {}).get('market_ts') or get_current_market_timestamp()
    window_start = datetime.fromtimestamp(market_ts, ET).strftime("%H:%M:%S")
    window_end = datetime.fromtimestamp(market_ts + MARKET_DURATION, ET).strftime("%H:%M:%S")

    if left <= STOP_THRESHOLD_SEC:
        phase_label, phase_color, poll_interval = "CUTOFF / STANDING DOWN", C_BAD, 1.0
    elif left <= ENTRY_WINDOW_SEC:
        phase_label, phase_color, poll_interval = "SNIPE WINDOW ACTIVE", C_GOOD, 1.0
    elif left <= ENTRY_WINDOW_SEC + 10:
        phase_label, phase_color, poll_interval = "ARMING FAST POLL", C_WARN, 1.0
    else:
        phase_label, phase_color, poll_interval = "WAITING FOR FINAL 60s", C_MUTED, 3.0

    to_cutoff = max(0, left - STOP_THRESHOLD_SEC)
    countdown = _clock(to_cutoff)
    if left <= STOP_THRESHOLD_SEC:
        countdown_color = C_BAD
    elif to_cutoff <= 15:
        countdown_color = C_WARN
    elif left <= ENTRY_WINDOW_SEC:
        countdown_color = C_GOOD
    else:
        countdown_color = C_TEXT

    if left > ENTRY_WINDOW_SEC:
        entry_note = f"entry opens in {left - ENTRY_WINDOW_SEC}s"
    elif left > STOP_THRESHOLD_SEC:
        entry_note = f"entry closes in {to_cutoff}s"
    else:
        entry_note = "bids canceled, standing down"

    account = ACCOUNT_SUFFIX.lstrip("_") or "default"
    address = os.getenv(PUBLIC_KEY_ENV_NAME, "")
    short_address = f"{address[:6]}{_G['dot']}{_G['dot']}{address[-4:]}" if len(address) >= 12 else "unavailable"
    spinner = _G['spinner'][next(_DASHBOARD_FRAME) % len(_G['spinner'])]

    # ---- latency telemetry -------------------------------------------------
    api = _stats(CLOB_PING_MS, _PING_LOCK)
    ui = _stats(RENDER_LATENCY_MS, _LATENCY_LOCK)
    with _PING_LOCK:
        ping_samples = list(CLOB_PING_MS)
    api_text = f"{api['avg']:.0f}ms" if api else "--"
    api_color = _latency_color(api['avg'] if api else None)
    ui_text = f"{ui['last']:.0f}ms" if ui else "--"
    with _LATENCY_LOCK:
        order_sample = ORDER_LATENCY_MS[-1] if ORDER_LATENCY_MS else None
        cancel_sample = CANCEL_LATENCY_MS[-1] if CANCEL_LATENCY_MS else None

    # ---- capital and risk --------------------------------------------------
    # Reservations include unfilled bids and filled shares. This split is for
    # display only; the exposure cap uses the same underlying reservation ledger.
    open_bid_cost = 0.0
    open_bid_shares = 0.0
    if DRY_RUN:
        with PAPER_ORDER_LOCK:
            paper_positions = [dict(position) for position in PAPER_POSITIONS.values()]
        filled_cost = sum(float(position.get("gross_cost") or 0.0) for position in paper_positions)
        filled_shares = sum(float(position.get("shares") or 0.0) for position in paper_positions)
        pending_resolutions = len({
            position.get("market_slug") or position.get("condition_id") or position.get("token_id")
            for position in paper_positions
        })
    else:
        filled_cost = sum(float(s.get('filled_cost') or 0.0) for s in market_states.values())
        filled_shares = sum(float(s.get('filled_shares') or 0.0) for s in market_states.values())
        pending_resolutions = 0
    # Resting paper orders remain in OPEN_ORDER_COSTS and are shown in the
    # open-bid row below; do not add them to filled holdings a second time.
    for state in market_states.values():
        order_id = state.get('last_order_id')
        exposure_key = str(state.get('exposure_key') or order_id or '')
        reserved = _snapshot_order_costs().get(exposure_key, 0.0)
        if order_id and reserved:
            open_bid_cost += max(0.0, reserved - float(state.get('filled_cost') or 0.0))
            order_price = float(state.get('last_order_price') or 0.0)
            if order_price > 0:
                open_bid_shares += max(0.0, reserved - float(state.get('filled_cost') or 0.0)) / order_price
    total_exposure = _current_exposure_usd()
    other_reserved = max(0.0, total_exposure - open_bid_cost - filled_cost)
    limit = max(0.0, _exposure_limit_usd())
    exposure_ratio = min(1.0, total_exposure / limit) if limit else 1.0
    free_capacity = max(0.0, limit - total_exposure)
    exposure_color = (
        C_BAD if exposure_ratio >= 0.9 else
        C_WARN if exposure_ratio >= 0.7 else
        C_GOOD
    )

    # ---- header ------------------------------------------------------------
    mode_badge = (
        _seg(" LIVE MAKER ", "black", True, "on_light_red")
        if not DRY_RUN else
        _seg(" DRY RUN ", "black", True, "on_light_yellow")
    )
    tagline = [
        _seg(f"last-{ENTRY_WINDOW_SEC}s maker; no new bids <{SOFT_ENTRY_CUTOFF_SEC}s", C_MUTED),
        _seg(f" {_G['dot']} ", C_BORDER),
        _seg(f"{MAX_BUY_PRICE * 100:.0f}{_G['cent']} cap", C_MUTED),
        _seg(f" {_G['dot']} ", C_BORDER),
        _seg(f"{len(CRYPTO_ASSETS)} assets", C_MUTED),
    ]
    if _running_source_is_stale():
        tagline.extend([
            _seg(f"  {_G['dot']}  ", C_BORDER),
            _seg("SOURCE CHANGED - RESTART TO LOAD", C_BAD, bold=True),
        ])
        if not _SOURCE_SIGNATURE_ALERTED:
            _SOURCE_SIGNATURE_ALERTED = True
            log_event(
                "Source file changed after startup; restart to load the updated code",
                "red",
            )
    latency_bits = [
        _kpi("poll", f"{poll_interval:.1f}s"),
        _seg("  "),
        _kpi("api", api_text, api_color),
    ]
    if ping_samples:
        latency_bits += [_seg(" ")] + _sparkline(ping_samples, 8)
    latency_bits += [
        _seg("  "),
        _kpi("ui", ui_text, _latency_color(ui['last'] if ui else None)),
    ]
    if order_sample is not None:
        latency_bits += [_seg("  "), _kpi("ord", f"{order_sample:.0f}ms", _latency_color(order_sample))]
    if cancel_sample is not None:
        latency_bits += [_seg("  "), _kpi("cxl", f"{cancel_sample:.0f}ms", _latency_color(cancel_sample))]
    if _width(tagline) + 2 + _width(latency_bits) > content_w:
        # Prefer the core numbers over the sparkline and account-side timings.
        latency_bits = [
            _kpi("poll", f"{poll_interval:.1f}s"),
            _seg("  "),
            _kpi("api", api_text, api_color),
            _seg("  "),
            _kpi("ui", ui_text, _latency_color(ui['last'] if ui else None)),
        ]

    bankroll_label = "sim" if DRY_RUN else "usdc"
    bankroll_text = (
        f"${SIM_BANKROLL_USD + SESSION_PAPER_PNL:.2f}" if DRY_RUN else "USDC --"
    )

    header_rows = [
        _split_row(
            [
                _seg(spinner + " ", C_ACCENT, bold=True),
                mode_badge,
                _seg(" "),
                _seg(account.upper(), C_TEXT, bold=True),
                _seg(f" {_G['dot']} ", C_BORDER),
                _seg(short_address, C_MUTED),
            ],
            [
                _kpi("uptime", runtime),
                _seg("   "),
                _kpi(bankroll_label, bankroll_text, C_ACCENT),
            ],
            content_w,
        ),
        _split_row(tagline, latency_bits, content_w),
    ]

    # ---- market window -----------------------------------------------------
    progress = min(1.0, max(0.0, (MARKET_DURATION - left) / MARKET_DURATION))
    bar_w = max(8, content_w - 7)
    entry_ratio = (MARKET_DURATION - ENTRY_WINDOW_SEC) / MARKET_DURATION
    cutoff_ratio = (MARKET_DURATION - STOP_THRESHOLD_SEC) / MARKET_DURATION
    filled_cells = int(round(progress * bar_w))
    accent_end = min(filled_cells, int(round(entry_ratio * bar_w)))
    good_end = min(filled_cells, int(round(cutoff_ratio * bar_w)))
    bar_segments = [_seg("[", C_BORDER)]
    if accent_end:
        bar_segments.append(_seg(_G['fill'] * accent_end, C_ACCENT))
    if good_end > accent_end:
        bar_segments.append(_seg(_G['fill'] * (good_end - accent_end), C_GOOD))
    if filled_cells > good_end:
        bar_segments.append(_seg(_G['fill'] * (filled_cells - good_end), C_BAD))
    if bar_w > filled_cells:
        bar_segments.append(_seg(_G['empty'] * (bar_w - filled_cells), C_MUTED))
    bar_segments.append(_seg("]", C_BORDER))
    bar_segments.append(_seg(f" {progress * 100:3.0f}%", C_TEXT, bold=True))

    timer_left = [
        _seg(countdown, countdown_color, bold=True),
        _seg("  to cutoff", C_MUTED),
        _seg("   "),
        _seg(phase_label, phase_color, bold=True),
    ]
    timer_right = [_seg(entry_note, C_MUTED)]
    if _width(timer_left) + 2 + _width(timer_right) > content_w:
        # Narrow terminal: shorten the phase wording before clipping it.
        short_phase = {
            "CUTOFF / STANDING DOWN": "CUTOFF",
            "SNIPE WINDOW ACTIVE": "SNIPING",
            "ARMING FAST POLL": "ARMING",
            "WAITING FOR FINAL 60s": "WAITING",
        }
        timer_left = [
            _seg(countdown, countdown_color, bold=True),
            _seg("  "),
            _seg(short_phase.get(phase_label, phase_label), phase_color, bold=True),
        ]
        timer_right = [_seg(f"{left}s left", C_MUTED)]
    timer_rows = [
        _split_row(timer_left, timer_right, content_w),
        _split_row(bar_segments, [_kpi("id", market_ts)], content_w),
    ]

    # ---- risk rows ---------------------------------------------------------
    gauge_w = 12 if content_w >= 100 else 8 if content_w >= 52 else 0
    risk_row_1_left = _kpi("exposure", f"${total_exposure:.2f} / ${limit:.2f}")
    if gauge_w:
        risk_row_1_left += [_seg("  ")] + _gauge(exposure_ratio, gauge_w, exposure_color)
        risk_row_1_left += [_seg(f" {exposure_ratio * 100:3.0f}%", exposure_color, bold=True)]
    else:
        risk_row_1_left += [_seg("  "), _seg(f"{exposure_ratio * 100:.0f}%", exposure_color, bold=True)]
    risk_row_1_right = [
            _kpi("headroom", f"${free_capacity:.2f}", C_GOOD if free_capacity > 0 else C_MUTED),
        _seg("  " + _G['dot'] + "  ", C_BORDER),
            _kpi("ROI/win", f"+{TARGET_GAIN_PCT:.2f}%", C_MUTED),
    ]
    if _width(risk_row_1_left) + 2 + _width(risk_row_1_right) > content_w:
        risk_row_1_right = risk_row_1_right[:1]
    risk_row_1 = _split_row(risk_row_1_left, risk_row_1_right, content_w)
    risk_chunks = [
        _kpi("open", f"{open_bid_shares:.2f}sh")
        + [_seg(f" ({_money(open_bid_cost)})", C_MUTED)],
        _kpi("holding", f"{filled_shares:.2f}sh")
        + [_seg(f" ({_money(filled_cost)})", C_MUTED)],
        _kpi("payout", f"${filled_shares:.2f}"),
    ]
    if pending_resolutions:
        risk_chunks.append(_kpi("awaiting resolution", str(pending_resolutions), C_WARN))
    if other_reserved > 0.005:
        risk_chunks.append(_kpi("reserved", _money(other_reserved), C_WARN))
    # Keep chunks whole: on narrow terminals drop the least useful tail rather
    # than slicing a figure in half.
    risk_row_2_left = []
    for chunk in risk_chunks:
        separator = 4 if risk_row_2_left else 0
        if separator and _width(risk_row_2_left) + separator + _width(chunk) > content_w:
            break
        if separator:
            risk_row_2_left.append(_seg(" " * separator))
        risk_row_2_left += chunk
    # Max loss/profit reflect current exposure (resting + filled) so they are
    # accurate and non-zero while orders are live, not only after resolution.
    total_cost = open_bid_cost + filled_cost
    total_shares = open_bid_shares + filled_shares
    if DRY_RUN:
        reserve = total_cost * DRY_RUN_FEE_RATE + DRY_RUN_SLIPPAGE * total_shares
    else:
        reserve = 0.0
    max_loss_val = total_cost + reserve
    max_profit_val = max(0.0, total_shares * 1.0 - total_cost - reserve)
    loss_value = _signed_money(-max_loss_val)
    profit_value = _signed_money(max_profit_val)
    loss_color = C_BAD if filled_cost else C_MUTED
    profit_color = C_GOOD if filled_shares > filled_cost else C_MUTED
    loss_profit_variants = [
        [
            _kpi("max loss", loss_value, loss_color),
            _seg("  " + _G['dot'] + "  ", C_BORDER),
            _kpi("max profit", profit_value, profit_color),
        ],
        [
            _kpi("loss", loss_value, loss_color),
            _seg("  " + _G['dot'] + "  ", C_BORDER),
            _kpi("profit", profit_value, profit_color),
        ],
        [
            _kpi("loss", loss_value, loss_color),
            _seg(" / ", C_BORDER),
            _kpi("gain", profit_value, profit_color),
        ],
    ]
    loss_profit_bits = next(
        (variant for variant in loss_profit_variants if _width(variant) <= content_w),
        loss_profit_variants[-1],
    )
    if _width(risk_row_2_left) + 2 + _width(loss_profit_bits) <= content_w:
        risk_rows = [risk_row_1, _split_row(risk_row_2_left, loss_profit_bits, content_w)]
    else:
        risk_rows = [
            risk_row_1,
            _fit(risk_row_2_left, content_w),
            _fit(loss_profit_bits, content_w),
        ]

    # ---- scanner -----------------------------------------------------------
    # The five-column table needs ~56 visible cells plus room for a status
    # message, so drop LEAD/GAP only below that.
    compact = width < 76
    wide = width >= 96 and not compact
    gap = 1 if compact else 2
    quote_sep = "" if compact else " "
    quote_width = 12 if compact else 13
    columns = (
        [("ASSET", 5), ("UP", quote_width), ("DOWN", quote_width), ("LEAD", 6), ("GAP", 9)]
        if not compact else
        [("ASSET", 6), ("UP", quote_width), ("DOWN", quote_width)]
    )
    if wide:
        columns = columns + [("STRIKE", 9)]
    while columns and content_w - sum(w for _, w in columns) - gap * len(columns) < 10:
        columns = columns[:-1]
    status_w = max(
        8,
        content_w - sum(w for _, w in columns) - gap * len(columns),
    )

    def table_row(cells, status):
        segments = []
        for key, col_width in columns:
            text, color, bold = cells.get(key, ("", C_MUTED, False))
            segments.append(_seg(_trim(text, col_width).ljust(col_width), color, bold))
            segments.append(_seg(" " * gap))
        segments.append(_seg(_trim(status[0], status_w).ljust(status_w), status[1]))
        return segments

    headers = dict(SCANNER_HEADERS)
    if wide:
        headers["STRIKE"] = "STRIKE Δ"
    scanner_rows = [table_row(
        {key: (headers[key], C_MUTED, True) for key, _ in columns},
        ("EXECUTION", C_MUTED),
    ), [_seg(_G['h'] * content_w, C_BORDER)]]

    def side_quote(bid, ask):
        bid_text = f"{bid:.3f}" if bid is not None else "---"
        ask_text = f"{ask:.3f}" if ask is not None else "---"
        return f"{bid_text}{quote_sep}/{quote_sep}{ask_text}"

    for symbol in CRYPTO_ASSETS:
        state = market_states.get(symbol)
        up_book, down_book = market_books.get(symbol, (None, None))
        up_bid = up_book.get('best_bid') if up_book else None
        up_ask = up_book.get('best_ask') if up_book else None
        down_bid = down_book.get('best_bid') if down_book else None
        down_ask = down_book.get('best_ask') if down_book else None
        up_text = side_quote(up_bid, up_ask)
        down_text = side_quote(down_bid, down_ask)

        qualified_side, _ = pick_decided_side(up_book, down_book)
        # A missing ask must not make the opposite side with a tiny ask appear
        # to lead when the other outcome has a strong bid (e.g. DOWN bid .99,
        # UP ask .01). Use the strongest available quote for the lead label;
        # keep the actual ask separate because entry qualification is ask-based.
        side_evidence = []
        for side, bid, ask in (("UP", up_bid, up_ask), ("DOWN", down_bid, down_ask)):
            quotes = [quote for quote in (bid, ask) if quote is not None]
            if quotes:
                side_evidence.append((side, max(quotes)))
        leading_side, leading_quote = max(
            side_evidence, key=lambda pair: pair[1], default=(None, None)
        )
        leading_ask = up_ask if leading_side == "UP" else down_ask if leading_side == "DOWN" else None
        signal_side = qualified_side or leading_side
        signal_ask = up_ask if signal_side == "UP" else down_ask if signal_side == "DOWN" else None
        if state is None:
            scanner_rows.append(table_row(
                {
                    "ASSET": (symbol, C_TEXT, True),
                    "UP": (up_text, C_MUTED, False),
                    "DOWN": (down_text, C_MUTED, False),
                    "LEAD": ("--", C_MUTED, False),
                    "GAP": ("--", C_MUTED, False),
                },
                ("discovery pending", C_MUTED),
            ))
            continue

        if qualified_side:
            up_color = C_GOOD if qualified_side == "UP" else C_TEXT
            down_color = C_GOOD if qualified_side == "DOWN" else C_TEXT
            lead_color = C_GOOD
        elif up_book or down_book:
            up_color = C_TEXT if up_book else C_MUTED
            down_color = C_TEXT if down_book else C_MUTED
            lead_color = C_WARN if leading_quote is not None and leading_quote >= ENTRY_THRESHOLD else C_TEXT
        else:
            up_color = down_color = lead_color = C_MUTED

        age = None
        if state.get('favored_side') and state.get('favored_since'):
            age = max(0, int(time.time() - state['favored_since']))
        if qualified_side:
            gap_text = f"+{max(0.0, (signal_ask - ENTRY_THRESHOLD) * 100):.1f}{_G['cent']}"
            if age is not None:
                gap_text += f" {age}s"
            gap_color = C_GOOD
        elif leading_ask is not None and leading_ask >= ENTRY_THRESHOLD:
            gap_text, gap_color = "FILTERED", C_WARN
        elif leading_ask is not None:
            gap_text = f"-{(ENTRY_THRESHOLD - leading_ask) * 100:.1f}{_G['cent']}"
            gap_color = C_MUTED
        else:
            gap_text, gap_color = "--", C_MUTED

        if state.get('position_check_unknown') and not state.get('entered'):
            status = ("POSITIONS UNKNOWN / PAUSED", C_BAD)
        elif state.get('entered'):
            status = (
                f"HOLD {float(state.get('filled_shares') or 0):.2f}sh "
                f"@ {float(state.get('entry_fill_price') or 0):.3f}",
                C_GOOD,
            )
        elif state.get('last_order_id'):
            kind = "SIM BID" if DRY_RUN else "LIVE BID"
            price = float(state.get('last_order_price') or 0.0)
            shares = calculate_shares(TARGET_NOTIONAL_USD, price) if price > 0 else 0.0
            edge = shares * (1.0 - price)
            book = up_book if state.get('favored_side') == "UP" else down_book
            queue = (book or {}).get('bid_queue_shares') or 0
            q_text = f"  Q {queue:.0f}sh" if queue else ""
            color = C_ACCENT if DRY_RUN else C_GOOD
            status = (f"{kind} {price:.3f} · +${edge:.2f}{q_text}", color)
        elif qualified_side:
            try:
                favored_book = up_book if qualified_side == "UP" else down_book
                opposite_book = down_book if qualified_side == "UP" else up_book
                target = compute_bid_target(favored_book, left, opposite_book)
                if target is None:
                    status = ("SIGNAL / NO BID", C_WARN)
                else:
                    shares = calculate_shares(TARGET_NOTIONAL_USD, target)
                    if total_exposure + target * shares > limit:
                        status = ("SIGNAL / CAPPED", C_WARN)
                    else:
                        edge = shares * (1.0 - target)
                        top_bid = up_bid if qualified_side == "UP" else down_bid
                        q_note = " (-1¢ Q)" if (top_bid is not None and target < top_bid - 0.005) else ""
                        queue = (favored_book or {}).get('bid_queue_shares') or 0
                        q_text = f"  Q {queue:.0f}sh" if queue else ""
                        status = (
                            f"ARMED {target:.3f}{q_note} (in {to_cutoff}s){q_text}",
                            C_WARN,
                        )
            except (TypeError, ValueError, KeyError):
                status = ("SIGNAL", C_GOOD)
        elif state.get('sharp_ask_drop', {}).get(state.get('favored_side')):
            status = ("ARMED / 2c ASK DROP", C_WARN)
        elif leading_side is not None and leading_ask is None:
            status = ("LEAD / ASK MISSING", C_WARN)
        elif leading_ask is None:
            status = ("NO BOOK", C_MUTED)
        elif leading_ask >= ENTRY_THRESHOLD:
            status = ("FILTERED / THIN BOOK", C_WARN)
        else:
            status = (
                f"CHOP / {(ENTRY_THRESHOLD - leading_ask) * 100:.1f}{_G['cent']} AWAY",
                C_MUTED,
            )

        strike_text = _strike_delta_cached(symbol) if wide else None
        cells = {
            "ASSET": (symbol, C_TEXT, True),
            "UP": (up_text, up_color, False),
            "DOWN": (down_text, down_color, False),
            "LEAD": (leading_side or "--", lead_color, True),
            "GAP": (gap_text, gap_color, False),
        }
        if wide:
            cells["STRIKE"] = (strike_text or "--", _strike_color(strike_text), False)
        scanner_rows.append(table_row(cells, status))

    # ---- session telemetry -------------------------------------------------
    execution_rates = _session_execution_rates(
        SESSION_SIGNALS, SESSION_ATTEMPTS, SESSION_ENTRIES,
    )
    orders_per_signal = execution_rates["orders_per_signal"]
    entry_rate = execution_rates["entry_rate"]
    if DRY_RUN:
        feed_health = _paper_trade_feed_health()
        result_bits = [
            _kpi("trade prints", f"{feed_health['fresh']} fresh / {feed_health['stale']} stale",
                 C_GOOD if feed_health["stale"] == 0 else C_WARN),
            _seg("  "),
            _kpi("ignored", f"{feed_health['missing_timestamp']} no time / "
                 f"{feed_health['future_timestamp']} future", C_MUTED),
            _seg("  "),
            _kpi("max feed age", f"{feed_health['max_age_ms'] / 1000:.1f}s",
                 C_WARN if feed_health["max_age_ms"] > DRY_RUN_MAX_EVENT_AGE_MS else C_MUTED),
            _seg("  "),
            _kpi("CLOB clock", feed_health["clock"],
                 C_GOOD if feed_health["clock_ok"] else C_BAD),
        ]
    else:
        result_bits = [_seg("settlement not tracked yet", C_MUTED)]

    activity_metrics = [
        _kpi("windows", SESSION_WINDOWS),
        _seg("   "),
        _kpi("signals", SESSION_SIGNALS, C_ACCENT if SESSION_SIGNALS else C_TEXT),
        _seg("   "),
        _kpi("orders", SESSION_ATTEMPTS),
        _seg("   "),
        _kpi("orders/signal", f"{orders_per_signal:.2f}x" if orders_per_signal is not None else "n/a"),
        _seg("   "),
        _kpi("fills", SESSION_ENTRIES, C_GOOD if SESSION_ENTRIES else C_TEXT),
        _seg("   "),
        _kpi("pnl", _signed_money(SESSION_PAPER_PNL if DRY_RUN else SESSION_LIVE_REALIZED_PNL),
             C_GOOD if (SESSION_PAPER_PNL if DRY_RUN else SESSION_LIVE_REALIZED_PNL) > 0 else C_BAD
             if (SESSION_PAPER_PNL if DRY_RUN else SESSION_LIVE_REALIZED_PNL) < 0 else C_TEXT),
        _seg("   "),
        _kpi("fill/order", f"{entry_rate:.0f}%" if entry_rate is not None else "n/a",
             C_GOOD if entry_rate is not None and entry_rate >= 50 else C_WARN
             if SESSION_ATTEMPTS and not SESSION_ENTRIES else C_TEXT),
    ]
    management_metrics = [
        _kpi("reprices", SESSION_REPRICES),
        _seg("   "),
        _kpi("late fills", SESSION_LATE_FILLS, C_BAD if SESSION_LATE_FILLS else C_TEXT),
    ]
    if DRY_RUN:
        with PAPER_ORDER_LOCK:
            diagnostics = dict(PAPER_MATCH_DIAGNOSTICS)
        management_metrics += [
            _seg("   "),
            _kpi("eligible sells", diagnostics["eligible_sell_prints"]),
            _seg("   "),
            _kpi("queue blocked", diagnostics["queue_blocked_prints"]),
            _seg("   "),
            _kpi("matched sh", f"{diagnostics['matched_shares']:.2f}"),
        ]
    telemetry_rows = [
        _fit(activity_metrics, content_w),
        _fit(management_metrics, content_w),
        _fit(result_bits, content_w),
    ]

    # ---- logs --------------------------------------------------------------
    log_limit = 4 if size.lines >= 42 else 3 if size.lines >= 36 else 2 if size.lines >= 30 else 1
    severity_colors = {
        "green": C_GOOD, "yellow": C_WARN, "red": C_BAD,
        "cyan": C_ACCENT, "white": C_TEXT,
    }

    def log_rows(entries, limit):
        rows = []
        for ts, message, color in list(entries)[-limit:]:
            rows.append([
                _seg(ts + " ", C_MUTED),
                _seg(_G['v'] + " ", severity_colors.get(color, C_MUTED)),
                _seg(_trim(message, content_w - 12), C_TEXT),
            ])
        if not rows:
            rows.append([_seg("waiting for events", C_MUTED)])
        while len(rows) < limit:
            rows.append([])
        return rows

    frame_lines = []
    header_panel = _panel("POLYMARKET 5M BID SNIPER", header_rows, width, right="v1.1")
    market_panel = _panel(
        "MARKET WINDOW", timer_rows, width,
        right=f"{window_start} {_G['arrow']} {window_end} ET",
    )
    risk_panel = _panel("CAPITAL & RISK", risk_rows, width)
    scanner_panel = _panel(
        "SCANNER", scanner_rows, width,
        right=f"{len(market_states)}/{len(CRYPTO_ASSETS)} markets",
    )
    telemetry_panel = _panel(
        "SESSION TELEMETRY", telemetry_rows, width,
        right="paper proxy" if DRY_RUN else "live",
    )

    budget = max(12, size.lines)
    frame_lines = header_panel + market_panel + risk_panel + scanner_panel
    # Fill the remaining rows with secondary panels and shrink the logs to the
    # space that is actually left, so a shorter terminal never scrolls the
    # dashboard and never loses a whole panel just because its full height
    # does not fit.
    room = budget - 1 - len(frame_lines)
    if len(telemetry_panel) <= room:
        frame_lines += telemetry_panel
        room -= len(telemetry_panel)
    for title, entries, right in (
        ("EXECUTION LOG", ORDER_LOG, "sniper_session.log"),
        ("SYSTEM & DISCOVERY", EVENT_LOG, None),
    ):
        rows_wanted = min(log_limit, room - 2)
        if rows_wanted < 1:
            continue
        panel = _panel(title, log_rows(entries, rows_wanted), width, right=right)
        if len(panel) <= room:
            frame_lines += panel
            room -= len(panel)
    if len(frame_lines) + 1 > budget:
        # Very short terminal: keep the headline risk figures and shed scanner
        # rows from the bottom instead of losing the capital panel entirely.
        risk_headline = _panel(
            "CAPITAL & RISK",
            [risk_row_1, _fit(loss_profit_bits, content_w)],
            width,
        )
        kept = len(scanner_rows)
        trimmed_panel = scanner_panel
        while kept > 3:
            if (
                len(header_panel) + len(market_panel)
                + len(risk_headline) + len(trimmed_panel) + 1 <= budget
            ):
                break
            kept -= 1
            trimmed_panel = _panel(
                "SCANNER", scanner_rows[:kept], width,
                right=f"{len(market_states)}/{len(CRYPTO_ASSETS)} markets",
            )
        frame_lines = header_panel + market_panel + risk_headline + trimmed_panel
    if len(frame_lines) + 1 > budget:
        frame_lines = header_panel + market_panel + scanner_panel

    footer_left = [
        _seg("k", C_TEXT, bold=True), _seg(" / ", C_BORDER), _seg("q", C_TEXT, bold=True),
        _seg("  kill switch", C_MUTED),
        _seg(f" {_G['dot']} ", C_BORDER),
        _seg("ctrl+c", C_TEXT, bold=True), _seg("  safe shutdown", C_MUTED),
    ]
    footer_right = [
        _seg(
            "dry-run state is memory only" if DRY_RUN
            else "cancels live orders before exit",
            C_MUTED,
        )
    ]
    if _width(footer_left) + 2 + _width(footer_right) > width:
        footer_left = [
            _seg("k", C_TEXT, bold=True), _seg("/", C_BORDER), _seg("q", C_TEXT, bold=True),
            _seg("  kill", C_MUTED),
            _seg(f" {_G['dot']} ", C_BORDER),
            _seg("ctrl+c", C_TEXT, bold=True), _seg("  exit", C_MUTED),
        ]
    if len(frame_lines) < budget:
        frame_lines.append(_line(_split_row(footer_left, footer_right, width), width))

    duration_ms = (time.perf_counter() - render_started) * 1000.0
    with _LATENCY_LOCK:
        RENDER_LATENCY_MS.append(duration_ms)

    frame_text = "\n".join(frame_lines)
    if DASHBOARD_RENDERED:
        sys.stdout.write("\033[H" + frame_text + "\033[J")
    else:
        # Clear once on startup; later frames overwrite the same terminal area.
        sys.stdout.write("\033[2J\033[H\033[?25l" + frame_text + "\033[J")
        DASHBOARD_RENDERED = True
    sys.stdout.flush()


def _publish_dashboard_snapshot(market_states, market_books):
    """Publish a local copy so the renderer never reads mutable bot state."""
    global _DASHBOARD_SNAPSHOT
    snapshot = (copy.deepcopy(market_states), copy.deepcopy(market_books))
    with _DASHBOARD_SNAPSHOT_LOCK:
        _DASHBOARD_SNAPSHOT = snapshot


def _dashboard_worker():
    """Render independently from order management; no network calls run here."""
    while not _DASHBOARD_STOP.is_set():
        with _DASHBOARD_SNAPSHOT_LOCK:
            snapshot = _DASHBOARD_SNAPSHOT
        if snapshot is not None:
            states, books = snapshot
            first_state = next(iter(states.values()), None)
            market_ts = (first_state or {}).get('market_ts')
            time_left = get_time_remaining(market_ts) if market_ts else None
            try:
                draw_dashboard(states, books, time_left)
            except Exception as exc:
                log_event(f"Dashboard render failed: {type(exc).__name__}", "yellow")
        _DASHBOARD_STOP.wait(0.2)


def draw_scoreboard(market_states):
    """Print a compact session summary when the bot stops."""
    columns = shutil.get_terminal_size((90, 24)).columns
    width = max(48, min(76, columns - 1))
    content_w = width - 4
    elapsed = max(0, int(time.time() - SESSION_START))
    runtime = f"{elapsed // 3600:02d}:{(elapsed // 60) % 60:02d}:{elapsed % 60:02d}"
    result = (
        "paper fills / settlement unverified" if DRY_RUN else "settlement not tracked"
    )
    rows = [
        _split_row(
            _kpi("runtime", runtime) + [_seg("   ")] + _kpi("pid", os.getpid()),
            [_seg(result, C_MUTED)],
            content_w,
        ),
        _fit(
            _kpi("signals", SESSION_SIGNALS)
            + [_seg("   ")]
            + _kpi("orders", SESSION_ATTEMPTS)
            + [_seg("   ")]
            + _kpi(
                "orders/signal",
                f"{SESSION_ATTEMPTS / SESSION_SIGNALS:.2f}x"
                if SESSION_SIGNALS else "n/a",
            )
            + [_seg("   ")]
            + _kpi("fills", SESSION_ENTRIES, C_GOOD if SESSION_ENTRIES else C_TEXT)
            + [_seg("   ")]
            + _kpi(
                "fill/order",
                f"{SESSION_ENTRIES / SESSION_ATTEMPTS * 100:.1f}%"
                if SESSION_ATTEMPTS else "n/a",
            ),
            content_w,
        ),
        _split_row(
            _kpi("no-signal polls", SESSION_SKIPS),
            [],
            content_w,
        ),
    ]
    for symbol, market_state in market_states.items():
        if market_state.get('entered'):
            side = str(market_state.get('favored_side') or '')
            rows.append(_split_row(
                [
                    _seg(symbol, C_TEXT, bold=True),
                    _seg("  holding ", C_MUTED),
                    _seg(side, C_GOOD, bold=True),
                    _seg(" "),
                    _seg(f"{float(market_state.get('filled_shares') or 0):.2f}sh", C_TEXT, bold=True),
                    _seg(" @ ", C_MUTED),
                    _seg(f"{float(market_state.get('entry_fill_price') or 0):.3f}", C_TEXT),
                ],
                [],
                content_w,
            ))
        elif market_state.get('last_order_id'):
            rows.append([
                _seg(symbol, C_TEXT, bold=True),
                _seg(
                    "  open order remains, verify on Polymarket" if not DRY_RUN
                    else "  simulated order remains in memory",
                    C_WARN,
                ),
            ])
    print()
    for line in _panel("SESSION SCOREBOARD", rows, width, right="closed"):
        print(line)
    print()


def _cancel_and_confirm(token_id, order_id, wait_sec=0.6, exposure_key=None):
    """Cancel an order and classify whether it filled during the cancellation race."""
    exposure_key = str(exposure_key or order_id)
    if DRY_RUN:
        with PAPER_ORDER_LOCK:
            # A partial paper fill leaves the unfilled remainder resting.
            # Cancel that exact order before clearing its state, then retain
            # only matched notional as the held position's exposure.
            paper_status = get_order_status_for_id(order_id)
            if not paper_status or paper_status == "ERROR":
                return "FAILED", paper_status
            if paper_status.get("status") in OPEN_ORDER_STATUSES:
                if not cancel_token_orders_acct(token_id, order_id=order_id):
                    return "FAILED", paper_status
            final_status = get_order_status_for_id(order_id)
            if not final_status or final_status == "ERROR":
                return "FAILED", final_status
            matched = float(final_status.get("size_matched") or 0.0)
            if matched > 0:
                matched_cost = matched * float(final_status.get("price") or 0.0)
                if matched_cost > 0:
                    _set_order_cost(exposure_key, matched_cost)
                return "FILLED", final_status
            if str(final_status.get("status") or "").upper() in TERMINAL_ORDER_STATUSES:
                _pop_order_cost(exposure_key)
                return "CANCELED", final_status
            return "FAILED", final_status

    uncertain_order = order_id == 'timeout-assumed-live'
    if uncertain_order:
        # No ID means no safe order-specific cancel. Do not cancel every order
        # for this token or infer a fill from an account-wide position balance.
        return "FAILED", {'status': 'UNKNOWN', 'has_match': False, 'is_filled': False}
    canceled = cancel_token_orders_acct(
        token_id, order_id=order_id
    )
    if wait_sec > 0:
        time.sleep(wait_sec)

    result = get_order_status_for_id(order_id)
    if not result or result == "ERROR":
        return "FAILED", None
    if result.get('has_match'):
        # Any open status still has an unfilled remainder resting: report the
        # cancel as failed so the caller keeps the order (and its matched
        # notional) tracked instead of clearing it while it is still live.
        if str(result.get('status') or '').upper() in OPEN_ORDER_STATUSES and not result.get('is_filled'):
            return "FAILED", result
        matched_cost = float(result.get('size_matched') or 0) * float(result.get('price') or 0)
        if matched_cost > 0:
            _set_order_cost(exposure_key, matched_cost)
        return "FILLED", result
    if str(result.get('status') or '').upper() in TERMINAL_ORDER_STATUSES:
        # Terminal with no match (CANCELED, EXPIRED, REJECTED): the order is
        # dead on the exchange, so its reservation is released.
        _pop_order_cost(exposure_key)
        return "CANCELED", result
    return "FAILED", result


def _clear_order_state(market_state):
    market_state['last_order_id'] = None
    market_state['last_order_price'] = None
    market_state['open_order_price'] = None
    market_state['exposure_key'] = None


def _record_fill(symbol, market_state, fill_status, preserve_open_order=False):
    """Record matched quantity and retain its capital reservation across windows."""
    global SESSION_ENTRIES, SESSION_FILL_PRICES, SESSION_LATE_FILLS
    if not fill_status:
        return
    matched = float(fill_status.get('size_matched') or 0.0)
    if matched <= 0 and fill_status.get('is_filled'):
        matched = float(fill_status.get('original_size') or 0.0)
    price = float(fill_status.get('price') or market_state.get('last_order_price') or 0.0)
    exposure_key = str(market_state.get('exposure_key') or market_state.get('last_order_id') or '')
    previous_matched = float(market_state.get('filled_shares') or 0.0)
    if matched > previous_matched and price > 0:
        token_id = str(market_state.get('favored_token_id') or "")
        info = market_state.get("market_info") or {}
        gross_cost = matched * price
        fee_cost = gross_cost * DRY_RUN_FEE_RATE if DRY_RUN else 0.0
        slippage_cost = matched * DRY_RUN_SLIPPAGE if DRY_RUN else 0.0
        position_cost = gross_cost + fee_cost + slippage_cost
        if DRY_RUN and token_id:
            with PAPER_ORDER_LOCK:
                PAPER_POSITIONS[token_id] = {
                    "token_id": token_id,
                    "condition_id": str(info.get("condition_id") or ""),
                    "market_slug": str(info.get("slug") or ""),
                    "market_tokens": [
                        str(info.get("up_token_id") or ""),
                        str(info.get("down_token_id") or ""),
                    ],
                    "symbol": symbol,
                    "side": str(market_state.get("favored_side") or ""),
                    "shares": matched,
                    "price": price,
                    "gross_cost": gross_cost,
                    "cost": position_cost,
                    "last_resolution_check": 0.0,
                }
            market_state["paper_filled"] = True
        if exposure_key and not preserve_open_order:
            position_key = f"position:{token_id}" if token_id else exposure_key
            if position_key != exposure_key:
                _pop_order_cost(exposure_key)
            _set_order_cost(position_key, position_cost)
        SESSION_FILL_PRICES.append(price)
    elif matched > 0 and price > 0 and exposure_key and not preserve_open_order:
        token_id = market_state.get('favored_token_id')
        position_key = f"position:{token_id}" if token_id else exposure_key
        if position_key != exposure_key:
            _pop_order_cost(exposure_key)
        if DRY_RUN and token_id:
            with PAPER_ORDER_LOCK:
                current_position = PAPER_POSITIONS.get(str(token_id))
        else:
            current_position = None
        reserved_cost = float(current_position.get("cost", matched * price)) if current_position else matched * price
        _set_order_cost(position_key, reserved_cost)
    if matched > market_state.get('filled_shares', 0.0):
        market_state['filled_shares'] = matched
        market_state['filled_cost'] = matched * price
    if not market_state.get('entered'):
        SESSION_ENTRIES += 1
        market_state['entered_at'] = time.time()
        if get_time_remaining(market_state.get('market_ts', 0)) <= STOP_THRESHOLD_SEC:
            market_state['late_fill'] = True
            SESSION_LATE_FILLS += 1
            log_event(
                f"CRITICAL: {symbol} late fill detected inside final {STOP_THRESHOLD_SEC}s; "
                "position remains exposed to expiry",
                "red",
            )
    market_state['entered'] = True
    market_state['entry_fill_price'] = price
    log_event(f"{symbol} matched {matched:.2f} shares @ ${price:.3f}; holding to expiry", "green")


def _poll_books_batch(market_states):
    """Poll all known UP/DOWN tokens together and map books back to markets."""
    token_refs = {}
    for symbol, state in market_states.items():
        info = state['market_info']
        for side, key in (("UP", "up_token_id"), ("DOWN", "down_token_id")):
            token_refs[str(info[key])] = (symbol, side)
    if not token_refs:
        return {}
    started = time.perf_counter()
    try:
        books_by_token = get_order_books_batch(token_refs)
        books_by_market = {symbol: {"UP": None, "DOWN": None} for symbol in market_states}
        for token_id, (symbol, side) in token_refs.items():
            books_by_market[symbol][side] = books_by_token.get(token_id)
        return {symbol: (books["UP"], books["DOWN"]) for symbol, books in books_by_market.items()}
    except Exception as exc:
        log_event(f"Batch order-book request failed: {type(exc).__name__}", "yellow")
        return {symbol: (None, None) for symbol in market_states}
    finally:
        elapsed_ms = (time.perf_counter() - started) * 1000.0
        with _PING_LOCK:
            CLOB_PING_MS.append(elapsed_ms)


def reconcile_open_orders(market_states):
    """Reconcile pre-existing open orders on startup.

    Fail closed on pagination gaps and on orders we cannot identify. Orders
    recorded in our own journal are ours (typically leftovers from a crashed
    prior run) and are canceled order-specifically so a restart is not blocked
    by our own stale state; only foreign/untracked orders require manual review.
    """
    if DRY_RUN:
        return True
    client = _build_client()
    journal = _accounting_journal()
    tracked = journal.tracked_orders()
    open_orders = []
    for page in client.list_open_orders():
        if page.has_more and (page.limit_reached or not page.next_cursor):
            raise RuntimeError(
                "Startup blocked: open-order pagination incomplete; account state is unknown"
            )
        open_orders.extend(list(page.items))
    foreign = []
    for order in open_orders:
        order_id = str(getattr(order, "id", None) or getattr(order, "order_id", None)
                       or (order.get("id") if isinstance(order, dict) else None)
                       or (order.get("order_id") if isinstance(order, dict) else None))
        if order_id not in tracked:
            foreign.append(order_id or "<unknown>")
    if foreign:
        raise RuntimeError(
            f"Startup blocked: account has {len(foreign)} untracked open order(s) "
            f"({', '.join(foreign[:5])}). Inspect/cancel them manually, then restart."
        )
    for order in open_orders:
        order_id = str(getattr(order, "id", None) or getattr(order, "order_id", None)
                       or (order.get("id") if isinstance(order, dict) else None)
                       or (order.get("order_id") if isinstance(order, dict) else None))
        token_id = str((tracked.get(order_id) or ("", ""))[1] or "")
        if not order_id or not token_id:
            continue
        if not cancel_token_orders_acct(token_id, order_id=order_id):
            raise RuntimeError(
                f"Startup blocked: could not cancel stale journaled order {order_id}; "
                "inspect the account manually, then restart."
            )
        log_event(f"Startup canceled stale journaled order {order_id[:12]}...", "yellow")
    return True


# (future, symbol, state, settle) tuples whose bounded wait expired. Harvested
# non-blocking on later passes so a slow cancel can neither stall the loop nor
# leave an exposure reservation unresolved forever.
PENDING_CANCEL_FUTURES = []


def _harvest_pending_cancels():
    """Settle deferred cancel futures that have since finished (non-blocking)."""
    if not PENDING_CANCEL_FUTURES:
        return
    still_pending = []
    for future, symbol, state, settle in PENDING_CANCEL_FUTURES:
        if not future.done():
            still_pending.append((future, symbol, state, settle))
            continue
        try:
            outcome, status = future.result()
        except Exception as exc:
            outcome, status = "FAILED", None
            log_event(f"{symbol} deferred cancel failed: {type(exc).__name__}", "red")
        settle(symbol, state, outcome, status)
    PENDING_CANCEL_FUTURES[:] = still_pending


def _wait_for_cancels(cancel_futures, settle, timeout=CANCEL_WAIT_SEC, label="cancel"):
    """Wait up to `timeout` seconds for parallel cancels, then settle each one.

    Returns [(symbol, state, outcome)] with outcome None for futures that
    outlived the budget: those keep running in the executor and are settled
    later by _harvest_pending_cancels(), so the exposure ledger is resolved
    exactly once no matter how slow the API is.
    """
    results = []
    processed = set()

    def _settle_one(future, symbol, state):
        try:
            outcome, status = future.result()
        except Exception as exc:
            outcome, status = "FAILED", None
            log_event(f"{symbol} {label} failed: {type(exc).__name__}", "red")
        settle(symbol, state, outcome, status)
        results.append((symbol, state, outcome))

    try:
        for future in as_completed(cancel_futures, timeout=timeout):
            processed.add(future)
            symbol, state = cancel_futures[future]
            _settle_one(future, symbol, state)
    except TimeoutError:
        deferred = 0
        for future, (symbol, state) in cancel_futures.items():
            if future in processed:
                continue
            if future.done():
                _settle_one(future, symbol, state)
            else:
                PENDING_CANCEL_FUTURES.append((future, symbol, state, settle))
                results.append((symbol, state, None))
                deferred += 1
        if deferred:
            log_event(
                f"{label} wait exceeded {timeout:.0f}s; {deferred} order(s) deferred "
                "for later settlement",
                "red",
            )
    return results


def main():
    global SESSION_SKIPS, SESSION_ENTRIES, SESSION_WINDOWS, SESSION_SIGNALS
    global SESSION_REPRICES, SESSION_CUTOFF_CANCELS
    global SESSION_PAPER_WINS, SESSION_PAPER_LOSSES, SESSION_PAPER_PNL
    global SESSION_LIVE_REALIZED_PNL
    global SESSION_ENTRY_HALT_REASON
    global ORDER_HEARTBEAT_GUARD
    global SESSION_START, SESSION_ACCOUNTING_START
    _validate_configuration()
    _acquire_instance_lock()
    atexit.register(_release_instance_lock)
    if not DRY_RUN:
        SESSION_ACCOUNTING_START = _accounting_journal().get_or_create_session_start()
        SESSION_START = datetime.fromisoformat(
            SESSION_ACCOUNTING_START.replace("Z", "+00:00")
        ).timestamp()
    global PAPER_TRADE_GAP, TRADE_STREAM_STATUS
    global PAPER_TRADE_GAP_SINCE, PAPER_STREAM_CONNECTED_SINCE
    PAPER_TRADE_GAP = False
    PAPER_TRADE_GAP_SINCE = 0.0
    PAPER_STREAM_CONNECTED_SINCE = 0.0
    TRADE_STREAM_STATUS = "waiting"
    market_states = {}
    market_books = {}
    executor = ThreadPoolExecutor(max_workers=BOOK_WORKERS, thread_name_prefix="market-data")
    _DASHBOARD_STOP.clear()
    dashboard_thread = threading.Thread(
        target=_dashboard_worker,
        name="dashboard-renderer",
        daemon=True,
    )
    dashboard_thread.start()
    trade_thread = None
    clock_thread = None
    resolution_thread = None
    if DRY_RUN:
        TRADE_STREAM_STOP.clear()
        PAPER_RESOLUTION_STOP.clear()
        clock_thread = threading.Thread(
            target=_paper_clock_sync_worker,
            name="paper-clock-sync",
            daemon=True,
        )
        clock_thread.start()
        trade_thread = threading.Thread(
            target=_paper_trade_stream_worker,
            name="paper-trade-stream",
            daemon=True,
        )
        trade_thread.start()
        resolution_thread = threading.Thread(
            target=_paper_resolution_worker,
            name="paper-market-resolver",
            daemon=True,
        )
        resolution_thread.start()
    current_market_ts = None
    order_account_reconciled = False
    next_discovery_at = 0.0
    next_book_poll_at = 0.0
    next_accounting_sync_at = 0.0
    accounting_future = None
    last_book_poll_interval = 3.0
    book_future = None
    book_future_market_ts = None
    book_future_started_at = 0.0
    market_books_updated_at = 0.0
    log_event(
        "Multi-crypto bot started in DRY RUN; no account orders will be sent" if DRY_RUN
        else "Multi-crypto bot started in LIVE ORDER mode",
        "yellow" if DRY_RUN else "green",
    )

    def settle_cancel(symbol, market_state, outcome, status):
        order_id = market_state.get('last_order_id')
        if outcome == "FILLED":
            _record_fill(symbol, market_state, status)
            _clear_order_state(market_state)
            return
        if outcome == "CANCELED":
            _pop_order_cost(market_state.get('exposure_key') or order_id)
            _clear_order_state(market_state)
            log_event(f"{symbol} resting order canceled", "yellow")
            return
        if status and status.get('has_match'):
            # A partial fill exists, but the remainder is not confirmed canceled.
            # Count the position once and keep the full reservation until canceled.
            _record_fill(symbol, market_state, status, preserve_open_order=True)
        log_event(f"{symbol} order cancellation not confirmed; retaining exposure reservation", "red")

    try:
        while True:
            # ---- Kill switch: file trigger (create `KILL` file) or press 'k'/'q' ----
            kill_switch_path = (
                None if not KILL_SWITCH_FILE else
                KILL_SWITCH_FILE if os.path.isabs(KILL_SWITCH_FILE)
                else os.path.join(PROJECT_ROOT, KILL_SWITCH_FILE)
            )
            loss_limit_hit = DRY_RUN and SESSION_PAPER_PNL <= -MAX_SESSION_LOSS_USD
            kill_triggered = (
                (kill_switch_path is not None and os.path.exists(kill_switch_path))
                or loss_limit_hit
                or os.getenv("KILL_SWITCH", "").strip().lower() in {"1", "true", "yes", "on"}
            )
            if not kill_triggered and msvcrt is not None:
                try:
                    while msvcrt.kbhit():
                        ch = msvcrt.getch()
                        if ch in (b"k", b"K", b"q", b"Q"):
                            kill_triggered = True
                except Exception:
                    pass
            if kill_triggered:
                reason = "paper session loss limit reached" if loss_limit_hit else "kill switch triggered"
                log_event(f"{reason} - canceling all open orders and shutting down", "red")
                cancel_futures = {
                    executor.submit(
                        _cancel_and_confirm,
                        ms["favored_token_id"],
                        ms["last_order_id"],
                        0.2,
                        ms.get("exposure_key"),
                    ): (sym, ms)
                    for sym, ms in market_states.items()
                    if ms.get("last_order_id") and ms.get("favored_token_id")
                }
                _wait_for_cancels(
                    cancel_futures, settle_cancel,
                    timeout=SHUTDOWN_CANCEL_WAIT_SEC, label="kill-switch cancel",
                )
                try:
                    if os.path.exists(kill_switch_path):
                        os.remove(kill_switch_path)
                except Exception:
                    pass
                break
            now = time.time()
            if not DRY_RUN:
                _tick_order_heartbeat()
            # Settle cancels whose bounded wait expired on an earlier pass.
            _harvest_pending_cancels()
            if not DRY_RUN:
                if accounting_future is not None and accounting_future.done():
                    try:
                        accounting_future.result()
                        realized_pnl = _accounting_journal().session_realized_pnl(
                            SESSION_ACCOUNTING_START
                        )
                        SESSION_LIVE_REALIZED_PNL = realized_pnl
                        if realized_pnl <= -MAX_SESSION_LOSS_USD:
                            _set_entry_halt(
                                f"authoritative session loss reached ${realized_pnl:.2f}"
                            )
                            _report_entry_halt()
                        elif SESSION_ENTRY_HALT_REASON in (
                            "accounting reconciliation pending",
                            "authoritative session PnL is not yet complete",
                        ):
                            _clear_entry_halt({
                                "accounting reconciliation pending",
                                "authoritative session PnL is not yet complete",
                            })
                        next_accounting_sync_at = now + 10.0
                        if SESSION_ENTRY_HALT_REASON == "accounting reconciliation pending":
                            _clear_entry_halt({"accounting reconciliation pending"})
                    except Exception as exc:
                        _set_entry_halt("authoritative session PnL is not yet complete")
                        _report_entry_halt()
                        next_accounting_sync_at = now + 5.0
                    accounting_future = None
                if accounting_future is None and now >= next_accounting_sync_at:
                    _set_entry_halt("accounting reconciliation pending")
                    accounting_future = executor.submit(_sync_accounting_journal)
            market_ts = get_current_market_timestamp()

            if market_ts != current_market_ts:
                SESSION_WINDOWS += 1
                previous_states = market_states
                cancel_futures = {
                    executor.submit(
                        _cancel_and_confirm,
                        old_state['favored_token_id'],
                        old_state['last_order_id'],
                        0.2,
                        old_state.get('exposure_key'),
                    ): (symbol, old_state)
                    for symbol, old_state in previous_states.items()
                    if old_state.get('last_order_id') and old_state.get('favored_token_id')
                    and old_state.get('last_order_id') != 'timeout-assumed-live'
                }
                unresolved = [
                    (symbol, old_state)
                    for symbol, old_state, outcome in _wait_for_cancels(
                        cancel_futures, settle_cancel, label="rollover cancel",
                    )
                    if outcome in ("FAILED", None)
                ]

                # Keep filled positions and unconfirmed orders in the global
                # exposure ledger across windows. Only an order-specific,
                # terminal CANCELED response releases a reservation.
                if unresolved:
                    log_event(
                        f"{len(unresolved)} rollover order(s) unresolved; reservations retained",
                        "red",
                    )
                _retire_untrackable_paper_orders(previous_states)
                _resolve_paper_window(previous_states, market_books)
                with PAPER_ORDER_LOCK:
                    for paper_id, paper_order in list(PAPER_ORDERS.items()):
                        if paper_order.get('status') != 'LIVE':
                            PAPER_ORDERS.pop(paper_id, None)

                current_market_ts = market_ts
                order_account_reconciled = False
                market_states = {}
                market_books = {}
                book_future_started_at = 0.0
                market_books_updated_at = 0.0
                next_book_poll_at = 0.0
                last_book_poll_interval = 3.0
                log_event(f"New multi-crypto market window {market_ts}", "cyan")
                discovered = _discover_markets(
                    executor, market_ts, list(CRYPTO_ASSETS),
                )
                for symbol, info in discovered.items():
                    market_states[symbol] = new_market_state(market_ts, info)
                    market_books[symbol] = (None, None)
                    log_event(f"{symbol} market tokens loaded", "green")
                next_discovery_at = time.time() + DISCOVERY_RETRY_SEC
                if not market_states:
                    log_event("No target crypto markets listed yet; will retry", "yellow")
                if DRY_RUN:
                    _set_trade_stream_tokens(market_states)
                if market_states and not DRY_RUN:
                    if not order_account_reconciled:
                        reconcile_open_orders(market_states)
                        order_account_reconciled = True
                    _reconcile_startup_positions(market_states)
                    if CLOB_ORDER_HEARTBEAT_ENABLED and ORDER_HEARTBEAT_GUARD is None:
                        _arm_order_heartbeat()
                        log_event(
                            "API-key order heartbeat armed after account reconciliation",
                            "yellow",
                        )

            missing = [symbol for symbol in CRYPTO_ASSETS if symbol not in market_states]
            # Market discovery can block on network timeouts. Stop retrying
            # before the cutoff so it cannot delay cancellation of live bids.
            if missing and now >= next_discovery_at and get_time_remaining(market_ts) > STOP_THRESHOLD_SEC:
                discovered = _discover_markets(executor, market_ts, missing)
                newly_discovered = {
                    symbol: new_market_state(market_ts, info)
                    for symbol, info in discovered.items()
                }
                for symbol, state in newly_discovered.items():
                    market_states[symbol] = state
                    market_books[symbol] = (None, None)
                    log_event(f"{symbol} market tokens loaded", "green")
                # Markets discovered after startup need the same live-position
                # check as markets found in the initial lookup. Otherwise a
                # delayed listing could be entered despite an existing holding.
                if newly_discovered and not DRY_RUN:
                    if not order_account_reconciled:
                        reconcile_open_orders(newly_discovered)
                        order_account_reconciled = True
                    _reconcile_startup_positions(newly_discovered)
                    if CLOB_ORDER_HEARTBEAT_ENABLED and ORDER_HEARTBEAT_GUARD is None:
                        _arm_order_heartbeat()
                        log_event(
                            "API-key order heartbeat armed after account reconciliation",
                            "yellow",
                        )
                elif newly_discovered:
                    _set_trade_stream_tokens(market_states)
                next_discovery_at = time.time() + DISCOVERY_RETRY_SEC

            time_left = get_time_remaining(market_ts)
            if time_left <= STOP_THRESHOLD_SEC:
                # Do not wait on book requests before canceling at cutoff. All
                # assets cancel concurrently; each order gets its own status check.
                cutoff_futures = {
                    executor.submit(
                        _cancel_and_confirm,
                        market_state['favored_token_id'],
                        market_state['last_order_id'],
                        0.15,
                        market_state.get('exposure_key'),
                    ): (symbol, market_state)
                    for symbol, market_state in market_states.items()
                    if market_state.get('last_order_id') and market_state.get('favored_token_id')
                }
                for symbol, market_state, outcome in _wait_for_cancels(
                    cutoff_futures, settle_cancel, label="cutoff cancel",
                ):
                    if outcome == "CANCELED":
                        SESSION_CUTOFF_CANCELS += 1
                _publish_dashboard_snapshot(market_states, market_books)
                time.sleep(1.0)
                continue

            # Keep the terminal refreshing every second while pacing network
            # polls at 3s outside the entry window and 1s near/inside it.
            time_left = get_time_remaining(market_ts)
            book_poll_interval = 1.0 if time_left <= ENTRY_WINDOW_SEC + 10 else 3.0
            if book_poll_interval < last_book_poll_interval:
                next_book_poll_at = 0.0
            last_book_poll_interval = book_poll_interval
            if book_future is not None and book_future.done():
                try:
                    fresh_books = book_future.result()
                    poll_age = time.monotonic() - book_future_started_at
                    if book_future_market_ts == market_ts and poll_age <= BOOK_STALE_SEC:
                        market_books = fresh_books
                        market_books_updated_at = time.monotonic()
                        for _symbol, _books in market_books.items():
                            if _symbol in market_states:
                                market_states[_symbol]['_last_up_book'] = _books[0] if isinstance(_books, tuple) else None
                                market_states[_symbol]['_last_down_book'] = _books[1] if isinstance(_books, tuple) else None
                        _update_ask_momentum(market_states, market_books)
                    elif book_future_market_ts == market_ts:
                        market_books = {symbol: (None, None) for symbol in market_states}
                        market_books_updated_at = 0.0
                        log_event(f"Discarded stale book batch ({poll_age:.1f}s old)", "yellow")
                except Exception as exc:
                    log_event(f"Batch order-book poll failed: {type(exc).__name__}", "yellow")
                book_future = None
                book_future_market_ts = None
                book_future_started_at = 0.0
            if market_books and (
                market_books_updated_at <= 0.0
                or time.monotonic() - market_books_updated_at > BOOK_STALE_SEC
            ):
                market_books = {symbol: (None, None) for symbol in market_states}
                for state in market_states.values():
                    state['_last_up_book'] = None
                    state['_last_down_book'] = None
            if time.monotonic() >= next_book_poll_at and book_future is None:
                # Keep network waits off the order-management loop so slow book
                # requests cannot delay cutoff or emergency cancellation.
                state_snapshot = {
                    symbol: {'market_info': state['market_info']}
                    for symbol, state in market_states.items()
                }
                book_future = executor.submit(_poll_books_batch, state_snapshot)
                book_future_market_ts = market_ts
                book_future_started_at = time.monotonic()
                next_book_poll_at = time.monotonic() + book_poll_interval

            _simulate_paper_fills(market_states, market_books)
            _apply_paper_resolutions()
            _update_entry_halt(market_states, market_books)

            now = time.time()
            time_left = get_time_remaining(market_ts)
            in_window = ENTRY_WINDOW_SEC >= time_left > STOP_THRESHOLD_SEC
            new_entry_candidates = []
            asset_priority = {symbol: index for index, symbol in enumerate(CRYPTO_ASSETS)}
            # One status-read budget for the whole pass: a slow or hung order
            # API costs at most this long before the remaining symbols are
            # deferred and the session fails closed, instead of stalling for
            # minutes on 3 attempts x N symbols.
            status_deadline = time.monotonic() + STATUS_POLL_BUDGET_SEC
            for symbol in CRYPTO_ASSETS:
                market_state = market_states.get(symbol)
                if market_state is None:
                    continue
                if not in_window:
                    continue
                if market_state.get('position_check_unknown') and not market_state.get('entered'):
                    continue
                up_book, down_book = market_books.get(symbol, (None, None))
                side = market_state.get('favored_side')
                favored_book = up_book if side == "UP" else down_book if side == "DOWN" else None
                opposite_book = down_book if side == "UP" else up_book if side == "DOWN" else None
                target_now = compute_bid_target(favored_book, time_left, opposite_book) if favored_book else None
                urgent_stand_down = bool(market_state.get('last_order_id')) and favored_book is not None and target_now is None
                if now - market_state['last_order_update'] < ORDER_UPDATE_INTERVAL and not urgent_stand_down:
                    continue
                market_state['last_order_update'] = now

                # Uncertain submissions have no queryable order ID. Never
                # duplicate them; discover/cancel them through position polling.
                if market_state.get('last_order_id') == 'timeout-assumed-live':
                    # Unknown submission has no safe order-specific cancel ID.
                    # Keep its reserved notional and halt the session until the
                    # exchange-side GTD expires; never infer ownership from positions.
                    continue

                order_id = market_state.get('last_order_id')
                if order_id:
                    status_reason = (
                        f"{symbol} order status is unavailable; retaining exposure and halting entries"
                    )
                    status = get_order_status_for_id(order_id, deadline=status_deadline)
                    if status == "ERROR" or status is None:
                        _set_entry_halt(status_reason)
                        _report_entry_halt()
                        continue
                    # This read proves the order is queryable again: lift a
                    # status-unavailable halt latched by an earlier failure.
                    if _clear_entry_halt({status_reason}):
                        log_event(f"Entry halt cleared: {status_reason}", "green")
                    has_match = status.get('has_match', False) or status.get('is_filled', False)
                    status_name = str(status.get('status') or '').upper()
                    if status_name == "UNKNOWN":
                        # Dry-run feed gap: this order's prints are gone, so it
                        # can never be matched or repriced locally. Book any
                        # fill already observed (keeping the full reservation,
                        # because it may have filled again during the gap),
                        # stop polling it, and remember the reservation key so
                        # the window-close retirement can release it.
                        if has_match:
                            _record_fill(
                                symbol, market_state, status,
                                preserve_open_order=True,
                            )
                        market_state['retired_order_key'] = (
                            market_state.get('exposure_key') or order_id
                        )
                        log_event(
                            f"{symbol} paper order untrackable after feed gap; "
                            "reservation retained until window close",
                            "yellow",
                        )
                        _clear_order_state(market_state)
                        market_state['favored_side'] = None
                        market_state['favored_token_id'] = None
                        order_id = None
                    elif has_match:
                        # Any open status (LIVE, OPEN, ACTIVE, PARTIALLY_FILLED)
                        # still has an unfilled remainder resting on the book:
                        # cancel-confirm it so only the matched notional stays
                        # reserved. Treating only 'LIVE' as open used to clear
                        # a PARTIALLY_FILLED order's whole reservation while
                        # the remainder stayed live with no local tracking.
                        if status_name in OPEN_ORDER_STATUSES and not status.get('is_filled'):
                            outcome, final_status = _cancel_and_confirm(
                                market_state['favored_token_id'], order_id, 0.15,
                                market_state.get('exposure_key'),
                            )
                            if outcome == "FILLED":
                                _record_fill(symbol, market_state, final_status)
                                _clear_order_state(market_state)
                            elif outcome == "CANCELED":
                                _record_fill(symbol, market_state, status)
                                _clear_order_state(market_state)
                            else:
                                _record_fill(
                                    symbol, market_state, final_status or status,
                                    preserve_open_order=True,
                                )
                            continue
                        _record_fill(symbol, market_state, status)
                        _clear_order_state(market_state)
                        continue

                    elif status_name in ("MATCHED", "FILLED"):
                        # Defensive: a matched order that reported no size.
                        # Book it as a fill instead of releasing the
                        # reservation as if the order had been cancelled.
                        _record_fill(symbol, market_state, status)
                        _clear_order_state(market_state)
                        continue

                    elif status_name in TERMINAL_ORDER_STATUSES:
                        # CANCELED / EXPIRED / REJECTED with no match: the
                        # exchange is done with this order (an expired GTD
                        # order used to fall through to the unknown-status
                        # halt and freeze the session forever).
                        _pop_order_cost(market_state.get('exposure_key') or order_id)
                        _clear_order_state(market_state)
                        market_state['favored_side'] = None
                        market_state['favored_token_id'] = None
                        order_id = None
                    elif status_name in OPEN_ORDER_STATUSES:
                        # Check fills even if the opposite outcome has no book.
                        # Only use a fresh selected-side book for repricing/cancel.
                        if market_state.get('entered'):
                            outcome, final_status = _cancel_and_confirm(
                                market_state['favored_token_id'], order_id, 0.15,
                                market_state.get('exposure_key'),
                            )
                            if outcome == "FILLED":
                                _record_fill(symbol, market_state, final_status)
                                _clear_order_state(market_state)
                            continue
                        if SESSION_ENTRY_HALT_REASON:
                            outcome, final_status = _cancel_and_confirm(
                                market_state['favored_token_id'], order_id, 0.15,
                                market_state.get('exposure_key'),
                            )
                            if outcome == "FILLED":
                                _record_fill(symbol, market_state, final_status)
                                _clear_order_state(market_state)
                            elif outcome == "CANCELED":
                                _clear_order_state(market_state)
                            continue
                        favored_book = up_book if market_state.get('favored_side') == "UP" else down_book
                        if favored_book is None:
                            continue
                        opposite_book = down_book if market_state.get('favored_side') == "UP" else up_book
                        target_price = compute_bid_target(favored_book, time_left, opposite_book)
                        old_price = status.get('price') or market_state['last_order_price']
                        if target_price is None:
                            outcome, final_status = _cancel_and_confirm(
                                market_state['favored_token_id'], order_id, 0.15,
                                market_state.get('exposure_key'),
                            )
                            if outcome == "FILLED":
                                _record_fill(symbol, market_state, final_status)
                                _clear_order_state(market_state)
                            elif outcome == "CANCELED":
                                _clear_order_state(market_state)
                                market_state['favored_side'] = None
                                market_state['favored_token_id'] = None
                            continue
                        if market_state.get('sharp_ask_drop', {}).get(market_state.get('favored_side')):
                            continue
                        if old_price and abs(old_price - target_price) > PRICE_HOLD_TOLERANCE:
                            outcome, final_status = _cancel_and_confirm(
                                market_state['favored_token_id'], order_id, 0.15,
                                market_state.get('exposure_key'),
                            )
                            if outcome == "FILLED":
                                _record_fill(symbol, market_state, final_status)
                                _clear_order_state(market_state)
                            elif outcome == "CANCELED":
                                _clear_order_state(market_state)
                                SESSION_REPRICES += 1
                                _place_fresh_bid(
                                    market_state, market_state['favored_token_id'], target_price,
                                    favored_book=favored_book,
                                )
                            continue
                        continue
                    else:
                        _set_entry_halt(
                            f"{symbol} order status {status.get('status')!r} is neither open nor terminal; "
                            "retaining exposure and halting entries"
                        )
                        _report_entry_halt()
                        continue

                if market_state.get('entered'):
                    continue
                if market_state.get('favored_side') is None:
                    if up_book is None and down_book is None:
                        continue
                    side, _ = pick_decided_side(up_book, down_book)
                    if side is None:
                        SESSION_SKIPS += 1
                        continue
                    if not market_state.get('signal_counted'):
                        SESSION_SIGNALS += 1
                        market_state['signal_counted'] = True
                    if market_state.get('favored_side') != side:
                        market_state['favored_side'] = side
                        market_state['favored_since'] = time.time()
                    token_key = 'up_token_id' if side == "UP" else 'down_token_id'
                    market_state['favored_token_id'] = market_state['market_info'][token_key]
                    log_event(f"{symbol} {side} crossed the decided threshold", "green")

                favored_book = up_book if market_state['favored_side'] == "UP" else down_book
                opposite_book = down_book if market_state.get('favored_side') == "UP" else up_book
                target_price = compute_bid_target(favored_book, time_left, opposite_book)
                if target_price is not None:
                    if time_left <= SOFT_ENTRY_CUTOFF_SEC:
                        continue
                    if market_state.get('sharp_ask_drop', {}).get(market_state.get('favored_side')):
                        if now - market_state.get('last_velocity_log', 0.0) >= 5.0:
                            log_event(
                                f"{symbol} entry held: ask dropped by >=2c on the latest book update",
                                "yellow",
                            )
                            market_state['last_velocity_log'] = now
                        continue
                    best_bid = favored_book.get('best_bid') if favored_book else None
                    ask = favored_book.get('best_ask') if favored_book else None
                    queue_shares = favored_book.get('bid_queue_shares', 0.0) if favored_book else 0.0
                    # Resolve simultaneous signals consistently: strongest ask
                    # first, then orders already at the top bid, then the
                    # shortest queue, with CRYPTO_ASSETS as the stable tie-break.
                    rank = (
                        float(ask) if ask is not None else 0.0,
                        int(best_bid is not None and target_price >= float(best_bid) - 0.005),
                        -float(queue_shares or 0.0),
                        -asset_priority.get(symbol, len(asset_priority)),
                    )
                    new_entry_candidates.append(
                        (rank, symbol, market_state, market_state['favored_token_id'], target_price)
                    )
                elif not market_state.get('last_order_id') and not market_state.get('entered'):
                    market_state['favored_side'] = None
                    market_state['favored_token_id'] = None

            for _rank, _symbol, _state, _token_id, _target_price in sorted(
                new_entry_candidates, key=lambda candidate: candidate[0], reverse=True
            ):
                if SESSION_ENTRY_HALT_REASON:
                    break
                _place_fresh_bid(
                    _state, _token_id, _target_price,
                    favored_book=(
                        market_books.get(_symbol, (None, None))[0]
                        if _state.get('favored_side') == 'UP'
                        else market_books.get(_symbol, (None, None))[1]
                    ),
                )

            _publish_dashboard_snapshot(market_states, market_books)
            time.sleep(1.0)

    except KeyboardInterrupt:
        pending = {
            executor.submit(
                _cancel_and_confirm,
                market_state['favored_token_id'],
                market_state['last_order_id'],
                0.15,
                market_state.get('exposure_key'),
            ): (symbol, market_state)
            for symbol, market_state in market_states.items()
            if market_state.get('last_order_id') and market_state.get('favored_token_id')
        }
        _wait_for_cancels(
            pending, settle_cancel,
            timeout=SHUTDOWN_CANCEL_WAIT_SEC, label="shutdown cancel",
        )
        _DASHBOARD_STOP.set()
        dashboard_thread.join(timeout=1.0)
        print(colored("\nStopped by user.", "yellow"))
        draw_scoreboard(market_states)
    except Exception as exc:
        log_event(f"Fatal main-loop error: {type(exc).__name__}: {exc}; canceling open orders", "red")
        pending = {
            executor.submit(
                _cancel_and_confirm,
                state['favored_token_id'],
                state['last_order_id'],
                0.15,
                state.get('exposure_key'),
            ): (symbol, state)
            for symbol, state in market_states.items()
            if state.get('last_order_id') and state.get('favored_token_id')
        }
        _wait_for_cancels(
            pending, settle_cancel,
            timeout=SHUTDOWN_CANCEL_WAIT_SEC, label="fatal-error cancel",
        )
        _DASHBOARD_STOP.set()
        dashboard_thread.join(timeout=1.0)
        draw_scoreboard(market_states)
        raise
    finally:
        TRADE_STREAM_STOP.set()
        PAPER_RESOLUTION_STOP.set()
        if trade_thread is not None:
            trade_thread.join(timeout=2.0)
        if clock_thread is not None:
            clock_thread.join(timeout=2.0)
        if resolution_thread is not None:
            resolution_thread.join(timeout=2.0)
        if DRY_RUN:
            PAPER_CLOCK_SYNC.close()
        _DASHBOARD_STOP.set()
        dashboard_thread.join(timeout=1.0)
        executor.shutdown(wait=False, cancel_futures=True)
        _STRIKE_EXECUTOR.shutdown(wait=False, cancel_futures=True)
        if DASHBOARD_RENDERED:
            sys.stdout.write("\033[?25h\n")
            sys.stdout.flush()
        _release_instance_lock()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Polymarket 5-minute sniper (live order submission is disabled)."
    )
    parser.add_argument(
        "--dry-run", "--dry_run", action="store_true",
        help="force safe in-memory paper mode for this launch",
    )
    parser.add_argument(
        "--live", action="store_true",
        help="reserved; live mode is hard-disabled",
    )
    args = parser.parse_args()
    if args.live:
        parser.error("live order submission is hard-disabled in this build")
    if args.dry_run:
        DRY_RUN = True
    main()
