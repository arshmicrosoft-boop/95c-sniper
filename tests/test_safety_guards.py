import importlib.util
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import nice_funcs

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("sniper_under_test", ROOT / "5min_95_bid_sniper.py")
sniper = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(sniper)


class SafetyGuardTests(unittest.TestCase):
    def test_low_level_paper_order_is_rejected_after_entry_halt(self):
        old_dry_run = sniper.DRY_RUN
        old_halt = sniper.SESSION_ENTRY_HALT_REASON
        old_attempts = sniper.SESSION_ATTEMPTS
        with sniper.PAPER_ORDER_LOCK:
            old_paper_orders = dict(sniper.PAPER_ORDERS)
        try:
            sniper.DRY_RUN = True
            sniper.SESSION_ENTRY_HALT_REASON = "risk limit reached"
            result = sniper.place_limit_order("test-token", "BUY", 0.95, 5)
            self.assertEqual(result, {})
            self.assertEqual(sniper.PAPER_ORDERS, old_paper_orders)
            self.assertEqual(sniper.SESSION_ATTEMPTS, old_attempts)
        finally:
            sniper.DRY_RUN = old_dry_run
            sniper.SESSION_ENTRY_HALT_REASON = old_halt
            with sniper.PAPER_ORDER_LOCK:
                sniper.PAPER_ORDERS.clear()
                sniper.PAPER_ORDERS.update(old_paper_orders)

    def test_dry_run_exposure_limit_reserves_remaining_session_loss_budget(self):
        old = (
            sniper.DRY_RUN,
            sniper.SESSION_PAPER_PNL,
            sniper.MAX_SESSION_LOSS_USD,
            sniper.MAX_TOTAL_EXPOSURE_USD,
            sniper.SIM_BANKROLL_USD,
            sniper.SESSION_LIVE_REALIZED_PNL,
        )
        try:
            sniper.DRY_RUN = True
            sniper.SESSION_PAPER_PNL = -4.75
            sniper.MAX_SESSION_LOSS_USD = 8.0
            sniper.MAX_TOTAL_EXPOSURE_USD = 5.0
            sniper.SIM_BANKROLL_USD = 10.0
            self.assertAlmostEqual(sniper._exposure_limit_usd(), 3.25)
            sniper.DRY_RUN = False
            sniper.SESSION_LIVE_REALIZED_PNL = -4.75
            self.assertAlmostEqual(sniper._exposure_limit_usd(), 3.25)
        finally:
            (sniper.DRY_RUN, sniper.SESSION_PAPER_PNL,
             sniper.MAX_SESSION_LOSS_USD, sniper.MAX_TOTAL_EXPOSURE_USD,
             sniper.SIM_BANKROLL_USD, sniper.SESSION_LIVE_REALIZED_PNL) = old

    def test_dry_run_halts_when_open_exposure_uses_remaining_loss_budget(self):
        old = (
            sniper.DRY_RUN,
            sniper.SESSION_PAPER_PNL,
            sniper.MAX_SESSION_LOSS_USD,
            sniper.SESSION_LIVE_REALIZED_PNL,
            sniper.SESSION_ENTRY_HALT_REASON,
            sniper._snapshot_order_costs(),
        )
        try:
            sniper.DRY_RUN = True
            sniper.SESSION_PAPER_PNL = -4.75
            sniper.MAX_SESSION_LOSS_USD = 8.0
            sniper.SESSION_ENTRY_HALT_REASON = None
            sniper._replace_order_costs({"paper-position": 3.25})
            sniper._update_entry_halt({}, {})
            self.assertIn("remaining session-loss budget", sniper.SESSION_ENTRY_HALT_REASON)
        finally:
            (sniper.DRY_RUN, sniper.SESSION_PAPER_PNL,
             sniper.MAX_SESSION_LOSS_USD, sniper.SESSION_LIVE_REALIZED_PNL,
             sniper.SESSION_ENTRY_HALT_REASON,
             old_costs) = old
            sniper._replace_order_costs(old_costs)

    def test_dry_run_marked_position_loss_check_still_halts(self):
        old = (
            sniper.DRY_RUN,
            sniper.SESSION_PAPER_PNL,
            sniper.MAX_SESSION_LOSS_USD,
            sniper.MAX_POSITION_LOSS_USD,
            sniper.SESSION_ENTRY_HALT_REASON,
            sniper._snapshot_order_costs(),
        )
        try:
            sniper.DRY_RUN = True
            sniper.SESSION_PAPER_PNL = 0.0
            sniper.MAX_SESSION_LOSS_USD = 8.0
            sniper.MAX_POSITION_LOSS_USD = 4.5
            sniper.SESSION_ENTRY_HALT_REASON = None
            sniper._replace_order_costs({"position:BTC": 5.0})
            states = {
                "BTC": {
                    "entered": True,
                    "favored_side": "UP",
                    "filled_shares": 5.0,
                    "filled_cost": 5.0,
                },
            }
            books = {"BTC": ({"best_bid": 0.05}, None)}
            sniper._update_entry_halt(states, books)
            self.assertIn("marked loss reached", sniper.SESSION_ENTRY_HALT_REASON)
        finally:
            (sniper.DRY_RUN, sniper.SESSION_PAPER_PNL,
             sniper.MAX_SESSION_LOSS_USD, sniper.MAX_POSITION_LOSS_USD,
             sniper.SESSION_ENTRY_HALT_REASON, old_costs) = old
            sniper._replace_order_costs(old_costs)

    def test_gtd_expiration_fails_closed_inside_final_entry_window(self):
        market_ts = 1_800_000_000
        self.assertIsNone(sniper._safe_market_gtd_expiration(market_ts, market_ts + 240))
        self.assertIsNone(sniper._safe_market_gtd_expiration(market_ts, market_ts + 245))

    def test_gtd_timestamp_accounts_for_security_threshold_to_expire_at_close(self):
        market_ts = 1_800_000_000
        self.assertEqual(
            sniper._safe_market_gtd_expiration(market_ts, market_ts + 90),
            market_ts + sniper.MARKET_DURATION + sniper.CLOB_GTD_SECURITY_THRESHOLD_SEC,
        )
        self.assertEqual(
            sniper._safe_market_gtd_expiration(market_ts, market_ts + 150),
            market_ts + sniper.MARKET_DURATION + sniper.CLOB_GTD_SECURITY_THRESHOLD_SEC,
        )
        self.assertIsNone(sniper._safe_market_gtd_expiration(market_ts, market_ts + 151))

    def test_dashboard_reports_order_ratio_and_fill_rate_denominator(self):
        rates = sniper._session_execution_rates(signals=319, attempts=54, entries=0)
        self.assertAlmostEqual(rates["orders_per_signal"], 54 / 319)
        self.assertEqual(rates["entry_rate"], 0.0)

    def test_dashboard_execution_rates_show_not_available_without_denominator(self):
        rates = sniper._session_execution_rates(signals=0, attempts=0, entries=0)
        self.assertIsNone(rates["orders_per_signal"])
        self.assertIsNone(rates["entry_rate"])

    def test_orders_per_signal_is_a_ratio_and_can_exceed_one(self):
        rates = sniper._session_execution_rates(signals=4, attempts=6, entries=0)
        self.assertEqual(rates["orders_per_signal"], 1.5)

    def test_dashboard_detects_script_edits_after_process_start(self):
        old = (
            sniper._SOURCE_SIGNATURES_AT_LOAD,
            sniper._SOURCE_SIGNATURE_CHECKED_AT,
            sniper._SOURCE_SIGNATURE_CHANGED,
        )
        try:
            paths = sniper._runtime_source_paths()
            sniper._SOURCE_SIGNATURES_AT_LOAD = {
                path: (100, 1000) for path in paths
            }
            sniper._SOURCE_SIGNATURE_CHECKED_AT = 0.0
            sniper._SOURCE_SIGNATURE_CHANGED = False
            with patch.object(sniper, "_source_signature", return_value=(200, 1000)):
                self.assertTrue(sniper._running_source_is_stale(now=10.0))
            sniper._SOURCE_SIGNATURE_CHECKED_AT = 0.0
            with patch.object(sniper, "_source_signature", return_value=(100, 1000)):
                self.assertFalse(sniper._running_source_is_stale(now=20.0))
        finally:
            (sniper._SOURCE_SIGNATURES_AT_LOAD,
             sniper._SOURCE_SIGNATURE_CHECKED_AT,
             sniper._SOURCE_SIGNATURE_CHANGED) = old

    def test_submit_boundary_rechecks_latched_entry_halt(self):
        attempts_before = sniper.SESSION_ATTEMPTS
        with patch.object(sniper, "SESSION_ENTRY_HALT_REASON", "risk halt"), \
                patch.object(sniper, "place_limit_order", side_effect=AssertionError("submitted after halt")):
            sniper._place_fresh_bid(
                {"neg_risk": False, "market_ts": 1_800_000_000},
                "token-a", 0.95,
            )
        self.assertEqual(sniper.SESSION_ATTEMPTS, attempts_before)

    def test_async_halt_waits_for_inflight_submit_then_blocks_next_candidate(self):
        submitted = sniper.threading.Event()
        release_submit = sniper.threading.Event()
        halt_latched = sniper.threading.Event()
        attempts_before = sniper.SESSION_ATTEMPTS

        def blocked_submit(*_args, **_kwargs):
            submitted.set()
            if not release_submit.wait(2.0):
                raise AssertionError("test did not release the pending submit")
            return {"success": True, "orderID": "paper-concurrency-test"}

        def latch_halt():
            if not submitted.wait(2.0):
                return
            sniper._set_entry_halt("concurrent risk halt")
            halt_latched.set()

        state = {
            "neg_risk": False,
            "market_ts": 1_800_000_000,
            "market_info": {"symbol": "BTC", "slug": "btc-test"},
        }
        with patch.object(sniper, "DRY_RUN", True), \
                patch.object(sniper, "TRADE_STREAM_STATUS", "connected"), \
                patch.object(sniper, "PAPER_TRADE_GAP", False), \
                patch.object(sniper, "_current_exposure_usd", return_value=0.0), \
                patch.object(sniper, "_exposure_limit_usd", return_value=5.0), \
                patch.object(sniper, "place_limit_order", side_effect=blocked_submit) as submit:
            order_thread = sniper.threading.Thread(
                target=sniper._place_fresh_bid,
                args=(state, "token-a", 0.95),
                kwargs={"favored_book": {"bid_levels": []}},
            )
            halt_thread = sniper.threading.Thread(target=latch_halt)
            try:
                order_thread.start()
                self.assertTrue(submitted.wait(2.0))
                halt_thread.start()
                release_submit.set()
                order_thread.join(2.0)
                halt_thread.join(2.0)
                self.assertFalse(order_thread.is_alive())
                self.assertFalse(halt_thread.is_alive())
                self.assertTrue(halt_latched.is_set())
                sniper._place_fresh_bid(state, "token-b", 0.95)
                submit.assert_called_once()
            finally:
                release_submit.set()
                if order_thread.is_alive():
                    order_thread.join(2.0)
                if halt_thread.is_alive():
                    halt_thread.join(2.0)
        self.assertEqual(sniper.SESSION_ATTEMPTS, attempts_before + 1)

    def setUp(self):
        self.clock_snapshot_patch = patch.object(
            sniper.PAPER_CLOCK_SYNC, "snapshot",
            return_value=SimpleNamespace(uncertainty_ms=0),
        )
        self.clock_snapshot_patch.start()
        self.original_dry_run = sniper.DRY_RUN
        self.original_client = sniper._CLIENT_CACHE
        self.original_paper_orders = dict(sniper.PAPER_ORDERS)
        self.original_paper_positions = dict(sniper.PAPER_POSITIONS)
        with sniper.PAPER_RESOLUTION_RESULTS_LOCK:
            self.original_paper_resolutions = list(sniper.PAPER_RESOLUTION_RESULTS)
        self.original_costs = sniper._snapshot_order_costs()
        self.original_entries = sniper.SESSION_ENTRIES
        self.original_late_fills = sniper.SESSION_LATE_FILLS
        self.original_fill_prices = list(sniper.SESSION_FILL_PRICES)
        self.original_halt_reason = sniper.SESSION_ENTRY_HALT_REASON

    def tearDown(self):
        self.clock_snapshot_patch.stop()
        sniper.DRY_RUN = self.original_dry_run
        sniper._CLIENT_CACHE = self.original_client
        sniper.PAPER_ORDERS.clear()
        sniper.PAPER_ORDERS.update(self.original_paper_orders)
        sniper.PAPER_POSITIONS.clear()
        sniper.PAPER_POSITIONS.update(self.original_paper_positions)
        with sniper.PAPER_RESOLUTION_RESULTS_LOCK:
            sniper.PAPER_RESOLUTION_RESULTS.clear()
            sniper.PAPER_RESOLUTION_RESULTS.extend(self.original_paper_resolutions)
        sniper._replace_order_costs(self.original_costs)
        sniper.SESSION_ENTRIES = self.original_entries
        sniper.SESSION_LATE_FILLS = self.original_late_fills
        sniper.SESSION_FILL_PRICES[:] = self.original_fill_prices
        sniper.SESSION_ENTRY_HALT_REASON = self.original_halt_reason

    def test_live_configuration_remains_hard_disabled(self):
        sniper.DRY_RUN = False
        with patch.object(sniper, "CLOB_ORDER_HEARTBEAT_ENABLED", True), \
                patch.object(sniper, "CLOB_HEARTBEAT_DEDICATED_KEY_ACK", True), \
                patch.dict("os.environ", {
                    sniper.PRIVATE_KEY_ENV_NAME: "0x" + "1" * 64,
                    sniper.PUBLIC_KEY_ENV_NAME: "0x" + "2" * 40,
                }, clear=False):
            with self.assertRaisesRegex(SystemExit, "Live mode is disabled"):
                sniper._validate_configuration()

    def test_heartbeat_loss_halts_once_without_repeated_critical_logs(self):
        guard = SimpleNamespace(
            healthy=False,
            failure_reason="main loop missed the heartbeat safety deadline",
            tick=lambda client: False,
        )
        with patch.object(sniper, "DRY_RUN", False), \
                patch.object(sniper, "ORDER_HEARTBEAT_GUARD", guard), \
                patch.object(sniper, "SESSION_ENTRY_HALT_REASON", None), \
                patch.object(sniper, "_build_client", return_value=object()), \
                patch.object(sniper, "log_event") as log_event:
            self.assertFalse(sniper._tick_order_heartbeat())
            self.assertFalse(sniper._tick_order_heartbeat())
            self.assertIn("order heartbeat failed", sniper.SESSION_ENTRY_HALT_REASON)
            log_event.assert_called_once()

    def test_heartbeat_arms_only_when_enabled_and_dedicated_key_is_acknowledged(self):
        guard = SimpleNamespace(failure_reason=None, tick=lambda client: True)
        with patch.object(sniper, "DRY_RUN", False), \
                patch.object(sniper, "CLOB_ORDER_HEARTBEAT_ENABLED", True), \
                patch.object(sniper, "CLOB_HEARTBEAT_DEDICATED_KEY_ACK", True), \
                patch.object(sniper, "ORDER_HEARTBEAT_GUARD", None), \
                patch.object(sniper, "OrderHeartbeatGuard", return_value=guard), \
                patch.object(sniper, "_build_client", return_value=object()):
            self.assertTrue(sniper._arm_order_heartbeat())
            self.assertIs(sniper.ORDER_HEARTBEAT_GUARD, guard)

    def test_low_level_live_order_submit_cannot_bypass_heartbeat_guard(self):
        with patch.object(sniper, "DRY_RUN", False), \
                patch.object(sniper, "SESSION_ENTRY_HALT_REASON", None), \
                patch.object(sniper, "CLOB_ORDER_HEARTBEAT_ENABLED", True), \
                patch.object(sniper, "ORDER_HEARTBEAT_GUARD", None), \
                patch.object(sniper, "_build_client", side_effect=AssertionError("client must not build")), \
                patch.object(sniper, "log_event"):
            response = sniper.place_limit_order(
                "token-a", "BUY", 0.95, 5,
                expiration_ts=int(sniper.time.time()) + 300,
            )
        self.assertEqual(response, {})

    def test_instance_lock_rejects_second_process_owner(self):
        other = importlib.util.module_from_spec(SPEC)
        # Use a private test identity so this lock test can run while the real
        # dry-run bot (or another project clone) owns its own instance lock.
        with patch.dict("os.environ", {
            sniper.PUBLIC_KEY_ENV_NAME: "0x" + "f" * 40,
        }, clear=False):
            try:
                sniper._acquire_instance_lock()
                SPEC.loader.exec_module(other)
                with self.assertRaisesRegex(SystemExit, "Another sniper process"):
                    other._acquire_instance_lock()
            finally:
                sniper._release_instance_lock()
                if hasattr(other, "PAPER_CLOCK_SYNC"):
                    other.PAPER_CLOCK_SYNC.close()

    def test_paper_place_and_cancel_never_build_account_client(self):
        sniper.DRY_RUN = True
        with patch.object(sniper, "_build_client", side_effect=AssertionError("account client called")):
            response = sniper.place_limit_order("token-a", "BUY", 0.93, 5)
            self.assertTrue(response["simulated"])
            self.assertTrue(sniper.cancel_token_orders_acct("token-a", response["orderID"]))
        self.assertEqual(sniper.PAPER_ORDERS[response["orderID"]]["status"], "CANCELED")

    def test_live_exposure_snapshot_refreshes_positions_and_retains_uncertain_orders(self):
        costs = sniper._build_live_exposure_costs(
            {"token-a": {"cost": 3.0}},
            [{"id": "order-open", "price": 0.9, "original_size": 5}],
            {"token-a": 2.5, "token-b": 1.25},
            {
                "position:token-a": 4.0,
                "position:token-stale": 2.0,
                "order-open": 4.5,
                "order-missing": 4.0,
                "timeout:ambiguous": 4.75,
            },
            {"order-open", "order-missing"},
        )
        self.assertEqual(costs["position:token-a"], 3.0)
        self.assertEqual(costs["position:token-b"], 1.25)
        self.assertEqual(costs["order-open"], 4.5)
        self.assertEqual(costs["order-missing"], 4.0)
        self.assertEqual(costs["timeout:ambiguous"], 4.75)
        self.assertNotIn("position:token-stale", costs)

    def test_live_exposure_merge_preserves_concurrent_additions_but_not_removals(self):
        merged = sniper._merge_concurrent_exposure_changes(
            {"position:token-a": 2.0},
            {"order-1": 4.5, "order-2": 4.5},
            {"order-1": 4.75, "timeout:new": 4.75},
        )
        self.assertEqual(merged["order-1"], 4.75)
        self.assertEqual(merged["timeout:new"], 4.75)
        self.assertNotIn("order-2", merged)

    def test_unknown_order_cancel_never_cancels_every_order_for_token(self):
        sniper.DRY_RUN = False
        with patch.object(sniper, "cancel_token_orders_acct", side_effect=AssertionError("token-wide cancel called")):
            outcome, status = sniper._cancel_and_confirm("token-a", "timeout-assumed-live")
        self.assertEqual(outcome, "FAILED")
        self.assertEqual(status["status"], "UNKNOWN")

    def test_noop_cancel_and_not_found_status_keep_reservation(self):
        sniper.DRY_RUN = False
        sniper._set_order_cost("order-1", 4.75)
        with patch.object(sniper, "cancel_token_orders_acct", return_value=True), patch.object(
            sniper,
            "get_order_status_for_id",
            return_value={"status": "NOT_FOUND", "has_match": False, "is_filled": False},
        ):
            outcome, _ = sniper._cancel_and_confirm("token-a", "order-1", wait_sec=0)
        self.assertEqual(outcome, "FAILED")
        self.assertEqual(sniper._snapshot_order_costs()["order-1"], 4.75)

    def test_startup_reserves_positions_from_prior_markets(self):
        sniper.DRY_RUN = False
        positions = {"old-token": {"shares": 5.0, "cost": 4.4}}
        with patch.object(sniper, "_account_positions_by_token", return_value=positions):
            sniper._reconcile_startup_positions({})
        self.assertEqual(sniper._snapshot_order_costs()["position:old-token"], 4.4)

    def test_fill_transfers_order_reserve_to_token_position_key(self):
        sniper._set_order_cost("order-2", 4.75)
        state = {
            "exposure_key": "order-2", "last_order_id": "order-2",
            "last_order_price": 0.95, "favored_token_id": "token-b",
            "market_ts": sniper.get_current_market_timestamp(), "entered": False,
            "filled_shares": 0.0,
        }
        sniper._record_fill("BTC", state, {
            "size_matched": 5.0, "price": 0.95, "has_match": True,
        })
        costs = sniper._snapshot_order_costs()
        self.assertNotIn("order-2", costs)
        self.assertEqual(costs["position:token-b"], 4.755)
        self.assertEqual(sniper.PAPER_POSITIONS["token-b"]["shares"], 5.0)
        self.assertEqual(sniper.PAPER_POSITIONS["token-b"]["cost"], 4.755)

    def test_unlabeled_outcomes_do_not_guess_up_down_order(self):
        response = type("Response", (), {
            "status_code": 200,
            "json": lambda self: {"clobTokenIds": ["token-a", "token-b"], "outcomes": []},
        })()
        with patch.object(nice_funcs.requests, "get", return_value=response):
            self.assertEqual(nice_funcs.get_token_id("market-1"), [])

    def test_cached_quotes_never_create_settlement_pnl(self):
        sniper.DRY_RUN = True
        old = (sniper.SESSION_PAPER_WINS, sniper.SESSION_PAPER_LOSSES, sniper.SESSION_PAPER_PNL)
        states = {"BTC": {
            "entered": True, "paper_filled": True, "paper_resolved": False,
            "filled_shares": 5.0, "filled_cost": 4.65, "favored_side": "UP",
            "paper_fill_price": 0.93,
        }}
        books = {"BTC": ({"best_bid": 0.99}, {"best_bid": 0.01})}
        sniper._resolve_paper_window(states, books)
        self.assertEqual(
            (sniper.SESSION_PAPER_WINS, sniper.SESSION_PAPER_LOSSES, sniper.SESSION_PAPER_PNL),
            old,
        )
        self.assertTrue(states["BTC"]["paper_resolved"])

    def _paper_order_fixture(self):
        sniper.DRY_RUN = True
        sniper.PAPER_TRADE_GAP = False
        sniper.PAPER_TRADE_EVENTS.clear()
        sniper.PAPER_ORDERS.clear()
        result = sniper.place_limit_order("token-x", "BUY", 0.95, 5)
        oid = result["orderID"]
        sniper.PAPER_ORDERS[oid]["queue_ahead"] = 3.0
        state = {"last_order_id": oid, "favored_side": "UP"}
        states = {"BTC": state}
        return oid, states

    def test_paper_fill_requires_new_sell_print_and_queue_clearance(self):
        oid, states = self._paper_order_fixture()
        order = sniper.PAPER_ORDERS[oid]
        created_ms = int(order["created_at"] * 1000)
        sniper.PAPER_TRADE_EVENTS.extend([
            {"asset_id": "token-x", "side": "SELL", "price": .95, "size": 10, "event_ms": created_ms - 1},
            {"asset_id": "token-x", "side": "BUY", "price": .95, "size": 10, "event_ms": created_ms + 251},
            {"asset_id": "token-x", "side": "SELL", "price": .95, "size": 2, "event_ms": created_ms + 252},
            {"asset_id": "token-x", "side": "SELL", "price": .95, "size": 3, "event_ms": created_ms + 253},
        ])
        with patch.object(sniper, "DRY_RUN_ALWAYS_FILL", False):
            sniper._simulate_paper_fills(states, {})
        self.assertEqual(order["size_matched"], 2.0)
        self.assertEqual(order["status"], "LIVE")

    def test_paper_fills_use_exchange_time_and_ignore_missing_timestamp(self):
        oid, states = self._paper_order_fixture()
        order = sniper.PAPER_ORDERS[oid]
        created_ms = int(order["created_at"] * 1000)
        sniper.PAPER_TRADE_EVENTS.extend([
            {"asset_id": "token-x", "side": "SELL", "price": .95, "size": 10,
             "received_ms": created_ms + 10_000, "event_ms": created_ms - 1},
            {"asset_id": "token-x", "side": "SELL", "price": .95, "size": 10,
             "received_ms": created_ms + 10_000},
        ])
        with patch.object(sniper, "DRY_RUN_ALWAYS_FILL", False):
            sniper._simulate_paper_fills(states, {})
        self.assertEqual(order["size_matched"], 0.0)

    def test_clock_uncertainty_must_clear_order_live_time(self):
        oid, states = self._paper_order_fixture()
        order = sniper.PAPER_ORDERS[oid]
        created_ms = int(order["created_at"] * 1000)
        sniper.PAPER_TRADE_EVENTS.extend([
            {"asset_id": "token-x", "side": "SELL", "price": .95, "size": 10,
             "event_ms": created_ms + 500, "clock_uncertainty_ms": 1000},
            {"asset_id": "token-x", "side": "SELL", "price": .95, "size": 10,
             "event_ms": created_ms + 2000, "clock_uncertainty_ms": 1000},
        ])
        sniper._simulate_paper_fills(states, {})
        self.assertEqual(order["size_matched"], 5.0)

    def test_trade_event_timestamp_parser_accepts_exchange_formats(self):
        self.assertEqual(sniper._trade_event_timestamp_ms("1700000000"), 1_700_000_000_000)
        self.assertEqual(sniper._trade_event_timestamp_ms("1700000000123"), 1_700_000_000_123)
        self.assertEqual(
            sniper._trade_event_timestamp_ms("2023-11-14T22:13:20Z"),
            1_700_000_000_000,
        )
        self.assertIsNone(sniper._trade_event_timestamp_ms("not-a-time"))

    def test_paper_stream_gap_marks_orders_unknown_and_blocks_fill_scoring(self):
        oid, states = self._paper_order_fixture()
        sniper.PAPER_TRADE_GAP = True
        sniper._simulate_paper_fills(states, {})
        self.assertEqual(sniper.PAPER_ORDERS[oid]["status"], "UNKNOWN")

    def test_cancel_after_partial_paper_fill_cancels_remainder_and_reserves_only_fill(self):
        oid, _states = self._paper_order_fixture()
        order = sniper.PAPER_ORDERS[oid]
        order["size_matched"] = 2.0
        # A partial match remains LIVE until the unfilled remainder is canceled.
        outcome, status = sniper._cancel_and_confirm(
            "token-x", oid, wait_sec=0, exposure_key=oid,
        )
        self.assertEqual(outcome, "FILLED")
        self.assertEqual(status["size_matched"], 2.0)
        self.assertEqual(order["status"], "CANCELED")
        self.assertEqual(sniper._snapshot_order_costs()[oid], 1.9)

    def test_gamma_resolution_requires_closed_one_hot_binary_market(self):
        market = {
            "conditionId": "condition-1",
            "slug": "btc-updown-5m-1",
            "closed": False,
            "clobTokenIds": '["token-up", "token-down"]',
            "outcomes": '["Up", "Down"]',
            "outcomePrices": '["1", "0"]',
        }
        self.assertIsNone(sniper._parse_gamma_resolution(market, "condition-1"))
        market["closed"] = True
        self.assertIsNone(sniper._parse_gamma_resolution(market, "wrong-condition"))
        self.assertEqual(
            sniper._parse_gamma_resolution(market, "condition-1")["winning_token_id"],
            "token-up",
        )
        market["outcomePrices"] = '["0.75", "0.25"]'
        self.assertIsNone(sniper._parse_gamma_resolution(market, "condition-1"))

    def test_official_resolution_books_paper_pnl_and_releases_position_reserve(self):
        sniper.DRY_RUN = True
        old_stats = (
            sniper.SESSION_PAPER_WINS, sniper.SESSION_PAPER_LOSSES,
            sniper.SESSION_PAPER_PNL, sniper.SESSION_PAPER_MAX_LOSS,
            sniper.SESSION_PAPER_MAX_PROFIT, sniper.SESSION_PAPER_PEAK_PNL,
            sniper.SESSION_MAX_DD, sniper.SESSION_CURRENT_STREAK,
        )
        try:
            sniper.SESSION_PAPER_WINS = sniper.SESSION_PAPER_LOSSES = 0
            sniper.SESSION_PAPER_PNL = 0.0
            sniper.SESSION_PAPER_MAX_LOSS = sniper.SESSION_PAPER_MAX_PROFIT = 0.0
            sniper.SESSION_PAPER_PEAK_PNL = sniper.SESSION_MAX_DD = 0.0
            sniper.SESSION_CURRENT_STREAK = 0
            token = "token-up"
            sniper.PAPER_POSITIONS[token] = {
                "token_id": token, "condition_id": "condition-1",
                "market_slug": "btc-updown-5m-1", "symbol": "BTC",
                "side": "UP", "shares": 5.0, "price": .95,
                "gross_cost": 4.75, "cost": 4.755,
            }
            sniper._set_order_cost(f"position:{token}", 4.755)
            resolution = {
                "condition_id": "condition-1",
                "market_slug": "btc-updown-5m-1",
                "winning_token_id": token,
                "payout_by_token": {token: 1.0, "token-down": 0.0},
                "resolved_at": "2026-01-01T00:00:00Z",
            }
            with sniper.PAPER_RESOLUTION_RESULTS_LOCK:
                sniper.PAPER_RESOLUTION_RESULTS.append(resolution)
            sniper._apply_paper_resolutions()
            self.assertAlmostEqual(sniper.SESSION_PAPER_PNL, .245)
            self.assertEqual(sniper.SESSION_PAPER_WINS, 1)
            self.assertNotIn(token, sniper.PAPER_POSITIONS)
            self.assertNotIn(f"position:{token}", sniper._snapshot_order_costs())
            with sniper.PAPER_RESOLUTION_RESULTS_LOCK:
                sniper.PAPER_RESOLUTION_RESULTS.append(resolution)
            sniper._apply_paper_resolutions()
            self.assertAlmostEqual(sniper.SESSION_PAPER_PNL, .245)
            losing_token = "token-down"
            sniper.PAPER_POSITIONS[losing_token] = {
                "token_id": losing_token, "condition_id": "condition-1",
                "market_slug": "btc-updown-5m-1", "symbol": "BTC",
                "side": "DOWN", "shares": 5.0, "price": .95,
                "gross_cost": 4.75, "cost": 4.755,
            }
            sniper._set_order_cost(f"position:{losing_token}", 4.755)
            with sniper.PAPER_RESOLUTION_RESULTS_LOCK:
                sniper.PAPER_RESOLUTION_RESULTS.append(resolution)
            sniper._apply_paper_resolutions()
            self.assertAlmostEqual(sniper.SESSION_PAPER_PNL, -4.51)
            self.assertEqual(sniper.SESSION_PAPER_LOSSES, 1)
            self.assertAlmostEqual(sniper.SESSION_MAX_DD, 4.755)
            self.assertNotIn(f"position:{losing_token}", sniper._snapshot_order_costs())
        finally:
            (
                sniper.SESSION_PAPER_WINS, sniper.SESSION_PAPER_LOSSES,
                sniper.SESSION_PAPER_PNL, sniper.SESSION_PAPER_MAX_LOSS,
                sniper.SESSION_PAPER_MAX_PROFIT, sniper.SESSION_PAPER_PEAK_PNL,
                sniper.SESSION_MAX_DD, sniper.SESSION_CURRENT_STREAK,
            ) = old_stats

    def test_captured_clob_market_resolved_event_settles_matching_condition(self):
        sniper.DRY_RUN = True
        token = "token-up"
        sniper.PAPER_POSITIONS[token] = {
            "token_id": token, "condition_id": "condition-ws",
            "market_slug": "btc-updown-5m-2",
            "market_tokens": ["token-up", "token-down"],
            "symbol": "BTC", "side": "UP", "shares": 5.0,
            "price": .95, "gross_cost": 4.75, "cost": 4.755,
        }
        payload = {
            "event_type": "market_resolved",
            "market": "condition-ws",
            "assets_ids": ["token-up", "token-down"],
            "winning_asset_id": "token-up",
            "winning_outcome": "Up",
            "timestamp": "2026-01-01T00:00:00Z",
        }
        self.assertTrue(sniper._queue_paper_ws_resolution(payload))
        with sniper.PAPER_RESOLUTION_RESULTS_LOCK:
            self.assertEqual(len(sniper.PAPER_RESOLUTION_RESULTS), 1)
        self.assertEqual(
            sniper.PAPER_RESOLUTION_RESULTS[0]["payout_by_token"],
            {"token-up": 1.0, "token-down": 0.0},
        )


if __name__ == "__main__":
    unittest.main()
