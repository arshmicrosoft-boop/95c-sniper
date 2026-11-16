import inspect
import unittest

from polymarket import SecureClient
from polymarket.models.clob.account import ClobTrade, OpenOrder
from polymarket.models.clob.cancel import CancelOrdersResponse
from polymarket.models.clob.order_response import AcceptedOrder, RejectedOrder
from polymarket.models.data.portfolio import Position
from polymarket.models.data.resolutions import Resolution
from polymarket._internal.actions.orders import limit as limit_order_actions

import importlib.util
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("sniper_sdk_safety", ROOT / "5min_95_bid_sniper.py")
sniper = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(sniper)


class PolymarketSdkContractTests(unittest.TestCase):
    def test_gtd_minimum_ttl_matches_pinned_sdk_contract(self):
        self.assertEqual(
            sniper.CLOB_MIN_GTD_TTL_SEC,
            limit_order_actions._MIN_EXPIRATION_BUFFER_S,
        )

    def test_order_method_signatures_match_bot_calls(self):
        expected = {
            "place_limit_order": {"asset_id", "price", "size", "side", "post_only", "expiration"},
            "get_order": {"order_id"},
            "cancel_order": {"order_id"},
            "list_open_orders": set(),
            "list_positions": {"user", "page_size"},
            "list_account_trades": {"market"},
            "get_resolutions": {"condition_ids"},
        }
        for method, required in expected.items():
            with self.subTest(method=method):
                signature = inspect.signature(getattr(SecureClient, method))
                self.assertTrue(required.issubset(signature.parameters))

    def test_sdk_models_expose_fields_used_for_reconciliation(self):
        expected = {
            AcceptedOrder: {"ok", "order_id", "status"},
            RejectedOrder: {"ok", "code", "message"},
            CancelOrdersResponse: {"canceled", "not_canceled"},
            OpenOrder: {"id", "status", "size_matched", "original_size", "price"},
            ClobTrade: {
                "id", "condition_id", "asset_id", "side", "status", "fee_rate_bps",
                "maker_orders", "taker_order_id", "matched_at", "updated_at",
            },
            Position: {"asset_id", "current_size", "total_cost_usdc"},
            Resolution: {"condition_id", "status", "payouts", "resolved_at"},
        }
        for model, required in expected.items():
            with self.subTest(model=model.__name__):
                self.assertTrue(required.issubset(model.model_fields))


if __name__ == "__main__":
    unittest.main()
