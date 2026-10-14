from __future__ import annotations

import tempfile
import unittest
from dataclasses import replace
from decimal import Decimal
from pathlib import Path

from live.action_executor import ActionExecutor, ExecutionConfig, ExecutionRejected
from live.state_store import StateStore
from live.trading_message_parser import parse_message
from tests.test_live_action_executor import FakeGate


class ExitCleanupTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "state.json"
        self.state = StateStore(self.path)
        self.gate = FakeGate()
        self.config = ExecutionConfig(True, Decimal("4"), 20, 4, "cross", 30, 604800)
        self.executor = ActionExecutor(self.gate, self.state, self.config)
        self.btc = parse_message(
            "비트코인 롱 10배\n1차매수 80000~81000 비중10%\n2차매수 78000~79000 비중20%",
            message_id=1000,
        )[0]
        # Existing ETH plans still need exit cleanup; the raw-message filter
        # prevents new ETH messages, not management of already stored plans.
        self.eth = replace(self.btc, symbols=("ETHUSDT",), signal_id=1001, source_message_id=1001,
                           entries=(replace(self.btc.entries[0], low=Decimal("1900"),
                                            high=Decimal("2000"), weight_pct=Decimal("30")),))

    async def asyncTearDown(self):
        self.temp.cleanup()

    async def start(self, both=False):
        await self.executor.execute_many((self.btc,))
        if both:
            await self.executor.execute_many((self.eth,))
        self.gate.calls.clear()

    def calls(self, name):
        return [data for operation, data in self.gate.calls if operation == name]

    async def test_take_profit_without_position_cancels_limits_and_closes_plan(self):
        await self.start()
        actions = parse_message("비트 시장가 익절 ㄱㄱ", message_id=2000)
        results = await self.executor.execute_many(actions)
        self.assertEqual(8, len(self.calls("cancel_futures_order")))
        self.assertEqual([], self.calls("create_futures_order"))
        self.assertEqual({}, self.gate.open_futures_orders["BTCUSDT"])
        signal = self.state.get_signal(1000)
        self.assertEqual("CLOSED", signal["status"])
        self.assertTrue(signal["entry_edit_disabled"])
        self.assertIn("cancelled 8 orders", results[0].detail)
        self.gate.calls.clear()
        repeated = await self.executor.execute_many(actions)
        self.assertEqual("duplicate", repeated[0].status)
        self.assertEqual([], self.gate.calls)

    async def test_stop_loss_without_position_also_cancels_limits(self):
        await self.start()
        await self.executor.execute_many(parse_message("비트 시장가 손절 ㄱㄱㄱㄱ", message_id=2000))
        self.assertEqual(8, len(self.calls("cancel_futures_order")))
        self.assertEqual([], self.calls("create_futures_order"))
        self.assertEqual("CLOSED", self.state.get_signal(1000)["status"])

    async def test_partial_take_profit_without_position_ends_unfilled_plan(self):
        await self.start()
        results = await self.executor.execute_many(parse_message("비트 반익반본 ㄱㄱ", message_id=2000))
        self.assertEqual(8, len(self.calls("cancel_futures_order")))
        self.assertEqual([], self.calls("create_futures_order"))
        self.assertEqual([], self.calls("create_price_order"))
        self.assertEqual("ignored", results[1].status)
        self.assertEqual("CLOSED", self.state.get_signal(1000)["status"])

    async def test_reply_cleanup_only_touches_referenced_symbol(self):
        await self.start(both=True)
        eth_ids = set(self.gate.open_futures_orders["ETHUSDT"])
        await self.executor.execute_many(parse_message(
            "시장가 익절 ㄱㄱ", message_id=2000, reply_to_message_id=1000,
        ))
        self.assertEqual({}, self.gate.open_futures_orders["BTCUSDT"])
        self.assertEqual(eth_ids, set(self.gate.open_futures_orders["ETHUSDT"]))
        self.assertEqual("ACTIVE", self.state.get_signal(1001)["status"])
        self.assertEqual([], self.calls("create_futures_order"))

    async def test_exit_with_no_asset_or_reply_cleans_both_pending_plans(self):
        await self.start(both=True)
        await self.executor.execute_many(parse_message("시장가 익절 ㄱㄱ", message_id=2000))
        self.assertEqual(12, len(self.calls("cancel_futures_order")))
        self.assertEqual([], self.calls("create_futures_order"))
        self.assertEqual([], self.state.active_signals())

    async def test_cleanup_cancels_stored_triggers_and_preserves_manual_orders(self):
        await self.start()
        for kind in ("STOP", "TP"):
            response = await self.gate.create_price_order(symbol="BTCUSDT")
            self.state.add_order("test-"+kind, 1000, "BTCUSDT", kind, response["id"])
        self.gate.open_futures_orders["BTCUSDT"]["manual"] = {"id": "manual"}
        self.gate.calls.clear()
        await self.executor.execute_many(parse_message("비트 시장가 익절 ㄱㄱ", message_id=2000))
        self.assertEqual(8, len(self.calls("cancel_futures_order")))
        self.assertEqual(2, len(self.calls("cancel_price_order")))
        self.assertEqual({"manual"}, set(self.gate.open_futures_orders["BTCUSDT"]))
        self.assertEqual([], self.state.open_orders(symbols=("BTCUSDT",)))

    async def test_cancellation_race_is_closed_using_position_after_cancel(self):
        await self.start()
        cancel = self.gate.cancel_futures_order
        once = True

        async def fill_before_cancel(order_id):
            nonlocal once
            if once:
                once = False
                self.gate.fill_order(order_id, 3)
            return await cancel(order_id)

        self.gate.cancel_futures_order = fill_before_cancel
        await self.executor.execute_many(parse_message("비트 시장가 익절 ㄱㄱ", message_id=2000))
        orders = self.calls("create_futures_order")
        self.assertEqual(1, len(orders))
        self.assertEqual(Decimal("0"), orders[0]["price"])
        self.assertTrue(orders[0]["close"])
        self.assertTrue(orders[0]["reduce_only"])
        self.assertEqual("0", self.gate.positions["BTCUSDT"]["size"])
        self.assertEqual("create_futures_order", self.gate.calls[-1][0])

    async def test_partial_exit_preserves_initial_remaining_size_after_cancel_race(self):
        await self.start()
        self.gate.positions["BTCUSDT"]["size"] = "10"
        cancel = self.gate.cancel_futures_order
        once = True

        async def fill_before_cancel(order_id):
            nonlocal once
            if once:
                once = False
                self.gate.fill_order(order_id, 3)
            return await cancel(order_id)

        self.gate.cancel_futures_order = fill_before_cancel
        action = replace(parse_message("비트 시장가 익절 ㄱㄱ", message_id=2000)[0], fraction=Decimal("0.5"))
        await self.executor.execute_many((action,))
        self.assertEqual([-5, -3], [order["size"] for order in self.calls("create_futures_order")])
        self.assertEqual("5", self.gate.positions["BTCUSDT"]["size"])
        self.assertEqual("PARTIAL", self.state.get_signal(1000)["status"])

    async def test_closed_message_edit_cannot_reopen_after_restart(self):
        await self.start()
        await self.executor.execute_many(parse_message("비트 시장가 익절 ㄱㄱ", message_id=2000))
        self.gate.calls.clear()
        edited = replace(self.btc, entries=(replace(self.btc.entries[0], low=Decimal("79000")), self.btc.entries[1]))
        restarted = ActionExecutor(self.gate, StateStore(self.path), self.config)
        with self.assertRaisesRegex(ExecutionRejected, "already terminated"):
            await restarted.execute_many((edited,))
        self.assertEqual([], self.calls("create_futures_order"))

    async def test_stale_reply_does_not_cancel_or_close_a_newer_signal(self):
        await self.start()
        await self.executor.execute_many(parse_message("비트 시장가 익절 ㄱㄱ", message_id=2000))
        newer = replace(self.btc, source_message_id=1002, signal_id=1002)
        await self.executor.execute_many((newer,))
        self.gate.fill_order(next(iter(self.gate.open_futures_orders["BTCUSDT"])), 3)
        remaining_ids = set(self.gate.open_futures_orders["BTCUSDT"])
        self.gate.calls.clear()
        await self.executor.execute_many(parse_message(
            "시장가 익절 ㄱㄱ", message_id=2001, reply_to_message_id=1000,
        ))
        self.assertEqual(remaining_ids, set(self.gate.open_futures_orders["BTCUSDT"]))
        self.assertEqual("3", self.gate.positions["BTCUSDT"]["size"])
        self.assertEqual("ACTIVE", self.state.get_signal(1002)["status"])
        self.assertEqual([], self.calls("create_futures_order"))
        self.assertEqual([], self.calls("cancel_futures_order"))

    async def test_all_active_preserves_exit_of_live_position_without_stored_signal(self):
        self.gate.positions["BTCUSDT"]["size"] = "10"
        await self.executor.execute_many(parse_message("시장가 익절 ㄱㄱ", message_id=2000))
        self.assertEqual("0", self.gate.positions["BTCUSDT"]["size"])
        self.assertEqual(1, len(self.calls("create_futures_order")))

    async def test_hydrated_unexecuted_signal_can_still_start_its_first_entry(self):
        self.state.upsert_signal(self.btc, "hydrated-entry")
        await self.executor.execute_many((self.btc,))
        self.assertEqual(8, len(self.calls("create_futures_order")))
        self.assertEqual("ACTIVE", self.state.get_signal(1000)["status"])

    async def test_exit_disables_owner_of_leftover_orders_even_if_signal_already_closed(self):
        await self.start()
        self.state.patch_signal(1000, status="CLOSED", account_total_at_entry=None)
        await self.executor.execute_many(parse_message("비트 시장가 익절 ㄱㄱ", message_id=2000))
        self.assertTrue(self.state.get_signal(1000)["entry_edit_disabled"])
        self.assertEqual([], self.state.open_orders(signal_id=1000))

    async def test_reply_closes_fill_race_from_leftover_orders_of_closed_signal(self):
        await self.start()
        self.state.patch_signal(1000, status="CLOSED", account_total_at_entry=None)
        cancel = self.gate.cancel_futures_order
        once = True

        async def fill_before_cancel(order_id):
            nonlocal once
            if once:
                once = False
                self.gate.fill_order(order_id, 3)
            return await cancel(order_id)

        self.gate.cancel_futures_order = fill_before_cancel
        await self.executor.execute_many(parse_message(
            "시장가 익절 ㄱㄱ", message_id=2000, reply_to_message_id=1000,
        ))
        self.assertEqual("0", self.gate.positions["BTCUSDT"]["size"])
        self.assertEqual(1, len(self.calls("create_futures_order")))

    async def test_dry_run_exit_cannot_reopen_as_live_on_a_later_message_edit(self):
        dry = ActionExecutor(self.gate, self.state, replace(self.config, live_trading=False))
        await dry.execute_many((self.btc,))
        await dry.execute_many(parse_message("비트 시장가 익절 ㄱㄱ", message_id=2000))
        self.assertTrue(self.state.get_signal(1000)["entry_edit_disabled"])
        edited = replace(self.btc, entries=(replace(self.btc.entries[0], low=Decimal("79000")), self.btc.entries[1]))
        with self.assertRaises(ExecutionRejected):
            await self.executor.execute_many((edited,))
        self.assertEqual([], self.gate.calls)


if __name__ == "__main__":
    unittest.main()
