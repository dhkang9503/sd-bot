from __future__ import annotations

import asyncio
import tempfile
import unittest
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from live.action_executor import ActionExecutor, ExecutionConfig, ExecutionRejected
from live.gateio_client import GateIOError
from live.state_store import StateStore
from live.trading_message_parser import Side, parse_message
from tests.test_live_action_executor import FakeGate


class MarketExitPriorityTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        for name in ("live.market_exit.LOGGER", "live.action_executor.LOGGER"):
            logger = patch(name)
            logger.start()
            self.addCleanup(logger.stop)
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "state.json"
        self.state = StateStore(self.path)
        self.gate = FakeGate()
        self.config = ExecutionConfig(True, Decimal("4"), 20, 4, "cross", 30, 604800)
        self.executor = ActionExecutor(self.gate, self.state, self.config)
        self.entry = parse_message(
            "비트코인 롱 10배\n1차매수 80000~81000 비중10%\n2차매수 78000~79000 비중20%",
            message_id=1000,
        )[0]
        self.exit = parse_message("비트 시장가 익절 ㄱㄱ", message_id=2000)[0]
        self.partial = replace(self.exit, fraction=Decimal("0.5"))

    async def asyncTearDown(self):
        self.temp.cleanup()

    async def start(self, size="10"):
        await self.executor.execute_many((self.entry,))
        self.gate.positions["BTCUSDT"]["size"] = size
        self.gate.calls.clear()

    def market_orders(self):
        return [kwargs for name, kwargs in self.gate.calls
                if name == "create_futures_order" and kwargs["price"] == 0]

    def cancelled(self):
        return [kwargs for name, kwargs in self.gate.calls if name == "cancel_futures_order"]

    def race(self, quantity=3):
        cancel = self.gate.cancel_futures_order
        once = True

        async def racing_cancel(order_id):
            nonlocal once
            if once:
                once = False
                self.gate.fill_order(order_id, quantity)
            return await cancel(order_id)
        self.gate.cancel_futures_order = racing_cancel

    async def test_hundred_orders_and_exchange_list_failures_do_not_delay_first_close(self):
        self.gate.account = {"total": "10000", "available": "10000"}
        self.executor.config = replace(self.config, grid_points=100)
        self.entry = replace(self.entry, entries=(self.entry.entries[0],))
        await self.start()

        async def forbidden_list(symbol):
            raise AssertionError("bulk order lookup before an urgent exit")
        self.gate.get_open_futures_orders = forbidden_list
        self.gate.get_open_price_orders = forbidden_list
        await self.executor.execute_many((self.exit,))
        self.assertEqual("create_futures_order", self.gate.calls[0][0])
        self.assertEqual(100, len(self.cancelled()))
        self.assertEqual("0", self.gate.positions["BTCUSDT"]["size"])

    async def test_both_positions_close_before_any_symbol_grid_is_cancelled(self):
        await self.executor.execute_many((self.entry,))
        eth = replace(self.entry, symbols=("ETHUSDT",), signal_id=1001, source_message_id=1001,
                      entries=(replace(self.entry.entries[0], low=Decimal("1900"),
                                       high=Decimal("2000"), weight_pct=Decimal("30")),))
        await self.executor.execute_many((eth,))
        self.gate.positions["BTCUSDT"]["size"] = "10"
        self.gate.positions["ETHUSDT"]["size"] = "20"
        self.gate.calls.clear()
        await self.executor.execute_many(parse_message("시장가 익절 ㄱㄱ", message_id=2000))
        self.assertEqual(["create_futures_order", "create_futures_order"], [x[0] for x in self.gate.calls[:2]])
        self.assertEqual({"BTCUSDT", "ETHUSDT"}, {x[1]["symbol"] for x in self.gate.calls[:2]})

    async def test_full_exit_closes_existing_and_cancellation_race_fills(self):
        await self.start()
        self.race()
        await self.executor.execute_many((self.exit,))
        self.assertEqual(2, len(self.market_orders()))
        self.assertTrue(all(x["close"] and x["reduce_only"] for x in self.market_orders()))
        self.assertEqual("create_futures_order", self.gate.calls[0][0])
        self.assertEqual("0", self.gate.positions["BTCUSDT"]["size"])

    async def test_partial_exit_without_race_does_not_halve_twice(self):
        await self.start()
        await self.executor.execute_many((self.partial,))
        self.assertEqual([-5], [x["size"] for x in self.market_orders()])
        self.assertEqual("5", self.gate.positions["BTCUSDT"]["size"])

    async def test_short_partial_preserves_original_remaining_quantity(self):
        self.entry = replace(self.entry, side=Side.SHORT)
        await self.start("-10")
        self.race()
        await self.executor.execute_many((self.partial,))
        self.assertEqual([5, 3], [x["size"] for x in self.market_orders()])
        self.assertEqual("-5", self.gate.positions["BTCUSDT"]["size"])

    async def test_positionless_partial_closes_all_fills_racing_with_cancellation(self):
        await self.start("0")
        self.race()
        await self.executor.execute_many((self.partial,))
        self.assertEqual(1, len(self.market_orders()))
        self.assertTrue(self.market_orders()[0]["close"])
        self.assertEqual("0", self.gate.positions["BTCUSDT"]["size"])

    async def test_initial_rejection_still_cancels_orders_and_retries_after_cleanup(self):
        await self.start()
        create = self.gate.create_futures_order
        once = True

        async def reject_first(**kwargs):
            nonlocal once
            if once:
                once = False
                self.gate.calls.append(("create_futures_order", dict(kwargs)))
                raise GateIOError(400, "TEST_REJECTION", "not accepted")
            return await create(**kwargs)
        self.gate.create_futures_order = reject_first
        await self.executor.execute_many((self.partial,))
        self.assertEqual([-5, -5], [x["size"] for x in self.market_orders()])
        self.assertEqual(8, len(self.cancelled()))
        self.assertEqual("create_futures_order", self.gate.calls[0][0])
        self.assertEqual("5", self.gate.positions["BTCUSDT"]["size"])
        self.assertEqual({}, self.state.market_exits())

    async def test_lost_accepted_partial_response_is_looked_up_without_second_reduction(self):
        await self.start()
        create = self.gate.create_futures_order
        once = True

        async def lose_response(**kwargs):
            nonlocal once
            result = await create(**kwargs)
            if once:
                once = False
                raise TimeoutError("accepted but response lost")
            return result
        self.gate.create_futures_order = lose_response
        await self.executor.execute_many((self.partial,))
        self.assertEqual([-5], [x["size"] for x in self.market_orders()])
        self.assertEqual("5", self.gate.positions["BTCUSDT"]["size"])

    async def test_missing_uncertain_post_is_not_blindly_repeated_and_can_resume(self):
        await self.start()
        create = self.gate.create_futures_order
        attempted = []

        async def uncertain(**kwargs):
            attempted.append(kwargs)
            raise TimeoutError("unknown acceptance")
        self.gate.create_futures_order = uncertain
        with self.assertRaisesRegex(ExecutionRejected, "pending"):
            await self.executor.execute_many((self.partial,))
        self.assertEqual(1, len(attempted))
        self.assertEqual(8, len(self.cancelled()))
        self.assertTrue(self.state.market_exits())
        with self.assertRaisesRegex(ExecutionRejected, "market exit is pending"):
            await self.executor.execute_many((replace(self.entry, signal_id=1002, source_message_id=1002),))
        self.gate.create_futures_order = create
        await create(**attempted[0])  # Exchange finally exposes the original accepted order.
        self.gate.calls.clear()
        restarted = ActionExecutor(self.gate, StateStore(self.path), self.config)
        await restarted.resume_market_exits()
        self.assertEqual([], self.market_orders())
        self.assertEqual("5", self.gate.positions["BTCUSDT"]["size"])
        self.assertEqual({}, restarted.state.market_exits())

    async def test_partial_ioc_fill_only_reduces_remaining_excess(self):
        await self.start()
        create = self.gate.create_futures_order
        once = True

        async def partial_fill(**kwargs):
            nonlocal once
            result = await create(**kwargs)
            if once:
                once = False
                self.gate.positions["BTCUSDT"]["size"] = "8"
                result.update(size="-5", left="-3")
                self.gate.futures_order_history[result["id"]].update(result)
            return result
        self.gate.create_futures_order = partial_fill
        await self.executor.execute_many((self.partial,))
        self.assertEqual([-5, -3], [x["size"] for x in self.market_orders()])
        self.assertEqual("5", self.gate.positions["BTCUSDT"]["size"])

    async def test_unfilled_iocs_are_bounded_and_resume_uses_fixed_partial_target(self):
        await self.start()
        create = self.gate.create_futures_order

        async def unfilled(**kwargs):
            result = await create(**kwargs)
            self.gate.positions["BTCUSDT"]["size"] = "10"
            result.update(size="-5", left="-5", finish_as="ioc")
            self.gate.futures_order_history[result["id"]].update(result)
            return result
        self.gate.create_futures_order = unfilled
        with self.assertRaisesRegex(ExecutionRejected, "pending"):
            await self.executor.execute_many((self.partial,))
        self.assertEqual(4, len(self.market_orders()))
        self.gate.create_futures_order = create
        self.gate.calls.clear()
        await self.executor.resume_market_exits()
        self.assertEqual([-5], [x["size"] for x in self.market_orders()])
        self.assertEqual("5", self.gate.positions["BTCUSDT"]["size"])

    async def test_one_cancel_failure_does_not_skip_other_cancels_or_residual_close(self):
        await self.start()
        cancel = self.gate.cancel_futures_order
        failed_id = next(iter(self.gate.open_futures_orders["BTCUSDT"]))
        race_done = False

        async def fail_one(order_id):
            nonlocal race_done
            if order_id == failed_id:
                self.gate.calls.append(("cancel_futures_order", {"order_id": order_id}))
                raise GateIOError(500, "TEST_CANCEL_FAILURE", "retry later")
            if not race_done:
                race_done = True
                self.gate.fill_order(order_id, 3)
            return await cancel(order_id)
        self.gate.cancel_futures_order = fail_one
        with self.assertRaisesRegex(ExecutionRejected, "cleanup is incomplete"):
            await self.executor.execute_many((self.exit,))
        self.assertEqual(8, len(self.cancelled()))
        self.assertEqual(2, len(self.market_orders()))
        self.assertEqual("0", self.gate.positions["BTCUSDT"]["size"])
        self.assertEqual({failed_id}, set(self.gate.open_futures_orders["BTCUSDT"]))
        self.gate.cancel_futures_order = cancel
        await self.executor.resume_market_exits()
        self.assertEqual({}, self.state.market_exits())
        self.assertEqual({}, self.gate.open_futures_orders["BTCUSDT"])

    async def test_restart_after_first_partial_restores_cleanup_and_breakeven_followup(self):
        await self.start()
        cancel = self.gate.cancel_futures_order

        async def interrupted(order_id):
            raise asyncio.CancelledError()
        self.gate.cancel_futures_order = interrupted
        actions = parse_message("비트 반익반본 ㄱㄱ", message_id=2000)
        with self.assertRaises(asyncio.CancelledError):
            await self.executor.execute_many(actions)
        self.assertEqual("5", self.gate.positions["BTCUSDT"]["size"])
        self.gate.cancel_futures_order = cancel
        self.gate.positions["BTCUSDT"]["entry_price"] = "80000"
        self.gate.calls.clear()
        restarted = ActionExecutor(self.gate, StateStore(self.path), self.config)
        await restarted.resume_market_exits()
        self.assertEqual([], self.market_orders())
        self.assertEqual("5", self.gate.positions["BTCUSDT"]["size"])
        triggers = [x for name, x in self.gate.calls if name == "create_price_order"]
        self.assertEqual(1, len(triggers))
        self.assertEqual(Decimal("5"), triggers[0]["position_size"])
        self.assertEqual(Decimal("80000"), triggers[0]["trigger_price"])
        self.assertEqual({}, restarted.state.market_exits())

    async def test_new_full_exit_escalates_interrupted_partial_without_waiting_for_cancel(self):
        await self.start()
        cancel = self.gate.cancel_futures_order

        async def broken_cancel(order_id):
            raise GateIOError(500, "TEST_CANCEL_FAILURE", "retry later")
        self.gate.cancel_futures_order = broken_cancel
        with self.assertRaises(ExecutionRejected):
            await self.executor.execute_many((self.partial,))
        self.assertEqual("5", self.gate.positions["BTCUSDT"]["size"])
        self.gate.cancel_futures_order = cancel
        self.gate.calls.clear()
        await self.executor.execute_many((replace(self.exit, source_message_id=2001),))
        self.assertEqual("create_futures_order", self.gate.calls[0][0])
        self.assertTrue(self.market_orders()[0]["close"])
        self.assertEqual("0", self.gate.positions["BTCUSDT"]["size"])
        self.assertEqual({}, self.state.market_exits())

    async def test_direction_change_during_cleanup_is_not_closed_as_original_position(self):
        await self.start()
        cancel = self.gate.cancel_futures_order

        async def reverse(order_id):
            self.gate.positions["BTCUSDT"]["size"] = "-5"
            return await cancel(order_id)
        self.gate.cancel_futures_order = reverse
        with self.assertRaisesRegex(ExecutionRejected, "direction changed"):
            await self.executor.execute_many((self.partial,))
        self.assertEqual([-5], [x["size"] for x in self.market_orders()])
        self.assertEqual("-5", self.gate.positions["BTCUSDT"]["size"])

    async def test_failed_breakeven_after_completed_cleanup_is_restored_without_halving_again(self):
        await self.start()
        self.gate.positions["BTCUSDT"]["entry_price"] = "80000"
        create_trigger = self.gate.create_price_order

        async def failed_trigger(**kwargs):
            raise GateIOError(400, "TEST_TRIGGER_REJECTION", "definitive rejection; retry later")
        self.gate.create_price_order = failed_trigger
        with self.assertRaises(GateIOError):
            await self.executor.execute_many(parse_message("비트 반익반본 ㄱㄱ", message_id=2000))
        journal = next(iter(self.state.market_exits().values()))
        self.assertTrue(all(target["done"] for target in journal["targets"]))
        self.assertEqual("5", self.gate.positions["BTCUSDT"]["size"])
        self.gate.create_price_order = create_trigger
        self.gate.calls.clear()
        restarted = ActionExecutor(self.gate, StateStore(self.path), self.config)
        await restarted.resume_market_exits()
        self.assertEqual([], self.market_orders())
        self.assertEqual(1, len([x for n, x in self.gate.calls if n == "create_price_order"]))
        self.assertEqual({}, restarted.state.market_exits())

    async def test_new_full_exit_is_not_blocked_by_an_unknown_partial_submission(self):
        await self.start()
        create = self.gate.create_futures_order
        attempted = []

        async def unknown(**kwargs):
            attempted.append(kwargs)
            raise TimeoutError("unknown")
        self.gate.create_futures_order = unknown
        with self.assertRaises(ExecutionRejected):
            await self.executor.execute_many((self.partial,))
        self.gate.create_futures_order = create
        self.gate.calls.clear()
        with self.assertRaises(ExecutionRejected):
            await self.executor.execute_many((replace(self.exit, source_message_id=2001),))
        self.assertTrue(self.market_orders()[0]["close"])
        self.assertEqual("0", self.gate.positions["BTCUSDT"]["size"])
        # The unknown old reduce-only order cannot increase exposure, but its
        # identity stays pending and blocks a new entry until it is resolved.
        self.assertTrue(self.state.market_exits())

    async def test_duplicate_exit_does_not_query_bulk_orders_or_place_another_market_order(self):
        await self.start()
        await self.executor.execute_many((self.partial,))
        self.gate.calls.clear()
        repeated = await self.executor.execute_many((self.partial,))
        self.assertEqual("duplicate", repeated[0].status)
        self.assertEqual([], self.gate.calls)
        self.assertEqual("5", self.gate.positions["BTCUSDT"]["size"])


if __name__ == "__main__":
    unittest.main()
