from __future__ import annotations

import json
import tempfile
import unittest
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock, patch

from live.action_executor import ActionExecutor, ExecutionConfig, ExecutionRejected
from live.gateio_client import GateIOError
from live.state_store import StateStore
from live.trading_message_parser import parse_message, Side, EntryLeg
from tests.test_live_action_executor import FakeGate


class EntryAmendmentTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "state.json"
        self.state = StateStore(self.path)
        self.gate = FakeGate()
        self.config = ExecutionConfig(True, Decimal("4"), 20, 4, "cross", 30, 604800)
        self.executor = ActionExecutor(self.gate, self.state, self.config)
        self.action = parse_message(
            "비트코인 롱 10배\n" + "\n".join(
                f"{step}차매수 {82000-step*2000}~{83000-step*2000} 비중{weight}%"
                for step, weight in enumerate((20, 25, 20, 20, 15), 1)
            ), message_id=2000,
        )[0]

    async def asyncTearDown(self):
        self.temp.cleanup()

    async def start(self, *, side=Side.LONG, points=4):
        self.action = replace(self.action, side=side)
        self.config = replace(self.config, grid_points=points)
        self.executor = ActionExecutor(self.gate, self.state, self.config)
        await self.executor.execute_many((self.action,))
        self.gate.calls.clear()

    def rows(self, step, *, opened=False):
        rows = self.state.entry_orders(2000)
        return [row for row in rows if row.get("step") == step
                and (not opened or row["status"] == "OPEN")]

    def modified(self, *steps, weights=None):
        return replace(self.action, entries=tuple(
            replace(leg, low=leg.low-500, high=leg.high-500,
                    weight_pct=Decimal(weights.get(leg.step, leg.weight_pct)) if weights else leg.weight_pct)
            if leg.step in steps else leg for leg in self.action.entries
        ))

    def fill_first(self, partial=False):
        order = self.rows(1, opened=True)[-1]
        self.gate.fill_order(order["gate_order_id"], 3 if partial else None)

    def calls(self, name):
        return [data for operation, data in self.gate.calls if operation == name]

    async def test_only_changed_unfilled_leg_is_replaced_after_first_fill(self):
        await self.start()
        original = {step: [row["gate_order_id"] for row in self.rows(step)] for step in range(1, 6)}
        self.fill_first()
        result = await self.executor.execute_many((self.modified(2),))
        self.assertEqual("executed", result[0].status)
        self.assertEqual(set(original[2]), {call["order_id"] for call in self.calls("cancel_futures_order")})
        self.assertEqual(4, len(self.calls("create_futures_order")))
        for step in (1, 3, 4, 5):
            self.assertEqual(original[step], [row["gate_order_id"] for row in self.rows(step)])
        self.assertEqual("77500", self.state.get_signal(2000)["entries"][1]["low"])
        self.assertEqual({}, self.state.entry_amendments())

    async def test_partially_filled_leg_is_frozen_but_later_leg_changes(self):
        await self.start()
        self.fill_first(partial=True)
        original_first = [row["gate_order_id"] for row in self.rows(1)]
        await self.executor.execute_many((self.modified(1, 2),))
        self.assertEqual(original_first, [row["gate_order_id"] for row in self.rows(1)])
        self.assertEqual("80000", self.state.get_signal(2000)["entries"][0]["low"])
        self.assertEqual("77500", self.state.get_signal(2000)["entries"][1]["low"])
        self.assertEqual(4, len(self.calls("cancel_futures_order")))

    async def test_weight_change_uses_original_capital_and_duplicate_edit_is_unchanged(self):
        await self.start()
        self.fill_first()
        self.gate.account["total"] = "2000"
        self.gate.account["available"] = "2000"
        edit = self.modified(2, weights={2: "20"})
        await self.executor.execute_many((edit,))
        for order in self.calls("create_futures_order"):
            expected = int(Decimal("960") * Decimal("0.10") * 10 / 4
                           / (order["price"] * Decimal("0.0001")))
            self.assertEqual(expected, order["size"])
        self.assertEqual("47.5", self.state.get_signal(2000)["allocation_pct"])
        self.gate.calls.clear()
        with patch.object(self.state, "is_recent_action", return_value=False):
            result = await self.executor.execute_many((edit,))
        self.assertEqual("unchanged", result[0].status)
        self.assertEqual([], self.calls("create_futures_order"))
        self.assertEqual([], self.calls("cancel_futures_order"))

    async def test_overallocation_does_not_cancel_existing_orders(self):
        await self.start()
        self.fill_first()
        with self.assertRaisesRegex(ExecutionRejected, "entry weights exceed 100%"):
            await self.executor.execute_many((self.modified(2, weights={2: "30"}),))
        self.assertEqual([], self.calls("cancel_futures_order"))
        self.assertEqual({}, self.state.entry_amendments())

    async def test_four_to_five_recovery_scales_after_all_cancellations(self):
        from types import SimpleNamespace
        from live.recovery import recover_startup_message
        self.config = replace(self.config, grid_points=20, margin_reserve_pct=Decimal("3"))
        self.executor = ActionExecutor(self.gate, self.state, self.config)
        text = "비트코인 롱 10배\n" + "\n".join(
            f"{i}차매수 {low}~{high} 비중20%" for i, low, high in
            ((1,80700,81800),(2,79200,80600),(3,77200,78800),(4,75200,76800)))
        self.gate.account = {"total": "3486.579448951934", "available": "3486.579448951934"}
        await self.executor.execute_many(parse_message(text, message_id=1480))
        orders = self.state.open_orders(signal_id=1480, kinds=("ENTRY",))
        first_ids = [o["gate_order_id"] for o in orders if o["step"] == 1]
        self.gate.fill_order(first_ids[0])
        self.gate.account["available"] = "145"
        # Simulate Gate actually releasing/reserving margin on DELETE/POST.
        cancel, create = self.gate.cancel_futures_order, self.gate.create_futures_order
        timeline = []
        async def release(order_id):
            row = await self.gate.get_futures_order(order_id)
            result = await cancel(order_id)
            self.gate.account["available"] = str(Decimal(self.gate.account["available"])
                + Decimal(abs(int(row["left"]))) * Decimal(row["price"]) * Decimal("0.0001") / 10)
            timeline.append("cancel")
            return result
        async def reserve(**kw):
            result = await create(**kw)
            self.gate.account["available"] = str(Decimal(self.gate.account["available"])
                - abs(kw["size"]) * kw["price"] * Decimal("0.0001") / 10)
            timeline.append("create")
            return result
        self.gate.cancel_futures_order, self.gate.create_futures_order = release, reserve
        updated = text.replace("79200~80600", "79100~80500") + "\n5차매수 73200~75100 비중20%"
        recovery = Path(self.temp.name) / "recover_msg.txt"
        recovery.write_text(updated)
        self.gate.calls.clear()
        restarted = ActionExecutor(self.gate, StateStore(self.path), self.config)
        await recover_startup_message(recovery, restarted,
            load_recent_messages=AsyncMock(return_value=[SimpleNamespace(id=1480, raw_text=updated)]))
        self.assertFalse(recovery.exists())
        self.assertEqual(["cancel"] * 20, timeline[:20])
        self.assertEqual(40, timeline.count("create"))
        self.assertEqual(set(first_ids), {o["gate_order_id"] for o in restarted.state.entry_orders(1480) if o["step"] == 1})
        weights = {leg["step"]: Decimal(leg["weight_pct"]) for leg in restarted.state.get_signal(1480)["entries"]}
        self.assertEqual(Decimal('10'), weights[1])
        self.assertLess(weights[2], 10)
        self.assertLess(weights[5], 10)
        self.assertGreaterEqual(Decimal(self.gate.account["available"]), Decimal("104.59738346855802"))
        self.assertEqual({}, restarted.state.entry_amendments())
        # Repeated recovery must not resize or duplicate the accepted plan.
        timeline.clear()
        recovery.write_text(updated)
        await recover_startup_message(recovery, restarted)
        self.assertFalse(recovery.exists())
        self.assertEqual([], timeline)

    async def test_zero_budget_retains_cancelled_amendment_and_resumes(self):
        await self.start()
        self.fill_first()
        self.gate.account["available"] = "0"
        with self.assertRaisesRegex(ExecutionRejected, "journal retained"):
            await self.executor.execute_many((self.modified(2),))
        self.assertEqual(4, len(self.calls("cancel_futures_order")))
        self.assertTrue(self.state.entry_amendments())
        self.assertEqual([], self.calls("create_futures_order"))
        self.gate.account["available"] = "1000"
        restarted = ActionExecutor(self.gate, StateStore(self.path), self.config)
        await restarted.resume_entry_amendments()
        self.assertEqual(4, len(self.calls("create_futures_order")))
        self.assertEqual({}, restarted.state.entry_amendments())

    async def test_half_weight_reallocation_reduces_before_increasing(self):
        await self.start()
        self.fill_first()
        second_ids = {row["gate_order_id"] for row in self.rows(2)}
        third_ids = {row["gate_order_id"] for row in self.rows(3)}
        await self.executor.execute_many((self.modified(2, 3, weights={2: "30", 3: "15"}),))
        cancelled = [call["order_id"] for call in self.calls("cancel_futures_order")]
        self.assertEqual(third_ids, set(cancelled[:4]))
        self.assertEqual(second_ids, set(cancelled[4:]))
        self.assertEqual(Decimal("50"), Decimal(self.state.get_signal(2000)["allocation_pct"]))

    async def test_cancel_race_restores_only_remaining_quantity_at_original_prices(self):
        await self.start()
        self.fill_first()
        original = self.rows(2, opened=True)
        cancel = self.gate.cancel_futures_order
        raced = False

        async def race(order_id):
            nonlocal raced
            if not raced:
                raced = True
                self.gate.fill_order(order_id, 5)
            return await cancel(order_id)

        self.gate.cancel_futures_order = race
        await self.executor.execute_many((self.modified(2),))
        outputs = self.calls("create_futures_order")
        self.assertEqual(1, len(outputs))
        self.assertEqual(Decimal(original[0]["price"]), outputs[0]["price"])
        self.assertEqual(original[0]["size"]-5, outputs[0]["size"])
        self.assertEqual("78000", self.state.get_signal(2000)["entries"][1]["low"])
        self.assertEqual(4, len(self.rows(2, opened=True)))

    async def test_racing_reduction_preserves_filled_leg_without_scaling_again(self):
        await self.start()
        self.fill_first()
        cancel = self.gate.cancel_futures_order
        raced = False

        async def race(order_id):
            nonlocal raced
            if not raced:
                raced = True
                self.gate.fill_order(order_id, 3)
            return await cancel(order_id)

        self.gate.cancel_futures_order = race
        second_ids = [row["gate_order_id"] for row in self.rows(2)]
        await self.executor.execute_many((self.modified(2, 3, weights={2: "30", 3: "15"}),))
        self.assertTrue(all(order_id not in second_ids for order_id in
                            [row['gate_order_id'] for row in self.rows(2, opened=True)]))
        self.assertEqual(Decimal("52.5"), Decimal(self.state.get_signal(2000)["allocation_pct"]))
        self.assertEqual("10", self.state.get_signal(2000)["entries"][2]["weight_pct"])

    async def test_failed_submission_resumes_after_restart_without_duplicate_orders(self):
        await self.start()
        self.fill_first()
        create = self.gate.create_futures_order
        count = 0

        async def fail_second(**kwargs):
            nonlocal count
            count += 1
            if count == 2:
                raise GateIOError(400, "INSUFFICIENT_AVAILABLE", "test rejection")
            return await create(**kwargs)

        self.gate.create_futures_order = fail_second
        with self.assertRaises(GateIOError):
            await self.executor.execute_many((self.modified(2),))
        self.assertEqual(1, len(self.calls("create_futures_order")))
        reloaded = StateStore(self.path)
        self.gate.create_futures_order = create
        restarted = ActionExecutor(self.gate, reloaded, self.config)
        await restarted.resume_entry_amendments()
        self.assertEqual(4, len(self.calls("create_futures_order")))
        self.assertEqual(4, len([row for row in reloaded.open_orders(signal_id=2000, kinds=("ENTRY",))
                                 if row["step"] == 2]))
        self.assertEqual({}, reloaded.entry_amendments())

    async def test_lost_success_response_is_looked_up_and_not_repeated(self):
        await self.start()
        self.fill_first()
        create = self.gate.create_futures_order
        once = True

        async def lose_response(**kwargs):
            nonlocal once
            response = await create(**kwargs)
            if once:
                once = False
                raise TimeoutError("response lost after acceptance")
            return response

        self.gate.create_futures_order = lose_response
        with self.assertRaises(TimeoutError):
            await self.executor.execute_many((self.modified(2),))
        reloaded = StateStore(self.path)
        await ActionExecutor(self.gate, reloaded, self.config).resume_entry_amendments()
        self.assertEqual(4, len(self.calls("create_futures_order")))
        self.assertEqual(4, len({call["text"] for call in self.calls("create_futures_order")}))
        self.assertEqual({}, reloaded.entry_amendments())

    async def test_uncertain_submission_not_found_never_retries_blindly(self):
        await self.start()
        self.fill_first()
        self.gate.create_futures_order = AsyncMock(side_effect=TimeoutError("uncertain"))
        with self.assertRaises(TimeoutError):
            await self.executor.execute_many((self.modified(2),))
        with self.assertLogs("live.action_executor", level="ERROR"):
            await self.executor.resume_entry_amendments()
        self.gate.create_futures_order.assert_awaited_once()
        self.assertTrue(self.state.entry_amendments())

    async def test_legacy_state_recovers_step_and_original_sizing(self):
        await self.start()
        self.fill_first()
        data = json.loads(self.path.read_text())
        signal = data["signals"]["2000"]
        signal.pop("sizing_capital")
        signal.pop("entry_policies")
        data.pop("entry_amendments")
        for order in data["orders"].values():
            for field in ("step", "grid_index", "size", "price", "fill_known", "filled_quantity",
                          "remaining_quantity", "exchange_status", "finish_as"):
                order.pop(field, None)
        self.path.write_text(json.dumps(data))
        self.state = StateStore(self.path)
        self.executor = ActionExecutor(self.gate, self.state, self.config)
        await self.executor.execute_many((self.modified(2),))
        self.assertEqual("960", self.state.get_signal(2000)["sizing_capital"])
        self.assertEqual(4, len(self.calls("create_futures_order")))

    async def test_unknown_fill_freezes_only_that_leg(self):
        await self.start()
        self.fill_first()
        unknown_id = self.rows(2, opened=True)[0]["gate_order_id"]
        lookup = self.gate.get_futures_order

        async def unavailable(order_id):
            if order_id == unknown_id:
                raise GateIOError(404, "ORDER_NOT_FOUND", "unavailable")
            return await lookup(order_id)

        self.gate.get_futures_order = unavailable
        await self.executor.execute_many((self.modified(2, 3),))
        self.assertEqual("78000", self.state.get_signal(2000)["entries"][1]["low"])
        self.assertEqual("75500", self.state.get_signal(2000)["entries"][2]["low"])
        self.assertEqual(4, len(self.calls("create_futures_order")))

    async def test_short_and_one_two_point_grids_keep_filled_leg(self):
        for points in (1, 2):
            with self.subTest(points=points):
                self.state = StateStore(Path(self.temp.name) / f"short{points}.json")
                self.gate = FakeGate()
                await self.start(side=Side.SHORT, points=points)
                self.fill_first(partial=True)
                await self.executor.execute_many((self.modified(1, 2),))
                self.assertEqual(points, len(self.calls("create_futures_order")))
                self.assertTrue(all(call["size"] < 0 for call in self.calls("create_futures_order")))

    async def test_no_orders_resume_after_original_position_has_closed(self):
        await self.start()
        self.fill_first()
        self.gate.create_futures_order = AsyncMock(side_effect=GateIOError(400, "TEST", "rejected"))
        with self.assertRaises(GateIOError):
            await self.executor.execute_many((self.modified(2),))
        self.gate.positions["BTCUSDT"]["size"] = "0"
        self.gate.create_futures_order.reset_mock()
        with self.assertLogs("live.action_executor", level="ERROR"):
            await self.executor.resume_entry_amendments()
        self.gate.create_futures_order.assert_not_awaited()

    async def test_symbol_direction_and_leverage_changes_are_rejected(self):
        await self.start()
        self.fill_first()
        for change in ({"symbols": ("ETHUSDT",)}, {"side": Side.SHORT}, {"leverage": 20}):
            with self.subTest(change=change), self.assertRaises(ExecutionRejected):
                await self.executor.execute_many((replace(self.modified(2), **change),))
        self.assertEqual([], self.calls("cancel_futures_order"))

    async def test_100_point_amendment_updates_all_points_of_only_changed_leg(self):
        await self.start(points=100)
        self.fill_first()
        self.assertEqual(100, len(self.rows(2)))
        await self.executor.execute_many((self.modified(2),))
        self.assertEqual(100, len(self.calls("cancel_futures_order")))
        self.assertEqual(100, len(self.calls("create_futures_order")))

    async def test_cancel_response_loss_recovers_after_a_fill_and_restores_original_remainder(self):
        await self.start()
        self.fill_first()
        cancel = self.gate.cancel_futures_order
        original = self.rows(2, opened=True)[0]
        once = True

        async def lost_response(order_id):
            nonlocal once
            if once:
                once = False
                self.gate.fill_order(order_id, 5)
                await cancel(order_id)
                raise TimeoutError("cancel response lost")
            return await cancel(order_id)

        self.gate.cancel_futures_order = lost_response
        with self.assertRaises(TimeoutError):
            await self.executor.execute_many((self.modified(2),))
        reloaded = StateStore(self.path)
        await ActionExecutor(self.gate, reloaded, self.config).resume_entry_amendments()
        outputs = self.calls("create_futures_order")
        self.assertEqual(1, len(outputs))
        self.assertEqual(original["size"]-5, outputs[0]["size"])
        self.assertEqual(Decimal(original["price"]), outputs[0]["price"])
        self.assertEqual("78000", reloaded.get_signal(2000)["entries"][1]["low"])

    async def test_market_exit_discards_pending_edit_and_never_resumes_it(self):
        await self.start()
        self.fill_first()
        create = self.gate.create_futures_order
        self.gate.create_futures_order = AsyncMock(side_effect=GateIOError(400, "TEST", "rejected"))
        with self.assertRaises(GateIOError):
            await self.executor.execute_many((self.modified(2),))
        self.gate.create_futures_order = create
        await self.executor.execute_many(parse_message("비트 시장가 익절 ㄱㄱ", message_id=3000))
        self.assertEqual({}, self.state.entry_amendments())
        self.assertEqual("CLOSED", self.state.get_signal(2000)["status"])
        self.assertEqual([], self.state.open_orders(signal_id=2000, kinds=("ENTRY",)))
        self.gate.calls.clear()
        await self.executor.resume_entry_amendments()
        self.assertEqual([], self.calls("create_futures_order"))

    async def test_entry_cancel_discards_pending_edit_without_closing_position(self):
        await self.start()
        self.fill_first()
        self.gate.create_futures_order = AsyncMock(side_effect=GateIOError(400, "TEST", "rejected"))
        with self.assertRaises(GateIOError):
            await self.executor.execute_many((self.modified(2),))
        await self.executor.execute_many(parse_message("비트 진입취소", message_id=3000, reply_to_message_id=2000))
        self.assertEqual({}, self.state.entry_amendments())
        self.assertNotEqual("0", self.gate.positions["BTCUSDT"]["size"])
        self.assertEqual([], self.state.open_orders(signal_id=2000, kinds=("ENTRY",)))

    async def test_lost_response_to_filled_and_closed_order_cannot_reopen_position(self):
        await self.start()
        create = self.gate.create_futures_order

        async def filled_then_closed(**kwargs):
            result = await create(**kwargs)
            self.gate.fill_order(result["id"])
            self.gate.positions["BTCUSDT"]["size"] = "0"
            raise TimeoutError("lost response to order closed by TP")

        self.gate.create_futures_order = filled_then_closed
        with self.assertRaises(TimeoutError):
            await self.executor.execute_many((self.modified(2),))
        self.gate.create_futures_order = create
        with self.assertLogs("live.action_executor", level="ERROR"):
            await ActionExecutor(self.gate, StateStore(self.path), self.config).resume_entry_amendments()
        self.assertEqual(1, len(self.calls("create_futures_order")))

    async def test_ignored_filled_weight_is_not_used_for_effective_budget(self):
        await self.start()
        self.fill_first()
        await self.executor.execute_many((self.modified(1, 2, weights={1: "30", 2: "15"}),))
        self.assertEqual(Decimal("45"), Decimal(self.state.get_signal(2000)["allocation_pct"]))
        self.assertEqual("10", self.state.get_signal(2000)["entries"][0]["weight_pct"])

    async def test_unfilled_leg_removal_and_new_leg_only_touch_relevant_orders(self):
        await self.start()
        self.fill_first()
        edit = replace(self.action, entries=tuple(leg for leg in self.action.entries if leg.step != 2)
                       + (EntryLeg(6, Decimal("65000"), Decimal("66000"), Decimal("20")),))
        await self.executor.execute_many((edit,))
        self.assertEqual([1, 3, 4, 5, 6], [leg["step"] for leg in self.state.get_signal(2000)["entries"]])
        self.assertEqual(4, len(self.calls("cancel_futures_order")))
        self.assertEqual(4, len(self.calls("create_futures_order")))
        self.assertEqual("47.5", self.state.get_signal(2000)["allocation_pct"])

    async def test_unfilled_entry_protection_edit_retains_existing_behavior(self):
        await self.start()
        await self.executor.execute_many((replace(self.action, take_profit=Decimal("85000")),))
        self.assertEqual(20, len(self.calls("create_futures_order")))
        self.assertTrue(all(call["take_profit"] == Decimal("85000") for call in self.calls("create_futures_order")))
        self.assertEqual("85000", self.state.get_signal(2000)["take_profit"])

    async def test_partial_exit_cannot_be_undone_by_later_entry_edit(self):
        await self.start()
        self.fill_first()
        await self.executor.execute_many(parse_message("비트 반익반본 ㄱㄱ", message_id=3000))
        self.gate.calls.clear()
        with self.assertRaisesRegex(ExecutionRejected, "cancelled by an exit"):
            await self.executor.execute_many((self.modified(2),))
        self.assertEqual([], self.calls("create_futures_order"))

    async def test_successful_uncommitted_journal_finishes_without_resubmitting(self):
        await self.start()
        self.fill_first()
        from live.entry_amendment import EntryAmender
        with patch.object(EntryAmender, "complete", side_effect=RuntimeError("crash before commit")):
            with self.assertRaises(RuntimeError):
                await self.executor.execute_many((self.modified(2),))
        self.assertEqual(4, len(self.calls("create_futures_order")))
        self.gate.positions["BTCUSDT"]["size"] = "0"
        reloaded = StateStore(self.path)
        await ActionExecutor(self.gate, reloaded, self.config).resume_entry_amendments()
        self.assertEqual(4, len(self.calls("create_futures_order")))
        self.assertEqual({}, reloaded.entry_amendments())
        self.assertEqual("77500", reloaded.get_signal(2000)["entries"][1]["low"])

    async def test_market_exit_discovers_lost_response_order_before_cancelling(self):
        await self.start()
        self.fill_first()
        create = self.gate.create_futures_order

        async def accepted_but_unknown(**kwargs):
            await create(**kwargs)
            raise TimeoutError("accepted")

        self.gate.create_futures_order = accepted_but_unknown
        with self.assertRaises(TimeoutError):
            await self.executor.execute_many((self.modified(2),))
        self.gate.create_futures_order = create
        await self.executor.execute_many(parse_message("비트 시장가 손절 ㄱㄱㄱ", message_id=3000))
        self.assertEqual({}, self.state.entry_amendments())
        self.assertEqual({}, self.gate.open_futures_orders["BTCUSDT"])
        self.assertEqual("0", self.gate.positions["BTCUSDT"]["size"])

    async def test_crash_during_cancel_instruction_does_not_resume_entry_edit(self):
        await self.start()
        self.fill_first()
        self.gate.create_futures_order = AsyncMock(side_effect=GateIOError(400, "TEST", "rejected"))
        with self.assertRaises(GateIOError):
            await self.executor.execute_many((self.modified(2),))
        from live.entry_amendment import EntryAmender
        with patch.object(EntryAmender, "abandon", side_effect=RuntimeError("crash")):
            with self.assertRaises(RuntimeError):
                await self.executor.execute_many(parse_message("비트 진입취소", message_id=3000))
        self.gate.create_futures_order.reset_mock()
        with self.assertLogs("live.action_executor", level="ERROR"):
            await ActionExecutor(self.gate, StateStore(self.path), self.config).resume_entry_amendments()
        self.gate.create_futures_order.assert_not_awaited()

    async def test_unknown_missing_submission_does_not_block_market_exit(self):
        await self.start()
        self.fill_first()
        create = self.gate.create_futures_order
        self.gate.create_futures_order = AsyncMock(side_effect=TimeoutError("uncertain"))
        with self.assertRaises(TimeoutError):
            await self.executor.execute_many((self.modified(2),))
        self.gate.create_futures_order = create
        with self.assertLogs("live.entry_amendment", level="ERROR"):
            with self.assertRaisesRegex(ExecutionRejected, "cleanup is incomplete"):
                await self.executor.execute_many(parse_message("비트 시장가 손절 ㄱㄱㄱ", message_id=3000))
        self.assertEqual("0", self.gate.positions["BTCUSDT"]["size"])
        self.assertTrue(self.state.entry_amendments()["2000"]["abandoned"])
        self.assertTrue(self.state.market_exits())
        self.gate.calls.clear()
        with self.assertLogs("live.action_executor", level="ERROR"):
            await self.executor.resume_entry_amendments()
        self.assertEqual([], self.calls("create_futures_order"))


if __name__ == "__main__":
    unittest.main()

