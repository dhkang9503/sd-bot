from __future__ import annotations

import json
import tempfile
import unittest
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from typing import Any
from unittest.mock import patch

from live.action_executor import (
    ActionExecutor,
    ExecutionConfig,
    ExecutionRejected,
    _execution_entry_plan,
    _entry_grid_allocations,
)
from live.gateio_client import ContractSpec, GateIOError
from live.state_store import StateStore
from live.trading_message_parser import Side, parse_record


ROOT = Path(__file__).resolve().parents[1]
DATA_FILE = ROOT / "data" / "trading_room" / "messages.jsonl"


def load_messages() -> dict[int, dict[str, Any]]:
    with DATA_FILE.open(encoding="utf-8") as source:
        return {record["id"]: record for line in source if (record := json.loads(line))}


MESSAGES = load_messages()


class FakeGate:
    def __init__(self):
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.next_id = 1
        self.account = {"total": "1000", "available": "1000"}
        self.positions = {
            "BTCUSDT": {"size": "0", "entry_price": "0", "mark_price": "80000"},
            "ETHUSDT": {"size": "0", "entry_price": "0", "mark_price": "2000"},
        }
        self.open_futures_orders: dict[str, dict[str, dict[str, Any]]] = {
            "BTCUSDT": {},
            "ETHUSDT": {},
        }
        self.futures_order_history: dict[str, dict[str, Any]] = {}
        self.open_price_orders: dict[str, dict[str, dict[str, Any]]] = {
            "BTCUSDT": {},
            "ETHUSDT": {},
        }

    async def get_contract(self, symbol: str) -> ContractSpec:
        return ContractSpec(
            contract="BTC_USDT" if symbol == "BTCUSDT" else "ETH_USDT",
            quanto_multiplier=Decimal("0.0001") if symbol == "BTCUSDT" else Decimal("0.01"),
            price_step=Decimal("0.1"),
            min_size=Decimal("1"),
            max_leverage=Decimal("100"),
        )

    async def get_account(self) -> dict[str, Any]:
        self.calls.append(("get_account", {}))
        return dict(self.account)

    async def set_leverage(self, symbol: str, leverage: int, margin_mode: str = "cross"):
        self.calls.append(
            ("set_leverage", {"symbol": symbol, "leverage": leverage, "margin_mode": margin_mode})
        )

    async def get_position(self, symbol: str) -> dict[str, Any]:
        return dict(self.positions[symbol])

    async def get_open_futures_orders(self, symbol: str) -> list[dict[str, Any]]:
        return [dict(order) for order in self.open_futures_orders[symbol].values()]

    async def get_open_price_orders(self, symbol: str) -> list[dict[str, Any]]:
        return [dict(order) for order in self.open_price_orders[symbol].values()]

    async def get_futures_order(self, order_id: str) -> dict[str, Any]:
        for order in self.futures_order_history.values():
            if order["id"] == str(order_id) or order["text"] == order_id:
                return dict(order)
        raise GateIOError(404, "ORDER_NOT_FOUND", order_id)

    def fill_order(self, order_id: str, quantity: int | None = None) -> None:
        order = self.futures_order_history[order_id]
        symbol = order["symbol"]
        left = abs(int(order["left"]))
        filled = left if quantity is None else min(quantity, left)
        direction = 1 if int(order["size"]) > 0 else -1
        order["left"] = str(direction * (left - filled))
        self.positions[symbol]["size"] = str(int(self.positions[symbol]["size"]) + direction * filled)
        self.positions[symbol]["entry_price"] = str(order["price"])
        if not left - filled:
            order.update(status="finished", finish_as="filled")
            self.open_futures_orders[symbol].pop(order_id, None)

    async def create_futures_order(self, **kwargs: Any) -> dict[str, Any]:
        self.calls.append(("create_futures_order", dict(kwargs)))
        if kwargs["price"] == 0:
            symbol = kwargs["symbol"]
            old_size = Decimal(self.positions[symbol]["size"])
            if kwargs["close"]:
                new_size = Decimal("0")
            else:
                new_size = old_size + Decimal(kwargs["size"])
                if kwargs.get("reduce_only") and old_size * new_size < 0:
                    new_size = Decimal("0")
            self.positions[symbol]["size"] = str(new_size)
        result = {"id": str(self.next_id)}
        self.next_id += 1
        if kwargs["price"] != 0:
            order = {**kwargs, **result, "size": str(kwargs["size"]),
                     "price": str(kwargs["price"]), "left": str(kwargs["size"]),
                     "status": "open", "finish_as": None}
            self.open_futures_orders[kwargs["symbol"]][result["id"]] = order
            self.futures_order_history[result["id"]] = order
            return dict(order)
        order = {**kwargs, **result, "size": str(new_size - old_size), "left": "0",
                 "status": "finished", "finish_as": "filled"}
        self.futures_order_history[result["id"]] = order
        return dict(order)

    async def cancel_futures_order(self, order_id: str):
        self.calls.append(("cancel_futures_order", {"order_id": order_id}))
        for orders in self.open_futures_orders.values():
            orders.pop(str(order_id), None)
        if str(order_id) in self.futures_order_history:
            order = self.futures_order_history[str(order_id)]
            order.update(status="finished", finish_as="cancelled")
            return dict(order)

    async def create_price_order(self, **kwargs: Any) -> dict[str, Any]:
        self.calls.append(("create_price_order", dict(kwargs)))
        result = {"id": str(self.next_id)}
        self.next_id += 1
        self.open_price_orders[kwargs["symbol"]][result["id"]] = dict(result)
        return result

    async def cancel_price_order(self, order_id: str):
        self.calls.append(("cancel_price_order", {"order_id": order_id}))
        for orders in self.open_price_orders.values():
            orders.pop(str(order_id), None)


class EntryGridAllocationTests(unittest.TestCase):
    def test_rounding_collisions_merge_their_shares_without_losing_allocation(self):
        for side, shares in ((Side.LONG, (Decimal("0.375"), Decimal("0.625"))),
                             (Side.SHORT, (Decimal("0.25"), Decimal("0.75")))):
            with self.subTest(side=side):
                result = _entry_grid_allocations(
                    Decimal("100"), Decimal("100.1"), 3, Decimal("0.1"), side, Decimal("25"),
                )
                self.assertEqual(((Decimal("100"), shares[0]), (Decimal("100.1"), shares[1])), result)
                self.assertEqual(Decimal("1"), sum(share for _, share in result))

    def test_reversed_bounds_and_flat_range_preserve_total_allocation(self):
        for side in (Side.LONG, Side.SHORT):
            with self.subTest(side=side):
                normal = _entry_grid_allocations(Decimal("100"), Decimal("200"), 20,
                                                Decimal("0.1"), side, Decimal("25"))
                reversed_bounds = _entry_grid_allocations(Decimal("200"), Decimal("100"), 20,
                                                         Decimal("0.1"), side, Decimal("25"))
                self.assertEqual(normal, reversed_bounds)
                self.assertEqual(Decimal("1"), sum(share for _, share in normal))
                flat = _entry_grid_allocations(Decimal("100"), Decimal("100"), 20,
                                              Decimal("0.1"), side, Decimal("25"))
                self.assertEqual(((Decimal("100"), Decimal("1")),), flat)

    def test_zero_and_full_first_weight_preserve_total_allocation(self):
        for weight in (Decimal("0"), Decimal("100")):
            for side in (Side.LONG, Side.SHORT):
                with self.subTest(weight=weight, side=side):
                    result = _entry_grid_allocations(Decimal("100"), Decimal("200"), 20,
                                                    Decimal("0.1"), side, weight)
                    self.assertEqual(Decimal("1"), sum(share for _, share in result))
                    first_index = -1 if side is Side.LONG else 0
                    self.assertEqual(weight / 100, result[first_index][1])


class LiveActionExecutorTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.state_path = Path(self.temp.name) / "state.json"
        self.state = StateStore(self.state_path)
        self.gate = FakeGate()
        self.executor = ActionExecutor(
            self.gate,
            self.state,
            ExecutionConfig(
                live_trading=True,
                margin_reserve_pct=Decimal("4"),
                max_leverage=20,
                grid_points=4,
                margin_mode="cross",
                duplicate_window_seconds=30,
                trigger_expiration_seconds=604800,
            ),
        )

    async def asyncTearDown(self):
        self.state.close()
        self.temp.cleanup()

    async def test_real_entry_message_creates_cross_gate_grid(self):
        result = await self.executor.execute_many(parse_record(MESSAGES[41]))

        self.assertEqual("executed", result[0].status)
        leverage_calls = [data for name, data in self.gate.calls if name == "set_leverage"]
        orders = [data for name, data in self.gate.calls if name == "create_futures_order"]
        self.assertEqual(
            [{"symbol": "BTCUSDT", "leverage": 12, "margin_mode": "cross"}],
            leverage_calls,
        )
        self.assertEqual(20, len(orders))
        self.assertTrue(all(order["size"] < 0 for order in orders))
        self.assertTrue(all(order["take_profit"] == Decimal("77700.0") for order in orders))
        self.assertEqual(
            [Decimal("77800.0"), Decimal("78033.3"), Decimal("78266.7"), Decimal("78500.0")],
            [order["price"] for order in orders[:4]],
        )
        self.assertEqual([-37, -36, -36, -36], [order["size"] for order in orders[:4]])
        self.assertEqual(20, len(self.state.open_orders(kinds=("ENTRY",))))

        stored = json.loads(self.state_path.read_text(encoding="utf-8"))
        self.assertEqual(1, stored["version"])
        self.assertEqual("BTCUSDT", stored["signals"]["41"]["symbol"])
        reloaded = StateStore(self.state_path)
        self.assertEqual("BTCUSDT", reloaded.get_signal(41)["symbol"])
        reloaded.close()

    async def test_real_five_equal_entry_splits_every_leg_on_configured_grid(self):
        executor = ActionExecutor(
            self.gate,
            self.state,
            ExecutionConfig(
                live_trading=True,
                margin_reserve_pct=Decimal("4"),
                max_leverage=20,
                grid_points=4,
                margin_mode="cross",
                duplicate_window_seconds=30,
                trigger_expiration_seconds=604800,
            ),
        )

        await executor.execute_many(parse_record(MESSAGES[1068]))

        orders = [data for name, data in self.gate.calls if name == "create_futures_order"]
        self.assertEqual(20, len(orders))
        self.assertEqual([Decimal("79400"), Decimal("80000"), Decimal("80600"), Decimal("81200")],
                         [order["price"] for order in orders[:4]])
        # Each first-leg order uses $1,000 × 96% × 5% × 12x = $576 notional.
        self.assertEqual([72, 72, 71, 70], [order["size"] for order in orders[:4]])
        self.assertEqual(
            [Decimal("78000"), Decimal("78266.7"), Decimal("78533.3"), Decimal("78800")],
            [order["price"] for order in orders[4:8]],
        )
        self.assertEqual("1000", self.state.get_signal(1068)["account_total_at_entry"])
        self.assertEqual("960", self.state.get_signal(1068)["planned_margin"])

    def five_leg_actions(self):
        return parse_record({
            "id": 2000,
            "text": "비트코인 롱 10배\n" + "\n".join(
                f"{step}차매수 79~81K 비중20%" for step in range(1, 6)
            ) + "\n익절가 대기\n손절가 대기",
        })

    async def test_five_equal_legs_use_custom_weights_for_actual_grid_orders(self):
        actions = self.five_leg_actions()

        with self.assertLogs("live.action_executor", level="INFO") as captured:
            result = await self.executor.execute_many(actions)

        self.assertEqual("executed", result[0].status)
        orders = [data for name, data in self.gate.calls if name == "create_futures_order"]
        self.assertEqual(20, len(orders))
        # Every leg splits four ways, using the adjusted allocation for that step.
        prices = [
            Decimal("79000"), Decimal("79666.7"),
            Decimal("80333.3"), Decimal("81000"),
        ]
        expected_weights = [20, 25, 20, 20, 15]
        for index, weight in enumerate(expected_weights):
            leg_orders = orders[index * 4:(index + 1) * 4]
            expected_sizes = [
                int(Decimal("960") * Decimal(weight) / 100 * 12 / 4
                    / (price * Decimal("0.0001")))
                for price in prices
            ]
            self.assertEqual(expected_sizes, [order["size"] for order in leg_orders])
            self.assertEqual(prices, [order["price"] for order in leg_orders])
            self.assertTrue(all(f"l{index + 1}g{point}" in order["text"]
                                for point, order in enumerate(leg_orders)))
        signal = self.state.get_signal(2000)
        self.assertEqual(
            [str(weight) for weight in expected_weights],
            [leg["weight_pct"] for leg in signal["entries"]],
        )
        self.assertEqual("100", signal["allocation_pct"])
        self.assertEqual("960", signal["planned_margin"])
        self.assertTrue(any(
            "execution_weights={1: '20', 2: '25', 3: '20', 4: '20', 5: '15'}" in log
            for log in captured.output
        ))
        # The parser's result must remain the original message, not the override.
        self.assertEqual(
            [Decimal("20")] * 5,
            [leg.weight_pct for leg in actions[0].entries],
        )

    async def test_dry_run_stores_the_same_custom_execution_weights(self):
        executor = ActionExecutor(
            self.gate, self.state, replace(self.executor.config, live_trading=False)
        )

        result = await executor.execute_many(self.five_leg_actions())

        self.assertEqual("dry-run", result[0].status)
        self.assertEqual([], self.gate.calls)
        self.assertEqual(
            ["20", "25", "20", "20", "15"],
            [leg["weight_pct"] for leg in self.state.get_signal(2000)["entries"]],
        )

    async def test_custom_weights_apply_to_btc_eth_long_and_short(self):
        original = self.five_leg_actions()[0]
        for symbol in ("BTCUSDT", "ETHUSDT"):
            for side in (Side.LONG, Side.SHORT):
                with self.subTest(symbol=symbol, side=side):
                    action = replace(original, symbols=(symbol,), side=side)
                    effective = _execution_entry_plan(action)
                    self.assertEqual(
                        [Decimal(weight) for weight in (20, 25, 20, 20, 15)],
                        [leg.weight_pct for leg in effective.entries],
                    )
                    self.assertEqual(action.symbols, effective.symbols)
                    self.assertEqual(action.side, effective.side)

    async def test_other_counts_or_unequal_weights_are_unchanged(self):
        original = self.five_leg_actions()[0]
        variants = [
            replace(original, entries=original.entries[:4]),
            replace(
                original,
                entries=original.entries + (replace(original.entries[-1], step=6),),
            ),
            replace(original, entries=tuple(
                replace(leg, weight_pct=Decimal(weight))
                for leg, weight in zip(original.entries, (10, 20, 30, 20, 20))
            )),
            replace(original, entries=tuple(
                replace(leg, step=leg.step + 1) for leg in original.entries
            )),
        ]
        for action in variants:
            with self.subTest(entries=action.entries):
                self.assertIs(action, _execution_entry_plan(action))

    async def test_custom_weights_follow_step_number_not_message_order(self):
        original = self.five_leg_actions()[0]
        reversed_action = replace(original, entries=tuple(reversed(original.entries)))

        effective = _execution_entry_plan(reversed_action)

        self.assertEqual(
            {1: Decimal("20"), 2: Decimal("25"), 3: Decimal("20"),
             4: Decimal("20"), 5: Decimal("15")},
            {leg.step: leg.weight_pct for leg in effective.entries},
        )

    async def test_configured_grid_applies_to_btc_eth_long_and_short(self):
        original = self.five_leg_actions()[0]
        for symbol in ("BTCUSDT", "ETHUSDT"):
            for side in (Side.LONG, Side.SHORT):
                with self.subTest(symbol=symbol, side=side):
                    gate = FakeGate()
                    state = StateStore(Path(self.temp.name) / f"{symbol}-{side.value}.json")
                    action = replace(original, symbols=(symbol,), side=side)
                    if symbol == "ETHUSDT":
                        action = replace(action, entries=tuple(
                            replace(leg, low=Decimal("1900"), high=Decimal("2100"))
                            for leg in action.entries
                        ))
                    await ActionExecutor(gate, state, self.executor.config).execute_many((action,))
                    orders = [data for name, data in gate.calls if name == "create_futures_order"]
                    self.assertEqual(20, len(orders))
                    expected_prices = ([Decimal("79000"), Decimal("79666.7"), Decimal("80333.3"), Decimal("81000")]
                                       if symbol == "BTCUSDT" else
                                       [Decimal("1900"), Decimal("1966.7"), Decimal("2033.3"), Decimal("2100")])
                    self.assertEqual(expected_prices, [order["price"] for order in orders[:4]])
                    multiplier = Decimal("0.0001") if symbol == "BTCUSDT" else Decimal("0.01")
                    for order in orders[:4]:
                        expected = int(Decimal("576") / (order["price"] * multiplier))
                        self.assertEqual(expected if side is Side.LONG else -expected, order["size"])
                    state.close()

    async def test_same_effective_weights_do_not_replace_identical_grid(self):
        original = self.five_leg_actions()[0]
        await self.executor.execute_many((original,))
        prior_hash = self.state.get_signal(original.signal_id)["plan_hash"]
        edited = replace(original, entries=tuple(
            replace(leg, weight_pct=Decimal(weight))
            for leg, weight in zip(original.entries, (20, 25, 20, 20, 15))
        ))
        self.gate.calls.clear()
        result = await self.executor.execute_many((edited,))
        self.assertEqual("unchanged", result[0].status)
        self.assertEqual([], self.gate.calls)
        self.assertEqual(prior_hash, self.state.get_signal(original.signal_id)["plan_hash"])

    async def test_first_grid_uses_step_number_and_sorted_price_bounds(self):
        original = self.five_leg_actions()[0]
        action = replace(original, entries=tuple(
            replace(leg, low=leg.high, high=leg.low) for leg in reversed(original.entries)
        ))
        await self.executor.execute_many((action,))
        orders = [data for name, data in self.gate.calls if name == "create_futures_order"]
        first_step_orders = [order for order in orders if "l1g" in order["text"]]
        self.assertEqual(4, len(first_step_orders))
        self.assertEqual([Decimal("79000"), Decimal("79666.7"), Decimal("80333.3"), Decimal("81000")],
                         [order["price"] for order in first_step_orders])
        self.assertEqual([72, 72, 71, 71], [order["size"] for order in first_step_orders])

    async def test_every_leg_follows_other_grid_count(self):
        executor = ActionExecutor(self.gate, self.state, replace(self.executor.config, grid_points=3))
        await executor.execute_many(self.five_leg_actions())
        orders = [data for name, data in self.gate.calls if name == "create_futures_order"]
        self.assertEqual(15, len(orders))
        for index, weight in enumerate((20, 25, 20, 20, 15)):
            leg_orders = orders[index * 3:(index + 1) * 3]
            self.assertEqual([Decimal("79000"), Decimal("80000"), Decimal("81000")],
                             [order["price"] for order in leg_orders])
            for order, share in zip(leg_orders, (Decimal("0.375"), Decimal("0.375"), Decimal("0.25"))):
                expected = int(Decimal("960") * weight / 100 * 12 * share
                               / (order["price"] * Decimal("0.0001")))
                self.assertEqual(expected, order["size"])

    async def test_first_grid_deduplicates_coincident_tick_prices_like_other_legs(self):
        original = self.five_leg_actions()[0]
        action = replace(original, entries=tuple(
            replace(leg, low=Decimal("79999.99"), high=Decimal("80000.01"))
            for leg in original.entries
        ))
        await self.executor.execute_many((action,))
        orders = [data for name, data in self.gate.calls if name == "create_futures_order"]
        self.assertEqual(5, len(orders))
        self.assertEqual([Decimal("80000")] * 5, [order["price"] for order in orders])
        self.assertEqual([288, 360, 288, 288, 216], [order["size"] for order in orders])

    async def test_twenty_point_grid_reserves_first_share_for_every_leg_and_side(self):
        original = self.five_leg_actions()[0]
        for side, first_pct in ((Side.LONG, Decimal("25")), (Side.SHORT, Decimal("40"))):
            with self.subTest(side=side):
                gate = FakeGate()
                state = StateStore(Path(self.temp.name) / f"weighted-{side.value}.json")
                executor = ActionExecutor(gate, state, replace(
                    self.executor.config, grid_points=20, first_order_weight_pct=first_pct,
                ))
                action = replace(original, side=side)
                with self.assertLogs("live.action_executor", level="INFO") as logs:
                    result = await executor.execute_many((action,))
                self.assertEqual("executed", result[0].status)
                orders = [data for name, data in gate.calls if name == "create_futures_order"]
                self.assertEqual(100, len(orders))
                for leg_index, weight in enumerate((20, 25, 20, 20, 15)):
                    leg_orders = orders[leg_index * 20:(leg_index + 1) * 20]
                    self.assertEqual(Decimal("79000"), leg_orders[0]["price"])
                    self.assertEqual(Decimal("81000"), leg_orders[-1]["price"])
                    for index, order in enumerate(leg_orders):
                        first = index == (19 if side is Side.LONG else 0)
                        share = first_pct / 100 if first else (100 - first_pct) / 100 / 19
                        expected = int(Decimal("960") * weight / 100 * 12 * share
                                       / (order["price"] * Decimal("0.0001")))
                        self.assertEqual(expected if side is Side.LONG else -expected, order["size"])
                self.assertTrue(any("entry grid" in line for line in logs.output))
                self.assertEqual(["20", "25", "20", "20", "15"],
                                 [leg["weight_pct"] for leg in state.get_signal(2000)["entries"]])
                state.close()

    async def test_one_and_two_point_grids_ignore_first_weight_for_both_sides(self):
        original = self.five_leg_actions()[0]
        for count in (1, 2):
            for side in (Side.LONG, Side.SHORT):
                with self.subTest(count=count, side=side):
                    gate = FakeGate()
                    state = StateStore(Path(self.temp.name) / f"exception-{count}-{side.value}.json")
                    executor = ActionExecutor(gate, state, replace(
                        self.executor.config, grid_points=count, first_order_weight_pct=Decimal("40"),
                    ))
                    await executor.execute_many((replace(original, side=side),))
                    orders = [data for name, data in gate.calls if name == "create_futures_order"]
                    self.assertEqual(5 * count, len(orders))
                    prices = [Decimal("80000")] if count == 1 else [Decimal("79000"), Decimal("81000")]
                    for leg_index, weight in enumerate((20, 25, 20, 20, 15)):
                        leg_orders = orders[leg_index * count:(leg_index + 1) * count]
                        self.assertEqual(prices, [order["price"] for order in leg_orders])
                        for order in leg_orders:
                            expected = int(Decimal("960") * weight / 100 * 12 / count
                                           / (order["price"] * Decimal("0.0001")))
                            self.assertEqual(expected if side is Side.LONG else -expected, order["size"])
                    state.close()

    async def test_changed_grid_policy_changes_plan_hash_and_replaces_unfilled_orders(self):
        actions = self.five_leg_actions()
        await self.executor.execute_many(actions)
        prior_hash = self.state.get_signal(2000)["plan_hash"]
        self.gate.calls.clear()
        changed = ActionExecutor(self.gate, self.state, replace(
            self.executor.config, first_order_weight_pct=Decimal("40"),
        ))
        with patch.object(self.state, "is_recent_action", return_value=False):
            result = await changed.execute_many(actions)
        self.assertEqual("executed", result[0].status)
        self.assertNotEqual(prior_hash, self.state.get_signal(2000)["plan_hash"])
        self.assertEqual(20, len([call for call in self.gate.calls if call[0] == "cancel_futures_order"]))
        orders = [data for name, data in self.gate.calls if name == "create_futures_order"]
        self.assertEqual(20, len(orders))
        # LONG upper price receives 40% of the first leg's $2,304 notional.
        self.assertEqual(Decimal("81000"), orders[3]["price"])
        self.assertEqual(113, orders[3]["size"])

    async def test_real_eth_message_creates_orders_and_state_after_btc_entry(self):
        await self.executor.execute_many(parse_record(MESSAGES[481]))
        btc_orders = self.state.open_orders(signal_id=481, kinds=("ENTRY",))
        self.gate.calls.clear()
        result = await self.executor.execute_many(parse_record(MESSAGES[483]))
        self.assertEqual("executed", result[0].status)
        orders = [data for name, data in self.gate.calls if name == "create_futures_order"]
        self.assertEqual(20, len(orders))
        self.assertTrue(all(order["symbol"] == "ETHUSDT" for order in orders))
        self.assertEqual([], [call for call in self.gate.calls if call[0].startswith("cancel_")])
        self.assertEqual(
            [(order["gate_order_id"], order["price"], order["size"]) for order in btc_orders],
            [(order["gate_order_id"], order["price"], order["size"])
             for order in self.state.open_orders(signal_id=481, kinds=("ENTRY",))],
        )
        self.assertEqual("BTCUSDT", self.state.active_signal_for_symbol("BTCUSDT")["symbol"])
        self.assertEqual("ETHUSDT", self.state.active_signal_for_symbol("ETHUSDT")["symbol"])

    async def test_reconciliation_closes_finished_signal_before_new_entry(self):
        await self.executor.execute_many(parse_record(MESSAGES[41]))
        old_order_ids = {
            order["local_id"]
            for order in self.state.open_orders(signal_id=41, kinds=("ENTRY",))
        }

        # Simulate Gate reporting that every entry order is finished and the
        # position has already been closed by an attached TP/SL.
        self.gate.open_futures_orders["BTCUSDT"].clear()
        result = await self.executor.execute_many(parse_record(MESSAGES[27]))

        self.assertEqual("executed", result[0].status)
        self.assertEqual("CLOSED", self.state.get_signal(41)["status"])
        self.assertEqual("ACTIVE", self.state.get_signal(27)["status"])
        stored = json.loads(self.state_path.read_text(encoding="utf-8"))
        self.assertEqual("0", stored["positions"]["BTCUSDT"]["size"])
        self.assertIsNotNone(stored["last_reconciled_at"])
        self.assertTrue(
            all(
                stored["orders"][order_id]["status"] == "FINISHED"
                for order_id in old_order_ids
            )
        )

    async def test_real_entry_is_rejected_when_four_percent_reserve_would_be_used(self):
        self.gate.account["available"] = "519.99"

        with self.assertRaises(ExecutionRejected):
            await self.executor.execute_many(parse_record(MESSAGES[41]))

        orders = [data for name, data in self.gate.calls if name == "create_futures_order"]
        self.assertEqual([], orders)

    async def test_real_concurrent_plans_cannot_exceed_shared_capital(self):
        await self.executor.execute_many(parse_record(MESSAGES[1068]))

        with self.assertRaises(ExecutionRejected):
            await self.executor.execute_many((replace(
                parse_record(MESSAGES[1068])[0], signal_id=40, source_message_id=40,
                symbols=("ETHUSDT",),
            ),))

    async def test_real_reply_cancel_only_cancels_stored_entry_orders(self):
        await self.executor.execute_many(parse_record(MESSAGES[148]))
        result = await self.executor.execute_many(parse_record(MESSAGES[151]))

        cancel_calls = [data for name, data in self.gate.calls if name == "cancel_futures_order"]
        self.assertEqual(12, len(cancel_calls))
        self.assertEqual("executed", result[0].status)
        self.assertEqual("CANCELLED", self.state.get_signal(148)["status"])
        self.assertEqual([], self.state.open_orders(signal_id=148, kinds=("ENTRY",)))

    async def test_real_reply_message_closes_the_referenced_signal(self):
        await self.executor.execute_many(parse_record(MESSAGES[814]))
        self.gate.positions["BTCUSDT"] = {
            "size": "10",
            "entry_price": "68000",
            "mark_price": "69000",
        }

        result = await self.executor.execute_many(parse_record(MESSAGES[817]))

        market_orders = [
            data
            for name, data in self.gate.calls
            if name == "create_futures_order" and data["price"] == 0
        ]
        self.assertEqual(1, len(market_orders))
        self.assertEqual(0, market_orders[0]["size"])
        self.assertTrue(market_orders[0]["close"])
        self.assertTrue(market_orders[0]["reduce_only"])
        self.assertEqual("CLOSED", self.state.get_signal(814)["status"])
        self.assertEqual("executed", result[0].status)

    async def test_market_stop_closes_long_and_short_btc_before_cancelling_bot_orders(self):
        for side, size in ((Side.LONG, "10"), (Side.SHORT, "-10")):
            with self.subTest(side=side):
                gate = FakeGate()
                state = StateStore(Path(self.temp.name) / f"stop-{side.value}.json")
                executor = ActionExecutor(gate, state, self.executor.config)
                entry = replace(self.five_leg_actions()[0], side=side)
                await executor.execute_many((entry,))
                gate.positions["BTCUSDT"] = {
                    "size": size, "entry_price": "80000", "mark_price": "80000",
                }
                gate.positions["ETHUSDT"] = {
                    "size": "20", "entry_price": "2000", "mark_price": "2000",
                }
                await executor.execute_many(parse_record({"id": 3000, "text": "비트 손절가 78000"}))
                await executor.execute_many(parse_record({"id": 3001, "text": "비트 익절가 82000"}))
                state.add_order("eth-entry", None, "ETHUSDT", "ENTRY", "eth-entry")
                gate.open_futures_orders["ETHUSDT"]["eth-entry"] = {"id": "eth-entry"}
                gate.calls.clear()

                actions = parse_record({"id": 3002, "text": "비트 시장가 손절 ㄱㄱㄱ"})
                result = await executor.execute_many(actions)

                self.assertEqual("executed", result[0].status)
                mutations = [(name, data) for name, data in gate.calls if name in {
                    "cancel_futures_order", "cancel_price_order", "create_futures_order",
                }]
                self.assertEqual(20, sum(name == "cancel_futures_order" for name, _ in mutations))
                self.assertEqual(2, sum(name == "cancel_price_order" for name, _ in mutations))
                self.assertEqual(1, sum(name == "create_futures_order" for name, _ in mutations))
                self.assertEqual("create_futures_order", mutations[0][0])
                order = mutations[0][1]
                self.assertEqual("BTCUSDT", order["symbol"])
                self.assertEqual(0, order["size"])
                self.assertEqual(Decimal("0"), order["price"])
                self.assertEqual("ioc", order["tif"])
                self.assertTrue(order["close"])
                self.assertTrue(order["reduce_only"])
                self.assertEqual("0", gate.positions["BTCUSDT"]["size"])
                self.assertEqual("20", gate.positions["ETHUSDT"]["size"])
                self.assertEqual([], state.open_orders(symbols=("BTCUSDT",)))
                self.assertEqual(1, len(state.open_orders(symbols=("ETHUSDT",))))
                self.assertIn("eth-entry", gate.open_futures_orders["ETHUSDT"])
                self.assertEqual("CLOSED", state.get_signal(2000)["status"])
                gate.calls.clear()
                repeated = await executor.execute_many(actions)
                self.assertEqual("duplicate", repeated[0].status)
                self.assertEqual([], gate.calls)
                state.close()

    async def test_market_stop_without_btc_position_does_not_place_orders(self):
        self.gate.positions["ETHUSDT"]["size"] = "20"
        result = await self.executor.execute_many(parse_record({
            "id": 3002, "text": "비트 시장가 손절 ㄱㄱㄱ",
        }))
        self.assertEqual("executed", result[0].status)
        self.assertEqual("closed 0 positions", result[0].detail)
        self.assertEqual([], self.gate.calls)
        self.assertEqual("20", self.gate.positions["ETHUSDT"]["size"])

    async def test_message_1229_halves_btc_then_sets_breakeven_without_touching_eth(self):
        self.gate.positions["BTCUSDT"] = {
            "size": "10", "entry_price": "80000", "mark_price": "81000",
        }
        self.gate.positions["ETHUSDT"] = {
            "size": "20", "entry_price": "2000", "mark_price": "2100",
        }
        actions = parse_record({"id": 1229, "text": "비트 반익반본 ㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱㄱ"})

        results = await self.executor.execute_many(actions)

        mutations = [
            (name, data) for name, data in self.gate.calls
            if name in {"create_futures_order", "create_price_order"}
        ]
        self.assertEqual(
            ["create_futures_order", "create_price_order"],
            [name for name, _ in mutations],
        )
        market_order, trigger = [data for _, data in mutations]
        self.assertEqual("BTCUSDT", market_order["symbol"])
        self.assertEqual(-5, market_order["size"])
        self.assertEqual(Decimal("0"), market_order["price"])
        self.assertEqual("ioc", market_order["tif"])
        self.assertTrue(market_order["reduce_only"])
        self.assertFalse(market_order["close"])
        self.assertEqual("BTCUSDT", trigger["symbol"])
        self.assertEqual(Decimal("5"), trigger["position_size"])
        self.assertEqual(Decimal("80000"), trigger["trigger_price"])
        self.assertEqual(2, trigger["rule"])
        self.assertEqual("5", self.gate.positions["BTCUSDT"]["size"])
        self.assertEqual("20", self.gate.positions["ETHUSDT"]["size"])
        self.assertEqual(["executed", "executed"], [result.status for result in results])

    async def test_real_partial_take_profit_then_moves_stop_to_breakeven(self):
        await self.executor.execute_many(parse_record(MESSAGES[1068]))
        self.gate.positions["BTCUSDT"] = {
            "size": "10",
            "entry_price": "80000",
            "mark_price": "81000",
        }

        results = await self.executor.execute_many(parse_record(MESSAGES[1076]))

        market_orders = [
            data
            for name, data in self.gate.calls
            if name == "create_futures_order" and data["price"] == 0
        ]
        triggers = [data for name, data in self.gate.calls if name == "create_price_order"]
        self.assertEqual(-5, market_orders[-1]["size"])
        self.assertFalse(market_orders[-1]["close"])
        self.assertEqual(Decimal("80000"), triggers[-1]["trigger_price"])
        self.assertEqual(2, triggers[-1]["rule"])
        self.assertEqual(["executed", "executed"], [result.status for result in results])


if __name__ == "__main__":
    unittest.main()
