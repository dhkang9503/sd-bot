"""Translate parser actions into guarded Gate.io futures operations."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from dataclasses import dataclass, replace
from decimal import Decimal, ROUND_DOWN, ROUND_HALF_UP
from fractions import Fraction
from typing import Any, Protocol

from .gateio_client import ContractSpec, GateIOError
from .state_store import StateStore, action_json
from .entry_amendment import EntryAmender, entry_policy
from .market_exit import MarketExiter
from .trading_message_parser import (
    Action,
    ActionType,
    PriceMode,
    Side,
    TargetKind,
)


LOGGER = logging.getLogger(__name__)
SUPPORTED_SYMBOLS = ("BTCUSDT", "ETHUSDT")
FIVE_LEG_EXECUTION_WEIGHTS = {
    1: Decimal("20"),
    2: Decimal("25"),
    3: Decimal("20"),
    4: Decimal("20"),
    5: Decimal("15"),
}


def _execution_leverage(leverage: int | None) -> int | None:
    return 12 if leverage == 10 else leverage


def _is_five_equal_entry_plan(action: Action) -> bool:
    return (
        len(action.entries) == 5
        and {leg.step for leg in action.entries} == set(FIVE_LEG_EXECUTION_WEIGHTS)
        and all(leg.weight_pct == Decimal("20") for leg in action.entries)
    )


def _execution_entry_plan(action: Action) -> Action:
    """Override only a complete five-step plan with 20% on every step."""
    if _is_five_equal_entry_plan(action):
        return replace(
            action,
            entries=tuple(
                replace(leg, weight_pct=FIVE_LEG_EXECUTION_WEIGHTS[leg.step])
                for leg in action.entries
            ),
        )
    return action


class ExecutionRejected(RuntimeError):
    """Raised when an action is valid but unsafe or ambiguous to execute."""


class Gateway(Protocol):
    async def get_contract(self, symbol: str) -> ContractSpec: ...

    async def get_account(self) -> dict[str, Any]: ...

    async def set_leverage(
        self, symbol: str, leverage: int, margin_mode: str = "cross"
    ) -> Any: ...

    async def get_position(self, symbol: str) -> dict[str, Any]: ...

    async def get_open_futures_orders(
        self, symbol: str
    ) -> list[dict[str, Any]]: ...

    async def get_open_price_orders(
        self, symbol: str
    ) -> list[dict[str, Any]]: ...

    async def get_futures_order(self, order_id: str) -> dict[str, Any]: ...

    async def create_futures_order(self, **kwargs: Any) -> dict[str, Any]: ...

    async def cancel_futures_order(self, order_id: str) -> Any: ...

    async def create_price_order(self, **kwargs: Any) -> dict[str, Any]: ...

    async def cancel_price_order(self, order_id: str) -> Any: ...


@dataclass(frozen=True)
class ExecutionConfig:
    live_trading: bool
    margin_reserve_pct: Decimal
    max_leverage: int
    grid_points: int
    margin_mode: str
    duplicate_window_seconds: int
    trigger_expiration_seconds: int
    first_order_weight_pct: Decimal = Decimal("25")

    def __post_init__(self) -> None:
        if self.grid_points <= 0:
            raise ValueError("grid_points must be positive")
        if not self.first_order_weight_pct.is_finite() or not 0 <= self.first_order_weight_pct <= 100:
            raise ValueError("first_order_weight_pct must be between 0 and 100")

@dataclass(frozen=True)
class ExecutionResult:
    action_type: ActionType
    status: str
    detail: str


def _decimal_field(record: dict[str, Any], name: str) -> Decimal:
    return Decimal(str(record.get(name) or "0"))


def _order_ids(orders: list[dict[str, Any]]) -> set[str]:
    result: set[str] = set()
    for order in orders:
        order_id = order.get("id_string") or order.get("id")
        if order_id is not None:
            result.add(str(order_id))
    return result


def _round_price(price: Decimal, step: Decimal) -> Decimal:
    if step <= 0:
        return price
    return (price / step).to_integral_value(rounding=ROUND_HALF_UP) * step


def _grid(low: Decimal, high: Decimal, count: int, step: Decimal) -> tuple[Decimal, ...]:
    bottom, top = sorted((low, high))
    if count <= 1 or bottom == top:
        return (_round_price((bottom + top) / 2, step),)
    distance = (top - bottom) / Decimal(count - 1)
    prices = [_round_price(bottom + distance * index, step) for index in range(count)]
    return tuple(dict.fromkeys(prices))


def _entry_grid_allocations(
    low: Decimal,
    high: Decimal,
    count: int,
    step: Decimal,
    side: Side,
    first_order_weight_pct: Decimal,
) -> tuple[tuple[Decimal, Fraction], ...]:
    """Return tick-rounded prices and exact shares of a leg's notional allocation."""
    bottom, top = sorted((low, high))
    if count <= 2 or bottom == top:
        prices = _grid(bottom, top, count, step)
        return tuple((price, Fraction(1, len(prices))) for price in prices)

    distance = (top - bottom) / Decimal(count - 1)
    first_index = count - 1 if side is Side.LONG else 0
    first_share = Fraction(first_order_weight_pct) / 100
    other_share = (1 - first_share) / (count - 1)
    allocations: dict[Decimal, Fraction] = {}
    for index in range(count):
        price = _round_price(bottom + distance * index, step)
        if index == first_index:
            share = first_share
        else:
            share = other_share
        # Merge shares of grid points that tick rounding maps to one price.
        allocations[price] = allocations.get(price, Fraction(0)) + share
    return tuple(allocations.items())


class ActionExecutor:
    def __init__(self, gateway: Gateway, state: StateStore, config: ExecutionConfig):
        self.gateway = gateway
        self.state = state
        self.config = config
        # Telegram can deliver a new-message event and an edit nearly together.
        # Serial execution keeps cancellation, closing, and replacement atomic here.
        self._lock = asyncio.Lock()

    async def execute_many(
        self, actions: tuple[Action, ...], *, restore_entry: bool = False,
    ) -> list[ExecutionResult]:
        results: list[ExecutionResult] = []
        async with self._lock:
            reconciled = False
            completed_actions: set[str] = set()
            for index, action in enumerate(actions):
                # A market exit must not wait for listing every open grid order.
                if (self.config.live_trading and not reconciled and action.type not in {
                    ActionType.NOOP, ActionType.REVIEW_REQUIRED, ActionType.CLOSE_MARKET,
                }):
                    await self._reconcile_exchange_state()
                    reconciled = True
                results.append(await self._execute_locked(
                    action, restore_entry=restore_entry, following_actions=actions[index + 1:],
                ))
                completed_actions.add(hashlib.sha256(action_json(action).encode()).hexdigest())
            for fingerprint, journal in self.state.market_exits().items():
                followups = {hashlib.sha256(
                    json.dumps(record, sort_keys=True, ensure_ascii=False).encode()
                ).hexdigest() for record in journal["followups"]}
                if all(target["done"] for target in journal["targets"]) and followups <= completed_actions:
                    self.state.save_market_exit(fingerprint, None)
        return results

    async def resume_market_exits(self) -> None:
        if not self.config.live_trading:
            return
        async with self._lock:
            for fingerprint, journal in self.state.market_exits().items():
                try:
                    await MarketExiter(self).run(fingerprint, journal, recovering=True)
                except Exception:
                    LOGGER.exception("market exit recovery requires review fingerprint=%s", fingerprint)

    async def resume_entry_amendments(self) -> None:
        if not self.config.live_trading or not self.state.entry_amendments():
            return
        async with self._lock:
            await self._reconcile_exchange_state()
            for signal_id in self.state.entry_amendments():
                try:
                    await EntryAmender(self).resume(int(signal_id))
                except Exception:
                    LOGGER.exception("entry amendment recovery requires review signal=%s", signal_id)

    async def _reconcile_exchange_state(self) -> None:
        async def load_symbol(
            symbol: str,
        ) -> tuple[str, dict[str, Any], list[dict[str, Any]], list[dict[str, Any]]]:
            position, futures_orders, price_orders = await asyncio.gather(
                self.gateway.get_position(symbol),
                self.gateway.get_open_futures_orders(symbol),
                self.gateway.get_open_price_orders(symbol),
            )
            return symbol, position, futures_orders, price_orders

        snapshots = await asyncio.gather(
            *(load_symbol(symbol) for symbol in SUPPORTED_SYMBOLS)
        )
        positions: dict[str, dict[str, Any]] = {}
        open_futures_order_ids: set[str] = set()
        open_price_order_ids: set[str] = set()
        for symbol, position, futures_orders, price_orders in snapshots:
            positions[symbol] = position
            open_futures_order_ids.update(_order_ids(futures_orders))
            open_price_order_ids.update(_order_ids(price_orders))
            by_id = {str(order.get("id_string") or order.get("id")): order for order in futures_orders}
            for stored in self.state.open_orders(symbols=(symbol,), kinds=("ENTRY",)):
                snapshot = by_id.get(str(stored.get("gate_order_id")))
                if snapshot is not None:
                    self.state.observe_entry_order(stored["local_id"], snapshot)

        summary = self.state.reconcile_exchange(
            positions=positions,
            open_futures_order_ids=open_futures_order_ids,
            open_price_order_ids=open_price_order_ids,
        )
        LOGGER.info(
            "exchange state reconciled positions=%s open_futures_orders=%s "
            "open_price_orders=%s finished_orders=%s closed_signals=%s",
            {symbol: position.get("size", "0") for symbol, position in positions.items()},
            len(open_futures_order_ids),
            len(open_price_order_ids),
            summary["finished_orders"],
            summary["closed_signals"],
        )

    async def _execute_locked(
        self, action: Action, *, restore_entry: bool = False,
        following_actions: tuple[Action, ...] = (),
    ) -> ExecutionResult:
        if action.type is ActionType.NOOP:
            return ExecutionResult(action.type, "ignored", action.reason or "noop")
        if action.type is ActionType.REVIEW_REQUIRED:
            LOGGER.warning(
                "manual review required message=%s reason=%s",
                action.source_message_id,
                action.reason,
            )
            return ExecutionResult(action.type, "review", action.reason or "review required")

        fingerprint = hashlib.sha256(action_json(action).encode("utf-8")).hexdigest()
        recovering_entry = restore_entry and action.type is ActionType.UPSERT_ENTRY_PLAN
        if not recovering_entry and self.state.is_recent_action(
            fingerprint, self.config.duplicate_window_seconds
        ):
            return ExecutionResult(action.type, "duplicate", "recent duplicate action")

        if action.type is ActionType.UPSERT_ENTRY_PLAN:
            result = await self._upsert_entry(action, restore_entry=restore_entry)
        elif action.type is ActionType.CANCEL_ENTRY_PLAN:
            result = await self._cancel_entry(action)
        elif action.type is ActionType.CLOSE_MARKET:
            result = await self._close_market(action, following_actions=following_actions)
        elif action.type in {ActionType.SET_STOP, ActionType.SET_TAKE_PROFIT}:
            result = await self._set_trigger(action)
        else:  # pragma: no cover - protects future enum additions
            raise ExecutionRejected(f"unsupported action type: {action.type}")

        self.state.remember_action(fingerprint)
        return result

    async def _upsert_entry(self, action: Action, *, restore_entry: bool = False) -> ExecutionResult:
        if (
            action.signal_id is None
            or len(action.symbols) != 1
            or action.side is None
            or action.leverage is None
            or not action.entries
        ):
            raise ExecutionRejected("entry action is incomplete")
        symbol = action.symbols[0]
        if symbol not in SUPPORTED_SYMBOLS:
            raise ExecutionRejected(f"unsupported symbol: {symbol}")
        source_action = action
        previous = self.state.get_signal(action.signal_id)
        action = _execution_entry_plan(action)
        leverage = _execution_leverage(action.leverage)
        # Plans already placed at 10x keep their leverage on price/weight edits.
        # New plans and deliberate restoration after termination use 12x.
        if (source_action.leverage == 10 and previous and previous["leverage"] == 10
                and previous["status"] in {"ACTIVE", "PARTIAL"}
                and previous.get("account_total_at_entry") is not None):
            leverage = 10
        action = replace(action, leverage=leverage)
        if not 1 <= action.leverage <= self.config.max_leverage:
            raise ExecutionRejected(
                f"leverage {action.leverage} exceeds configured limit "
                f"{self.config.max_leverage}"
            )
        LOGGER.info("entry leverage signal=%s source_leverage=%s execution_leverage=%s",
                    action.signal_id, source_action.leverage, action.leverage)
        LOGGER.info(
            "entry weights signal=%s source_weights=%s execution_weights=%s",
            action.signal_id,
            {leg.step: str(leg.weight_pct) for leg in source_action.entries},
            {leg.step: str(leg.weight_pct) for leg in action.entries},
        )
        requested_allocation = sum(
            (leg.weight_pct for leg in action.entries), Decimal("0")
        )
        plan_json = action_json(action)
        first_weight = (
            str(self.config.first_order_weight_pct.normalize())
            if self.config.grid_points >= 3 else "uniform"
        )
        plan_json += f"|ENTRY_GRID:{self.config.grid_points}:{first_weight}"
        plan_hash = hashlib.sha256(plan_json.encode("utf-8")).hexdigest()
        if any(target["symbol"] == symbol
               for journal in self.state.market_exits().values() for target in journal["targets"]):
            raise ExecutionRejected("market exit is pending; finish it before entering again")
        if previous and not restore_entry and (
            previous.get("entry_edit_disabled")
            or (previous.get("account_total_at_entry") is not None
                and previous["status"] in {"CLOSED", "CANCELLED"})
        ):
            raise ExecutionRejected("entry plan was cancelled by an exit or already terminated")
        pending = self.state.entry_amendments()
        if (previous and previous.get("last_entry_revision_hash", previous["plan_hash"]) == plan_hash
                and previous["status"] in {"ACTIVE", "PARTIAL"}
                and not previous.get("entry_edit_disabled")
                and str(action.signal_id) not in pending):
            return ExecutionResult(action.type, "unchanged", f"signal {action.signal_id}")

        if (self.config.live_trading and previous and previous["status"] in {"ACTIVE", "PARTIAL"}
                and not previous.get("entry_edit_disabled")
                and previous.get("account_total_at_entry") is not None):
            detail = await EntryAmender(self).amend(action, plan_hash)
            return ExecutionResult(action.type, "executed", detail)
        if pending:
            raise ExecutionRejected("entry replacement is pending; resolve it before a new entry plan")
        if requested_allocation > 100:
            raise ExecutionRejected("entry weights exceed 100%")

        active = self.state.active_signal_for_symbol(symbol)
        if active and active["signal_id"] != action.signal_id:
            raise ExecutionRejected(
                "another entry plan is active for the same symbol: "
                f"signal={active['signal_id']} symbol={active['symbol']}"
            )

        other_allocation = sum(
            (
                Decimal(str(signal.get("allocation_pct", "100")))
                for signal in self.state.active_signals()
                if signal["signal_id"] != action.signal_id
            ),
            Decimal("0"),
        )
        if other_allocation + requested_allocation > 100:
            raise ExecutionRejected(
                "combined BTC/ETH entry allocation exceeds shared capital: "
                f"active={other_allocation}% requested={requested_allocation}%"
            )

        if not self.config.live_trading:
            self.state.upsert_signal(action, plan_hash, source_leverage=source_action.leverage)
            LOGGER.info(
                "DRY-RUN entry signal=%s symbol=%s side=%s leverage=%sx",
                action.signal_id,
                symbol,
                action.side.value,
                action.leverage,
            )
            return ExecutionResult(action.type, "dry-run", f"signal {action.signal_id}")

        position = await self.gateway.get_position(symbol)
        if _decimal_field(position, "size") != 0:
            raise ExecutionRejected(
                f"entry blocked because {symbol} already has an open position"
            )

        spec = await self.gateway.get_contract(symbol)
        if spec.max_leverage > 0 and Decimal(action.leverage) > spec.max_leverage:
            raise ExecutionRejected(
                f"leverage {action.leverage} exceeds Gate contract limit "
                f"{spec.max_leverage}"
            )

        # Replace any bot-owned unfilled orders. This also cleans up a partial
        # first attempt that failed before the signal row was committed.
        await self._cancel_stored_orders(
            signal_id=action.signal_id, symbols=(symbol,), kinds=("ENTRY",)
        )

        await self.gateway.set_leverage(
            symbol, action.leverage, margin_mode=self.config.margin_mode
        )
        account = await self.gateway.get_account()
        account_total = _decimal_field(account, "total")
        account_available = _decimal_field(account, "available")
        if account_total <= 0:
            raise ExecutionRejected("Gate futures account total balance is not positive")
        if account_available < 0:
            raise ExecutionRejected("Gate futures account available balance is negative")

        reserve = (
            account_total * self.config.margin_reserve_pct / Decimal("100")
        )
        usable_capital = account_total - reserve
        requested_margin = (
            usable_capital * requested_allocation / Decimal("100")
        )
        spendable_available = max(Decimal("0"), account_available - reserve)
        if requested_margin > spendable_available:
            raise ExecutionRejected(
                "insufficient available balance while preserving reserve: "
                f"total={account_total} available={account_available} "
                f"reserve={reserve} requested={requested_margin}"
            )
        LOGGER.info(
            "entry sizing signal=%s account_total=%s available=%s reserve=%s "
            "requested_margin=%s",
            action.signal_id,
            account_total,
            account_available,
            reserve,
            requested_margin,
        )

        order_count = await self._place_entry_grid(
            action, spec, plan_hash, usable_capital,
        )
        if order_count == 0:
            raise ExecutionRejected(
                "configured capital is too small for Gate's minimum contract size"
            )
        self.state.upsert_signal(
            action,
            plan_hash,
            account_total=account_total,
            planned_margin=requested_margin,
            sizing_capital=usable_capital,
            entry_policy=entry_policy(self.config),
            source_leverage=source_action.leverage,
        )
        return ExecutionResult(action.type, "executed", f"placed {order_count} entry orders")

    async def _place_entry_grid(
        self,
        action: Action,
        spec: ContractSpec,
        plan_hash: str,
        usable_capital: Decimal,
    ) -> int:
        assert action.signal_id is not None
        assert action.leverage is not None
        assert action.side is not None
        symbol = action.symbols[0]
        direction = 1 if action.side is Side.LONG else -1
        placed = 0

        for leg in action.entries:
            allocations = _entry_grid_allocations(
                leg.low, leg.high, self.config.grid_points, spec.price_step,
                action.side, self.config.first_order_weight_pct,
            )
            leg_notional = (
                usable_capital
                * leg.weight_pct
                / Decimal("100")
                * Decimal(action.leverage)
            )
            minimum = int(spec.min_size.to_integral_value(rounding=ROUND_DOWN))
            LOGGER.info(
                "entry grid signal=%s step=%s side=%s allocations=%s",
                action.signal_id, leg.step, action.side.value,
                [{"price": str(price), "share_pct": str(Decimal(share.numerator) * 100 / share.denominator)}
                 for price, share in allocations],
            )
            for index, (price, share) in enumerate(allocations):
                raw_quantity = (
                    Fraction(leg_notional) * share
                    / (Fraction(price) * Fraction(spec.quanto_multiplier))
                )
                quantity = raw_quantity.numerator // raw_quantity.denominator
                if quantity < max(1, minimum):
                    LOGGER.warning(
                        "entry point skipped below minimum signal=%s step=%s price=%s",
                        action.signal_id,
                        leg.step,
                        price,
                    )
                    continue
                local_id = (
                    f"sd{action.signal_id}l{leg.step}g{index}{plan_hash[:5]}"
                )[:26]
                response = await self.gateway.create_futures_order(
                    symbol=symbol,
                    size=direction * quantity,
                    price=price,
                    tif="gtc",
                    text=f"t-{local_id}",
                    reduce_only=False,
                    close=False,
                    margin_mode=self.config.margin_mode,
                    take_profit=action.take_profit,
                    stop_loss=action.stop_loss,
                )
                self.state.add_order(
                    local_id,
                    action.signal_id,
                    symbol,
                    "ENTRY",
                    response.get("id_string") or response.get("id"),
                    step=leg.step, grid_index=index, size=direction * quantity,
                    price=str(price),
                    take_profit=str(action.take_profit) if action.take_profit else None,
                    stop_loss=str(action.stop_loss) if action.stop_loss else None,
                )
                self.state.observe_entry_order(local_id, response)
                placed += 1
        return placed

    async def _cancel_entry(self, action: Action) -> ExecutionResult:
        symbols = await self._resolve_symbols(action, require_position=False)
        if not self.config.live_trading:
            self._mark_signals(symbols, action.signal_id, "CANCELLED")
            return ExecutionResult(action.type, "dry-run", ",".join(symbols) or "no target")

        for signal in self.state.active_signals():
            if signal["symbol"] in symbols and (action.signal_id is None or signal["signal_id"] == action.signal_id):
                self.state.patch_signal(signal["signal_id"], entry_edit_disabled=True)
                await EntryAmender(self).abandon(signal["signal_id"])
        count = await self._cancel_stored_orders(
            signal_id=action.signal_id, symbols=symbols, kinds=("ENTRY",)
        )
        self._mark_signals(symbols, action.signal_id, "CANCELLED")
        return ExecutionResult(action.type, "executed", f"cancelled {count} entry orders")

    async def _close_market(self, action: Action, *, following_actions: tuple[Action, ...] = ()) -> ExecutionResult:
        # A market exit ends the entry plan even if its limits never filled.
        # ALL_ACTIVE historically also closes live supported positions without
        # stored signals. Preserve that scope while including pending plans.
        symbols = await self._resolve_symbols(action, require_position=False)
        if action.target is TargetKind.ALL_ACTIVE:
            symbols = SUPPORTED_SYMBOLS
        fraction = action.fraction or Decimal("1")
        if fraction <= 0 or fraction > 1:
            raise ExecutionRejected(f"invalid close fraction: {fraction}")
        if not self.config.live_trading:
            if action.signal_id is not None:
                self.state.patch_signal(action.signal_id, entry_edit_disabled=True)
            else:
                for signal in self.state.active_signals():
                    if signal["symbol"] in symbols:
                        self.state.patch_signal(signal["signal_id"], entry_edit_disabled=True)
            if fraction >= 1:
                self._mark_signals(symbols, action.signal_id, "CLOSED")
            else:
                self._mark_signals(symbols, action.signal_id, "PARTIAL")
            return ExecutionResult(action.type, "dry-run", ",".join(symbols) or "no position")

        exiter = MarketExiter(self)
        fingerprint, journal, recovering = await exiter.prepare(action, symbols, following_actions)
        detail = await exiter.run(fingerprint, journal, recovering=recovering)
        return ExecutionResult(action.type, "executed", detail)

    async def _set_trigger(self, action: Action) -> ExecutionResult:
        symbols = await self._resolve_symbols(action, require_position=True)
        if not symbols:
            return ExecutionResult(action.type, "ignored", "no matching position")
        if action.price_mode is PriceMode.FIXED and len(symbols) != 1:
            raise ExecutionRejected("one fixed trigger price cannot target multiple positions")
        if action.price_mode is not PriceMode.BREAKEVEN and action.price is None:
            raise ExecutionRejected("trigger action has no price")
        if not self.config.live_trading:
            return ExecutionResult(action.type, "dry-run", ",".join(symbols))

        kind = "STOP" if action.type is ActionType.SET_STOP else "TP"
        placed = 0
        for symbol in symbols:
            position = await self.gateway.get_position(symbol)
            size = _decimal_field(position, "size")
            if size == 0:
                continue
            trigger_price = (
                _decimal_field(position, "entry_price")
                if action.price_mode is PriceMode.BREAKEVEN
                else action.price
            )
            assert trigger_price is not None
            if trigger_price <= 0:
                raise ExecutionRejected(f"invalid {kind} trigger price for {symbol}")
            mark_price = _decimal_field(position, "mark_price")
            if mark_price <= 0:
                raise ExecutionRejected(f"missing mark price for {symbol}")
            rule = 1 if trigger_price >= mark_price else 2

            await self._cancel_stored_orders(
                signal_id=action.signal_id, symbols=(symbol,), kinds=(kind,)
            )
            local_id = f"sd{kind.lower()}{action.source_message_id or 0}{symbol[:3]}"[:26]
            response = await self.gateway.create_price_order(
                symbol=symbol,
                position_size=size,
                trigger_price=trigger_price,
                fraction=action.fraction or Decimal("1"),
                text=f"t-{local_id}",
                margin_mode=self.config.margin_mode,
                expiration=self.config.trigger_expiration_seconds,
                rule=rule,
            )
            active = self.state.active_signal_for_symbol(symbol)
            signal_id = action.signal_id or (active["signal_id"] if active else None)
            self.state.add_order(
                local_id,
                signal_id,
                symbol,
                kind,
                response.get("id_string") or response.get("id"),
            )
            placed += 1
        return ExecutionResult(action.type, "executed", f"placed {placed} {kind} orders")

    async def _resolve_symbols(
        self, action: Action, *, require_position: bool
    ) -> tuple[str, ...]:
        if action.target is TargetKind.SIGNAL:
            if action.signal_id is None:
                raise ExecutionRejected("signal target has no signal id")
            signal = self.state.get_signal(action.signal_id)
            if signal is None:
                raise ExecutionRejected(f"unknown signal id: {action.signal_id}")
            if action.symbols and signal["symbol"] not in action.symbols:
                raise ExecutionRejected("reply target conflicts with explicit symbol")
            symbols = (str(signal["symbol"]),)
        elif action.target is TargetKind.SYMBOLS:
            symbols = tuple(symbol for symbol in action.symbols if symbol in SUPPORTED_SYMBOLS)
        else:
            symbols = tuple(
                symbol
                for symbol in SUPPORTED_SYMBOLS
                if self.state.active_signal_for_symbol(symbol) is not None
            )

        if self.config.live_trading and require_position:
            with_positions: list[str] = []
            candidates = symbols if action.target is not TargetKind.ALL_ACTIVE else SUPPORTED_SYMBOLS
            for symbol in candidates:
                position = await self.gateway.get_position(symbol)
                if _decimal_field(position, "size") != 0:
                    with_positions.append(symbol)
            symbols = tuple(with_positions)
        return symbols

    async def _cancel_stored_orders(
        self,
        *,
        signal_id: int | None,
        symbols: tuple[str, ...],
        kinds: tuple[str, ...],
        errors: list[Exception] | None = None,
    ) -> int:
        orders = self.state.open_orders(
            signal_id=signal_id, symbols=symbols or None, kinds=kinds
        )
        cancelled = 0
        for order in orders:
            gate_order_id = order["gate_order_id"]
            if gate_order_id:
                try:
                    if order["kind"] in {"STOP", "TP"}:
                        await self.gateway.cancel_price_order(gate_order_id)
                    else:
                        response = await self.gateway.cancel_futures_order(gate_order_id)
                        if order["kind"] == "ENTRY" and isinstance(response, dict):
                            self.state.observe_entry_order(order["local_id"], response)
                except GateIOError as exc:
                    if exc.status != 404 and exc.label not in {
                        "ORDER_NOT_FOUND",
                        "ORDER_FINISHED",
                    }:
                        if errors is None:
                            raise
                        errors.append(exc)
                        LOGGER.exception("exit order cancellation failed local_id=%s", order["local_id"])
                        continue
                except Exception as exc:
                    if errors is None:
                        raise
                    errors.append(exc)
                    LOGGER.exception("exit order cancellation failed local_id=%s", order["local_id"])
                    continue
            self.state.close_order(order["local_id"])
            cancelled += 1
        return cancelled

    def _mark_signals(
        self, symbols: tuple[str, ...], signal_id: int | None, status: str
    ) -> None:
        if signal_id is not None and self.state.get_signal(signal_id):
            self.state.set_signal_status(signal_id, status)
            return
        for symbol in symbols:
            self.state.set_symbol_signals_status(symbol, status)
