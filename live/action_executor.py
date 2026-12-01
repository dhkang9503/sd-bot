"""Translate parser actions into exchange-neutral guarded futures operations."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from dataclasses import dataclass, replace
from decimal import Decimal, ROUND_DOWN, ROUND_HALF_UP
from fractions import Fraction
from typing import Any, Protocol

from .exchange import ContractSpec, ExchangeError
from .state_store import StateStore, action_json
from .entry_amendment import EntryAmender, entry_policy
from .market_exit import MarketExiter, PARTIAL_PROFIT_GUARD_SKIPPED
from .entry_submission import EntrySubmission
from .trigger_submission import TriggerSubmission
from .logging_setup import event, job_context
from .profit_transfer import ProfitTransfer
from .net_breakeven import net_exit_price
from .trading_message_parser import (
    Action,
    ActionType,
    ENTRY_REPLY_STOP_REASON,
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

    async def find_price_order(self, symbol: str, text: str) -> dict[str, Any]: ...


@dataclass(frozen=True)
class ExecutionConfig:
    live_trading: bool
    margin_reserve_pct: Decimal
    max_leverage: int
    grid_points: int
    margin_mode: str
    duplicate_window_seconds: int
    trigger_expiration_seconds: int
    order_headroom: int = 0
    profit_transfer_enabled: bool = False
    profit_transfer_pct: Decimal = Decimal('50')
    profit_transfer_basis: str = 'high_water'

    def __post_init__(self) -> None:
        if self.grid_points <= 0:
            raise ValueError("grid_points must be positive")
        if not self.profit_transfer_pct.is_finite() or not 0 < self.profit_transfer_pct <= 100:
            raise ValueError('profit_transfer_pct must be above 0 and at most 100')
        if self.profit_transfer_basis not in {'position', 'high_water'}:
            raise ValueError('invalid profit transfer basis')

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
    low: Decimal, high: Decimal, count: int, step: Decimal,
    side: Side, *_removed_weight: Any,
) -> tuple[tuple[Decimal, Fraction], ...]:
    """Always equal notional shares; merge tick collisions without losing funds."""
    bottom, top = sorted((low, high))
    if count <= 1 or bottom == top:
        return ((_round_price((bottom + top) / 2, step), Fraction(1)),)
    allocations: dict[Decimal, Fraction] = {}
    for index in range(count):
        price = _round_price(bottom + (top - bottom) * index / (count - 1), step)
        allocations[price] = allocations.get(price, Fraction(0)) + Fraction(1, count)
    return tuple(allocations.items())


class ActionExecutor:
    def __init__(self, gateway: Gateway, state: StateStore, config: ExecutionConfig):
        self.gateway = gateway
        self.state = state
        self.config = config
        # Telegram can deliver a new-message event and an edit nearly together.
        # Serial execution keeps cancellation, closing, and replacement atomic here.
        self._lock = asyncio.Lock()
        self.checkpoint = None
        self.profit = ProfitTransfer(self)

    async def maintain_profit_transfers(self) -> None:
        if self.profit.enabled:
            async with self._lock:
                await self.profit.tick()

    async def entry_checkpoint(self, signal_id: int, symbol: str) -> None:
        if self.checkpoint is not None:
            await self.checkpoint(signal_id, symbol)

    async def check_order_capacity(self, symbol: str, spec: ContractSpec, count: int) -> None:
        if not spec.orders_limit or count == 0:
            return
        existing = await self.gateway.get_open_futures_orders(symbol)
        allowed = spec.orders_limit - self.config.order_headroom
        event('ORDER_CAPACITY', symbol=symbol, existing=len(existing), requested=count,
              limit=spec.orders_limit, headroom=self.config.order_headroom)
        if len(existing) + count > allowed:
            raise ExecutionRejected(f'pending order limit: existing={len(existing)} requested={count} allowed={allowed}')

    async def resume_entry_submissions(self) -> None:
        if self.config.live_trading:
            async with self._lock:
                for signal_id in self.state.entry_submissions():
                    await EntrySubmission(self).resume(int(signal_id))

    async def execute_many(
        self, actions: tuple[Action, ...], *, restore_entry: bool = False,
    ) -> list[ExecutionResult]:
        results: list[ExecutionResult] = []
        async with self._lock:
            reconciled = False
            completed_actions: set[str] = set()
            skipped_stops: set[Action] = set()
            for index, action in enumerate(actions):
                if action in skipped_stops:
                    results.append(ExecutionResult(action.type, 'ignored', 'partial exit skipped by profit guard'))
                    continue
                # A market exit must not wait for listing every open grid order.
                if (self.config.live_trading and not reconciled and action.type not in {
                    ActionType.NOOP, ActionType.REVIEW_REQUIRED, ActionType.CLOSE_MARKET,
                }):
                    await self._reconcile_exchange_state()
                    reconciled = True
                result = await self._execute_locked(
                    action, restore_entry=restore_entry, following_actions=actions[index + 1:],
                )
                results.append(result)
                if result.status == 'profit_guard_skipped':
                    skipped_stops.update(self._paired_breakeven_stops(action, actions[index + 1:]))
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
                if fingerprint not in self.state.market_exits():
                    continue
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

    async def resume_entry_protections(self) -> None:
        """Resume only persisted new protection intents, never replay old picks."""
        if not self.config.live_trading:
            return
        async with self._lock:
            for key, pending in self.state.trigger_submissions().items():
                if not pending.get('entry_field') or key not in self.state.trigger_submissions():
                    continue
                try:
                    await self._resume_entry_protection(key, pending)
                except Exception:
                    # Keep the journal and allow queued market exits to run.
                    LOGGER.exception('entry protection recovery requires review signal=%s', pending['signal_id'])

    async def _resume_entry_protection(self, key: str, pending: dict[str, Any]) -> None:
        owner = self.state.get_signal(pending['signal_id'])
        active = self.state.active_signal_for_symbol(pending['symbol'])
        position = await self.gateway.get_position(pending['symbol'])
        size = _decimal_field(position, 'size')
        if (not owner or owner['status'] not in {'ACTIVE', 'PARTIAL'} or size == 0
                or (active and active['signal_id'] != pending['signal_id'])):
            await TriggerSubmission(self).abandon(pending['signal_id'], pending['symbol'])
            await self._cancel_stored_orders(signal_id=pending['signal_id'],
                symbols=(pending['symbol'],), kinds=(pending['kind'],))
            event('ENTRY_PROTECTION_ABANDONED', signal_id=pending['signal_id'], symbol=pending['symbol'])
            return
        if size * (1 if owner['side'] == 'LONG' else -1) < 0:
            raise ExecutionRejected('entry protection recovery position direction mismatch')
        if pending['phase'] == 'planned':
            pending['position_size'] = str(size)
            if pending['kind'] == 'STOP':
                spec = await self.gateway.get_contract(pending['symbol'])
                price = _round_price(Decimal(pending['trigger_price']), spec.price_step)
                mark = _decimal_field(position, 'mark_price')
                if mark <= 0 or (size > 0 and price >= mark) or (size < 0 and price <= mark):
                    raise ExecutionRejected('entry stop price already crossed; existing protection retained')
        await TriggerSubmission(self).resume(key, pending)

    async def _sync_entry_protection(self, action: Action, previous: dict[str, Any]) -> bool:
        """An entry revision's stop is independent of frozen/changed entry legs."""
        if (previous['symbol'] != action.symbols[0] or previous['side'] != action.side.value
                or previous['leverage'] != action.leverage):
            raise ExecutionRejected('cannot amend entry symbol, direction or leverage')
        changes = [(field, value, kind) for field, value, kind in (
            ('stop_loss', action.stop_loss, ActionType.SET_STOP),
            ('take_profit', action.take_profit, ActionType.SET_TAKE_PROFIT),
        ) if value is not None and previous.get(field) != str(value)]
        if not changes:
            return False
        position = await self.gateway.get_position(previous['symbol'])
        size = _decimal_field(position, 'size')
        if size == 0:
            return False  # Keep attached protection for wholly unfilled plans.
        if size * (1 if previous['side'] == 'LONG' else -1) < 0:
            raise ExecutionRejected('entry protection position direction mismatch')
        changed = False
        for field, value, kind in changes:
            result = await self._execute_locked(Action(
                type=kind, source_message_id=action.source_message_id,
                target=TargetKind.SIGNAL, signal_id=action.signal_id, symbols=action.symbols,
                price=value, price_mode=PriceMode.FIXED, fraction=Decimal('1'),
                reason='ENTRY_PROTECTION_' + field.upper(),
            ))
            if result.status not in {'executed', 'duplicate'}:
                raise ExecutionRejected('entry protection not confirmed: ' + result.detail)
            changed = True
        return changed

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
        operation = f'{job_context.get()}:{fingerprint}' if job_context.get() else None
        if operation and self.state.operation_completed(operation):
            return ExecutionResult(action.type, 'duplicate', 'durable job operation already completed')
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

        if result.status == 'profit_guard_skipped':
            # Record the dependent stop first so a retry cannot apply it alone.
            for stop in self._paired_breakeven_stops(action, following_actions):
                digest = hashlib.sha256(action_json(stop).encode()).hexdigest()
                self.state.remember_action(digest)
                if job_context.get():
                    self.state.complete_operation(f'{job_context.get()}:{digest}')
        self.state.remember_action(fingerprint)
        if operation:
            self.state.complete_operation(operation)
        return result

    @staticmethod
    def _paired_breakeven_stops(action: Action, following: tuple[Action, ...]) -> tuple[Action, ...]:
        return tuple(stop for stop in following if stop.type is ActionType.SET_STOP
                     and stop.price_mode is PriceMode.BREAKEVEN and stop.target == action.target
                     and stop.signal_id == action.signal_id and stop.symbols == action.symbols)

    async def net_exit_snapshot(self, symbol: str, position: dict[str, Any], *, include_realized: bool):
        spec, fee, quote = await asyncio.gather(
            self.gateway.get_contract(symbol), self.gateway.get_close_taker_rate(symbol),
            self.gateway.get_close_quote(symbol, long=_decimal_field(position, 'size') > 0),
        )
        level = net_exit_price(position, spec, fee, include_realized=include_realized)
        if not quote.is_finite() or quote <= 0 or level <= 0:
            raise ValueError('no valid net exit price or executable quote')
        return level, quote, fee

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
        if (previous and previous['status'] in {'ACTIVE', 'PARTIAL'}
                and (previous.get('account_total_at_entry') is not None or not self.config.live_trading)):
            # Revisions and in-flight entries must use the grid's original sizing.
            if source_action.leverage != previous.get('source_leverage', previous['leverage']):
                raise ExecutionRejected('cannot amend entry symbol, direction or leverage')
            action = replace(action, leverage=previous['leverage'])
        elif action.leverage == 10:
            action = replace(action, leverage=11)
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
        plan_json += f"|ENTRY_GRID:{self.config.grid_points}:uniform-v2"
        plan_hash = hashlib.sha256(plan_json.encode("utf-8")).hexdigest()
        if any(target["symbol"] == symbol
               for journal in self.state.market_exits().values() for target in journal["targets"]):
            raise ExecutionRejected("market exit is pending; finish it before entering again")
        if previous and not restore_entry and (
            (previous.get("account_total_at_entry") is not None
                and previous["status"] in {"CLOSED", "CANCELLED"})
        ):
            raise ExecutionRejected("entry plan was cancelled by an exit or already terminated")
        if previous and previous.get('entry_edit_disabled') and not restore_entry:
            if self.config.live_trading and previous['status'] in {'ACTIVE', 'PARTIAL'}:
                if await self._sync_entry_protection(action, previous):
                    self.state.patch_signal(action.signal_id, last_entry_revision_hash=plan_hash)
                    return ExecutionResult(action.type, 'executed', 'protection updated; entry edits remain disabled')
            raise ExecutionRejected('entry plan was cancelled by an exit or already terminated')
        submissions = self.state.entry_submissions()
        if str(action.signal_id) in submissions:
            await self.profit.before_entry()
            if submissions[str(action.signal_id)]['revision_hash'] != plan_hash:
                raise ExecutionRejected('initial entry is incomplete; resolve it before editing')
            count = await EntrySubmission(self).resume(action.signal_id)
            return ExecutionResult(action.type, 'executed', f'resumed {count} entry orders')
        if submissions:
            raise ExecutionRejected('another initial entry is pending')

        pending = self.state.entry_amendments()
        if (previous and previous.get("last_entry_revision_hash", previous["plan_hash"]) == plan_hash
                and previous["status"] in {"ACTIVE", "PARTIAL"}
                and not previous.get("entry_edit_disabled")
                and (not self.config.live_trading or previous.get("account_total_at_entry") is not None)
                and str(action.signal_id) not in pending):
            return ExecutionResult(action.type, "unchanged", f"signal {action.signal_id}")

        if (self.config.live_trading and previous and previous["status"] in {"ACTIVE", "PARTIAL"}
                and not previous.get("entry_edit_disabled")
                and previous.get("account_total_at_entry") is not None):
            await self._sync_entry_protection(action, previous)
            detail = await EntryAmender(self).amend(action, plan_hash)
            return ExecutionResult(action.type, "executed", detail)
        if pending:
            raise ExecutionRejected("entry replacement is pending; resolve it before a new entry plan")
        if requested_allocation > 100:
            raise ExecutionRejected("entry weights exceed 100%")

        await self.profit.before_entry()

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
                f"leverage {action.leverage} exceeds exchange contract limit "
                f"{spec.max_leverage}"
            )

        await self.gateway.set_leverage(
            symbol, action.leverage, margin_mode=self.config.margin_mode
        )
        account = await self.gateway.get_account()
        account_total = _decimal_field(account, "total")
        account_available = _decimal_field(account, "available")
        if account_total <= 0:
            raise ExecutionRejected("Exchange futures account total balance is not positive")
        if account_available < 0:
            raise ExecutionRejected("Exchange futures account available balance is negative")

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

        from .entry_grid import requests
        outputs = requests(action, usable_capital, spec, self.config.grid_points)
        if not outputs:
            raise ExecutionRejected('entry plan has no executable orders')
        await self.check_order_capacity(symbol, spec, len(outputs))
        journal = {'signal_id': action.signal_id, 'symbol': symbol, 'revision_hash': plan_hash,
                   'outputs': []}
        for output in outputs:
            identity = hashlib.sha256(f'{action.signal_id}:{plan_hash}:{output["step"]}:{output["grid_index"]}'.encode()).hexdigest()
            local_id = (f'sd{action.signal_id}l{output["step"]}g{output["grid_index"]}{plan_hash[:5]}'[:26]
                        if action.signal_id > 0 else 'sdi' + identity[:23])
            journal['outputs'].append(dict(output, local_id=local_id, phase='planned'))
        profit_record = await self.profit.new_record(action)
        self.state.begin_entry(
            action,
            plan_hash, journal,
            account_total=account_total,
            planned_margin=requested_margin,
            sizing_capital=usable_capital,
            entry_policy=entry_policy(self.config),
            source_leverage=source_action.leverage,
            profit_record=profit_record,
        )
        if profit_record:
            self.profit.log('PROFIT_TRACKING_STARTED', profit_record,
                            pct=profit_record['pct'], started_at=profit_record['started_at'])
        order_count = await EntrySubmission(self).resume(action.signal_id)
        return ExecutionResult(action.type, "executed", f"placed {order_count} entry orders")

    async def _cancel_entry(self, action: Action) -> ExecutionResult:
        symbols = await self._resolve_symbols(action, require_position=False)
        if not self.config.live_trading:
            self._mark_signals(symbols, action.signal_id, "CANCELLED")
            return ExecutionResult(action.type, "dry-run", ",".join(symbols) or "no target")

        for signal in self.state.active_signals():
            if signal["symbol"] in symbols and (action.signal_id is None or signal["signal_id"] == action.signal_id):
                self.state.patch_signal(signal["signal_id"], entry_edit_disabled=True)
                await EntryAmender(self).abandon(signal["signal_id"])
                await EntrySubmission(self).abandon(signal["signal_id"])
        count = await self._cancel_stored_orders(
            signal_id=action.signal_id, symbols=symbols, kinds=("ENTRY",)
        )
        self._mark_signals(symbols, action.signal_id, "CANCELLED")
        return ExecutionResult(action.type, "executed", f"cancelled {count} entry orders")

    async def _close_market(self, action: Action, *, following_actions: tuple[Action, ...] = ()) -> ExecutionResult:
        if action.reason == ENTRY_REPLY_STOP_REASON:
            owner = self.state.get_signal(action.signal_id) if action.signal_id is not None else None
            active = self.state.active_signal_for_symbol(owner['symbol']) if owner else None
            if (action.target is not TargetKind.SIGNAL or not owner or not owner.get('entries')
                    or owner['status'] not in {'ACTIVE', 'PARTIAL'}
                    or active is not None and active['signal_id'] != action.signal_id):
                event('ENTRY_REPLY_STOP_IGNORED', signal_id=action.signal_id,
                      message_id=action.source_message_id, reason='no current entry reply mapping')
                return ExecutionResult(action.type, 'ignored', 'no current entry reply mapping')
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
        if detail == PARTIAL_PROFIT_GUARD_SKIPPED:
            return ExecutionResult(action.type, 'profit_guard_skipped', detail)
        if journal['targets'] and all(t.get('duplicate') for t in journal['targets']):
            return ExecutionResult(action.type, 'duplicate', 'half/breakeven already reduced this entry')
        status = 'executed' if journal['cancelled'] or any(t['can_close'] for t in journal['targets']) else 'ignored'
        return ExecutionResult(action.type, status, detail)

    async def _set_trigger(self, action: Action) -> ExecutionResult:
        if action.target is TargetKind.SIGNAL and action.signal_id is not None:
            owner = self.state.get_signal(action.signal_id)
            if owner is not None:
                active = self.state.active_signal_for_symbol(owner['symbol'])
                if owner['status'] not in {'ACTIVE','PARTIAL'} or (active and active['signal_id'] != action.signal_id):
                    return ExecutionResult(action.type, 'ignored', 'stale protection target')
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
        skipped_breakeven = False
        for symbol in symbols:
            key = hashlib.sha256((str(job_context.get()) + action_json(action) + symbol).encode()).hexdigest()
            if self.state.operation_completed('trigger:' + key):
                placed += 1
                continue
            pending = self.state.trigger_submissions().get(key)
            position = await self.gateway.get_position(symbol)
            size = _decimal_field(position, "size")
            if size == 0:
                if pending and pending['phase'] == 'submitting':
                    raise ExecutionRejected('uncertain protection may have triggered; review required')
                if pending:
                    self.state.save_trigger_submission(key, None)
                continue
            fee_aware = (action.price_mode is PriceMode.BREAKEVEN
                         and hasattr(self.gateway, 'get_close_taker_rate'))
            trigger_price = (
                _decimal_field(position, "entry_price")
                if action.price_mode is PriceMode.BREAKEVEN
                else action.price
            )
            assert trigger_price is not None
            spec = await self.gateway.get_contract(symbol)
            if not trigger_price.is_finite() or not spec.price_step.is_finite() or spec.price_step <= 0:
                raise ExecutionRejected(f"invalid {kind} price/tick for {symbol}")
            raw_trigger_price = trigger_price
            trigger_price = _round_price(trigger_price, spec.price_step)
            if trigger_price != raw_trigger_price:
                event('TRIGGER_PRICE_NORMALIZED', symbol=symbol, message_id=action.source_message_id,
                      raw_price=str(raw_trigger_price), price=str(trigger_price),
                      price_step=str(spec.price_step))
            if trigger_price <= 0:
                raise ExecutionRejected(f"invalid {kind} trigger price for {symbol}")
            mark_price = _decimal_field(position, "mark_price")
            if mark_price <= 0:
                raise ExecutionRejected(f"missing mark price for {symbol}")
            rule = 1 if trigger_price >= mark_price else 2

            active = self.state.active_signal_for_symbol(symbol)
            signal_id = action.signal_id or (active['signal_id'] if active else None)
            if fee_aware:
                # A previously accepted/uncertain trigger must be discovered
                # before considering a replacement, including after restart.
                if pending and pending['phase'] == 'submitting':
                    await TriggerSubmission(self).resume(key, pending)
                    placed += 1
                    continue
                trigger_price, quote, fee = await self.net_exit_snapshot(symbol, position, include_realized=True)
                profitable_side = (min(mark_price, quote) > trigger_price if size > 0
                                   else max(mark_price, quote) < trigger_price)
                if not profitable_side:
                    if pending and pending['phase'] == 'planned':
                        self.state.save_trigger_submission(key, None)
                    event('BREAKEVEN_STOP_SKIPPED', message_id=action.source_message_id, symbol=symbol,
                          trigger_price=str(trigger_price), mark_price=str(mark_price), quote=str(quote),
                          reason='net_breakeven_not_on_stop_side')
                    skipped_breakeven = True
                    continue
                rule = 2 if size > 0 else 1
                event('NET_BREAKEVEN_STOP_PRICED', message_id=action.source_message_id, symbol=symbol,
                      trigger_price=str(trigger_price), mark_price=str(mark_price), quote=str(quote),
                      quantity=str(size), realized_pnl=str(position['realised_pnl']), taker_fee=str(fee), rule=rule)
            entry_field = (action.reason.removeprefix('ENTRY_PROTECTION_').lower()
                           if action.reason and action.reason.startswith('ENTRY_PROTECTION_') else None)
            if entry_field and kind == 'STOP':
                if (size > 0 and trigger_price >= mark_price) or (size < 0 and trigger_price <= mark_price):
                    raise ExecutionRejected('entry stop price already crossed; existing protection retained')
            if entry_field or action.price_mode is PriceMode.BREAKEVEN:
                # A repeat message can repair the first stop, but must discover
                # an uncertain submission before creating another identity.
                for old_key, old in self.state.trigger_submissions().items():
                    if (old['symbol'] == symbol and old['signal_id'] == signal_id
                            and old['kind'] == kind):
                        same_price = _round_price(Decimal(old['trigger_price']), spec.price_step) == trigger_price
                        if old['phase'] == 'planned' and not same_price:
                            self.state.save_trigger_submission(old_key, None)
                            event('PROTECTION_INTENT_SUPERSEDED', signal_id=signal_id, symbol=symbol)
                            continue
                        if old['phase'] == 'planned':
                            old.update(position_size=str(size), trigger_price=str(trigger_price), rule=rule)
                            if fee_aware:
                                old['replace_after_acceptance'] = True
                        await TriggerSubmission(self).resume(old_key, old)
                        if same_price:
                            placed += 1
                        break
                else:
                    old = None
                if old is not None and same_price:
                    if entry_field:
                        self.state.patch_signal(signal_id, **{entry_field: str(action.price)})
                    continue
                matching = [o for o in self.state.open_orders(
                    signal_id=signal_id, symbols=(symbol,), kinds=(kind,))
                    if o.get('trigger_price') is not None and Decimal(o['trigger_price']) == trigger_price
                    and (o.get('close_position') or Decimal(o.get('position_size', '0')) == size)
                    and o.get('rule') == rule and o.get('fraction') == '1']
                if matching:
                    event('ENTRY_PROTECTION_UNCHANGED' if entry_field else 'BREAKEVEN_STOP_UNCHANGED',
                          signal_id=signal_id, symbol=symbol,
                          message_id=action.source_message_id, price=str(trigger_price))
                    placed += 1
                    if entry_field:
                        self.state.patch_signal(signal_id, **{entry_field: str(action.price)})
                    continue
            if entry_field and kind == 'STOP':
                owned = {o['gate_order_id'] for o in self.state.open_orders(symbols=(symbol,), kinds=('STOP', 'TP'))}
                external = [o for o in await self.gateway.get_open_price_orders(symbol)
                            if str(o.get('id_string') or o.get('id')) not in owned
                            and o.get('trigger_kind') == 'STOP' and o.get('close_position')
                            and o.get('position_direction') == (1 if size > 0 else -1)]
                if external:
                    if not any(Decimal(o['trigger_price']) == trigger_price for o in external):
                        raise ExecutionRejected('manual position stop conflicts with entry stop update; manual order retained')
                    self.state.patch_signal(signal_id, **{entry_field: str(action.price)})
                    event('ENTRY_PROTECTION_MANUAL_MATCH', signal_id=signal_id, symbol=symbol, price=str(trigger_price))
                    placed += 1
                    continue
            if pending:
                await TriggerSubmission(self).resume(key, pending)
                placed += 1
                continue
            if pending is None:
                # Deterministic identity scoped to the requested trigger body.
                pending = {'symbol': symbol, 'signal_id': signal_id,
                    'position_size': str(size), 'trigger_price': str(trigger_price),
                    'fraction': str(action.fraction or Decimal('1')), 'rule': rule, 'kind': kind,
                    'text': 't-sdt' + key[:23], 'phase': 'planned', 'replace_existing': True}
                if fee_aware:
                    pending['replace_after_acceptance'] = True
                if entry_field:
                    pending.update(entry_field=entry_field, entry_value=str(action.price))
                self.state.save_trigger_submission(key, pending)
            await TriggerSubmission(self).resume(key, pending)
            placed += 1
        if skipped_breakeven and not placed:
            return ExecutionResult(action.type, 'ignored', 'net breakeven is not on the protective side')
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
        exclude_order_id: str | None = None,
    ) -> int:
        orders = self.state.open_orders(
            signal_id=signal_id, symbols=symbols or None, kinds=kinds
        )
        cancelled = 0
        for order in orders:
            gate_order_id = order["gate_order_id"]
            if exclude_order_id is not None and gate_order_id == exclude_order_id:
                continue
            if gate_order_id:
                try:
                    if order["kind"] in {"STOP", "TP"}:
                        await self.gateway.cancel_price_order(gate_order_id)
                    else:
                        response = await self.gateway.cancel_futures_order(gate_order_id)
                        if order["kind"] == "ENTRY" and isinstance(response, dict):
                            self.state.observe_entry_order(order["local_id"], response)
                except ExchangeError as exc:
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
