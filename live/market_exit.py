"""Close exposure before cancelling grids, then drain cancellation-race fills."""

from __future__ import annotations

import hashlib
import json
import logging
import time
import uuid
from decimal import Decimal, ROUND_DOWN
from typing import Any, TYPE_CHECKING

from .entry_amendment import EntryAmender
from .entry_submission import EntrySubmission
from .trigger_submission import TriggerSubmission
from .exchange import ExchangeError
from .state_store import action_json
from .logging_setup import job_context, event
from .trading_message_parser import Action, ActionType, PriceMode, TargetKind

if TYPE_CHECKING:
    from .action_executor import ActionExecutor

LOGGER = logging.getLogger(__name__)
PARTIAL_PROFIT_GUARD_SKIPPED = 'partial exit skipped by profit guard'


def is_half_breakeven(action: Action, following: tuple[Action, ...]) -> bool:
    return (action.fraction == Decimal('0.5') and any(
        item.type is ActionType.SET_STOP and item.price_mode is PriceMode.BREAKEVEN
        and item.target == action.target and item.signal_id == action.signal_id
        and item.symbols == action.symbols for item in following))


class MarketExiter:
    def __init__(self, executor: ActionExecutor):
        self.executor = executor
        self.gateway = executor.gateway
        self.state = executor.state

    def reject(self, detail: str) -> None:
        from .action_executor import ExecutionRejected
        raise ExecutionRejected(detail)

    async def prepare(
        self, action: Action, symbols: tuple[str, ...], following: tuple[Action, ...],
    ) -> tuple[str, dict[str, Any], bool]:
        fingerprint = hashlib.sha256(action_json(action).encode()).hexdigest()
        pending = self.state.market_exits()
        if fingerprint in pending:
            return fingerprint, pending[fingerprint], False
        targets = []
        half_breakeven = is_half_breakeven(action, following)
        for symbol in symbols:
            active = self.state.active_signal_for_symbol(symbol)
            referenced = self.state.get_signal(action.signal_id) if action.signal_id is not None else None
            if referenced:
                signals = {referenced["signal_id"]: referenced}
            else:
                signals = {signal["signal_id"]: signal for signal in self.state.active_signals()
                           if signal["symbol"] == symbol}
                owners = {order["signal_id"] for order in self.state.open_orders(
                    symbols=(symbol,), kinds=("ENTRY", "STOP", "TP"),
                ) if order["signal_id"] is not None}
                owners.update(journal["signal_id"] for journal in self.state.entry_amendments().values()
                              if journal["symbol"] == symbol)
                for signal_id in owners:
                    signal = self.state.get_signal(signal_id)
                    if signal is not None and signal["symbol"] == symbol:
                        signals[signal_id] = signal
            has_pending_entry = action.signal_id is not None and (
                bool(self.state.open_orders(signal_id=action.signal_id, kinds=("ENTRY",)))
                or str(action.signal_id) in self.state.entry_amendments()
            )
            can_close = action.signal_id is None or (
                referenced is not None
                and (referenced["status"] in {"ACTIVE", "PARTIAL"} or has_pending_entry)
                and (active is None or active["signal_id"] == action.signal_id)
            )
            targets.append({"symbol": symbol, "signal_id": action.signal_id,
                            "signal_ids": list(signals), "can_close": can_close,
                            "initial_size": None, "remaining": None, "direction": None,
                            "pending_market": None, "attempts": 0, "done": False})
            owner = referenced if action.signal_id is not None else active
            if half_breakeven and can_close and owner is not None:
                # Bind implicit BTC/all-active instructions to the same entry
                # identity as an explicit reply. A new message is not a new exit.
                targets[-1].update(signal_id=owner['signal_id'],
                                   signal_ids=[owner['signal_id']],
                                   half_breakeven_signal_id=owner['signal_id'])
        if half_breakeven:
            owners = {(t['symbol'], t['half_breakeven_signal_id']) for t in targets
                      if 'half_breakeven_signal_id' in t}
            # Reuse the original write-ahead journal, including its fixed
            # remaining quantity and uncertain order identity, before consulting
            # PARTIAL/completion flags. This also recognizes pre-fix journals.
            for key, prior in pending.items():
                if Decimal(prior['fraction']) != Decimal('0.5') or not any(
                    r['type'] == ActionType.SET_STOP.value
                    and r.get('price_mode') == PriceMode.BREAKEVEN.value
                    for r in prior['followups']
                ):
                    continue
                prior_owners = {(t['symbol'], sid) for t in prior['targets']
                                for sid in t['signal_ids'] if t['can_close'] or t.get('duplicate')}
                if owners and owners == prior_owners:
                    for target in prior['targets']:
                        if len(target['signal_ids']) == 1:
                            target['half_breakeven_signal_id'] = target['signal_ids'][0]
                    self.save(prior)
                    event('HALF_BREAKEVEN_RESUMED', message_id=action.source_message_id,
                          original_message_id=prior['message_id'], targets=sorted(owners))
                    return key, prior, True
            for target in targets:
                owner_id = target.get('half_breakeven_signal_id')
                owner = self.state.get_signal(owner_id) if owner_id is not None else None
                if owner and (owner.get('half_breakeven_closed') or owner['status'] == 'PARTIAL'):
                    # Existing PARTIAL plans may predate the completion marker.
                    # Adopt them without guessing/repeating their past reduction.
                    self.state.patch_signal(owner_id, half_breakeven_closed=True)
                    target.update(done=True, can_close=False, duplicate=True)
                    event('HALF_BREAKEVEN_DUPLICATE', message_id=action.source_message_id,
                          signal_id=owner_id, symbol=target['symbol'])
        # A new full exit can escalate an interrupted partial exit immediately.
        # Another partial instruction must not compound an unfinished reduction.
        for key, prior in pending.items():
            overlap = {t["symbol"] for t in targets if t["can_close"]} & {
                t["symbol"] for t in prior["targets"] if not t["done"]
            }
            if overlap:
                if (action.fraction or Decimal("1")) < 1:
                    self.reject("another market exit is pending; resume it before another partial exit")
                for target in prior["targets"]:
                    if target["symbol"] in overlap:
                        target["remaining"] = "0"
                        target["done"] = False
                        if target["pending_market"] is not None:
                            target.setdefault("superseded_markets", []).append(target["pending_market"])
                            target["pending_market"] = None
                self.state.save_market_exit(key, prior)
                return key, prior, True
        journal = {"fingerprint": fingerprint, "token": uuid.uuid4().hex[:16],
                   "message_id": action.source_message_id,
                   "fraction": str(action.fraction or Decimal("1")),
                   "started_at": time.time(), "cancelled": 0, "targets": targets,
                   "followups": [json.loads(action_json(item)) for item in following
                                 if item.type in {ActionType.SET_STOP, ActionType.SET_TAKE_PROFIT}]}
        journal['job_id'] = job_context.get()
        journal['operation_key'] = f'{job_context.get()}:{fingerprint}' if job_context.get() else None
        self.state.save_market_exit(fingerprint, journal)
        return fingerprint, journal, False

    def save(self, journal: dict[str, Any]) -> None:
        self.state.save_market_exit(journal["fingerprint"], journal)

    def current_target(self, target: dict[str, Any]) -> bool:
        if not target["can_close"]:
            return False
        signal_id = target["signal_id"]
        active = self.state.active_signal_for_symbol(target["symbol"])
        return signal_id is None or active is None or active["signal_id"] == signal_id

    async def position(self, target: dict[str, Any]) -> Decimal:
        snapshot = await self.gateway.get_position(target["symbol"])
        size = Decimal(str(snapshot.get("size") or "0"))
        if not size.is_finite() or size != size.to_integral_value():
            self.reject(f"invalid exit position size: {target['symbol']} {size}")
        return size

    async def settle_pending(self, journal: dict[str, Any], target: dict[str, Any]) -> None:
        pending = target["pending_market"]
        if pending is None:
            return
        snapshot = await self.gateway.get_futures_order(pending.get("order_id") or pending["text"])
        if snapshot.get("text") != pending["text"] or snapshot.get("status") != "finished":
            self.reject(f"market exit submission is not confirmed finished: {pending['text']}")
        target["pending_market"] = None
        self.save(journal)

    async def reduce(self, journal: dict[str, Any], target: dict[str, Any], phase: str) -> None:
        if not self.current_target(target):
            return
        await self.settle_pending(journal, target)
        size = await self.position(target)
        if target["initial_size"] is None:
            initial = abs(size)
            fraction = Decimal(journal["fraction"])
            close_qty = min(initial, max(Decimal("1"), (initial * fraction).to_integral_value(rounding=ROUND_DOWN)))
            target.update(initial_size=str(size), direction=1 if size > 0 else -1 if size < 0 else None)
            if target["remaining"] is None:
                target["remaining"] = str(initial - close_qty if fraction < 1 else Decimal("0"))
            self.save(journal)
        remaining = Decimal(target["remaining"])
        if size and target["direction"] is not None and size * target["direction"] < 0:
            self.reject(f"exit position direction changed: {target['symbol']}")
        excess = abs(size) - remaining
        if excess <= 0:
            return
        target["attempts"] += 1
        text = "t-sdx" + hashlib.sha256(
            f"{journal['token']}:{target['symbol']}:{target['attempts']}".encode()
        ).hexdigest()[:23]
        target["pending_market"] = {"text": text}
        self.save(journal)  # Persist identity and fixed partial target before POST.
        LOGGER.info("exit market request message=%s symbol=%s phase=%s size=%s remaining=%s elapsed_ms=%.1f",
                    journal["message_id"], target["symbol"], phase, size, remaining,
                    (time.time() - journal["started_at"]) * 1000)
        try:
            response = await self.gateway.create_futures_order(
                symbol=target["symbol"], size=0 if remaining == 0 else (-int(excess) if size > 0 else int(excess)),
                price=Decimal("0"), tif="ioc", text=text, reduce_only=True,
                close=remaining == 0, margin_mode=self.executor.config.margin_mode,
            )
        except ExchangeError as exc:
            if 400 <= exc.status < 500 and exc.status not in {408, 409}:
                target["pending_market"] = None
                self.save(journal)
            raise
        if response.get("status") == "finished":
            target["pending_market"] = None
        else:
            order_id = response.get("id_string") or response.get("id")
            if order_id is not None:
                target["pending_market"]["order_id"] = str(order_id)
        self.save(journal)

    async def run(self, fingerprint: str, journal: dict[str, Any], *, recovering: bool = False) -> str:
        errors: list[Exception] = []
        partial = Decimal(journal['fraction']) < 1
        fee_aware = hasattr(self.gateway, 'get_close_taker_rate')
        targets = journal['targets']
        if partial and fee_aware and not any(t['attempts'] or t['done'] or t['remaining'] == '0'
                                             for t in targets if t['can_close']):
            # Guard a new partial before disabling edits, cancelling grids or
            # replacing stops. Never reinterpret an uncertain market POST.
            for target in targets:
                if not self.current_target(target):
                    continue
                symbol = target['symbol']
                position = await self.gateway.get_position(symbol)
                size = Decimal(str(position['size']))
                if not size:
                    continue
                level, quote, fee = await self.executor.net_exit_snapshot(symbol, position, include_realized=False)
                profitable = quote > level if size > 0 else quote < level
                if not profitable or abs(size) < 2:
                    event('PARTIAL_EXIT_PROFIT_GUARD_SKIPPED', message_id=journal['message_id'],
                          symbol=symbol, size=str(size), quote=str(quote), taker_fee=str(fee),
                          net_exit_price=str(level), reason='no_profitable_partial_quote_or_size')
                    # All targets are still untouched. A skipped instruction
                    # must not turn into a deferred market exit on restart.
                    if recovering and journal.get('operation_key'):
                        for record in journal['followups']:
                            digest = hashlib.sha256(json.dumps(record, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
                            self.state.complete_operation(f"{journal['job_id']}:{digest}")
                        self.state.complete_operation(journal['operation_key'])
                    self.state.save_market_exit(fingerprint, None)
                    return PARTIAL_PROFIT_GUARD_SKIPPED
        keep_protection = partial and fee_aware and any(
            action.get('price_mode') == PriceMode.BREAKEVEN.value for action in journal['followups']
        )
        cleanup_kinds = ('ENTRY',) if keep_protection else ('ENTRY', 'STOP', 'TP')
        # An attempted full-exit escalation reuses the partial journal. Never
        # apply partial guards/cleanup exemptions to a zero remainder target.
        if any(t['remaining'] == '0' for t in targets if t['can_close'] and not t['done']):
            cleanup_kinds = ('ENTRY', 'STOP', 'TP')
        # All target symbols get their first market reduction before any grid
        # cancellation or amendment order lookup is attempted.
        for target in journal["targets"]:
            if target["done"]:
                continue
            for signal_id in target["signal_ids"]:
                self.state.patch_signal(signal_id, entry_edit_disabled=True)
            try:
                await self.reduce(journal, target, "first")
            except Exception as exc:
                errors.append(exc)
                LOGGER.exception("initial market exit failed symbol=%s; continuing order cleanup", target["symbol"])

        for target in journal["targets"]:
            if target["done"]:
                continue
            for signal_id in target["signal_ids"]:
                try:
                    await EntryAmender(self.executor).abandon(signal_id)
                    await EntrySubmission(self.executor).abandon(signal_id)
                    if cleanup_kinds != ('ENTRY',):
                        await TriggerSubmission(self.executor).abandon(signal_id, target["symbol"])
                except Exception as exc:
                    errors.append(exc)
                    LOGGER.exception("exit amendment cleanup failed signal=%s", signal_id)
            journal["cancelled"] += await self.executor._cancel_stored_orders(
                signal_id=target["signal_id"], symbols=(target["symbol"],),
                kinds=cleanup_kinds, errors=errors,
            )
            cleanup_attached = getattr(self.gateway, 'cancel_attached_protection', None)
            if cleanup_attached is not None and cleanup_kinds != ('ENTRY',):
                try:
                    ids = [o['local_id'] for sid in target['signal_ids'] for o in self.state.entry_orders(sid)]
                    await cleanup_attached(target['symbol'], ids)
                except Exception as exc:
                    errors.append(exc)
                    LOGGER.exception('attached protection cleanup failed')
            self.save(journal)

        for target in journal["targets"]:
            if target["done"]:
                continue
            try:
                # IOC may fill only part of its requested quantity. Re-read
                # size after each finished order, never halve the remainder.
                for _ in range(3):
                    await self.reduce(journal, target, "residual")
                    await self.settle_pending(journal, target)
                    size = await self.position(target)
                    if not self.current_target(target) or abs(size) <= Decimal(target["remaining"]):
                        break
                else:
                    self.reject(f"market exit has remaining exposure: {target['symbol']}")
                for pending in list(target.get("superseded_markets", [])):
                    snapshot = await self.gateway.get_futures_order(pending.get("order_id") or pending["text"])
                    if snapshot.get("text") != pending["text"] or snapshot.get("status") != "finished":
                        self.reject(f"superseded market exit is not finished: {pending['text']}")
                    target["superseded_markets"].remove(pending)
                    self.save(journal)
                remaining_orders = self.state.open_orders(
                    signal_id=target["signal_id"], symbols=(target["symbol"],), kinds=cleanup_kinds,
                )
                pending_amendments = {**self.state.entry_amendments(), **self.state.entry_submissions()}
                if cleanup_kinds != ('ENTRY',) and any(t['symbol'] == target['symbol'] and (target['signal_id'] is None or t['signal_id'] == target['signal_id'])
                       for t in self.state.trigger_submissions().values()):
                    self.reject('uncertain protection order remains; cleanup requires review')
                if remaining_orders or any(str(sid) in pending_amendments for sid in target["signal_ids"]):
                    self.reject(f"market exit order cleanup is incomplete: {target['symbol']}")
                status = "CLOSED" if size == 0 or not self.current_target(target) else "PARTIAL"
                self.executor._mark_signals((target["symbol"],), target["signal_id"], status)
                event('EXIT_TARGET_RESULT', symbol=target['symbol'], message_id=journal['message_id'],
                      target_matched=self.current_target(target), position_size=str(size),
                      remaining=target['remaining'], market_requests=target['attempts'],
                      cancelled=journal['cancelled'])
                if status == "CLOSED":
                    for signal_id in target["signal_ids"]:
                        self.state.set_signal_status(signal_id, "CLOSED")
                if target.get('half_breakeven_signal_id') is not None:
                    # Save the reduction separately from the following stop.
                    # A rejected stop must never authorize another halving.
                    self.state.patch_signal(target['half_breakeven_signal_id'],
                                            half_breakeven_closed=True)
                target.update(done=True, final_size=str(size))
                self.save(journal)
                LOGGER.info("exit completed message=%s symbol=%s position_size=%s remaining=%s market_requests=%s elapsed_ms=%.1f",
                            journal["message_id"], target["symbol"], size, target["remaining"], target["attempts"],
                            (time.time() - journal["started_at"]) * 1000)
            except Exception as exc:
                errors.append(exc)
                LOGGER.exception("market exit remains pending symbol=%s", target["symbol"])
        if any(not target["done"] for target in journal["targets"]):
            self.reject("market exit is pending; " + str(errors[-1] if errors else "incomplete cleanup"))
        if Decimal(journal['fraction']) >= 1:
            self.retire_partial_journals(journal)
        if recovering:
            scope = job_context.set(journal.get('job_id'))
            try:
                for record in journal["followups"]:
                    action = Action(
                        type=ActionType(record["type"]), source_message_id=record["source_message_id"],
                        target=TargetKind(record["target"]), signal_id=record["signal_id"],
                        symbols=tuple(record["symbols"]),
                        price=Decimal(record["price"]) if record["price"] is not None else None,
                        price_mode=PriceMode(record["price_mode"]) if record["price_mode"] else None,
                        fraction=Decimal(record["fraction"]) if record.get("fraction") is not None else None,
                        reason=record["reason"],
                    )
                    await self.executor._execute_locked(action)
            finally:
                job_context.reset(scope)
        self.state.remember_action(fingerprint)
        # Normal message processing executes the following TP/SL actions in
        # execute_many. Keep the journal until those actions also finish.
        if recovering:
            if journal.get('operation_key'):
                self.state.complete_operation(journal['operation_key'])
            self.state.save_market_exit(fingerprint, None)
        closed = sum(target["attempts"] > 0 for target in journal["targets"])
        detail = f"closed {closed} positions"
        if journal["cancelled"]:
            detail += f"; cancelled {journal['cancelled']} orders"
        return detail

    def retire_partial_journals(self, completed: dict[str, Any]) -> None:
        """A confirmed flat/full exit supersedes failed protection followups.

        Never discard an uncertain market POST or another entry's journal.
        The full exit has already verified position, owned orders and intents.
        """
        closed = {(t['symbol'], sid) for t in completed['targets']
                  if t['done'] and t['can_close'] and t['remaining'] == '0'
                  and Decimal(t.get('final_size', 'NaN')) == 0
                  for sid in t['signal_ids']}
        for key, prior in self.state.market_exits().items():
            if key == completed['fingerprint'] or prior['started_at'] > completed['started_at']:
                continue
            owners = {(t['symbol'], sid) for t in prior['targets'] for sid in t['signal_ids']}
            if (owners and owners <= closed and all(t['done'] and not t['pending_market']
                    and not t.get('superseded_markets') for t in prior['targets'])):
                self.state.save_market_exit(key, None)
                event('EXIT_JOURNAL_SUPERSEDED', message_id=prior['message_id'],
                      superseded_by=completed['message_id'])
