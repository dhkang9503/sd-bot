"""Persist and resume replacements of wholly unfilled entry legs.

The journal is written before each exchange mutation. An uncertain POST is
looked up by its unique client text; it is never blindly submitted a second time.
"""

from __future__ import annotations

import hashlib
import asyncio
import json
import logging
import uuid
from dataclasses import replace
from decimal import Decimal
from fractions import Fraction
from typing import Any, TYPE_CHECKING

from .exchange import ExchangeError
from .trading_message_parser import Action, EntryLeg, Side
from .logging_setup import event

if TYPE_CHECKING:
    from .action_executor import ActionExecutor

LOGGER = logging.getLogger(__name__)


def leg_record(leg: EntryLeg) -> dict[str, Any]:
    return {"step": leg.step, "low": str(leg.low), "high": str(leg.high),
            "weight_pct": str(leg.weight_pct)}


def entry_policy(config: Any) -> dict[str, Any]:
    return {"grid_points": config.grid_points, "allocation": "uniform-v2"}


class EntryAmender:
    def __init__(self, executor: ActionExecutor):
        self.executor = executor
        self.gateway = executor.gateway
        self.state = executor.state
        self.config = executor.config

    def reject(self, message: str) -> None:
        from .action_executor import ExecutionRejected
        raise ExecutionRejected(message)

    async def refresh(self, order: dict[str, Any]) -> dict[str, Any]:
        if order.get("fill_known") and order.get("exchange_status") == "finished":
            return order
        if not order.get("gate_order_id"):
            self.reject(f"entry order identity unknown: {order['local_id']}")
        snapshot = await self.gateway.get_futures_order(str(order["gate_order_id"]))
        if not self.state.observe_entry_order(order["local_id"], snapshot):
            self.reject(f"entry fill state unknown: {order['local_id']}")
        return self.state.get_order(order["local_id"])

    async def audit(self, signal_id: int) -> list[dict[str, Any]]:
        semaphore = asyncio.Semaphore(5)
        # Closed historical orders are checked too. A past fill freezes a leg
        # even after a partial exit or a later cancellation of its remainder.
        async def inspect(order: dict[str, Any]) -> dict[str, Any]:
            async with semaphore:
                try:
                    return await self.refresh(order)
                except (ExchangeError, RuntimeError) as exc:
                    LOGGER.warning("entry amendment fill unknown signal=%s order=%s error=%s",
                                   signal_id, order["local_id"], exc)
                    order["fill_known"] = False
                    return order
        return list(await asyncio.gather(*(inspect(order) for order in self.state.entry_orders(signal_id))))

    def requests(self, action: Action, capital: Decimal, spec: Any) -> list[dict[str, Any]]:
        from .entry_grid import requests
        return requests(action, capital, spec, self.config.grid_points)

    def margin(self, requests: list[dict[str, Any]], spec: Any, leverage: int) -> Decimal:
        return sum((Decimal(abs(item["size"])) * Decimal(item["price"])
                    * spec.quanto_multiplier / leverage for item in requests), Decimal("0"))

    async def amend(self, action: Action, revision_hash: str) -> str:
        assert action.signal_id is not None
        signal_id = action.signal_id
        pending = self.state.entry_amendments().get(str(signal_id))
        if pending is not None:
            detail = await self.resume(signal_id)
            if pending["revision_hash"] == revision_hash:
                return detail
        if self.state.entry_amendments():
            self.reject("another entry amendment is pending")
        previous = self.state.get_signal(signal_id)
        if previous["status"] not in {"ACTIVE", "PARTIAL"}:
            self.reject("entry amendment requires an active signal")
        if previous.get("entry_edit_disabled"):
            self.reject("entry plan was cancelled by an exit instruction")
        if (previous["symbol"] != action.symbols[0] or previous["side"] != action.side.value
                or previous["leverage"] != action.leverage):
            self.reject("cannot amend entry symbol, direction or leverage")

        orders = await self.audit(signal_id)
        # Legacy local IDs encode the step; retrieve it even for an unavailable
        # historical order, so only that particular step needs to be frozen.
        import re
        for order in orders:
            if order.get("step") is None:
                match = re.match(r"^sd-?\d+l(\d+)g", order["local_id"])
                if match:
                    order["step"] = int(match.group(1))
        position = await self.gateway.get_position(previous["symbol"])
        position_size = Decimal(str(position.get("size") or "0"))
        known_fills = sum(order.get("filled_quantity", 0) for order in orders)
        direction = 1 if action.side is Side.LONG else -1
        if position_size and (position_size * direction < 0 or abs(position_size) > known_fills):
            self.reject("position cannot be attributed to the stored entry fills")
        if known_fills and position_size == 0:
            self.reject("entry fills exist but the original position has already closed")

        old = {int(leg["step"]): leg for leg in previous["entries"]}
        desired = {leg.step: leg_record(leg) for leg in action.entries}
        effective = dict(old)
        policies = dict(previous.get("entry_policies", {}))
        policy = entry_policy(self.config)
        protection_changed = position_size == 0 and (
            previous.get("take_profit") != (str(action.take_profit) if action.take_profit else None)
            or previous.get("stop_loss") != (str(action.stop_loss) if action.stop_loss else None)
        )
        steps = []
        unknown_mapping = any(order.get("step") is None for order in orders)
        for step in sorted(set(old) | set(desired)):
            stored_policy = policies.get(str(step))
            legacy_uniform = (stored_policy is not None
                and stored_policy.get('grid_points') == self.config.grid_points
                and (stored_policy.get('first_order_weight_pct') == 'uniform'
                     or (stored_policy.get('first_order_weight_pct') is not None
                         and Decimal(stored_policy['first_order_weight_pct']) * self.config.grid_points == 100)))
            policy_changed = stored_policy is not None and stored_policy != policy and not legacy_uniform
            if old.get(step) == desired.get(step) and not policy_changed and not protection_changed:
                continue
            leg_orders = [order for order in orders if order.get("step") == step]
            unknown = unknown_mapping or any(not order.get("fill_known") for order in leg_orders)
            # An old leg with no owned order history cannot be safely classified.
            unknown = unknown or (step in old and Decimal(old[step]["weight_pct"]) > 0 and not leg_orders)
            filled = any(order.get("filled_quantity", 0) > 0 for order in leg_orders)
            if unknown or filled:
                LOGGER.warning("entry amendment skipped signal=%s step=%s reason=%s",
                               signal_id, step, "UNKNOWN_FILL" if unknown else "FILLED_LEG")
                continue
            if step in desired:
                effective[step] = desired[step]
            else:
                effective.pop(step, None)
            steps.append({"step": step, "original": old.get(step), "target": desired.get(step),
                          "old_orders": [order["local_id"] for order in leg_orders],
                          "cancel_intents": [], "phase": "cancelling", "mode": "replace",
                          "outputs": []})

        if not steps:
            self.state.patch_signal(signal_id, last_entry_revision_hash=revision_hash)
            return "no unfilled changed legs"
        allocation = sum((Decimal(leg["weight_pct"]) for leg in effective.values()), Decimal("0"))
        others = sum((Decimal(item["allocation_pct"]) for item in self.state.active_signals()
                      if item["signal_id"] != signal_id), Decimal("0"))
        if allocation + others > 100:
            self.reject("amended allocation plus frozen legs exceeds shared capital")
        capital = previous.get("sizing_capital")
        if capital is None and previous.get("planned_margin") and Decimal(previous["allocation_pct"]) > 0:
            capital = Decimal(previous["planned_margin"]) * 100 / Decimal(previous["allocation_pct"])
        if capital is None or not Decimal(capital).is_finite() or Decimal(capital) <= 0:
            self.reject("original entry sizing capital is unavailable")
        spec = await self.gateway.get_contract(previous["symbol"])
        if spec.max_leverage > 0 and Decimal(action.leverage) > spec.max_leverage:
            self.reject("entry leverage exceeds current contract limit")
        transaction = uuid.uuid4().hex
        for step in steps:
            leg = next((leg for leg in action.entries if leg.step == step["step"]), None)
            requests = self.requests(replace(action, entries=(leg,) if leg else ()), Decimal(capital), spec)
            step["outputs"] = self.identify(requests, transaction, step["step"], "replace")
        # Reductions finish first, so reallocating 100% never temporarily
        # reserves more than 100%. A racing fill can freeze a reduction.
        steps.sort(key=lambda item: (Decimal((item["target"] or {}).get("weight_pct", "0"))
                                    - Decimal((item["original"] or {}).get("weight_pct", "0")), item["step"]))
        journal = {"signal_id": signal_id, "symbol": previous["symbol"], "leverage": action.leverage,
                   "side": action.side.value, "capital": str(capital),
                   "reserve": str(max(Decimal("0"), Decimal(previous["account_total_at_entry"]) - Decimal(capital))),
                   "transaction": transaction,
                   "revision_hash": revision_hash, "entries": {str(key): value for key, value in old.items()}, "policies": policies,
                   "policy": policy, "steps": steps, "had_fills": bool(known_fills),
                   "take_profit": str(action.take_profit) if action.take_profit else None,
                   "stop_loss": str(action.stop_loss) if action.stop_loss else None,
                   "protection_changed": protection_changed}
        self.state.save_entry_amendment(signal_id, journal)
        return await self.resume(signal_id)

    def identify(self, requests: list[dict[str, Any]], transaction: str,
                 step: int, mode: str) -> list[dict[str, Any]]:
        for index, request in enumerate(requests):
            digest = hashlib.sha256(f"{transaction}:{step}:{mode}:{index}".encode()).hexdigest()
            request.update(local_id="sda" + digest[:23], phase="planned")
        return requests

    async def bind(self, journal: dict[str, Any], output: dict[str, Any], snapshot: dict[str, Any]) -> None:
        if (snapshot.get("text") != "t-" + output["local_id"]
                or int(snapshot.get("size", 0)) != output["size"]
                or Decimal(str(snapshot.get("price", "0"))) != Decimal(output["price"])):
            self.reject("amendment order lookup conflicts with stored submission")
        self.state.add_order(
            output["local_id"], journal["signal_id"], journal["symbol"], "ENTRY",
            snapshot.get("id_string") or snapshot.get("id"),
            step=output["step"], grid_index=output["grid_index"],
            size=output["size"], price=output["price"],
            take_profit=output.get("take_profit"), stop_loss=output.get("stop_loss"),
        )
        if not self.state.observe_entry_order(output["local_id"], snapshot):
            self.reject("amendment order acknowledgement has no reliable fill state")
        event('ORDER_ACKNOWLEDGED', signal_id=journal['signal_id'], operation_id=output['local_id'],
              order_id=snapshot.get('id_string') or snapshot.get('id'), step=output['step'],
              grid_index=output['grid_index'], size=output['size'], price=output['price'],
              status=snapshot.get('status'), remaining=snapshot.get('left'))
        output["phase"] = "acknowledged"
        output["gate_order_id"] = str(snapshot.get("id_string") or snapshot["id"])
        journal["had_fills"] = journal["had_fills"] or bool(self.state.get_order(output["local_id"])["filled_quantity"])
        self.state.save_entry_amendment(journal["signal_id"], journal)

    async def submit(self, journal: dict[str, Any], output: dict[str, Any]) -> None:
        if output["phase"] == "acknowledged":
            return
        if output["phase"] == "submitting":
            # Includes POST success followed by a lost response or process crash.
            # ORDER_NOT_FOUND here is ambiguous; leave the journal for review.
            snapshot = await self.gateway.get_futures_order("t-" + output["local_id"])
            await self.bind(journal, output, snapshot)
            return
        await self.ensure_active(journal)
        await self.executor.entry_checkpoint(journal["signal_id"], journal["symbol"])
        output["phase"] = "submitting"
        self.state.save_entry_amendment(journal["signal_id"], journal)
        try:
            snapshot = await self.gateway.create_futures_order(
                symbol=journal["symbol"], size=output["size"], price=Decimal(output["price"]),
                tif="gtc", text="t-" + output["local_id"], reduce_only=False, close=False,
                margin_mode=self.config.margin_mode,
                take_profit=Decimal(output["take_profit"]) if output.get("take_profit") else None,
                stop_loss=Decimal(output["stop_loss"]) if output.get("stop_loss") else None,
            )
        except ExchangeError as exc:
            # A definitive API validation/rate-limit rejection did not create an
            # order. Timeouts and server errors deliberately remain uncertain.
            if 400 <= exc.status < 500 and exc.status not in {408, 409}:
                output["phase"] = "planned"
                self.state.save_entry_amendment(journal["signal_id"], journal)
            raise
        await self.bind(journal, output, snapshot)
        await self.executor.entry_checkpoint(journal["signal_id"], journal["symbol"])

    async def ensure_active(self, journal: dict[str, Any]) -> None:
        signal = self.state.get_signal(journal["signal_id"])
        position = await self.gateway.get_position(journal["symbol"])
        size = Decimal(str(position.get("size") or "0"))
        if (signal is None or signal["status"] not in {"ACTIVE", "PARTIAL"}
                or signal.get("entry_edit_disabled")
                or (journal["had_fills"] and size == 0)
                or (size and (size > 0) != (journal["side"] == "LONG"))):
            self.reject("entry amendment stopped because the original position is no longer active")

    async def resume(self, signal_id: int) -> str:
        journal = self.state.entry_amendments().get(str(signal_id))
        if journal is None:
            return "no pending entry amendment"
        if journal.get("abandoned"):
            self.reject("entry amendment was abandoned with an unresolved submission; manual review required")
        if all(step["phase"] == "done" for step in journal["steps"]):
            return self.complete(journal)
        for step in journal["steps"]:
            for output in step["outputs"]:
                if output["phase"] == "submitting":
                    snapshot = await self.gateway.get_futures_order("t-" + output["local_id"])
                    await self.bind(journal, output, snapshot)
                elif output["phase"] == "acknowledged":
                    order = await self.refresh(self.state.get_order(output["local_id"]))
                    journal["had_fills"] = journal["had_fills"] or bool(order["filled_quantity"])
        self.state.save_entry_amendment(signal_id, journal)
        await self.ensure_active(journal)
        spec = await self.gateway.get_contract(journal["symbol"])
        for step in journal["steps"]:
            if step["phase"] == "done":
                continue
            await self.ensure_active(journal)
            if step["phase"] == "cancelling":
                candidate = dict(journal["entries"])
                if step["target"] is None:
                    candidate.pop(str(step["step"]), None)
                else:
                    candidate[str(step["step"])] = step["target"]
                total = sum((Decimal(leg["weight_pct"]) for leg in candidate.values()), Decimal("0"))
                total += sum((Decimal(item["allocation_pct"]) for item in self.state.active_signals()
                              if item["signal_id"] != signal_id), Decimal("0"))
                if total > 100:
                    LOGGER.warning("entry amendment skipped after racing fill signal=%s step=%s reason=ALLOCATION_LIMIT",
                                   signal_id, step["step"])
                    step.update(phase="done", mode="skip", outputs=[])
                    self.state.save_entry_amendment(signal_id, journal)
                    continue
                current = [await self.refresh(self.state.get_order(local_id))
                           for local_id in step["old_orders"]]
                if any(order["filled_quantity"] for order in current):
                    step["mode"] = "restore"
                for order in current:
                    if step["mode"] == "restore":
                        break
                    # Re-query just before DELETE: fills since the audit matter.
                    order = await self.refresh(order)
                    if order["filled_quantity"]:
                        step["mode"] = "restore"
                        break
                    if order["exchange_status"] != "open":
                        continue
                    if order["local_id"] not in step["cancel_intents"]:
                        step["cancel_intents"].append(order["local_id"])
                    self.state.save_entry_amendment(signal_id, journal)
                    try:
                        snapshot = await self.gateway.cancel_futures_order(order["gate_order_id"])
                    except ExchangeError as exc:
                        if exc.status != 404 and exc.label not in {"ORDER_FINISHED", "ORDER_NOT_FOUND"}:
                            raise
                        snapshot = await self.gateway.get_futures_order(order["gate_order_id"])
                    if not isinstance(snapshot, dict) or not self.state.observe_entry_order(order["local_id"], snapshot):
                        snapshot = await self.gateway.get_futures_order(order["gate_order_id"])
                        if not self.state.observe_entry_order(order["local_id"], snapshot):
                            self.reject("cannot confirm entry cancellation")
                    final = self.state.get_order(order["local_id"])
                    if final["exchange_status"] != "finished":
                        self.reject("entry order is still open after cancellation")
                    if final["filled_quantity"]:
                        step["mode"] = "restore"
                        break
                if step["mode"] == "restore":
                    journal["had_fills"] = True
                    requests = []
                    for index, local_id in enumerate(step["cancel_intents"]):
                        order = await self.refresh(self.state.get_order(local_id))
                        if order["exchange_status"] == "finished" and order["remaining_quantity"] > 0:
                            requests.append({"step": step["step"], "grid_index": index,
                                             "size": (1 if order["size"] > 0 else -1) * order["remaining_quantity"],
                                             "price": order["price"],
                                             "take_profit": order.get("take_profit"),
                                             "stop_loss": order.get("stop_loss")})
                    step["outputs"] = self.identify(requests, journal["transaction"], step["step"], "restore")
                    if step["original"] is None:
                        journal["entries"].pop(str(step["step"]), None)
                    else:
                        journal["entries"][str(step["step"])] = step["original"]
                    LOGGER.warning("entry amendment raced with fill signal=%s step=%s; restoring only cancelled remainder",
                                   signal_id, step["step"])
                step["phase"] = "placing"
                self.state.save_entry_amendment(signal_id, journal)
            if step["mode"] == "replace":
                if step["target"] is None:
                    journal["entries"].pop(str(step["step"]), None)
                else:
                    journal["entries"][str(step["step"])] = step["target"]
            self.state.save_entry_amendment(signal_id, journal)

        await self.fit_pending_orders(journal, spec)
        await self.executor.check_order_capacity(journal["symbol"], spec, sum(
            out["phase"] == "planned" for step in journal["steps"] for out in step["outputs"]))
        for step in journal["steps"]:
            if step["phase"] == "done":
                continue
            await self.ensure_active(journal)
            # fit_pending_orders checked the entire remaining batch against the
            # actual post-cancellation balance, using the original reserve.
            for output in step["outputs"]:
                await self.submit(journal, output)
            if step["mode"] == "replace":
                journal["policies"][str(step["step"])] = journal["policy"]
                if step["target"] is None:
                    journal["entries"].pop(str(step["step"]), None)
                else:
                    journal["entries"][str(step["step"])] = step["target"]
            step["phase"] = "done"
            self.state.save_entry_amendment(signal_id, journal)

        return self.complete(journal)

    async def fit_pending_orders(self, journal: dict[str, Any], spec: Any) -> None:
        account = await self.gateway.get_account()
        total = Decimal(str(account["total"]))
        available = Decimal(str(account["available"]))
        if not total.is_finite() or not available.is_finite() or total <= 0 or available < 0:
            self.reject("invalid account balance during entry amendment")
        if "reserve" not in journal:
            signal = self.state.get_signal(journal["signal_id"])
            initial_total = Decimal(str(signal.get("account_total_at_entry") or total))
            journal["reserve"] = str(max(Decimal("0"), initial_total - Decimal(journal["capital"])))
            self.state.save_entry_amendment(journal["signal_id"], journal)
        reserve = Decimal(journal["reserve"])
        budget = max(Decimal("0"), available - reserve)
        pending = [out for step in journal["steps"] if step["phase"] != "done"
                   for out in step["outputs"] if out["phase"] == "planned"]
        required = self.margin(pending, spec, journal["leverage"])
        LOGGER.info("entry amendment funds signal=%s available=%s reserve=%s required=%s "
                    "budget=%s shortfall=%s", journal["signal_id"], available, reserve,
                    required, budget, max(Decimal("0"), required - budget))
        event('ENTRY_AMENDMENT_FUNDS', signal_id=journal['signal_id'], available=str(available),
              reserve=str(reserve), required_margin=str(required), budget=str(budget),
              shortfall=str(max(Decimal('0'),required-budget)))
        if required <= budget:
            return
        # Race restorations preserve original quantities; scale only replacement
        # orders. Acknowledged/submitting orders are never resized or resubmitted.
        fixed = [out for step in journal["steps"] if step["mode"] == "restore"
                 for out in step["outputs"] if out["phase"] == "planned"]
        fixed_margin = self.margin(fixed, spec, journal["leverage"])
        scalable = required - fixed_margin
        if budget <= fixed_margin or scalable <= 0:
            self.reject("insufficient available balance for entry amendment; journal retained")
        factor = min(Decimal("1"), (budget - fixed_margin) / scalable)
        changes = []
        for step in journal["steps"]:
            if step["phase"] == "done" or step["mode"] != "replace":
                continue
            planned = [out for out in step["outputs"] if out["phase"] == "planned"]
            sizes = [int(Decimal(abs(out["size"])) * factor) for out in planned]
            if any(size < max(1, int(spec.min_size)) for size in sizes):
                self.reject("scaled entry order below minimum contract size; journal retained")
            changes.append((step, planned, sizes))
        for step, planned, sizes in changes:
            before = self.margin(step["outputs"], spec, journal["leverage"])
            for out, size in zip(planned, sizes):
                out["size"] = size if out["size"] > 0 else -size
            after = self.margin(step["outputs"], spec, journal["leverage"])
            if step["target"] and before:
                target = dict(step["target"])
                target["weight_pct"] = str(Decimal(target["weight_pct"]) * after / before)
                step["target"] = target
                journal["entries"][str(step["step"])] = target
        self.state.save_entry_amendment(journal["signal_id"], journal)
        event('ENTRY_AMENDMENT_SCALED', level=logging.WARNING, signal_id=journal['signal_id'],
              factor=str(factor), entries=journal['entries'])
        LOGGER.warning("entry amendment scaled signal=%s factor=%s margin=%s entries=%s",
                       journal["signal_id"], factor,
                       self.margin(pending, spec, journal["leverage"]), journal["entries"])

    def complete(self, journal: dict[str, Any]) -> str:
        signal_id = journal["signal_id"]
        entries = sorted(journal["entries"].values(), key=lambda leg: leg["step"])
        allocation = sum((Decimal(leg["weight_pct"]) for leg in entries), Decimal("0"))
        applied_hash = hashlib.sha256(json.dumps(
            {"entries": entries, "policies": journal["policies"]}, sort_keys=True,
        ).encode()).hexdigest()
        self.state.patch_signal(signal_id, entries=entries, allocation_pct=str(allocation),
                                sizing_capital=journal["capital"],
                                planned_margin=str(Decimal(journal["capital"]) * allocation / 100),
                                entry_policies=journal["policies"], plan_hash=applied_hash,
                                last_entry_revision_hash=journal["revision_hash"])
        if journal["protection_changed"] and all(step["mode"] == "replace" for step in journal["steps"]):
            self.state.patch_signal(signal_id, take_profit=journal["take_profit"], stop_loss=journal["stop_loss"])
        self.state.save_entry_amendment(signal_id, None)
        LOGGER.info("entry amendment completed signal=%s steps=%s", signal_id,
                    [step["step"] for step in journal["steps"]])
        return "updated steps=" + str([step["step"] for step in journal["steps"] if step["mode"] == "replace"]) + " restored_or_skipped=" + str([step["step"] for step in journal["steps"] if step["mode"] != "replace"])

    async def abandon(self, signal_id: int) -> None:
        """Discover submitted orders without placing any more before exit/cancel."""
        journal = self.state.entry_amendments().get(str(signal_id))
        if journal is None:
            return
        unresolved = False
        for step in journal["steps"]:
            for output in step["outputs"]:
                if output["phase"] == "submitting":
                    try:
                        snapshot = await self.gateway.get_futures_order("t-" + output["local_id"])
                    except ExchangeError as exc:
                        if exc.status != 404 and exc.label != "ORDER_NOT_FOUND":
                            raise
                        # Never block a market exit on a missing uncertain POST.
                        # Retain its identity for review and prohibit new entries.
                        unresolved = True
                        LOGGER.error("entry exit has unresolved submission signal=%s text=%s; review required",
                                     signal_id, "t-" + output["local_id"])
                        continue
                    await self.bind(journal, output, snapshot)
        journal["abandoned"] = unresolved
        self.state.save_entry_amendment(signal_id, journal if unresolved else None)
