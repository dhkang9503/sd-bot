"""Atomic JSON state store used for idempotency and bot-order ownership."""

from __future__ import annotations

import json
import os
import re
import copy
import threading
import time
from dataclasses import asdict
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Iterable, Mapping

from .trading_message_parser import Action


def _empty_state() -> dict[str, Any]:
    return {
        "version": 1,
        "events": {},
        "signals": {},
        "orders": {},
        "positions": {},
        "action_dedup": {},
        "completed_operations": {},
        "last_reconciled_at": None,
        "entry_amendments": {},
        "entry_submissions": {},
        "trigger_submissions": {},
        "market_exits": {},
        "profit_transfers": {},
    }


class StateStore:
    """Thread-safe JSON store with atomic replace on every mutation."""

    def __init__(self, path: Path):
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._data = self._load()
        self._batch_depth = 0

    def _load(self) -> dict[str, Any]:
        if not self.path.exists():
            return _empty_state()
        try:
            with self.path.open("r", encoding="utf-8") as source:
                data = json.load(source)
        except (OSError, json.JSONDecodeError) as exc:
            raise RuntimeError(f"cannot read trading state JSON: {self.path}") from exc
        if not isinstance(data, dict) or data.get("version") != 1:
            raise RuntimeError(f"unsupported trading state format: {self.path}")
        # Version 1 files created before exchange reconciliation do not have
        # these fields. Add them in memory and persist them on the next change.
        data.setdefault("positions", {})
        data.setdefault("completed_operations", {})
        data.setdefault("last_reconciled_at", None)
        data.setdefault("entry_amendments", {})
        data.setdefault("entry_submissions", {})
        data.setdefault("trigger_submissions", {})
        data.setdefault("market_exits", {})
        data.setdefault("profit_transfers", {})
        for key in ("events", "signals", "orders", "positions", "action_dedup", "completed_operations", "entry_amendments", "entry_submissions", "trigger_submissions", "market_exits", "profit_transfers"):
            if not isinstance(data.get(key), dict):
                raise RuntimeError(f"invalid trading state section: {key}")
        return data

    def _save(self) -> None:
        if self._batch_depth:
            return
        temporary = self.path.with_name(f".{self.path.name}.{os.getpid()}.tmp")
        try:
            with temporary.open("w", encoding="utf-8", newline="\n") as target:
                json.dump(
                    self._data,
                    target,
                    ensure_ascii=False,
                    indent=2,
                    sort_keys=True,
                )
                target.write("\n")
                target.flush()
                os.fsync(target.fileno())
            os.replace(temporary, self.path)
        finally:
            if temporary.exists():
                temporary.unlink()

    def close(self) -> None:
        # Mutations are persisted eagerly; retained for the prior store API.
        return None

    def claim_event(
        self, event_key: str, chat_id: int, message_id: int, revision: str
    ) -> bool:
        now = time.time()
        with self._lock:
            previous = self._data["events"].get(event_key)
            body_digest = event_key.rsplit(":", 1)[-1]
            legacy_prefix = f"{chat_id}:{message_id}:"
            legacy_suffix = f":{body_digest}"
            legacy_match = any(
                key.startswith(legacy_prefix) and key.endswith(legacy_suffix)
                for key in self._data["events"]
            )
            # Telegram delivery is at-least-once. Never automatically reclaim
            # the same message body, including after a failed attempt: an
            # exchange mutation may have succeeded before the local exception.
            # A real text edit gets a different body digest and event key. The
            # suffix check also recognizes keys written by the former
            # chat:id:revision:digest format during a rolling deployment.
            if previous or legacy_match:
                return False
            self._data["events"][event_key] = {
                "event_key": event_key,
                "chat_id": chat_id,
                "message_id": message_id,
                "revision": revision,
                "status": "processing",
                "error": None,
                "created_at": now,
                "updated_at": now,
            }
            self._save()
        return True

    def finish_event(self, event_key: str) -> None:
        self._set_event_status(event_key, "done", None)

    def fail_event(self, event_key: str, error: str) -> None:
        self._set_event_status(event_key, "failed", error[:2000])

    def _set_event_status(self, event_key: str, status: str, error: str | None) -> None:
        with self._lock:
            event = self._data["events"].get(event_key)
            if event is None:
                return
            event.update(status=status, error=error, updated_at=time.time())
            self._save()

    def get_signal(self, signal_id: int) -> dict[str, Any] | None:
        with self._lock:
            signal = self._data["signals"].get(str(signal_id))
            return dict(signal) if signal else None

    def active_signal_for_symbol(self, symbol: str) -> dict[str, Any] | None:
        with self._lock:
            matches = [
                signal
                for signal in self._data["signals"].values()
                if signal["symbol"] == symbol
                and signal["status"] in {"ACTIVE", "PARTIAL"}
            ]
            if not matches:
                return None
            return dict(max(matches, key=lambda signal: signal["updated_at"]))

    def matching_entry_signal(self, action: Action) -> dict[str, Any] | None:
        """Find the original message identity for a recovered entry plan.

        Match the source leverage and step prices because execution leverage
        and weights can differ from the original message.
        """
        if len(action.symbols) != 1 or action.side is None:
            return None
        prices = sorted((leg.step, leg.low, leg.high) for leg in action.entries)
        with self._lock:
            matches = []
            for signal in self._data["signals"].values():
                if (signal["symbol"] != action.symbols[0]
                        or signal["side"] != action.side.value
                        or signal.get("source_leverage", signal["leverage"]) != action.leverage):
                    continue
                stored_prices = sorted(
                    (leg["step"], Decimal(leg["low"]), Decimal(leg["high"]))
                    for leg in signal["entries"]
                )
                if stored_prices == prices:
                    matches.append(signal)
            return dict(max(matches, key=lambda signal: signal["updated_at"])) if matches else None

    def active_signals(self) -> list[dict[str, Any]]:
        with self._lock:
            return [
                dict(signal)
                for signal in self._data["signals"].values()
                if signal["status"] in {"ACTIVE", "PARTIAL"}
            ]

    def rebind_recovered_signal(self, fallback_id: int, channel_id: int) -> None:
        """Move a verified recovery identity and its owned orders atomically."""
        if fallback_id >= 0 or channel_id <= 0:
            raise ValueError("recovery rebinding requires a negative ID and a channel message ID")
        with self._lock:
            source = self._data["signals"].get(str(fallback_id))
            if source is None:
                raise RuntimeError("recovery fallback signal is missing")
            if str(fallback_id) in self._data["entry_amendments"] or str(channel_id) in self._data["entry_amendments"]:
                raise RuntimeError("cannot rebind recovery while entry amendment is pending")
            if any(fallback_id in target["signal_ids"] or channel_id in target["signal_ids"]
                   or target["signal_id"] in {fallback_id, channel_id}
                   for journal in self._data["market_exits"].values() for target in journal["targets"]):
                raise RuntimeError("cannot rebind recovery while market exit is pending")
            if str(fallback_id) in self._data['entry_submissions'] or str(channel_id) in self._data['entry_submissions']:
                raise RuntimeError('cannot rebind recovery while initial entry is pending')
            destination = self._data["signals"].get(str(channel_id))
            if (destination and destination["status"] in {"ACTIVE", "PARTIAL"}) or any(
                order["signal_id"] == channel_id and order["status"] == "OPEN"
                for order in self._data["orders"].values()
            ):
                raise RuntimeError("cannot rebind recovery onto another active signal or its orders")
            self._data["signals"][str(channel_id)] = {
                **source, "signal_id": channel_id,
                "recovered_from_signal_id": fallback_id, "updated_at": time.time(),
            }
            del self._data["signals"][str(fallback_id)]
            for order in self._data["orders"].values():
                if order["signal_id"] == fallback_id:
                    order["signal_id"] = channel_id
            for record in self._data['profit_transfers'].get('records', {}).values():
                if record['signal_id'] == fallback_id:
                    record['signal_id'] = channel_id
            self._save()

    def upsert_signal(
        self,
        action: Action,
        plan_hash: str,
        *,
        account_total: Any | None = None,
        planned_margin: Any | None = None,
        sizing_capital: Any | None = None,
        entry_policy: dict[str, Any] | None = None,
        source_leverage: int | None = None,
    ) -> dict[str, Any] | None:
        if (
            action.signal_id is None
            or not action.symbols
            or action.side is None
            or action.leverage is None
        ):
            raise ValueError("entry action is missing signal identity")
        with self._lock:
            previous = self._data["signals"].get(str(action.signal_id))
            self._data["signals"][str(action.signal_id)] = {
                "signal_id": action.signal_id,
                "symbol": action.symbols[0],
                "side": action.side.value,
                "leverage": action.leverage,
                "source_leverage": source_leverage if source_leverage is not None else action.leverage,
                "allocation_pct": str(
                    sum((leg.weight_pct for leg in action.entries), start=0)
                ),
                "entries": [
                    {
                        "step": leg.step,
                        "low": str(leg.low),
                        "high": str(leg.high),
                        "weight_pct": str(leg.weight_pct),
                    }
                    for leg in action.entries
                ],
                "take_profit": (
                    str(action.take_profit) if action.take_profit is not None else None
                ),
                "stop_loss": (
                    str(action.stop_loss) if action.stop_loss is not None else None
                ),
                "account_total_at_entry": (
                    str(account_total)
                    if account_total is not None
                    else (previous or {}).get("account_total_at_entry")
                ),
                "planned_margin": (
                    str(planned_margin)
                    if planned_margin is not None
                    else (previous or {}).get("planned_margin")
                ),
                "sizing_capital": str(sizing_capital) if sizing_capital is not None
                    else (previous or {}).get("sizing_capital"),
                "entry_policies": {
                    str(leg.step): dict(entry_policy) for leg in action.entries
                } if entry_policy is not None else (previous or {}).get("entry_policies", {}),
                "plan_hash": plan_hash,
                "status": "ACTIVE",
                "updated_at": time.time(),
            }
            self._save()
            return dict(previous) if previous else None

    def set_signal_status(self, signal_id: int, status: str) -> None:
        with self._lock:
            signal = self._data["signals"].get(str(signal_id))
            if signal is None:
                return
            signal.update(status=status, updated_at=time.time())
            self._save()

    def set_symbol_signals_status(self, symbol: str, status: str) -> None:
        changed = False
        with self._lock:
            now = time.time()
            for signal in self._data["signals"].values():
                if signal["symbol"] == symbol and signal["status"] in {
                    "ACTIVE",
                    "PARTIAL",
                }:
                    signal.update(status=status, updated_at=now)
                    changed = True
            if changed:
                self._save()

    def add_order(
        self,
        local_id: str,
        signal_id: int | None,
        symbol: str,
        kind: str,
        gate_order_id: str | int | None,
        **metadata: Any,
    ) -> None:
        now = time.time()
        with self._lock:
            previous = self._data["orders"].get(local_id)
            self._data["orders"][local_id] = {
                **(previous if previous and previous.get("gate_order_id") == str(gate_order_id) else {}),
                "local_id": local_id,
                "signal_id": signal_id,
                "symbol": symbol,
                "kind": kind,
                "gate_order_id": (
                    str(gate_order_id) if gate_order_id is not None else None
                ),
                "status": "OPEN",
                "created_at": previous["created_at"] if previous else now,
                "updated_at": now,
                **metadata,
            }
            self._save()

    def entry_orders(self, signal_id: int) -> list[dict[str, Any]]:
        """Include terminal orders: a leg stays frozen after its first fill."""
        with self._lock:
            return [dict(order) for order in self._data["orders"].values()
                    if order["signal_id"] == signal_id and order["kind"] == "ENTRY"]

    def get_order(self, local_id: str) -> dict[str, Any] | None:
        with self._lock:
            order = self._data["orders"].get(local_id)
            return dict(order) if order else None

    def observe_entry_order(self, local_id: str, snapshot: Mapping[str, Any]) -> bool:
        """Persist signed size and monotonic fill count from an identified Gate order."""
        try:
            size = Decimal(str(snapshot["size"]))
            left = abs(Decimal(str(snapshot["left"])))
            price = Decimal(str(snapshot["price"]))
            if (not all(value.is_finite() for value in (size, left, price))
                    or size == 0 or left > abs(size) or price <= 0
                    or size != size.to_integral_value() or left != left.to_integral_value()
                    or snapshot.get("status") not in {"open", "finished"}):
                return False
        except (KeyError, InvalidOperation, TypeError, ValueError):
            return False
        with self._lock:
            order = self._data["orders"].get(local_id)
            if order is None or order["kind"] != "ENTRY":
                return False
            snapshot_id = str(snapshot.get("id_string") or snapshot.get("id") or "")
            if not snapshot_id or (order.get("gate_order_id")
                                   and snapshot_id != str(order["gate_order_id"])):
                return False
            match = re.match(r"^sd-?\d+l(\d+)g", local_id)
            if order.get("step") is None and match:
                order["step"] = int(match.group(1))
            changes = dict(
                size=int(size), price=str(price), remaining_quantity=int(left),
                filled_quantity=max(int(order.get("filled_quantity", 0)), int(abs(size) - left)),
                fill_known=True, exchange_status=snapshot["status"],
                finish_as=snapshot.get("finish_as"), gate_order_id=snapshot_id,
                status="OPEN" if snapshot["status"] == "open" else "FINISHED",
            )
            changed = any(order.get(key) != value for key, value in changes.items())
            order.update(changes)
            for stored, remote in (("take_profit", "tpsl_tp_trigger_price"),
                                   ("stop_loss", "tpsl_sl_trigger_price")):
                if stored not in order and snapshot.get(remote):
                    order[stored] = str(snapshot[remote])
                    changed = True
            if changed:
                order["updated_at"] = time.time()
                self._save()
            return True

    def patch_signal(self, signal_id: int, **changes: Any) -> None:
        with self._lock:
            signal = self._data["signals"].get(str(signal_id))
            if signal is None:
                raise ValueError(f"unknown signal: {signal_id}")
            signal.update(changes, updated_at=time.time())
            self._save()

    def begin_entry(self, action: Action, plan_hash: str, journal: dict[str, Any],
                    *, profit_record: dict[str, Any] | None = None, **fields) -> None:
        # Signal identity and first-order intents become durable together.
        with self._lock:
            before = copy.deepcopy(self._data)
            self._batch_depth += 1
            try:
                self.upsert_signal(action, plan_hash, **fields)
                self.save_entry_submission(action.signal_id, journal)
                if profit_record is not None:
                    ledger = self._data['profit_transfers']
                    ledger.setdefault('cumulative_pnl', '0')
                    ledger.setdefault('high_water', '0')
                    ledger.setdefault('carry', '0')
                    ledger.setdefault('records', {})[profit_record['id']] = copy.deepcopy(profit_record)
            except Exception:
                self._data = before
                raise
            finally:
                self._batch_depth -= 1
            try:
                self._save()
            except BaseException:
                self._data = before
                raise

    def profit_transfers(self) -> dict[str, Any]:
        with self._lock:
            return copy.deepcopy(self._data['profit_transfers'])

    def save_profit_transfers(self, ledger: dict[str, Any]) -> None:
        with self._lock:
            previous = self._data['profit_transfers']
            self._data['profit_transfers'] = copy.deepcopy(ledger)
            try:
                self._save()
            except BaseException:
                self._data['profit_transfers'] = previous
                raise

    def acknowledge_entry_order(
        self, journal: dict[str, Any], output: dict[str, Any],
        snapshot: Mapping[str, Any], *, amendment: bool = False,
    ) -> bool:
        """Commit order ownership, fills and submission progress in one write.

        The caller has already persisted the submitting intent before POST.
        Invalid acknowledgements or failed writes leave that intent uncertain,
        so a retry discovers the accepted order instead of submitting it again.
        """
        signal_id, local_id = journal["signal_id"], output["local_id"]
        section = "entry_amendments" if amendment else "entry_submissions"
        key = str(signal_id)
        with self._lock:
            previous_journal = self._data[section].get(key)
            if previous_journal is None:
                raise ValueError("entry acknowledgement has no persisted submission")
            # Only these two rows change. Avoid copying the entire trading state
            # for every grid point; journal saves replace their stored copy.
            previous_order = copy.deepcopy(self._data["orders"].get(local_id))
            previous_output = dict(output)
            previous_had_fills = journal.get("had_fills")

            def rollback() -> None:
                if previous_order is None:
                    self._data["orders"].pop(local_id, None)
                else:
                    self._data["orders"][local_id] = previous_order
                self._data[section][key] = previous_journal
                output.clear()
                output.update(previous_output)
                if amendment:
                    journal["had_fills"] = previous_had_fills

            try:
                self._batch_depth += 1
                try:
                    self.add_order(
                        local_id, signal_id, journal["symbol"], "ENTRY",
                        snapshot.get("id_string") or snapshot.get("id"),
                        **{field: output.get(field) for field in (
                            "step", "grid_index", "size", "price", "take_profit", "stop_loss",
                        )},
                    )
                    valid = self.observe_entry_order(local_id, snapshot)
                    if valid:
                        output["phase"] = "acknowledged"
                        if amendment:
                            output["gate_order_id"] = str(snapshot.get("id_string") or snapshot["id"])
                            journal["had_fills"] = bool(previous_had_fills or
                                self._data["orders"][local_id]["filled_quantity"])
                            self.save_entry_amendment(signal_id, journal)
                        else:
                            self.save_entry_submission(signal_id, journal)
                finally:
                    self._batch_depth -= 1
                if valid:
                    self._save()
                    return True
            except BaseException:
                rollback()
                raise
            rollback()
            return False

    def operation_completed(self, key: str) -> bool:
        with self._lock:
            return key in self._data['completed_operations']

    def complete_operation(self, key: str) -> None:
        with self._lock:
            self._data['completed_operations'][key] = time.time()
            self._save()

    def trigger_submissions(self) -> dict[str, dict[str, Any]]:
        with self._lock:
            return copy.deepcopy(self._data['trigger_submissions'])

    def save_trigger_submission(self, key: str, output: dict[str, Any] | None) -> None:
        with self._lock:
            if output is None:
                self._data['trigger_submissions'].pop(key, None)
            else:
                self._data['trigger_submissions'][key] = copy.deepcopy(output)
            self._save()

    def entry_submissions(self) -> dict[str, dict[str, Any]]:
        with self._lock:
            return copy.deepcopy(self._data["entry_submissions"])

    def save_entry_submission(self, signal_id: int, journal: dict[str, Any] | None) -> None:
        with self._lock:
            if journal is None:
                self._data["entry_submissions"].pop(str(signal_id), None)
            else:
                self._data["entry_submissions"][str(signal_id)] = copy.deepcopy(journal)
            self._save()

    def entry_amendments(self) -> dict[str, dict[str, Any]]:
        with self._lock:
            return copy.deepcopy(self._data["entry_amendments"])

    def market_exits(self) -> dict[str, dict[str, Any]]:
        with self._lock:
            return copy.deepcopy(self._data["market_exits"])

    def save_market_exit(self, fingerprint: str, journal: dict[str, Any] | None) -> None:
        with self._lock:
            if journal is None:
                self._data["market_exits"].pop(fingerprint, None)
            else:
                self._data["market_exits"][fingerprint] = copy.deepcopy(journal)
            self._save()

    def save_entry_amendment(self, signal_id: int, amendment: dict[str, Any] | None) -> None:
        with self._lock:
            if amendment is None:
                self._data["entry_amendments"].pop(str(signal_id), None)
            else:
                self._data["entry_amendments"][str(signal_id)] = copy.deepcopy(amendment)
            self._save()

    def open_orders(
        self,
        *,
        signal_id: int | None = None,
        symbols: Iterable[str] | None = None,
        kinds: Iterable[str] | None = None,
    ) -> list[dict[str, Any]]:
        symbol_set = set(symbols) if symbols else None
        kind_set = set(kinds) if kinds else None
        with self._lock:
            return [
                dict(order)
                for order in self._data["orders"].values()
                if order["status"] == "OPEN"
                and (signal_id is None or order["signal_id"] == signal_id)
                and (symbol_set is None or order["symbol"] in symbol_set)
                and (kind_set is None or order["kind"] in kind_set)
            ]

    def close_order(self, local_id: str, status: str = "CANCELLED") -> None:
        with self._lock:
            order = self._data["orders"].get(local_id)
            if order is None:
                return
            order.update(status=status, updated_at=time.time())
            self._save()

    def reconcile_exchange(
        self,
        *,
        positions: Mapping[str, Mapping[str, Any]],
        open_futures_order_ids: Iterable[str],
        open_price_order_ids: Iterable[str],
    ) -> dict[str, int]:
        """Apply one atomic snapshot of Gate positions and open bot orders."""

        now = time.time()
        futures_ids = {str(order_id) for order_id in open_futures_order_ids}
        price_ids = {str(order_id) for order_id in open_price_order_ids}
        position_fields = (
            "contract",
            "size",
            "value",
            "entry_price",
            "mark_price",
            "unrealised_pnl",
            "realised_pnl",
            "leverage",
            "liq_price",
            "liquidation_price",
            "margin",
            "initial_margin",
            "maintenance_margin",
            "pending_orders",
            "mode",
            "pos_margin_mode",
        )
        finished_orders = 0
        closed_signals = 0

        with self._lock:
            for symbol, position in positions.items():
                snapshot = {
                    field: position.get(field)
                    for field in position_fields
                    if field in position
                }
                snapshot["updated_at"] = now
                self._data["positions"][symbol] = snapshot

            for order in self._data["orders"].values():
                if order["status"] != "OPEN" or not order.get("gate_order_id"):
                    continue
                open_ids = (
                    price_ids if order["kind"] in {"STOP", "TP"} else futures_ids
                )
                if str(order["gate_order_id"]) not in open_ids:
                    order.update(status="FINISHED", updated_at=now)
                    finished_orders += 1

            for signal in self._data["signals"].values():
                if signal["status"] not in {"ACTIVE", "PARTIAL"}:
                    continue
                symbol = str(signal["symbol"])
                position = positions.get(symbol, {})
                try:
                    position_size = Decimal(str(position.get("size") or "0"))
                except InvalidOperation as exc:
                    raise RuntimeError(
                        f"invalid Gate position size for {symbol}: {position.get('size')}"
                    ) from exc
                has_open_entry = any(
                    order["status"] == "OPEN"
                    and order["kind"] == "ENTRY"
                    and order["signal_id"] == signal["signal_id"]
                    for order in self._data["orders"].values()
                )
                has_pending_exit = any(
                    signal["signal_id"] in target["signal_ids"] and not target["done"]
                    for journal in self._data["market_exits"].values()
                    for target in journal["targets"]
                )
                if position_size == 0 and not has_open_entry and not has_pending_exit and str(signal["signal_id"]) not in self._data["entry_amendments"]:
                    signal.update(status="CLOSED", updated_at=now)
                    closed_signals += 1

            self._data["last_reconciled_at"] = now
            self._save()

        return {
            "finished_orders": finished_orders,
            "closed_signals": closed_signals,
        }

    def is_recent_action(self, fingerprint: str, window_seconds: int) -> bool:
        cutoff = time.time() - window_seconds
        with self._lock:
            executed_at = self._data["action_dedup"].get(fingerprint)
            if executed_at is None:
                return False
            if executed_at >= cutoff:
                return True
            del self._data["action_dedup"][fingerprint]
            self._save()
            return False

    def remember_action(self, fingerprint: str) -> None:
        with self._lock:
            self._data["action_dedup"][fingerprint] = time.time()
            self._save()


def action_json(action: Action) -> str:
    def default(value: Any) -> str:
        return value.value if hasattr(value, "value") else str(value)

    return json.dumps(asdict(action), default=default, sort_keys=True, ensure_ascii=False)

