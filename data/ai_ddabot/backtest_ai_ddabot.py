"""Signal-price accounting for AI따봇 (신), starting with 100 USDT.

This is a replay of the exported *final message text*, not an exchange fill
backtest. It assumes every entry, target, stop, and reported close price fills
exactly. There is no market data, funding, spread, slippage, liquidation,
minimum order size, or margin availability model.

Run: python data/backtest_ai_ddabot.py
"""

from __future__ import annotations

import argparse
import json
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal, getcontext
from pathlib import Path

from analyze_ai_ddabot import EXIT_KINDS, SOURCE, classify


getcontext().prec = 40
ZERO = Decimal("0")
ONE = Decimal("1")
STARTING_BALANCE = Decimal("100")


@dataclass
class Position:
    message_id: int
    symbol: str
    date: str
    direction: int
    entry: Decimal
    stop: Decimal
    targets: tuple[Decimal, ...]
    weights: tuple[Decimal, ...]
    notional: Decimal
    initial_stop: Decimal
    remaining: Decimal = ONE
    targets_filled: set[int] = field(default_factory=set)
    gross_pnl: Decimal = ZERO
    fees: Decimal = ZERO
    close_kind: str | None = None
    close_message_id: int | None = None
    close_date: str | None = None


def parsed_messages(path: Path) -> list[tuple[dict, dict]]:
    events = []
    with path.open(encoding="utf-8") as source:
        for line in source:
            message = json.loads(line)
            event, problems = classify(message)
            # The shape analyzer reports linkage issues separately, but any
            # structural problem makes an individual message unusable here.
            if problems:
                raise ValueError(f"message {message['id']}: {problems}")
            events.append((message, event))
    return events


def map_messages_to_trades(
    events: list[tuple[dict, dict]],
) -> tuple[dict[int, int], dict[str, set[int]]]:
    """Link messages to their latest active entry using the replay's rules.

    This is for retrospective attribution. An exit type cannot be known when
    its entry message first arrives.
    """
    active: dict[str, tuple[dict, dict]] = {}
    message_to_entry: dict[int, int] = {}
    closed_by_kind: dict[str, set[int]] = {}
    for message, event in events:
        kind = event["kind"]
        symbol = event.get("symbol")
        if kind == "entry":
            prior = active.get(symbol)
            if prior:
                prior_message, prior_event = prior
                same_signal = (
                    prior_event["entry"] == event["entry"]
                    and prior_event["stop"] == event["stop"]
                    and prior_event["targets"] == event["targets"]
                    and abs(
                        (datetime.fromisoformat(message["date"]) - datetime.fromisoformat(prior_message["date"])).total_seconds()
                    ) <= 60
                )
                if same_signal:
                    message_to_entry[message["id"]] = prior_message["id"]
                    continue
            active[symbol] = (message, event)
            message_to_entry[message["id"]] = message["id"]
        elif symbol in active:
            entry_message, entry_event = active[symbol]
            message_to_entry[message["id"]] = entry_message["id"]
            if kind in EXIT_KINDS:
                closed_by_kind.setdefault(kind, set()).add(entry_message["id"])
                del active[symbol]
    return message_to_entry, closed_by_kind


def limit_open_positions(
    events: list[tuple[dict, dict]], max_positions: int
) -> tuple[list[tuple[dict, dict]], dict]:
    """Skip an entry, and all its later messages, while the cap is occupied."""
    message_to_entry, _ = map_messages_to_trades(events)
    accepted: set[int] = set()
    open_entries: set[int] = set()
    skipped: set[int] = set()
    for message, event in events:
        trade_id = message_to_entry.get(message["id"])
        if trade_id is None:
            continue
        if event["kind"] == "entry" and message["id"] == trade_id:
            if len(open_entries) < max_positions:
                accepted.add(trade_id)
                open_entries.add(trade_id)
            else:
                skipped.add(trade_id)
        elif event["kind"] in EXIT_KINDS and trade_id in open_entries:
            open_entries.remove(trade_id)
    filtered = [
        (message, event)
        for message, event in events
        if message_to_entry.get(message["id"]) in accepted
    ]
    return filtered, {
        "max_open_positions": max_positions,
        "accepted_entry_signals": len(accepted),
        "skipped_entry_signals_due_to_cap": len(skipped),
        "selected_entries_without_exit_at_end": sorted(open_entries),
        "retained_message_count": len(filtered),
    }


def simulate(
    events: list[tuple[dict, dict]],
    exposure: Decimal,
    fee_rate: Decimal,
    include_trades: bool = False,
) -> dict:
    balance = STARTING_BALANCE
    peak_balance = balance
    max_drawdown = ZERO
    gross_pnl = ZERO
    total_fees = ZERO
    active: dict[str, Position] = {}
    unresolved: list[Position] = []
    closed: list[Position] = []
    counts = Counter()
    anomalies: dict[str, list[int]] = {}
    max_active = 0
    max_all_open = 0
    max_margin_to_balance = ZERO
    max_active_margin_to_balance = ZERO

    def flag(name: str, message_id: int) -> None:
        anomalies.setdefault(name, []).append(message_id)

    def book(delta: Decimal) -> None:
        nonlocal balance, peak_balance, max_drawdown
        balance += delta
        peak_balance = max(peak_balance, balance)
        if peak_balance > 0:
            max_drawdown = max(max_drawdown, (peak_balance - balance) / peak_balance)

    def fill(position: Position, fraction: Decimal, price: Decimal, reason: str) -> None:
        nonlocal gross_pnl, total_fees
        if not ZERO < fraction <= position.remaining:
            raise ValueError(f"invalid fill fraction for {position.message_id}: {fraction}")
        pnl = position.notional * fraction * position.direction * (price / position.entry - ONE)
        fee = position.notional * fraction * (price / position.entry) * fee_rate
        position.gross_pnl += pnl
        position.fees += fee
        position.remaining -= fraction
        gross_pnl += pnl
        total_fees += fee
        book(pnl - fee)
        counts[f"fill_{reason}"] += 1

    def fill_targets(position: Position, highest: int, message_id: int) -> None:
        for target_number in range(1, highest + 1):
            if target_number in position.targets_filled:
                continue
            fraction = position.weights[target_number - 1]
            if fraction > position.remaining:
                flag("target_exceeds_remaining", message_id)
                fraction = position.remaining
            if fraction > 0:
                fill(position, fraction, position.targets[target_number - 1], f"tp{target_number}")
            position.targets_filled.add(target_number)
        if highest >= 1:
            # TP1 text says the remaining stop moves to entry; never loosen a
            # stop that was already more protective.
            position.stop = (
                max(position.stop, position.entry)
                if position.direction == 1
                else min(position.stop, position.entry)
            )

    for message, event in events:
        kind = event["kind"]
        symbol = event.get("symbol")
        message_id = message["id"]

        if kind == "entry":
            prior = active.get(symbol)
            if prior:
                same_signal = (
                    prior.entry == Decimal(event["entry"])
                    and prior.initial_stop == Decimal(event["stop"])
                    and prior.targets == tuple(map(Decimal, event["targets"]))
                    and abs(
                        (datetime.fromisoformat(message["date"]) - datetime.fromisoformat(prior.date)).total_seconds()
                    ) <= 60
                )
                if same_signal:
                    counts["duplicate_entry_ignored"] += 1
                    flag("duplicate_entry", message_id)
                    continue
                unresolved.append(prior)
                counts["superseded_without_exit"] += 1
                flag("superseded_without_exit", prior.message_id)
            if balance <= 0:
                counts["entry_after_nonpositive_balance"] += 1
                continue
            notional = balance * exposure
            entry_fee = notional * fee_rate
            direction = 1 if event["side"] == "long" else -1
            position = Position(
                message_id=message_id,
                symbol=symbol,
                date=message["date"],
                direction=direction,
                entry=Decimal(event["entry"]),
                stop=Decimal(event["stop"]),
                targets=tuple(map(Decimal, event["targets"])),
                weights=tuple(Decimal(share) / 100 for share in event["shares"]),
                notional=notional,
                initial_stop=Decimal(event["stop"]),
                fees=entry_fee,
            )
            active[symbol] = position
            total_fees += entry_fee
            book(-entry_fee)
            counts["entry_executed"] += 1
        elif symbol:
            position = active.get(symbol)
            if not position:
                counts["event_without_active_entry"] += 1
                if kind in EXIT_KINDS:
                    flag("orphan_exit", message_id)
                continue
            if kind in {"tp1_hit", "tp2_hit", "tp3_hit"}:
                fill_targets(position, int(kind[2]), message_id)
            elif kind == "stop_move":
                stop_fields = event["stop_move"]
                old_stop = Decimal(stop_fields["기존 SL"])
                new_stop = Decimal(stop_fields["조정 SL"])
                if old_stop != position.stop:
                    flag("stop_old_price_mismatch", message_id)
                if event["direction"] != ("long" if position.direction == 1 else "short"):
                    flag("stop_side_mismatch", message_id)
                if (position.direction == 1 and new_stop <= position.stop) or (
                    position.direction == -1 and new_stop >= position.stop
                ):
                    flag("stop_not_tightened", message_id)
                else:
                    position.stop = new_stop
                    counts["stop_amended"] += 1
            elif kind in EXIT_KINDS:
                reference = event.get("entry_reference")
                if reference:
                    matching = (
                        reference["side"] == ("long" if position.direction == 1 else "short")
                        and Decimal(reference["price"]) == position.entry
                        and abs(
                            datetime.fromisoformat(position.date).timestamp() * 1000
                            - reference["timestamp_ms"]
                        ) < 60_000
                    )
                    if not matching:
                        flag("exit_reference_mismatch", message_id)
                        continue
                target_stage = {
                    "tp1_breakeven_exit": 1,
                    "tp2_breakeven_exit": 2,
                    "tp3_breakeven_exit": 3,
                    "tp1_profit_exit": 1,
                    "tp4_exit": 4,
                }.get(kind, 0)
                if target_stage:
                    fill_targets(position, target_stage, message_id)
                if position.remaining:
                    close_price = (
                        position.stop if kind == "stop_exit" else
                        Decimal(event["fill"]) if kind in {"risk_exit", "profit_exit", "tp1_profit_exit"} else
                        position.entry
                    )
                    fill(position, position.remaining, close_price, kind)
                position.close_kind = kind
                position.close_message_id = message_id
                position.close_date = message["date"]
                closed.append(position)
                del active[symbol]
                counts[f"closed_{kind}"] += 1

        max_active = max(max_active, len(active))
        max_all_open = max(max_all_open, len(active) + len(unresolved))
        # The unresolved trades have no observed close. This is exposure at
        # original prices, not mark-to-market margin or a margin enforcement.
        active_reserved = sum(
            (position.notional / 20) * position.remaining for position in active.values()
        )
        reserved = active_reserved + sum(
            (position.notional / 20) * position.remaining for position in unresolved
        )
        if balance > 0:
            max_margin_to_balance = max(max_margin_to_balance, reserved / balance)
            max_active_margin_to_balance = max(
                max_active_margin_to_balance, active_reserved / balance
            )

    wins = sum(position.gross_pnl - position.fees > 0 for position in closed)
    losses = sum(position.gross_pnl - position.fees < 0 for position in closed)
    winning_pnl = [position.gross_pnl - position.fees for position in closed if position.gross_pnl - position.fees > 0]
    losing_pnl = [position.gross_pnl - position.fees for position in closed if position.gross_pnl - position.fees < 0]

    def initial_risk(position: Position) -> Decimal:
        return position.notional * abs(position.entry - position.initial_stop) / position.entry

    def trade_row(position: Position) -> dict:
        risk = initial_risk(position)
        target_reward = sum(
            weight * position.direction * (target - position.entry)
            for weight, target in zip(position.weights, position.targets)
        )
        return {
            "entry_message_id": position.message_id,
            "close_message_id": position.close_message_id,
            "symbol": position.symbol,
            "side": "long" if position.direction == 1 else "short",
            "entry_date": position.date,
            "close_date": position.close_date,
            "status": position.close_kind or "open_without_exit_message",
            "entry_price": str(position.entry),
            "initial_stop_price": str(position.initial_stop),
            "planned_full_tp_reward_risk": str(target_reward / abs(position.entry - position.initial_stop)),
            "initial_risk_usdt": str(risk),
            "gross_realized_r": str(position.gross_pnl / risk),
            "net_realized_r": str((position.gross_pnl - position.fees) / risk),
            "gross_realized_pnl_usdt": str(position.gross_pnl),
            "modeled_fees_usdt": str(position.fees),
            "net_realized_pnl_usdt": str(position.gross_pnl - position.fees),
            "remaining_fraction": str(position.remaining),
        }

    win_r_values = [
        (position.gross_pnl - position.fees) / initial_risk(position)
        for position in closed
        if position.gross_pnl - position.fees > 0
    ]
    loss_r_values = [
        (position.gross_pnl - position.fees) / initial_risk(position)
        for position in closed
        if position.gross_pnl - position.fees < 0
    ]
    avg_win_r = sum(win_r_values, ZERO) / len(win_r_values) if win_r_values else ZERO
    avg_loss_r = sum(loss_r_values, ZERO) / len(loss_r_values) if loss_r_values else ZERO
    pnl_by_exit_kind: dict[str, Decimal] = {}
    for position in closed:
        kind = position.close_kind or "unknown"
        pnl_by_exit_kind[kind] = pnl_by_exit_kind.get(kind, ZERO) + position.gross_pnl
    result = {
        "starting_balance": str(STARTING_BALANCE),
        "exposure_multiple_of_balance": str(exposure),
        "fee_rate_per_fill": str(fee_rate),
        "realized_balance_excluding_open_mark_to_market": str(balance),
        "gross_realized_pnl": str(gross_pnl),
        "total_modeled_fees": str(total_fees),
        "closed_trades": len(closed),
        "winning_closed_trades_after_fees": wins,
        "losing_closed_trades_after_fees": losses,
        "flat_closed_trades_after_fees": len(closed) - wins - losses,
        "win_rate_all_closed": str(Decimal(wins) / len(closed)) if closed else None,
        "average_winner_r": str(avg_win_r),
        "average_loser_r": str(avg_loss_r),
        "average_win_loss_r_ratio": str(avg_win_r / abs(avg_loss_r)) if avg_loss_r else None,
        "average_winner_pnl_usdt": str(sum(winning_pnl, ZERO) / len(winning_pnl)) if winning_pnl else None,
        "average_loser_pnl_usdt": str(sum(losing_pnl, ZERO) / len(losing_pnl)) if losing_pnl else None,
        "gross_pnl_by_exit_kind": {kind: str(pnl) for kind, pnl in pnl_by_exit_kind.items()},
        "realized_balance_max_drawdown_fraction": str(max_drawdown),
        "max_active_symbols": max_active,
        "max_open_including_unresolved": max_all_open,
        "max_estimated_margin_to_realized_balance": str(max_margin_to_balance),
        "max_active_margin_to_realized_balance": str(max_active_margin_to_balance),
        "open_at_end": {symbol: position.message_id for symbol, position in active.items()},
        "unresolved_entry_ids": [position.message_id for position in unresolved],
        "counts": dict(counts),
        "anomalies": {name: {"count": len(ids), "sample_ids": ids[:20]} for name, ids in anomalies.items()},
    }
    if include_trades:
        result["trades"] = [trade_row(position) for position in closed]
        result["open_trades"] = [trade_row(position) for position in active.values()]
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="Replay AI따봇 signals at posted prices")
    parser.add_argument(
        "--exclude-stop-exits",
        action="store_true",
        help="Retrospectively omit whole trades that later end as '손절가 도달'",
    )
    parser.add_argument(
        "--max-open-positions",
        type=int,
        help="Ignore new entry signals while this many positions are already open",
    )
    parser.add_argument(
        "--show-trades",
        action="store_true",
        help="Include per-trade reward/risk and P&L for each scenario",
    )
    args = parser.parse_args()
    if args.max_open_positions is not None and args.max_open_positions < 1:
        parser.error("--max-open-positions must be at least 1")
    if args.max_open_positions is not None and args.exclude_stop_exits:
        parser.error("Use only one of --max-open-positions and --exclude-stop-exits")
    events = parsed_messages(SOURCE)
    filter_info = None
    if args.max_open_positions is not None:
        events, filter_info = limit_open_positions(events, args.max_open_positions)
    if args.exclude_stop_exits:
        message_to_entry, closed_by_kind = map_messages_to_trades(events)
        excluded_entries = closed_by_kind.get("stop_exit", set())
        events = [
            (message, event)
            for message, event in events
            if message_to_entry.get(message["id"]) not in excluded_entries
        ]
        filter_info = {
            "excluded_whole_trades_ending_at_stop": len(excluded_entries),
            "retained_message_count": len(events),
            "warning": "The future exit type was used to select trades; this is not a live-implementable strategy.",
        }
    # Two interpretations of '비중 10%': 10% margin at 20x leverage,
    # or 10% of balance as the position's notional value. The rates below are
    # sensitivities, not claims about the user's actual Gate fee tier.
    scenarios = {
        "10pct_margin_20x_zero_fee": (Decimal("2"), ZERO),
        "10pct_margin_20x_fee_0_02pct": (Decimal("2"), Decimal("0.0002")),
        "10pct_margin_20x_fee_0_05pct": (Decimal("2"), Decimal("0.0005")),
        "10pct_notional_zero_fee": (Decimal("0.1"), ZERO),
        "10pct_notional_fee_0_05pct": (Decimal("0.1"), Decimal("0.0005")),
    }
    report = {
        name: simulate(events, *parameters, include_trades=args.show_trades)
        for name, parameters in scenarios.items()
    }
    if filter_info:
        report = {"filter": filter_info, "scenarios": report}
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
