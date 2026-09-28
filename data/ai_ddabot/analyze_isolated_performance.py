"""Analyze all AI따봇 signals as independent isolated-margin positions.

Assumptions:
- 20x leverage and 10% of a 100 USDT seed as isolated margin per position.
- Posted entry/TP/SL/fill prices execute exactly.
- Gross results exclude fees, funding, slippage and liquidation.
- 1R is the full-position loss from entry to the originally posted stop.

Run:
    python data/analyze_isolated_performance.py
"""

from __future__ import annotations

import json
import statistics
from collections import defaultdict
from decimal import Decimal

from backtest_ai_ddabot import SOURCE, parsed_messages, simulate


LEVERAGE = Decimal("20")
SEED = Decimal("100")
MARGIN_FRACTION = Decimal("0.10")
MARGIN_PER_POSITION = SEED * MARGIN_FRACTION
WEIGHTS = (Decimal("0.50"), Decimal("0.25"), Decimal("0.15"), Decimal("0.10"))


def percentile(values: list[Decimal], fraction: Decimal) -> Decimal:
    ordered = sorted(values)
    index = int((len(ordered) - 1) * fraction)
    return ordered[index]


def stats(values: list[Decimal]) -> dict[str, str]:
    return {
        "mean": str(sum(values, Decimal()) / len(values)),
        "median": str(Decimal(str(statistics.median(values)))),
        "min": str(min(values)),
        "max": str(max(values)),
    }


def unique_entries(events: list[tuple[dict, dict]]) -> tuple[list[tuple[dict, dict]], list[int]]:
    latest_by_symbol: dict[str, tuple[dict, dict]] = {}
    result: list[tuple[dict, dict]] = []
    duplicate_ids: list[int] = []
    for message, event in events:
        if event["kind"] != "entry":
            continue
        symbol = event["symbol"]
        previous = latest_by_symbol.get(symbol)
        if previous:
            previous_message, previous_event = previous
            same_signal = (
                previous_event["entry"] == event["entry"]
                and previous_event["stop"] == event["stop"]
                and previous_event["targets"] == event["targets"]
                and (
                    __import__("datetime").datetime.fromisoformat(message["date"])
                    - __import__("datetime").datetime.fromisoformat(previous_message["date"])
                ).total_seconds()
                <= 60
            )
            if same_signal:
                duplicate_ids.append(message["id"])
                continue
        latest_by_symbol[symbol] = (message, event)
        result.append((message, event))
    return result, duplicate_ids


def main() -> None:
    events = parsed_messages(SOURCE)
    entries, duplicate_ids = unique_entries(events)

    target_r: list[list[Decimal]] = [[] for _ in range(4)]
    cumulative_r: list[list[Decimal]] = [[] for _ in range(4)]
    cumulative_margin_roi: list[list[Decimal]] = [[] for _ in range(4)]
    stop_margin_loss: list[Decimal] = []

    for _, event in entries:
        entry = Decimal(event["entry"])
        stop = Decimal(event["stop"])
        direction = Decimal(1 if event["side"] == "long" else -1)
        risk_distance = abs(entry - stop)
        accumulated_reward = Decimal()
        for index, target_text in enumerate(event["targets"]):
            target = Decimal(target_text)
            reward_distance = direction * (target - entry)
            target_r[index].append(reward_distance / risk_distance)
            accumulated_reward += WEIGHTS[index] * reward_distance
            cumulative_r[index].append(accumulated_reward / risk_distance)
            cumulative_margin_roi[index].append(accumulated_reward / entry * LEVERAGE)
        stop_margin_loss.append(risk_distance / entry * LEVERAGE)

    gross = simulate(events, Decimal("2"), Decimal("0"), include_trades=True)
    fee_sensitivity = simulate(events, Decimal("2"), Decimal("0.0005"), include_trades=True)

    by_exit: dict[str, list[Decimal]] = defaultdict(list)
    for trade in gross["trades"]:
        by_exit[trade["status"]].append(Decimal(trade["gross_realized_r"]))

    exit_summary = {}
    for kind, values in sorted(by_exit.items()):
        exit_summary[kind] = {
            "count": len(values),
            "wins": sum(value > 0 for value in values),
            "losses": sum(value < 0 for value in values),
            "flat": sum(value == 0 for value in values),
            "mean_realized_r": str(sum(values, Decimal()) / len(values)),
            "median_realized_r": str(Decimal(str(statistics.median(values)))),
        }

    target_summary = {}
    hit_counts = {
        1: gross["counts"].get("fill_tp1", 0),
        2: gross["counts"].get("fill_tp2", 0),
        3: gross["counts"].get("fill_tp3", 0),
        4: gross["counts"].get("fill_tp4", 0),
    }
    for index in range(4):
        target_number = index + 1
        target_summary[f"tp{target_number}"] = {
            "full_position_reward_risk": stats(target_r[index]),
            "staged_exit_cumulative_r": stats(cumulative_r[index]),
            "staged_exit_cumulative_isolated_margin_roi": stats(cumulative_margin_roi[index]),
            "average_usdt_profit_on_10_usdt_margin": str(
                (sum(cumulative_margin_roi[index], Decimal()) / len(entries)) * MARGIN_PER_POSITION
            ),
            "observed_or_inferred_hits": hit_counts[target_number],
            "hit_rate_of_unique_entries": str(Decimal(hit_counts[target_number]) / len(entries)),
        }

    wins = gross["winning_closed_trades_after_fees"]
    losses = gross["losing_closed_trades_after_fees"]
    flats = gross["flat_closed_trades_after_fees"]
    closed = gross["closed_trades"]
    average_winner_r = Decimal(gross["average_winner_r"])
    average_loser_r = Decimal(gross["average_loser_r"])
    payoff_ratio = average_winner_r / abs(average_loser_r)
    expectancy_r = (
        Decimal(wins) * average_winner_r + Decimal(losses) * average_loser_r
    ) / closed

    entry_by_id = {message["id"]: event for message, event in entries}
    fixed_margin_pnls: list[Decimal] = []
    for trade in gross["trades"]:
        entry_event = entry_by_id[trade["entry_message_id"]]
        entry_price = Decimal(entry_event["entry"])
        stop_price = Decimal(entry_event["stop"])
        initial_risk_usdt = (
            MARGIN_PER_POSITION
            * LEVERAGE
            * abs(entry_price - stop_price)
            / entry_price
        )
        fixed_margin_pnls.append(Decimal(trade["gross_realized_r"]) * initial_risk_usdt)
    fixed_winners = [value for value in fixed_margin_pnls if value > 0]
    fixed_losers = [value for value in fixed_margin_pnls if value < 0]
    report = {
        "assumptions": {
            "seed_usdt": str(SEED),
            "isolated_margin_per_position_usdt": str(MARGIN_PER_POSITION),
            "leverage": str(LEVERAGE),
            "one_r_definition": "full-position loss from entry to original stop",
            "fees_funding_slippage_liquidation": "excluded from gross result",
        },
        "coverage": {
            "raw_entry_messages": len(entries) + len(duplicate_ids),
            "unique_entries": len(entries),
            "duplicate_message_ids": duplicate_ids,
            "closed_trades": closed,
            "unresolved_trades": len(entries) - closed,
        },
        "overall_gross_outcome": {
            "wins": wins,
            "losses": losses,
            "flat": flats,
            "win_rate_all_closed": str(Decimal(wins) / closed),
            "win_rate_excluding_flat": str(Decimal(wins) / (wins + losses)),
            "average_winner_r": gross["average_winner_r"],
            "average_loser_r": gross["average_loser_r"],
            "average_win_loss_ratio": gross["average_win_loss_r_ratio"],
            "break_even_win_rate_for_observed_payoff": str(Decimal(1) / (Decimal(1) + payoff_ratio)),
            "expectancy_r_per_closed_trade": str(expectancy_r),
            "fixed_10_usdt_isolated_margin": {
                "total_gross_pnl_across_closed_trades": str(sum(fixed_margin_pnls, Decimal())),
                "average_gross_pnl_per_closed_trade": str(sum(fixed_margin_pnls, Decimal()) / closed),
                "average_margin_roi_per_closed_trade": str(
                    sum(fixed_margin_pnls, Decimal()) / closed / MARGIN_PER_POSITION
                ),
                "average_winner_usdt": str(sum(fixed_winners, Decimal()) / len(fixed_winners)),
                "average_loser_usdt": str(sum(fixed_losers, Decimal()) / len(fixed_losers)),
                "gross_profit_factor": str(
                    sum(fixed_winners, Decimal()) / abs(sum(fixed_losers, Decimal()))
                ),
            },
        },
        "fee_0_05pct_per_fill_sensitivity": {
            "wins": fee_sensitivity["winning_closed_trades_after_fees"],
            "losses": fee_sensitivity["losing_closed_trades_after_fees"],
            "flat": fee_sensitivity["flat_closed_trades_after_fees"],
            "win_rate_all_closed": fee_sensitivity["win_rate_all_closed"],
        },
        "targets": target_summary,
        "initial_stop_isolated_margin_loss": {
            **stats(stop_margin_loss),
            "p95": str(percentile(stop_margin_loss, Decimal("0.95"))),
            "at_or_above_80pct_margin": sum(value >= Decimal("0.80") for value in stop_margin_loss),
            "at_or_above_95pct_margin": sum(value >= Decimal("0.95") for value in stop_margin_loss),
            "at_or_above_100pct_margin": sum(value >= Decimal("1.00") for value in stop_margin_loss),
        },
        "outcomes_by_exit_message": exit_summary,
    }
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
