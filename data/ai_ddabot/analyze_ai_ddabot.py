"""Audit the exported AI따봇 message shapes without placing orders.

Run: python data/analyze_ai_ddabot.py
The output is aggregate JSON. The Telegram messages stay in the local JSONL.
"""

from __future__ import annotations

import json
import re
from collections import Counter, defaultdict
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path


SOURCE = Path(__file__).with_name("ai_ddabot_new_messages.jsonl")
HEADER = re.compile(r"^#(?P<symbol>[A-Z0-9]+USDT) - ▫▫▫▫$")
LEVERAGE = re.compile(r"^▫ 레버리지 (?P<leverage>\d+)배 / 비중 (?P<weight>\d+)%$")
PRICE = re.compile(r"^▫ (?P<field>진입가|손절가) : (?P<value>\d+(?:\.\d+)?)$")
TARGET = re.compile(r"^TP(?P<index>[1-4]) ▫(?P<price>\d+(?:\.\d+)?) \((?P<share>\d+)%\)$")
STOP_MOVE = re.compile(r"^(?P<field>현재가|기존 SL|조정 SL): (?P<price>\d+(?:\.\d+)?)$")
FILL = re.compile(r"^체결가: (?P<price>\d+(?:\.\d+)?)$")
ENTRY_REFERENCE = re.compile(r"^기준 진입가: (?P<price>\d+(?:\.\d+)?)$")
ENTRY_TIME = re.compile(r"^진입 시각\(ms\): (?P<timestamp>\d+)$")
EVENTS = {
    "TP1 도달 ▫": "tp1_hit",
    "TP2 도달 ▫": "tp2_hit",
    "TP3 도달 ▫": "tp3_hit",
    "TP1 달성 본절로스로 마감": "tp1_breakeven_exit",
    "TP2 달성 본절로스로 마감": "tp2_breakeven_exit",
    "TP3 달성 본절로스로 마감": "tp3_breakeven_exit",
    "손절가 도달 ▫": "stop_exit",
    "리스크 방어 손절가 조정 ▫": "stop_move",
    "리스크 방어 손절 ▫": "risk_exit",
    "수익 방어 종료": "profit_exit",
    "TP1 달성 후 수익 방어 종료": "tp1_profit_exit",
    "4TP 달성 ▫▫▫▫": "tp4_exit",
}
EXIT_KINDS = {
    "tp1_breakeven_exit", "tp2_breakeven_exit", "tp3_breakeven_exit",
    "stop_exit", "risk_exit", "profit_exit", "tp1_profit_exit", "tp4_exit",
}


def parse_entry(lines: list[str]) -> tuple[dict, list[str]]:
    problems: list[str] = []
    if len(lines) != 10 or lines[4] != "목표가" or lines[9] != "투자는 본인몫 본인판단":
        problems.append("entry_template")
    leverage_match = LEVERAGE.fullmatch(lines[1]) if len(lines) > 1 else None
    prices = [PRICE.fullmatch(lines[i]) if len(lines) > i else None for i in (2, 3)]
    targets = [TARGET.fullmatch(lines[i]) if len(lines) > i else None for i in range(5, 9)]
    if not leverage_match or any(match is None for match in prices + targets):
        problems.append("entry_fields")
        return {}, problems
    if [match.group("field") for match in prices] != ["진입가", "손절가"]:
        problems.append("entry_field_order")
    if [int(match.group("index")) for match in targets] != [1, 2, 3, 4]:
        problems.append("target_order")
    try:
        entry, stop = (Decimal(match.group("value")) for match in prices)
        tps = [Decimal(match.group("price")) for match in targets]
    except InvalidOperation:
        problems.append("invalid_decimal")
        return {}, problems
    shares = [int(match.group("share")) for match in targets]
    leverage = int(leverage_match.group("leverage"))
    weight = int(leverage_match.group("weight"))
    side = "long" if stop < entry else "short" if stop > entry else "invalid"
    if side == "invalid" or entry <= 0 or stop <= 0 or any(tp <= 0 for tp in tps):
        problems.append("invalid_prices")
    if side == "long" and not (stop < entry < tps[0] < tps[1] < tps[2] < tps[3]):
        problems.append("price_direction")
    if side == "short" and not (stop > entry > tps[0] > tps[1] > tps[2] > tps[3]):
        problems.append("price_direction")
    if sum(shares) != 100 or any(share <= 0 for share in shares):
        problems.append("target_shares")
    if leverage <= 0 or weight <= 0 or weight > 100:
        problems.append("sizing_fields")
    return {
        "side": side,
        "leverage": leverage,
        "weight": weight,
        "entry": str(entry),
        "stop": str(stop),
        "targets": [str(tp) for tp in tps],
        "shares": shares,
    }, problems


def classify(message: dict) -> tuple[dict, list[str]]:
    lines = [line.strip() for line in (message.get("text") or "").splitlines() if line.strip()]
    if not lines:
        return {"kind": "service" if message.get("service") else "empty"}, []
    header = HEADER.fullmatch(lines[0])
    if not header:
        first = lines[0]
        kind = "briefing" if first == "AI따봇 현재 포지션 브리핑" else (
            "statistics" if first in {"AI따봇 승률", "AI따봇 전일 승률"} else "other"
        )
        return {"kind": kind}, []
    result = {"kind": "unknown_signal", "symbol": header.group("symbol")}
    if len(lines) < 2:
        return result, ["missing_event_body"]
    if LEVERAGE.fullmatch(lines[1]):
        result["kind"] = "entry"
        fields, problems = parse_entry(lines)
        result.update(fields)
        return result, problems
    kind = EVENTS.get(lines[1])
    if kind is None:
        return result, ["unknown_event"]
    result["kind"] = kind
    problems = []
    expected_tails = {
        "tp1_hit": ["본절로스로 LOSS 이동", "(TP1 도달시 본절에 SL ㅇㅋ?)"],
        "tp2_hit": [],
        "tp3_hit": [],
        "tp1_breakeven_exit": ["수익 ㅅㅅ"],
        "tp2_breakeven_exit": ["수익 ㅅㅅ"],
        "tp3_breakeven_exit": ["수익 ㅅㅅ"],
        "stop_exit": ["다음 타점대기"],
        "tp4_exit": ["완전익절 초대박 ㅅㅅ"],
    }
    if kind in expected_tails and lines[2:] != expected_tails[kind]:
        problems.append("event_template")
    if kind == "stop_move":
        direction_line = next((line for line in lines if line.startswith("방향:")), None)
        result["direction"] = direction_line.partition(":")[2].strip().lower() if direction_line else None
        stop_fields = {}
        for line in lines:
            match = STOP_MOVE.fullmatch(line)
            if match:
                stop_fields[match.group("field")] = match.group("price")
        if set(stop_fields) != {"현재가", "기존 SL", "조정 SL"} or result["direction"] not in {"long", "short"}:
            problems.append("stop_move_fields")
        if (
            len(lines) != 8
            or lines[2] != "장 흐름 급변 대응으로 손절가 조정"
            or lines[3] != f"방향: {(result['direction'] or '').upper()}"
            or any(
                not (match := STOP_MOVE.fullmatch(lines[index]))
                or match.group("field") != field
                for index, field in ((4, "현재가"), (5, "기존 SL"), (6, "조정 SL"))
            )
            or lines[7] != "포지션 유지, SL 주문만 수정"
        ):
            problems.append("event_template")
        result["stop_move"] = stop_fields
    if kind in {"risk_exit", "profit_exit", "tp1_profit_exit"}:
        fills = [match.group("price") for line in lines if (match := FILL.fullmatch(line))]
        if len(fills) != 1:
            problems.append("exit_fill")
        result["fill"] = fills[0] if fills else None
        if kind == "risk_exit":
            if len(lines) != 5 or lines[2] != "장 흐름 급변 대응 종료" or not FILL.fullmatch(lines[3]) or lines[4] != "장 흐름 체크 후 다음 타점대기":
                problems.append("event_template")
        else:
            if len(lines) not in {5, 8} or lines[2] != "조정된 보호가 체결" or not FILL.fullmatch(lines[3]) or lines[-1] != "수익 보호 후 다음 타점대기":
                problems.append("event_template")
            if len(lines) == 8:
                direction = lines[4].removeprefix("방향: ").lower()
                entry_ref = ENTRY_REFERENCE.fullmatch(lines[5])
                entry_time = ENTRY_TIME.fullmatch(lines[6])
                if direction not in {"long", "short"} or not entry_ref or not entry_time:
                    problems.append("exit_reference")
                else:
                    result["entry_reference"] = {
                        "side": direction,
                        "price": entry_ref.group("price"),
                        "timestamp_ms": int(entry_time.group("timestamp")),
                    }
    return result, problems


def audit(path: Path) -> dict:
    counts = Counter()
    issues = defaultdict(list)
    shares = Counter()
    leverage_weights = Counter()
    side_counts = Counter()
    symbols = set()
    open_by_symbol: dict[str, int] = {}
    lifecycle = Counter()
    edit_lags = defaultdict(list)
    entry_dates = []
    entries_by_symbol = defaultdict(list)
    referenced_exits = []
    message_count = 0
    last_date = None
    with path.open(encoding="utf-8") as source:
        for line_number, line in enumerate(source, 1):
            message = json.loads(line)
            message_count += 1
            event, problems = classify(message)
            kind = event["kind"]
            counts[kind] += 1
            message_id = message.get("id", line_number)
            for problem in problems:
                issues[problem].append(message_id)
            if event.get("symbol"):
                symbols.add(event["symbol"])
            if kind == "entry" and "entry" in event:
                shares[tuple(event["shares"])] += 1
                leverage_weights[(event["leverage"], event["weight"])] += 1
                side_counts[event["side"]] += 1
                entry_dates.append(message["date"])
                entries_by_symbol[event["symbol"]].append((message, event))
            if event.get("entry_reference"):
                referenced_exits.append((message_id, event))
            if kind == "entry":
                symbol = event["symbol"]
                if symbol in open_by_symbol:
                    lifecycle["overlapping_entry"] += 1
                    issues["overlapping_entry"].append(message_id)
                open_by_symbol[symbol] = message_id
            elif kind in EVENTS.values():
                symbol = event["symbol"]
                if symbol not in open_by_symbol:
                    lifecycle["orphan_event"] += 1
                    issues["orphan_event"].append(message_id)
                elif kind in EXIT_KINDS:
                    lifecycle["closed"] += 1
                    del open_by_symbol[symbol]
            if message.get("edit_date"):
                lag = (datetime.fromisoformat(message["edit_date"]) - datetime.fromisoformat(message["date"])).total_seconds()
                edit_lags[kind].append(lag)
            last_date = message["date"]
    matched_references = 0
    unmatched_references = []
    for message_id, event in referenced_exits:
        reference = event["entry_reference"]
        matches = [
            entry_message
            for entry_message, entry_event in entries_by_symbol[event["symbol"]]
            if entry_event["side"] == reference["side"]
            and Decimal(entry_event["entry"]) == Decimal(reference["price"])
            and abs(
                datetime.fromisoformat(entry_message["date"]).timestamp() * 1000
                - reference["timestamp_ms"]
            ) < 60_000
        ]
        if len(matches) == 1:
            matched_references += 1
        else:
            unmatched_references.append(message_id)
    return {
        "source": str(path),
        "message_count": message_count,
        "message_kinds": dict(counts),
        "distinct_signal_symbols": len(symbols),
        "entry_sides": dict(side_counts),
        "entry_leverage_weight": {f"{k[0]}x/{k[1]}%": v for k, v in leverage_weights.items()},
        "entry_tp_shares": {"/".join(map(str, k)): v for k, v in shares.items()},
        "first_entry_date": entry_dates[0] if entry_dates else None,
        "last_entry_date": entry_dates[-1] if entry_dates else None,
        "last_message_date": last_date,
        "symbol_only_linkage": {**lifecycle, "apparently_open_at_end": len(open_by_symbol)},
        "apparently_open_symbols_at_end": open_by_symbol,
        "explicit_entry_references": {
            "count": len(referenced_exits),
            "matched_unique_entry": matched_references,
            "unmatched_message_ids": unmatched_references,
        },
        "issues": {kind: {"count": len(ids), "sample_message_ids": ids[:20]} for kind, ids in issues.items()},
        "edit_lags": {
            kind: {
                "edited": len(lags),
                "median_seconds": sorted(lags)[len(lags) // 2],
                "p95_seconds": sorted(lags)[int(len(lags) * 0.95)],
                "over_60_seconds": sum(lag > 60 for lag in lags),
                "over_1_day": sum(lag > 86400 for lag in lags),
                "maximum_seconds": max(lags),
            }
            for kind, lags in edit_lags.items()
        },
    }


if __name__ == "__main__":
    print(json.dumps(audit(SOURCE), ensure_ascii=False, indent=2))
