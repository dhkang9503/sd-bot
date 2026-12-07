"""Parse trading-room Telegram messages into exchange-neutral actions.

Only the regular BTC/ETH entry format is executable.  Other assets are
reported for review.  The parser does not place orders and deliberately
leaves position ownership and exchange reconciliation to the executor.
"""

from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass
from decimal import Decimal
from enum import Enum
from typing import Any, Mapping


class ActionType(str, Enum):
    UPSERT_ENTRY_PLAN = "UPSERT_ENTRY_PLAN"
    CANCEL_ENTRY_PLAN = "CANCEL_ENTRY_PLAN"
    CLOSE_MARKET = "CLOSE_MARKET"
    SET_STOP = "SET_STOP"
    SET_TAKE_PROFIT = "SET_TAKE_PROFIT"
    NOOP = "NOOP"
    REVIEW_REQUIRED = "REVIEW_REQUIRED"


class Side(str, Enum):
    LONG = "LONG"
    SHORT = "SHORT"


class TargetKind(str, Enum):
    SIGNAL = "SIGNAL"
    SYMBOLS = "SYMBOLS"
    ALL_ACTIVE = "ALL_ACTIVE"


class PriceMode(str, Enum):
    FIXED = "FIXED"
    BREAKEVEN = "BREAKEVEN"


@dataclass(frozen=True)
class EntryLeg:
    step: int
    low: Decimal
    high: Decimal
    weight_pct: Decimal


@dataclass(frozen=True)
class Action:
    type: ActionType
    source_message_id: int | None
    target: TargetKind
    signal_id: int | None = None
    symbols: tuple[str, ...] = ()
    side: Side | None = None
    leverage: int | None = None
    entries: tuple[EntryLeg, ...] = ()
    fraction: Decimal | None = None
    price: Decimal | None = None
    price_mode: PriceMode | None = None
    take_profit: Decimal | None = None
    stop_loss: Decimal | None = None
    reason: str | None = None


SUPPORTED_HEADER_RE = re.compile(
    r"(?P<asset>비트코인|이더리움)[ \t]+"
    r"(?P<side>롱|숏|LONG|SHORT)[ \t]*"
    r"(?:[🔼🔽⬆⬇↑↓]\ufe0f?[ \t]*)?"
    r"(?P<leverage>[1-9]\d*)[ \t]*배(?:율)?",
    re.IGNORECASE,
)
ENTRY_LINE_RE = re.compile(
    r"^[ \t]*(?P<bold>\*\*)?(?P<step>\d+)차(?:[ \t]*매수)?[ \t]+"
    r"(?P<low>\d[\d,]*(?:\.\d+)?)[ \t]*(?P<low_unit>[Kk$])?[ \t]*\\?[~\-][ \t]*"
    r"(?P<high>\d[\d,]*(?:\.\d+)?)[ \t]*(?P<high_unit>[Kk$])?"
    r"(?:[ \t]*비중[ \t]*|[ \t]+)(?P<weight>\d+(?:\.\d+)?)[ \t]*(?:%|프로)"
    r"(?(bold)\*\*)[ \t]*\\?[ \t]*$",
    re.MULTILINE,
)
UNSUPPORTED_ENTRY_RE = re.compile(
    r"(?:솔라나|ONDO|UNI(?:USDT)?|ADA(?:USDT)?|SOL(?:USDT)?)\s*"
    r"(?:-\s*)?(?:롱|숏)\s*\d+(?:\.\d+)?\s*배",
    re.IGNORECASE,
)
UNSUPPORTED_ASSET_RE = re.compile(
    r"(?:솔라나|온도|유니|\bONDO(?:USDT)?\b|\bUNI(?:USDT)?\b|"
    r"\bADA(?:USDT)?\b|\bSOL(?:USDT)?\b)",
    re.IGNORECASE,
)

PRICE_TOKEN_RE = re.compile(r"(?<![\w.])(?P<number>\d[\d,.]*)(?P<unit>[Kk$])?")
ENTRY_REPLY_STOP_REASON = 'ENTRY_REPLY_STOP_LOSS'
BREAKEVEN_RE = re.compile(r"본절|본전|반익반(?:본|복)")
# Common Korean conditional verb endings, excluding unrelated nouns such as
# 화면/측면. The exit-word lookahead also accepts chat text without a space.
CONDITIONAL_PREDICATE_RE = re.compile(
    r"(?<![가-힣])(?:[가-힣]+(?:으면|다면|라면|려면|자면)|"
    r"[가-힣]*(?:오|가|하|되|지|리|이|주|보|나|서|타|치|뜨|차|내|해|줘|티|쏘|키)면)"
    r"(?=$|[^가-힣]|익절|반익|손절|본절|본전|시장가|전량|청산|정리|탈출)"
)
# Newlines and an ellipsis immediately after a connective can still belong
# to the same instruction. A finished sentence or a price decimal is not it.
EXIT_SENTENCE_SPLIT_RE = re.compile(r"(?<![면.!?…])[.!?…]+\s+")


def ignored_message_keyword(text: str) -> str | None:
    """Match excluded keywords in raw text, before any trading interpretation."""
    return next((word for word in ("이더", "조쿠", "좆쿠", "빅맨") if word in text), None)


def normalize_text(text: str) -> str:
    normalized = unicodedata.normalize("NFKC", text or "")
    normalized = normalized.replace("\u200b", "").replace("\ufeff", "")
    normalized = normalized.translate(str.maketrans({"ᄀ": "ㄱ", "ᄉ": "ㅅ", "ᄒ": "ㅎ"}))
    lines = [re.sub(r"[ \t]+", " ", line).strip() for line in normalized.splitlines()]
    return "\n".join(line for line in lines if line)


def _decimal(number: str, unit: str | None = None) -> Decimal:
    value = Decimal(number.replace(",", ""))
    if unit and unit.upper() == "K":
        value *= Decimal("1000")
    return value


def _symbols(text: str) -> tuple[str, ...]:
    result: list[str] = []
    if "비트" in text:
        result.append("BTCUSDT")
    if "이더" in text:
        result.append("ETHUSDT")
    return tuple(result)


def _target(
    symbols: tuple[str, ...], reply_to_message_id: int | None
) -> tuple[TargetKind, int | None]:
    if reply_to_message_id is not None:
        return TargetKind.SIGNAL, reply_to_message_id
    if symbols:
        return TargetKind.SYMBOLS, None
    return TargetKind.ALL_ACTIVE, None


def _control_action(
    action_type: ActionType,
    message_id: int | None,
    reply_to_message_id: int | None,
    symbols: tuple[str, ...],
    **kwargs: Any,
) -> Action:
    target, signal_id = _target(symbols, reply_to_message_id)
    return Action(
        type=action_type,
        source_message_id=message_id,
        target=target,
        signal_id=signal_id,
        symbols=symbols,
        **kwargs,
    )


def _line_price(text: str, label: str) -> Decimal | None:
    match = re.search(
        rf"(?m)^\s*{label}\s*:?\s*(?P<number>[\d,.]+)\s*(?P<unit>[Kk$])?\s*$",
        text,
    )
    if not match:
        return None
    return _decimal(match.group("number"), match.group("unit"))


def _parse_supported_entry(
    text: str, message_id: int | None
) -> Action | None:
    header = SUPPORTED_HEADER_RE.search(text)
    if not header:
        return None

    legs: list[EntryLeg] = []
    for match in ENTRY_LINE_RE.finditer(text):
        low_unit, high_unit = match.group("low_unit", "high_unit")
        legs.append(
            EntryLeg(
                step=int(match.group("step")),
                low=_decimal(match.group("low"), low_unit or high_unit),
                high=_decimal(match.group("high"), high_unit or low_unit),
                weight_pct=_decimal(match.group("weight")),
            )
        )
    if not legs:
        return None

    symbol = "BTCUSDT" if header.group("asset") == "비트코인" else "ETHUSDT"
    side = Side.LONG if header.group("side").upper() in {"롱", "LONG"} else Side.SHORT
    return Action(
        type=ActionType.UPSERT_ENTRY_PLAN,
        source_message_id=message_id,
        target=TargetKind.SIGNAL,
        signal_id=message_id,
        symbols=(symbol,),
        side=side,
        leverage=int(header.group("leverage")),
        entries=tuple(legs),
        take_profit=_line_price(text, "익절가"),
        stop_loss=_line_price(text, "손절가"),
    )


def _price_tokens(text: str) -> list[Decimal]:
    return [_decimal(m.group("number"), m.group("unit")) for m in PRICE_TOKEN_RE.finditer(text)]


def _fixed_price_actions(
    action_type: ActionType,
    text: str,
    message_id: int | None,
    reply_to_message_id: int | None,
    symbols: tuple[str, ...],
    prices: list[Decimal],
) -> tuple[Action, ...]:
    if not prices:
        return ()

    if symbols and len(symbols) == len(prices):
        return tuple(
            _control_action(
                action_type,
                message_id,
                reply_to_message_id,
                (symbol,),
                price=price,
                price_mode=PriceMode.FIXED,
                fraction=Decimal("1") if action_type is ActionType.SET_TAKE_PROFIT else None,
            )
            for symbol, price in zip(symbols, prices, strict=True)
        )

    if len(prices) == 1:
        return (
            _control_action(
                action_type,
                message_id,
                reply_to_message_id,
                symbols,
                price=prices[0],
                price_mode=PriceMode.FIXED,
                fraction=Decimal("1") if action_type is ActionType.SET_TAKE_PROFIT else None,
            ),
        )

    return (
        _control_action(
            ActionType.REVIEW_REQUIRED,
            message_id,
            reply_to_message_id,
            symbols,
            reason="AMBIGUOUS_PRICE_TARGET",
        ),
    )


def _parse_take_profit(
    text: str,
    message_id: int | None,
    reply_to_message_id: int | None,
    symbols: tuple[str, ...],
) -> tuple[Action, ...]:
    exit_at_price = re.search(
        r"(?P<number>\d[\d,.]*)(?P<unit>[Kk$])?\s*까지.*탈출하자",
        text,
        re.DOTALL,
    )
    if exit_at_price:
        return _fixed_price_actions(
            ActionType.SET_TAKE_PROFIT,
            text,
            message_id,
            reply_to_message_id,
            symbols,
            [_decimal(exit_at_price.group("number"), exit_at_price.group("unit"))],
        )

    conditional = re.findall(
        r"(?P<number>\d[\d,.]*)(?P<unit>[Kk$])?\s*오면\s*(?:알아서\s*)?익절",
        text,
    )
    if conditional:
        number, unit = conditional[-1]
        return _fixed_price_actions(
            ActionType.SET_TAKE_PROFIT,
            text,
            message_id,
            reply_to_message_id,
            symbols,
            [_decimal(number, unit)],
        )

    at_price = re.search(
        r"(?P<number>\d[\d,.]*)(?P<unit>[Kk$])?\s*에\s*전량\s*익절",
        text,
    )
    if at_price:
        return _fixed_price_actions(
            ActionType.SET_TAKE_PROFIT,
            text,
            message_id,
            reply_to_message_id,
            symbols,
            [_decimal(at_price.group("number"), at_price.group("unit"))],
        )

    if "익절가" not in text or "대기" in text or re.search(r"익절가\s*나오면", text):
        return ()

    before_label, price_region = text.split("익절가", 1)
    prices = _price_tokens(price_region)
    if not prices:
        prices = _price_tokens(before_label)
    return _fixed_price_actions(
        ActionType.SET_TAKE_PROFIT,
        text,
        message_id,
        reply_to_message_id,
        symbols,
        prices,
    )


def _parse_fixed_stop(
    text: str,
    message_id: int | None,
    reply_to_message_id: int | None,
    symbols: tuple[str, ...],
) -> tuple[Action, ...]:
    if not re.search(r"손절가|\bSL\b", text, re.IGNORECASE) or "대기" in text:
        return ()

    prices: list[Decimal] = []
    for symbol_word in ("비트(?:코인)?", "이더(?:리움)?"):
        match = re.search(
            rf"{symbol_word}(?:\s*손절가)?\s*(?P<number>\d[\d,.]*)(?P<unit>[Kk$])?",
            text,
        )
        if match:
            prices.append(_decimal(match.group("number"), match.group("unit")))

    if not prices:
        region_match = re.search(r"(?:손절가|\bSL\b)(?P<region>.*)", text, re.IGNORECASE)
        if region_match:
            prices = _price_tokens(region_match.group("region"))

    return _fixed_price_actions(
        ActionType.SET_STOP,
        text,
        message_id,
        reply_to_message_id,
        symbols,
        prices,
    )


def _partial_fraction(text: str) -> Decimal | None:
    # An entry allocation followed by an 익절가 label is not an exit command.
    match = re.search(
        r"(?P<percent>\d+(?:\.\d+)?)[ \t]*%[ \t]*"
        r"(?:시장가[ \t]*)?(?:분할[ \t]*)?(?:반)?익절(?!가)",
        text,
    )
    if match:
        return Decimal(match.group("percent")) / Decimal("100")
    if re.search(r"반익반(?:본|복)|반익\s*(?:ㄱ|하자|들어가자|할게)", text):
        return Decimal("0.5")
    return None


def _is_full_close(text: str) -> bool:
    patterns = (
        r"시장가(?:로)?\s*(?:전량\s*)?익절",
        r"(?:전량|싹다|남은(?:거|잔량)?)\s*(?:시장가\s*)?익절",
        r"(?:^|\s)다\s*(?:시장가\s*)?익절",
        r"풀익절|완익|익절완|다익절",
        r"익절(?:쳐|치자|치겠|치셈|하자|가자|해라|갈겨|박아|컷|하고|후)",
        r"익절\s*ㄱ+",
        r"먹튀|먹고\s*째",
        r"시장가(?:에|로)?\s*(?:다\s*)?(?:던져|던지|탈출)",
        r"(?:나머지|싹다)\s*시장가(?:로)?\s*(?:다\s*)?(?:터|던)",
        r"다\s*털어버리자",
        r"시장가(?:로)?\s*(?:전량\s*)?손절\s*ㄱ+\s*[!?.~]*$",
        r"손절\s*치겠음\s*무포지션",
    )
    return any(re.search(pattern, text) for pattern in patterns)


def _has_conditional_exit(text: str) -> bool:
    return any(
        CONDITIONAL_PREDICATE_RE.search(clause)
        and (_is_full_close(clause) or _partial_fraction(clause) is not None or BREAKEVEN_RE.search(clause))
        for clause in EXIT_SENTENCE_SPLIT_RE.split(text)
    )


def parse_message(
    text: str,
    *,
    message_id: int | None = None,
    reply_to_message_id: int | None = None,
) -> tuple[Action, ...]:
    """Return semantic actions for one Telegram message.

    Empty ``symbols`` with ``TargetKind.ALL_ACTIVE`` means every active,
    bot-owned BTC/ETH position.  Execution must never include manual positions.
    """

    if ignored_message_keyword(text):
        return ()

    normalized = normalize_text(text)
    supported_entry = _parse_supported_entry(normalized, message_id)
    if supported_entry is not None:
        return (supported_entry,)

    if UNSUPPORTED_ENTRY_RE.search(normalized):
        return (
            _control_action(
                ActionType.REVIEW_REQUIRED,
                message_id,
                reply_to_message_id,
                (),
                reason="UNSUPPORTED_ENTRY_SYMBOL",
            ),
        )

    symbols = _symbols(normalized)
    # These observed short commands have no asset name. They are executable
    # only as direct replies; the executor must also resolve a current entry.
    # Full-match keeps quotes, negation and future plans out of this new rule.
    if re.fullmatch(r'(?:손절하자|시장가\s+손절할게)[!.~]*', normalized):
        if reply_to_message_id is not None and reply_to_message_id > 0:
            return (_control_action(
                ActionType.CLOSE_MARKET, message_id, reply_to_message_id, (),
                fraction=Decimal('1'), reason=ENTRY_REPLY_STOP_REASON,
            ),)
        return (_control_action(
            ActionType.NOOP, message_id, reply_to_message_id, (),
            reason='ENTRY_REPLY_REQUIRED',
        ),)
    trade_words = re.search(
        r"롱|숏|진입|매수|익절|반익|반본|손절|본절|본전|평단|폐기|취소|"
        r"던져|던지|탈출|털어|무포지션|SL|TP",
        normalized,
        re.IGNORECASE,
    )
    unsupported_action = re.search(
        r"시장가.*(?:익절|손절)|전량.*익절|남은.*익절|최종익절|반익|"
        r"진입(?:가격)?\s*.*수정|폐기|취소",
        normalized,
    )
    if unsupported_action and UNSUPPORTED_ASSET_RE.search(normalized) and not symbols:
        return (
            _control_action(
                ActionType.REVIEW_REQUIRED,
                message_id,
                reply_to_message_id,
                (),
                reason="UNSUPPORTED_SYMBOL",
            ),
        )

    if re.search(r"폐기|진입\s*취소|시그널\s*취소|거미줄\s*취소", normalized):
        side = None
        if "롱" in normalized:
            side = Side.LONG
        elif "숏" in normalized:
            side = Side.SHORT
        return (
            _control_action(
                ActionType.CANCEL_ENTRY_PLAN,
                message_id,
                reply_to_message_id,
                symbols,
                side=side,
            ),
        )

    # Past-tense reports must not repeat already executed partial exits.
    if re.search(r"반익반(?:본|복)했|본절\s*(?:나갔|나감)|SL\s*타져", normalized, re.IGNORECASE):
        return (
            _control_action(
                ActionType.NOOP,
                message_id,
                reply_to_message_id,
                symbols,
                reason="TRADE_STATUS_REPORT",
            ),
        )

    # Explanations of indicator behavior and future plans are not immediate
    # room-position instructions.
    if re.search(
        r"TP1.*(?:도달하면|찍고).*TP2|TP1.*TP2.*(?:도달하면|찍고)|"
        r"그때.*익절|익절.*줄게",
        normalized,
        re.DOTALL,
    ):
        return (
            _control_action(
                ActionType.NOOP,
                message_id,
                reply_to_message_id,
                symbols,
                reason="TRADE_RULE_OR_FUTURE_PLAN",
            ),
        )

    take_profit_actions = _parse_take_profit(
        normalized, message_id, reply_to_message_id, symbols
    )
    if take_profit_actions:
        return take_profit_actions

    fixed_stop_actions = _parse_fixed_stop(
        normalized, message_id, reply_to_message_id, symbols
    )
    if fixed_stop_actions:
        return fixed_stop_actions

    fraction = _partial_fraction(normalized)
    close_actions: list[Action] = []
    if fraction is not None:
        close_actions.append(
            _control_action(
                ActionType.CLOSE_MARKET,
                message_id,
                reply_to_message_id,
                symbols,
                fraction=fraction,
                reason="TAKE_PROFIT",
            )
        )
    elif _is_full_close(normalized):
        close_reason = "TAKE_PROFIT"
        if "손절" in normalized:
            close_reason = "STOP_LOSS"
        elif re.search(r"던져|던지|탈출|다터|털어", normalized):
            close_reason = "MANUAL_EXIT"
        close_actions.append(
            _control_action(
                ActionType.CLOSE_MARKET,
                message_id,
                reply_to_message_id,
                symbols,
                fraction=Decimal("1"),
                reason=close_reason,
            )
        )

    needs_breakeven = bool(BREAKEVEN_RE.search(normalized))
    if needs_breakeven:
        close_actions.append(
            _control_action(
                ActionType.SET_STOP,
                message_id,
                reply_to_message_id,
                symbols,
                price_mode=PriceMode.BREAKEVEN,
                reason="MOVE_TO_BREAKEVEN",
            )
        )
    if close_actions:
        # Only the explicit price parsers above may turn a conditional exit
        # into an exchange order. Never remove the condition and close now.
        if _has_conditional_exit(normalized):
            return (_control_action(
                ActionType.NOOP, message_id, reply_to_message_id, symbols,
                reason="CONDITIONAL_EXIT_WITHOUT_FIXED_PRICE",
            ),)
        return tuple(close_actions)

    if trade_words:
        return (
            _control_action(
                ActionType.NOOP,
                message_id,
                reply_to_message_id,
                symbols,
                reason="TRADE_RELATED_NO_ACTION",
            ),
        )

    return (
        _control_action(
            ActionType.NOOP,
            message_id,
            reply_to_message_id,
            (),
            reason="UNRELATED_MESSAGE",
        ),
    )


def parse_record(record: Mapping[str, Any]) -> tuple[Action, ...]:
    """Parse one exported Telegram JSONL record."""

    return parse_message(
        str(record.get("text") or ""),
        message_id=record.get("id"),
        reply_to_message_id=record.get("reply_to_message_id"),
    )

