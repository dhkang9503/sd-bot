"""Process an optional entry message once, before the Telegram listener starts."""

from __future__ import annotations

import hashlib
import json
import logging
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any

from .action_executor import ActionExecutor
from .state_store import action_json
from .trading_message_parser import (
    Action, ActionType, ignored_message_keyword, normalize_text, parse_message,
)


LOGGER = logging.getLogger(__name__)
RECOVERY_CHANNEL_LOOKBACK = 30


def _entry_identity(action: Action) -> tuple[Any, ...]:
    # Like the existing state match, ignore weights and protection prices.
    return (action.symbols, action.side, action.leverage,
            tuple(sorted((leg.step, leg.low, leg.high) for leg in action.entries)))


async def recover_startup_message(
    path: Path,
    executor: ActionExecutor,
    *,
    load_recent_messages: Callable[[int], Awaitable[Sequence[Any]]] | None = None,
    consume: bool = True,
    reject_exit_after: float | None = None,
) -> bool:
    # Called only at process startup. There is no polling or callback retry.
    try:
        raw_text = path.read_text(encoding="utf-8-sig")
    except FileNotFoundError:
        LOGGER.info("startup recovery file absent path=%s", path)
        return False
    except (OSError, UnicodeError):
        LOGGER.exception("startup recovery file unreadable path=%s", path)
        return False

    LOGGER.info(
        "startup recovery path=%s raw_text=%s",
        path,
        json.dumps(raw_text, ensure_ascii=False),
    )
    keyword = ignored_message_keyword(raw_text)
    if keyword:
        LOGGER.warning(
            "startup recovery skipped reason=EXCLUDED_KEYWORD keyword=%s; file retained",
            keyword,
        )
        return False

    # Pasted chat text can include Markdown, unlike Telethon's plain raw_text.
    text = raw_text.strip()
    if len(text) >= 2 and text[0] == text[-1] == '"':
        text = text[1:-1]
    text = normalize_text(text.replace("**", "").replace("\\~", "~"))
    # A stable fallback ID cannot collide with real Telegram message IDs. A
    # matching stored Telegram signal is reused below for reply continuity.
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
    message_id = -(int(digest[:12], 16) + 1)
    try:
        actions = parse_message(text, message_id=message_id)
        # Recovery restores entry plans; do not let malformed entry text fall
        # through the control parser into an unintended market-close command.
        if len(actions) != 1 or actions[0].type is not ActionType.UPSERT_ENTRY_PLAN:
            LOGGER.warning(
                "startup recovery is not an entry plan; file retained parsed_actions=%s",
                "[" + ",".join(action_json(action) for action in actions) + "]",
            )
            return False
        previous = executor.state.matching_entry_signal(actions[0])
        if previous and previous["signal_id"] > 0:
            message_id = previous["signal_id"]
            LOGGER.info("startup recovery reusing original signal=%s", message_id)
        else:
            # A stored negative ID is still unlinked to a Telegram message.
            if previous:
                message_id = previous["signal_id"]
            if load_recent_messages is not None:
                recent = tuple(await load_recent_messages(RECOVERY_CHANNEL_LOOKBACK))[:RECOVERY_CHANNEL_LOOKBACK]
                matches = []
                for message in recent:
                    if message is None or message.id <= 0:
                        continue
                    candidates = parse_message(message.raw_text or "", message_id=message.id)
                    if (len(candidates) == 1
                            and candidates[0].type is ActionType.UPSERT_ENTRY_PLAN
                            and _entry_identity(candidates[0]) == _entry_identity(actions[0])):
                        matches.append(message.id)
                if matches:
                    message_id = max(matches)
                    LOGGER.info(
                        "startup recovery matched channel signal=%s scanned=%s matches=%s",
                        message_id, len(recent), sorted(matches),
                    )
                    if previous and executor.config.live_trading:
                        executor.state.rebind_recovered_signal(previous["signal_id"], message_id)
                        LOGGER.info("startup recovery rebound fallback_signal=%s channel_signal=%s",
                                    previous["signal_id"], message_id)
                else:
                    LOGGER.warning(
                        "startup recovery channel match absent scanned=%s limit=%s fallback_signal=%s; "
                        "reply mapping unavailable",
                        len(recent), RECOVERY_CHANNEL_LOOKBACK, message_id,
                    )
            else:
                LOGGER.warning("startup recovery channel lookup unavailable fallback_signal=%s; reply mapping unavailable",
                               message_id)
        owner = executor.state.get_signal(message_id)
        if (reject_exit_after is not None and owner and owner.get('entry_edit_disabled')
                and owner.get('updated_at', 0) >= reject_exit_after):
            LOGGER.warning('startup recovery superseded by newer exit signal=%s; no reopening', message_id)
            return True
        actions = (replace(actions[0], signal_id=message_id, source_message_id=message_id),)
        LOGGER.info(
            "startup recovery signal=%s parsed_actions=%s",
            message_id,
            "[" + ",".join(action_json(action) for action in actions) + "]",
        )
        if not executor.config.live_trading:
            # Avoid storing a simulated ACTIVE signal that could suppress the
            # subsequent LIVE recovery. Preview only; keep the file for LIVE.
            LOGGER.info("DRY-RUN startup recovery parsed only; file retained")
            return False

        # A deliberate recovery file may restore a terminated plan; Telegram
        # edits/re-deliveries are never allowed to reopen that same signal.
        results = await executor.execute_many(actions, restore_entry=True)
        LOGGER.info(
            "startup recovery actions=%s",
            [f"{result.action_type.value}:{result.status}" for result in results],
        )
        if len(results) != 1 or results[0].status not in {"executed", "unchanged"}:
            LOGGER.warning("startup recovery was not executed; file retained")
            return False
    except Exception:
        LOGGER.exception("startup recovery failed; file retained path=%s", path)
        return False

    if not consume:
        return True
    try:
        path.unlink()
    except OSError:
        LOGGER.exception("startup recovery completed but file deletion failed path=%s", path)
    else:
        LOGGER.info("startup recovery completed; file deleted path=%s", path)
        return True
