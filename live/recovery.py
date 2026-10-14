"""Process an optional entry message once, before the Telegram listener starts."""

from __future__ import annotations

import hashlib
import json
import logging
from dataclasses import replace
from pathlib import Path

from .action_executor import ActionExecutor, _execution_leverage
from .state_store import action_json
from .trading_message_parser import (
    ActionType, ignored_message_keyword, normalize_text, parse_message,
)


LOGGER = logging.getLogger(__name__)


async def recover_startup_message(path: Path, executor: ActionExecutor) -> None:
    # Called only at process startup. There is no polling or callback retry.
    try:
        raw_text = path.read_text(encoding="utf-8-sig")
    except FileNotFoundError:
        LOGGER.info("startup recovery file absent path=%s", path)
        return
    except (OSError, UnicodeError):
        LOGGER.exception("startup recovery file unreadable path=%s", path)
        return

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
        return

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
            return
        effective = replace(actions[0], leverage=_execution_leverage(actions[0].leverage))
        previous = (executor.state.matching_entry_signal(effective)
                    or executor.state.matching_entry_signal(actions[0]))
        if previous:
            message_id = previous["signal_id"]
            actions = (replace(actions[0], signal_id=message_id, source_message_id=message_id),)
            LOGGER.info("startup recovery reusing original signal=%s", message_id)
        LOGGER.info(
            "startup recovery signal=%s parsed_actions=%s",
            message_id,
            "[" + ",".join(action_json(action) for action in actions) + "]",
        )
        if not executor.config.live_trading:
            # Avoid storing a simulated ACTIVE signal that could suppress the
            # subsequent LIVE recovery. Preview only; keep the file for LIVE.
            LOGGER.info("DRY-RUN startup recovery parsed only; file retained")
            return

        # A deliberate recovery file may restore a terminated plan; Telegram
        # edits/re-deliveries are never allowed to reopen that same signal.
        results = await executor.execute_many(actions, restore_entry=True)
        LOGGER.info(
            "startup recovery actions=%s",
            [f"{result.action_type.value}:{result.status}" for result in results],
        )
        if len(results) != 1 or results[0].status not in {"executed", "unchanged"}:
            LOGGER.warning("startup recovery was not executed; file retained")
            return
    except Exception:
        LOGGER.exception("startup recovery failed; file retained path=%s", path)
        return

    try:
        path.unlink()
    except OSError:
        LOGGER.exception("startup recovery completed but file deletion failed path=%s", path)
    else:
        LOGGER.info("startup recovery completed; file deleted path=%s", path)
