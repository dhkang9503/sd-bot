"""Telethon listener that parses channel posts and dispatches actions."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import time
from datetime import datetime
from pathlib import Path
from typing import Any

from telethon import TelegramClient, events

from .action_executor import ActionExecutor
from .state_store import StateStore, action_json
from .trading_message_parser import (
    ActionType, TargetKind, ENTRY_REPLY_STOP_REASON, ignored_message_keyword, parse_message,
)


LOGGER = logging.getLogger(__name__)


class TelegramSessionUnauthorizedError(RuntimeError):
    """Raised when the configured Telethon session needs interactive login."""


class TelegramTradingRunner:
    def __init__(
        self,
        *,
        api_id: int,
        api_hash: str,
        session: Path,
        chat_id: int,
        executor: ActionExecutor,
        state: StateStore,
    ):
        session.parent.mkdir(parents=True, exist_ok=True)
        self.chat_id = chat_id
        self.executor = executor
        self.state = state
        self._processing_ready = asyncio.Event()
        # Receiving an update does not call send_read_acknowledge or mark_read.
        self.client = TelegramClient(
            str(session), api_id, api_hash, catch_up=True
        )
        self.client.add_event_handler(
            self._on_message, events.NewMessage(chats=chat_id)
        )
        self.client.add_event_handler(
            self._on_message, events.MessageEdited(chats=chat_id)
        )

    async def _connect(self) -> None:
        # A systemd service has no interactive stdin. Never call start() here:
        # it prompts for a login code when the session is missing or expired.
        await self.client.connect()
        if not await self.client.is_user_authorized():
            raise TelegramSessionUnauthorizedError(
                "Telegram session is not authorized. On the EC2 instance run: "
                "sudo systemctl stop sd-bot.service && "
                "cd /home/ubuntu/sd-bot && "
                "sudo -u ubuntu -H .venv/bin/python -m live.telegram_auth; "
                "then run: sudo systemctl reset-failed sd-bot.service && "
                "sudo systemctl start sd-bot.service"
            )

    async def recent_messages(self, limit: int) -> list[Any]:
        await self._connect()
        messages = await self.client.get_messages(self.chat_id, limit=limit)
        LOGGER.info("startup recovery channel messages fetched chat_id=%s limit=%s count=%s",
                    self.chat_id, limit, len(messages))
        return messages

    async def run(self) -> None:
        await self._connect()
        self._processing_ready.set()
        LOGGER.info("Telegram listener started chat_id=%s", self.chat_id)
        await self.client.run_until_disconnected()

    async def close(self) -> None:
        await self.client.disconnect()

    async def _on_message(self, event: Any) -> None:
        self.last_received = time.time()
        message = event.message
        text = message.raw_text or ""
        digest = hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]
        edit_hide = bool(getattr(message, "edit_hide", False))
        # Log before deduplication so INFO logs distinguish receipt from
        # filtering. Keep the full body below, once per accepted message body.
        LOGGER.info(
            "message received chat_id=%s message=%s event_type=%s edit_hide=%s "
            "edit_date=%s reply_to=%s text_hash=%s",
            event.chat_id,
            message.id,
            type(event).__qualname__,
            edit_hide,
            message.edit_date.isoformat() if message.edit_date else None,
            message.reply_to_msg_id,
            digest,
            extra={'event': 'MESSAGE_RECEIVED', 'fields': {
                'chat_id': event.chat_id, 'message_id': message.id,
                'event_type': type(event).__qualname__, 'edit_hide': edit_hide,
                'edit_date': message.edit_date.isoformat() if message.edit_date else None,
                'reply_to': message.reply_to_msg_id, 'text_hash': digest}},
        )
        # Connecting for recovery also receives updates. Keep those callbacks
        # queued until recovery finishes; history lookup itself never trades.
        await self._processing_ready.wait()

        if not hasattr(self, '_message_lock'):
            self._message_lock = asyncio.Lock()
        async with self._message_lock:
            await self._process_message(event, text, digest)

    async def _process_message(self, event: Any, text: str, digest: str) -> None:
        message = event.message
        revision_time: datetime | None = message.edit_date or message.date
        revision = revision_time.isoformat() if revision_time else "unknown"
        # edit_hide controls the UI edited label, not whether text is actionable.
        # Process every first-seen body, even if delivered as a hidden edit.
        # Excluding
        # edit_date prevents reactions, views, or duplicate Telegram delivery
        # from executing an identical message again.
        event_key = f"{event.chat_id}:{message.id}:{digest}"

        queued = getattr(self.executor, 'manages_event_dedup', False) is True
        duplicate = (self.executor.has_delivery(event_key) if queued else not self.state.claim_event(
            event_key, int(event.chat_id), int(message.id), revision))
        if duplicate:
            LOGGER.info(
                "message=%s skipped reason=DUPLICATE_EVENT chat_id=%s",
                message.id,
                event.chat_id,
            )
            return

        try:
            LOGGER.info(
                "message=%s raw_text=%s",
                message.id,
                json.dumps(text, ensure_ascii=False),
                extra={'event':'MESSAGE_BODY','fields':{'message_id':message.id,'raw_text':text}},
            )
            keyword = ignored_message_keyword(text)
            if keyword:
                if queued:
                    await self.executor.dispatch((), event_key)
                self.state.finish_event(event_key)
                LOGGER.info(
                    "message=%s skipped reason=EXCLUDED_KEYWORD keyword=%s",
                    message.id,
                    keyword,
                )
                return
            actions = parse_message(
                text,
                message_id=message.id,
                reply_to_message_id=message.reply_to_msg_id,
            )
            LOGGER.info(
                "message=%s parsed_actions=%s",
                message.id,
                "[" + ",".join(action_json(action) for action in actions) + "]",
                extra={'event':'ACTIONS_PARSED','fields':{'message_id':message.id,
                    'actions':[json.loads(action_json(a)) for a in actions]}},
            )
            await self._hydrate_reply_signal(actions)
            if queued:
                await self.executor.dispatch(actions, event_key)
                results = []
            else:
                results = await self.executor.execute_many(actions)
            self.state.finish_event(event_key)
            LOGGER.info(
                "message=%s actions=%s",
                message.id,
                [f"{result.action_type.value}:{result.status}" for result in results],
            )
        except Exception as exc:
            self.state.fail_event(event_key, str(exc))
            LOGGER.exception("message execution failed message=%s", message.id)

    async def _hydrate_reply_signal(self, actions: tuple[Any, ...]) -> None:
        missing_ids = {
            action.signal_id
            for action in actions
            if action.type is not ActionType.UPSERT_ENTRY_PLAN
            and action.target is TargetKind.SIGNAL
            and action.signal_id is not None
            and any(state.get_signal(action.signal_id) is None for state in
                    getattr(self, "signal_states", (self.state,)))
        }
        for signal_id in missing_ids:
            original = await self.client.get_messages(self.chat_id, ids=signal_id)
            if original is None:
                continue
            original_actions = parse_message(
                original.raw_text or "",
                message_id=original.id,
                reply_to_message_id=original.reply_to_msg_id,
            )
            entry = next(
                (
                    action
                    for action in original_actions
                    if action.type is ActionType.UPSERT_ENTRY_PLAN
                ),
                None,
            )
            if entry is None:
                continue
            plan_hash = hashlib.sha256(action_json(entry).encode("utf-8")).hexdigest()
            restored = False
            for state in getattr(self, 'signal_states', (self.state,)):
                if state.get_signal(signal_id) is None:
                    if any(action.reason == ENTRY_REPLY_STOP_REASON and action.signal_id == signal_id
                           for action in actions):
                        active = state.active_signal_for_symbol(entry.symbols[0])
                        if active and active['signal_id'] != signal_id:
                            LOGGER.info('reply stop target not restored signal=%s active_signal=%s',
                                        signal_id, active['signal_id'])
                            continue
                    state.upsert_signal(entry, plan_hash)
                    restored = True
            if restored:
                LOGGER.info(
                    "restored reply target without replaying entry signal=%s symbol=%s",
                    signal_id,
                    entry.symbols[0],
                )

