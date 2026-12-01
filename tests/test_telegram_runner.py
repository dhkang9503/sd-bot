from __future__ import annotations

import asyncio
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from live.state_store import StateStore
from live.telegram_runner import (
    TelegramSessionUnauthorizedError,
    TelegramTradingRunner,
)


class TelegramRunnerAuthenticationTests(unittest.IsolatedAsyncioTestCase):
    def make_runner(self, *, authorized: bool) -> TelegramTradingRunner:
        runner = object.__new__(TelegramTradingRunner)
        runner.chat_id = -1003858255303
        runner.client = AsyncMock()
        runner.client.is_user_authorized.return_value = authorized
        runner._processing_ready = asyncio.Event()
        return runner

    async def test_service_does_not_prompt_when_session_is_unauthorized(self) -> None:
        runner = self.make_runner(authorized=False)

        with self.assertRaisesRegex(
            TelegramSessionUnauthorizedError, "live.telegram_auth"
        ):
            await runner.run()

        runner.client.connect.assert_awaited_once_with()
        runner.client.run_until_disconnected.assert_not_awaited()

    async def test_authorized_session_starts_listener(self) -> None:
        runner = self.make_runner(authorized=True)

        await runner.run()

        runner.client.connect.assert_awaited_once_with()
        runner.client.run_until_disconnected.assert_awaited_once_with()

    async def test_recent_messages_connects_without_starting_message_processing(self) -> None:
        runner = self.make_runner(authorized=True)
        runner.client.get_messages.return_value = [SimpleNamespace(id=1475)]
        messages = await runner.recent_messages(30)
        self.assertEqual(1475, messages[0].id)
        runner.client.get_messages.assert_awaited_once_with(runner.chat_id, limit=30)
        runner.client.run_until_disconnected.assert_not_awaited()
        self.assertFalse(runner._processing_ready.is_set())

    async def test_recent_messages_does_not_prompt_if_session_is_unauthorized(self) -> None:
        runner = self.make_runner(authorized=False)
        with self.assertRaises(TelegramSessionUnauthorizedError):
            await runner.recent_messages(30)
        runner.client.get_messages.assert_not_awaited()


class TelegramRunnerDeduplicationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.state = StateStore(Path(self.temp.name) / "state.json")
        self.runner = object.__new__(TelegramTradingRunner)
        self.runner.chat_id = -1003858255303
        self.runner.client = AsyncMock()
        self.runner.executor = AsyncMock()
        self.runner.executor.execute_many.return_value = []
        self.runner.state = self.state
        self.runner._processing_ready = asyncio.Event()
        self.runner._processing_ready.set()
        self.created = datetime(2026, 10, 1, 8, 23, 15, tzinfo=timezone.utc)

    async def asyncTearDown(self) -> None:
        self.state.close()
        self.temp.cleanup()

    def event(
        self,
        text: str,
        *,
        edit_date: datetime | None = None,
        edit_hide: bool = False,
    ) -> SimpleNamespace:
        message = SimpleNamespace(
            id=1243,
            raw_text=text,
            date=self.created,
            edit_date=edit_date,
            edit_hide=edit_hide,
            reply_to_msg_id=None,
        )
        return SimpleNamespace(chat_id=self.runner.chat_id, message=message)

    async def test_updates_wait_until_startup_recovery_finishes(self) -> None:
        self.runner._processing_ready.clear()
        task = asyncio.create_task(self.runner._on_message(self.event("잡담")))
        try:
            await asyncio.sleep(0)
            self.runner.executor.execute_many.assert_not_awaited()
            self.assertEqual({}, self.state._data["events"])
            self.runner._processing_ready.set()
            await task
            self.runner.executor.execute_many.assert_awaited_once()
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    async def test_first_seen_hidden_body_is_processed_and_repeats_are_deduplicated(self) -> None:
        # Both NewMessage and MessageEdited may first arrive with edit_hide.
        from telethon import events
        for event_class in (events.NewMessage.Event, events.MessageEdited.Event):
            with self.subTest(event_class=event_class.__qualname__):
                event = self.event("평단가 ㄱㄱ", edit_date=self.created, edit_hide=True)
                event.message.id = 1481 if event_class is events.NewMessage.Event else 1482
                wrapper = object.__new__(event_class)
                wrapper.__dict__.update(_init=False, message=event.message)
                # Use the real event type while supplying a deterministic chat.
                with patch.object(event_class, "chat_id", self.runner.chat_id):
                    with self.assertLogs("live.telegram_runner", level="INFO") as logs:
                        await self.runner._on_message(wrapper)
                    self.assertTrue(any("raw_text=" in line for line in logs.output))
                    self.assertTrue(any("parsed_actions=" in line for line in logs.output))
                    self.assertIn("edit_hide=True", logs.output[0])
                    self.assertIn("event_type=" + event_class.__qualname__, logs.output[0])
                    with self.assertLogs("live.telegram_runner", level="INFO") as repeated:
                        event.message.edit_date += timedelta(seconds=4)
                        await self.runner._on_message(wrapper)
                    self.assertTrue(any("reason=DUPLICATE_EVENT" in line for line in repeated.output))
        self.assertEqual(2, self.runner.executor.execute_many.await_count)
        self.assertEqual(2, len(self.state._data["events"]))

    async def test_changed_hidden_exit_body_is_processed_once_across_restart(self) -> None:
        from live.trading_message_parser import ActionType
        await self.runner._on_message(self.event("평단가 ㄱㄱ"))
        event = self.event("비트 시장가 익절 ㄱㄱ", edit_date=self.created, edit_hide=True)
        await self.runner._on_message(event)
        actions = self.runner.executor.execute_many.await_args.args[0]
        self.assertEqual(ActionType.CLOSE_MARKET, actions[0].type)
        self.assertEqual(2, self.runner.executor.execute_many.await_count)
        # Persistent body deduplication survives restart and visible/hidden flags.
        self.runner.state = StateStore(Path(self.temp.name) / "state.json")
        await self.runner._on_message(event)
        event.message.edit_hide = False
        await self.runner._on_message(event)
        self.assertEqual(2, self.runner.executor.execute_many.await_count)

    async def test_same_text_with_different_edit_date_is_processed_once(self) -> None:
        text = "205승 2패 115연승"
        await self.runner._on_message(self.event(text))
        with self.assertLogs("live.telegram_runner", level="INFO") as logs:
            await self.runner._on_message(
                self.event(text, edit_date=self.created + timedelta(seconds=5))
            )

        self.runner.executor.execute_many.assert_awaited_once()
        self.assertIn("message received", logs.output[0])
        self.assertIn("edit_hide=False", logs.output[0])
        self.assertIn("reason=DUPLICATE_EVENT", logs.output[1])
        self.assertEqual(1, len(self.state._data["events"]))
        self.assertFalse(any("raw_text=" in line for line in logs.output))

    async def test_changed_text_is_processed_as_a_real_edit(self) -> None:
        await self.runner._on_message(self.event("익절가 대기"))
        await self.runner._on_message(
            self.event(
                "익절가 85000",
                edit_date=self.created + timedelta(minutes=1),
            )
        )

        self.assertEqual(2, self.runner.executor.execute_many.await_count)

    async def test_failed_message_body_is_not_automatically_retried(self) -> None:
        self.runner.executor.execute_many.side_effect = RuntimeError("exchange failed")
        text = "비트 시장가 익절"

        with self.assertLogs("live.telegram_runner", level="ERROR"):
            await self.runner._on_message(self.event(text))
        await self.runner._on_message(
            self.event(text, edit_date=self.created + timedelta(seconds=2))
        )

        self.runner.executor.execute_many.assert_awaited_once()

    async def test_excluded_messages_are_logged_without_parsing_or_execution(self) -> None:
        for word in ("이더", "조쿠", "좆쿠", "빅맨"):
            text = f"{word} 비트 시장가익절"
            with self.subTest(word=word), patch(
                "live.telegram_runner.parse_message"
            ) as parser, self.assertLogs("live.telegram_runner", level="INFO") as logs:
                await self.runner._on_message(self.event(text))
                parser.assert_not_called()
                self.assertTrue(any("raw_text=" in line for line in logs.output))
                self.assertTrue(any("EXCLUDED_KEYWORD" in line for line in logs.output))
        self.runner.executor.execute_many.assert_not_awaited()
        self.runner.client.get_messages.assert_not_awaited()

    async def test_excluded_reply_target_is_not_restored(self) -> None:
        from live.trading_message_parser import parse_message

        for word in ("이더", "조쿠", "좆쿠"):
            with self.subTest(word=word):
                self.runner.client.get_messages.return_value = SimpleNamespace(
                    id=1245,
                    raw_text=f"{word} 비트코인 롱 10배\n1차매수 85000~86000 비중20%",
                    reply_to_msg_id=None,
                )
                actions = parse_message("비트 시장가익절", message_id=1246, reply_to_message_id=1245)
                await self.runner._hydrate_reply_signal(actions)
                self.assertIsNone(self.state.get_signal(1245))

    async def test_edit_containing_eth_is_skipped_after_btc_message(self) -> None:
        await self.runner._on_message(self.event("비트 시장가익절"))
        self.runner.executor.execute_many.reset_mock()
        await self.runner._on_message(self.event(
            "비트 이더 시장가익절", edit_date=self.created + timedelta(minutes=1),
        ))
        self.runner.executor.execute_many.assert_not_awaited()

    async def test_eth_entry_message_is_skipped_before_executor(self) -> None:
        event = self.event(
            "이더리움 롱 10배\n1차매수 1900~2000 비중20%",
        )
        self.runner.client.get_messages.return_value = event.message
        await self.runner._on_message(event)
        self.runner.executor.execute_many.assert_not_awaited()

    async def test_eth_reply_target_is_not_restored(self) -> None:
        from live.trading_message_parser import parse_message

        self.runner.client.get_messages.return_value = SimpleNamespace(
            id=1245,
            raw_text="이더리움 롱 10배\n1차매수 1900~2000 비중20%",
            reply_to_msg_id=None,
        )
        actions = parse_message("시장가 익절 ㄱㄱ", message_id=1246, reply_to_message_id=1245)
        await self.runner._hydrate_reply_signal(actions)
        self.assertIsNone(self.state.get_signal(1245))
        self.runner.executor.execute_many.assert_not_awaited()




class QueuedReceiverTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = TelegramRunnerDeduplicationTests.asyncSetUp
    asyncTearDown = TelegramRunnerDeduplicationTests.asyncTearDown
    event = TelegramRunnerDeduplicationTests.event
    # Run only the two additional integration cases on this subclass.
    async def test_receiver_persists_both_jobs_without_waiting_for_orders(self):
        from live.dispatcher import ActionDispatcher
        gate,okx=AsyncMock(),AsyncMock()
        dispatcher=ActionDispatcher(Path(self.temp.name)/'queue.sqlite3',{'GATE':gate,'OKX':okx},self.state)
        self.runner.executor=dispatcher
        try:
            event=self.event('비트코인 롱 10배\n1차매수 80000~81000 비중20%')
            await self.runner._on_message(event)
            gate.execute_many.assert_not_awaited();okx.execute_many.assert_not_awaited()
            self.assertEqual(2,dispatcher.db.execute('SELECT count(*) FROM jobs').fetchone()[0])
            await self.runner._on_message(event)
            self.assertEqual(2,dispatcher.db.execute('SELECT count(*) FROM jobs').fetchone()[0])
        finally:await dispatcher.close()

    async def test_receiver_preserves_order_while_hydration_is_waiting(self):
        entered,release=asyncio.Event(),asyncio.Event()
        calls=0
        async def hydrate(actions):
            nonlocal calls
            calls+=1
            if calls==1:
                entered.set();await release.wait()
        self.runner._hydrate_reply_signal=hydrate
        first=asyncio.create_task(self.runner._on_message(self.event('첫 번째 메시지')))
        await entered.wait()
        second=asyncio.create_task(self.runner._on_message(self.event('두 번째 메시지')))
        await asyncio.sleep(0)
        self.assertEqual(1,calls)
        release.set()
        await asyncio.gather(first,second)
        self.assertEqual(2,self.runner.executor.execute_many.await_count)

if __name__ == "__main__":
    unittest.main()

