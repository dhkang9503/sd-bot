from __future__ import annotations

import asyncio
import tempfile
import unittest
from dataclasses import replace
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

from live.action_executor import ActionExecutor, ExecutionConfig
from live.dispatcher import ActionDispatcher
from live.state_store import StateStore
from live.telegram_runner import TelegramTradingRunner
from live.trading_message_parser import (
    ActionType, ENTRY_REPLY_STOP_REASON, TargetKind, parse_message,
)
from tests.test_live_action_executor import FakeGate


ENTRY = '비트코인 롱 10배\n1차매수 80000~81000 비중20%'
COMMANDS = ('손절하자', '시장가 손절할게')


class ReplyStopParserTests(unittest.TestCase):
    def test_observed_commands_require_positive_direct_reply_id(self):
        for text in COMMANDS:
            with self.subTest(text=text):
                action = parse_message(text, message_id=1586, reply_to_message_id=1566)[0]
                self.assertEqual(ActionType.CLOSE_MARKET, action.type)
                self.assertEqual(TargetKind.SIGNAL, action.target)
                self.assertEqual(1566, action.signal_id)
                self.assertEqual(Decimal('1'), action.fraction)
                self.assertEqual(ENTRY_REPLY_STOP_REASON, action.reason)
                self.assertEqual((), action.symbols)
                for reply in (None, 0, -1):
                    self.assertEqual(ActionType.NOOP, parse_message(
                        text, message_id=1585, reply_to_message_id=reply)[0].type)

    def test_punctuation_and_normalized_whitespace_are_supported(self):
        for text in ('손절하자!', '시장가 손절할게!!!', '시장가  손절할게', ' 손절하자… '):
            with self.subTest(text=text):
                self.assertEqual(ActionType.CLOSE_MARKET, parse_message(
                    text, reply_to_message_id=1566)[0].type)

    def test_quotes_reports_negation_and_future_plans_do_not_become_exits(self):
        for text in ('"손절하자"', '나중에 손절하자', '손절하자는 말 아님',
                     '시장가 손절할게라고 했음', '나중에 시장가 손절할게',
                     '손절하자\n아직 실행하지 마', '시장가 손절할게?',
                     '비트 손절하자', '비트 시장가 손절할게'):
            with self.subTest(text=text):
                self.assertTrue(all(a.type is not ActionType.CLOSE_MARKET
                    for a in parse_message(text, reply_to_message_id=1566)))

    def test_existing_market_stop_go_command_still_works_without_reply(self):
        action = parse_message('비트 시장가 손절 ㄱㄱㄱ', message_id=1588)[0]
        self.assertEqual(ActionType.CLOSE_MARKET, action.type)
        self.assertEqual(TargetKind.SYMBOLS, action.target)
        self.assertEqual('STOP_LOSS', action.reason)


class ReplyStopExecutionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name)
        self.config = ExecutionConfig(True, Decimal('3'), 20, 2, 'cross', 30, 600)
        self.state = StateStore(self.path / 'gate.json')
        self.gate = FakeGate()
        self.executor = ActionExecutor(self.gate, self.state, self.config)
        self.entry = parse_message(ENTRY, message_id=1566)[0]
        await self.executor.execute_many((self.entry,))
        self.gate.positions['BTCUSDT']['size'] = '100'
        self.gate.calls.clear()
        self.runner = object.__new__(TelegramTradingRunner)
        self.runner.chat_id = -1003858255303
        self.runner.client = AsyncMock()
        self.runner.client.get_messages.return_value = None
        self.runner.executor = self.executor
        self.runner.state = self.state
        self.runner._processing_ready = asyncio.Event()
        self.runner._processing_ready.set()
        self.dispatcher = None

    async def asyncTearDown(self):
        if self.dispatcher is not None:
            await self.dispatcher.close()
        self.temp.cleanup()

    def event(self, text, reply=1566, message_id=1586):
        return SimpleNamespace(chat_id=self.runner.chat_id, message=SimpleNamespace(
            id=message_id, raw_text=text, reply_to_msg_id=reply,
            date=datetime(2026, 11, 12, 14, 20, tzinfo=timezone.utc),
            edit_date=None, edit_hide=False))

    def markets(self, gate=None):
        return [k for n, k in (gate or self.gate).calls if n == 'create_futures_order' and k['price'] == 0]

    async def test_reply_to_current_pick_closes_before_cancelling_only_its_orders(self):
        self.gate.positions['ETHUSDT']['size'] = '50'
        await self.runner._on_message(self.event('시장가 손절할게'))
        self.assertEqual('0', self.gate.positions['BTCUSDT']['size'])
        self.assertEqual('50', self.gate.positions['ETHUSDT']['size'])
        self.assertFalse(self.gate.open_futures_orders['BTCUSDT'])
        self.assertEqual('create_futures_order', self.gate.calls[0][0])
        self.assertTrue(all(k['close'] and k['reduce_only'] for k in self.markets()))

    async def test_first_command_without_reply_is_noop_then_reply_command_closes(self):
        await self.runner._on_message(self.event('손절하자', reply=None, message_id=1585))
        self.assertEqual('100', self.gate.positions['BTCUSDT']['size'])
        self.assertFalse(self.gate.calls)
        await self.runner._on_message(self.event('시장가 손절할게'))
        self.assertEqual('0', self.gate.positions['BTCUSDT']['size'])

    async def test_reply_to_non_entry_or_missing_message_does_not_fall_back(self):
        for number, body in enumerate((None, '잡담'), start=1):
            with self.subTest(body=body):
                self.runner.client.get_messages.return_value = (None if body is None else
                    SimpleNamespace(id=2000, raw_text=body, reply_to_msg_id=None))
                await self.runner._on_message(self.event(COMMANDS[number - 1], reply=2000, message_id=1600 + number))
                self.assertEqual('100', self.gate.positions['BTCUSDT']['size'])
                self.assertFalse(self.gate.calls)
                self.assertIsNone(self.state.get_signal(2000))

    async def test_reply_to_old_closed_pick_does_not_close_current_pick(self):
        old = replace(self.entry, signal_id=1500, source_message_id=1500)
        self.state.upsert_signal(old, 'old', account_total='1000')
        self.state.set_signal_status(1500, 'CLOSED')
        await self.runner._on_message(self.event('손절하자', reply=1500))
        self.assertEqual('100', self.gate.positions['BTCUSDT']['size'])
        self.assertFalse(self.gate.calls)
        self.assertTrue(self.gate.open_futures_orders['BTCUSDT'])

    async def test_unmapped_other_pick_is_not_hydrated_over_current_active_pick(self):
        self.runner.client.get_messages.return_value = SimpleNamespace(
            id=1500, raw_text=ENTRY, reply_to_msg_id=None)
        await self.runner._on_message(self.event('시장가 손절할게', reply=1500))
        self.assertEqual('100', self.gate.positions['BTCUSDT']['size'])
        self.assertIsNone(self.state.get_signal(1500))
        self.assertFalse(self.gate.calls)

    async def test_partial_entry_remains_a_valid_full_stop_target(self):
        self.state.set_signal_status(1566, 'PARTIAL')
        self.state.patch_signal(1566, entry_edit_disabled=True)
        await self.runner._on_message(self.event('손절하자'))
        self.assertEqual('0', self.gate.positions['BTCUSDT']['size'])
        self.assertEqual('CLOSED', self.state.get_signal(1566)['status'])

    async def test_cached_target_without_an_entry_plan_is_not_executable(self):
        self.state.patch_signal(1566, entries=[])
        await self.runner._on_message(self.event('손절하자'))
        self.assertEqual('100', self.gate.positions['BTCUSDT']['size'])
        self.assertFalse(self.gate.calls)

    async def test_direct_executor_rejects_unscoped_tag_without_any_exchange_call(self):
        action = parse_message('손절하자', reply_to_message_id=1566)[0]
        for target in (TargetKind.ALL_ACTIVE, TargetKind.SYMBOLS):
            result = await self.executor.execute_many((replace(
                action, target=target, source_message_id=1600 + len(target.value)),))
            self.assertEqual('ignored', result[0].status)
        self.assertEqual('100', self.gate.positions['BTCUSDT']['size'])
        self.assertFalse(self.gate.calls)

    async def test_both_phrases_do_not_close_twice_or_repeat_after_restart(self):
        await self.runner._on_message(self.event('손절하자', message_id=1585))
        self.assertEqual(1, len(self.markets()))
        self.runner.state = self.state = StateStore(self.state.path)
        self.runner.executor = self.executor = ActionExecutor(self.gate, self.state, self.config)
        await self.runner._on_message(self.event('시장가 손절할게'))
        await self.runner._on_message(self.event('손절하자', message_id=1585))
        self.assertEqual(1, len(self.markets()))

    async def test_positionless_entry_reply_still_cancels_pending_grid(self):
        self.gate.positions['BTCUSDT']['size'] = '0'
        await self.runner._on_message(self.event('시장가 손절할게'))
        self.assertFalse(self.gate.open_futures_orders['BTCUSDT'])
        self.assertFalse(self.markets())

    async def test_original_entry_can_be_hydrated_without_replaying_entry_orders(self):
        self.state = StateStore(self.path / 'fresh.json')
        self.runner.state = self.state
        self.executor = ActionExecutor(self.gate, self.state, self.config)
        self.runner.executor = self.executor
        self.runner.client.get_messages.return_value = SimpleNamespace(
            id=1566, raw_text=ENTRY, reply_to_msg_id=None)
        await self.runner._on_message(self.event('시장가 손절할게'))
        self.assertEqual('0', self.gate.positions['BTCUSDT']['size'])
        self.assertTrue(self.markets())
        self.assertFalse(any(n == 'create_futures_order' and k['price'] != 0 for n, k in self.gate.calls))

    async def test_parallel_venue_fanout_validates_mapping_in_each_state(self):
        okx = FakeGate()
        okx_state = StateStore(self.path / 'okx.json')
        okx_executor = ActionExecutor(okx, okx_state, self.config)
        await okx_executor.execute_many((self.entry,))
        okx.positions['BTCUSDT']['size'] = '200'
        okx.calls.clear()
        self.dispatcher = ActionDispatcher(self.path / 'queue.sqlite3', {'GATE': self.executor, 'OKX': okx_executor})
        self.runner.executor = self.dispatcher
        self.runner.signal_states = (self.state, okx_state)
        await self.runner._on_message(self.event('시장가 손절할게'))
        self.dispatcher.start()
        await asyncio.wait_for(self.dispatcher.drain(), 3)
        self.assertEqual('0', self.gate.positions['BTCUSDT']['size'])
        self.assertEqual('0', okx.positions['BTCUSDT']['size'])
        self.assertEqual(['done', 'done'], [r[0] for r in self.dispatcher.db.execute('SELECT status FROM jobs')])

    async def test_missing_mapping_on_one_venue_cannot_close_its_different_pick(self):
        okx = FakeGate()
        okx_state = StateStore(self.path / 'okx-other.json')
        okx_executor = ActionExecutor(okx, okx_state, self.config)
        await okx_executor.execute_many((replace(self.entry, signal_id=1570, source_message_id=1570),))
        okx.positions['BTCUSDT']['size'] = '200'
        okx.calls.clear()
        self.runner.client.get_messages.return_value = SimpleNamespace(id=1566, raw_text=ENTRY, reply_to_msg_id=None)
        self.dispatcher = ActionDispatcher(self.path / 'queue.sqlite3', {'GATE': self.executor, 'OKX': okx_executor})
        self.runner.executor = self.dispatcher
        self.runner.signal_states = (self.state, okx_state)
        await self.runner._on_message(self.event('시장가 손절할게'))
        self.dispatcher.start()
        await asyncio.wait_for(self.dispatcher.drain(), 3)
        self.assertEqual('0', self.gate.positions['BTCUSDT']['size'])
        self.assertEqual('200', okx.positions['BTCUSDT']['size'])
        self.assertFalse(okx.calls)
        self.assertIsNone(okx_state.get_signal(1566))


if __name__ == '__main__':
    unittest.main()
