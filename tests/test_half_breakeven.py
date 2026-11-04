from __future__ import annotations

import asyncio
import tempfile
import unittest
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock, patch

from live.action_executor import ActionExecutor, ExecutionConfig, ExecutionRejected
from live.dispatcher import ActionDispatcher
from live.gateio_client import GateIOError
from live.state_store import StateStore
from live.trading_message_parser import parse_message, Side
from tests.test_live_action_executor import FakeGate


class HalfBreakevenTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / 'state.json'
        self.state = StateStore(self.path)
        self.gate = FakeGate()
        self.cfg = ExecutionConfig(True, Decimal('3'), 20, 4, 'cross', 30, 604800)
        self.executor = ActionExecutor(self.gate, self.state, self.cfg)
        self.entry = parse_message('비트코인 롱 10배\n1차매수 79000~81000 비중20%',
                                   message_id=1542)[0]
        await self.executor.execute_many((self.entry,))
        self.gate.positions['BTCUSDT'].update(size='20', entry_price='80000.12345', mark_price='81000')
        self.gate.calls.clear()

    def half(self, message_id=1554, *, reply=1542, text='비트 반익반본 ㄱㄱ'):
        return parse_message(text, message_id=message_id, reply_to_message_id=reply)

    def markets(self):
        return [o for name, o in self.gate.calls if name == 'create_futures_order' and o['price'] == 0]

    def triggers(self):
        return [o for name, o in self.gate.calls if name == 'create_price_order']

    async def test_distinct_messages_reduce_once_and_leave_existing_stop(self):
        first = await self.executor.execute_many(self.half())
        first_stop_ids = set(self.gate.open_price_orders['BTCUSDT'])
        repeated = await self.executor.execute_many(self.half(1555))
        self.assertEqual('executed', first[0].status)
        self.assertEqual('duplicate', repeated[0].status)
        self.assertEqual([-10], [o['size'] for o in self.markets()])
        self.assertEqual('10', self.gate.positions['BTCUSDT']['size'])
        self.assertEqual(1, len(self.triggers()))
        self.assertEqual(Decimal('80000.1'), self.triggers()[0]['trigger_price'])
        self.assertEqual(first_stop_ids, set(self.gate.open_price_orders['BTCUSDT']))
        self.assertTrue(self.state.get_signal(1542)['half_breakeven_closed'])
        self.assertEqual({}, self.state.market_exits())

    async def test_reply_symbol_and_all_active_resolve_to_same_entry(self):
        await self.executor.execute_many(self.half(reply=None))
        for mid, reply, text in [(1555, 1542, '반익반본 ㄱㄱㄱ'),
                                 (1556, None, '반익반본 ㄱㄱ')]:
            await self.executor.execute_many(self.half(mid, reply=reply, text=text))
        self.assertEqual(1, len(self.markets()))
        self.assertEqual(1, len(self.triggers()))

    async def test_restart_and_expired_time_window_do_not_allow_another_halving(self):
        await self.executor.execute_many(self.half())
        self.state = StateStore(self.path)
        self.executor = ActionExecutor(self.gate, self.state, self.cfg)
        with patch.object(self.state, 'is_recent_action', return_value=False):
            await self.executor.execute_many(self.half(1555))
        self.assertEqual(1, len(self.markets()))
        self.assertEqual('10', self.gate.positions['BTCUSDT']['size'])

    async def test_failed_stop_is_repaired_by_repeat_without_another_reduction(self):
        create = self.gate.create_price_order
        self.gate.create_price_order = AsyncMock(side_effect=GateIOError(400, 'STOP_REJECTED', 'retry'))
        with self.assertRaises(GateIOError):
            await self.executor.execute_many(self.half())
        self.assertEqual('10', self.gate.positions['BTCUSDT']['size'])
        self.gate.create_price_order = create
        await self.executor.execute_many(self.half(1555))
        self.assertEqual(1, len(self.markets()))
        self.assertEqual(1, len(self.triggers()))
        self.assertEqual({}, self.state.market_exits())
        self.assertEqual({}, self.state.trigger_submissions())

    async def test_failed_stop_restart_repairs_only_protection(self):
        create = self.gate.create_price_order
        self.gate.create_price_order = AsyncMock(side_effect=GateIOError(400, 'STOP_REJECTED', 'retry'))
        with self.assertRaises(GateIOError):
            await self.executor.execute_many(self.half())
        self.gate.create_price_order = create
        self.executor = ActionExecutor(self.gate, StateStore(self.path), self.cfg)
        await self.executor.resume_market_exits()
        await self.executor.execute_many(self.half(1555))
        self.assertEqual(1, len(self.markets()))
        self.assertEqual(1, len(self.triggers()))
        self.assertEqual({}, self.executor.state.market_exits())

    async def test_repeat_resumes_interrupted_cleanup_at_original_remaining_size(self):
        cancel = self.gate.cancel_futures_order
        self.gate.cancel_futures_order = AsyncMock(side_effect=asyncio.CancelledError())
        with self.assertRaises(asyncio.CancelledError):
            await self.executor.execute_many(self.half())
        self.gate.cancel_futures_order = cancel
        await self.executor.execute_many(self.half(1555))
        self.assertEqual([-10], [o['size'] for o in self.markets()])
        self.assertEqual('10', self.gate.positions['BTCUSDT']['size'])
        self.assertEqual(1, len(self.triggers()))

    async def test_uncertain_market_is_discovered_not_replaced_by_repeat(self):
        create = self.gate.create_futures_order
        attempts = []
        async def unknown(**kwargs):
            attempts.append(kwargs)
            raise TimeoutError('unknown acceptance')
        self.gate.create_futures_order = unknown
        with self.assertLogs(level='ERROR'):
            with self.assertRaises(ExecutionRejected):
                await self.executor.execute_many(self.half())
            with self.assertRaises(ExecutionRejected):
                await self.executor.execute_many(self.half(1555))
        self.assertEqual(1, len(attempts))
        self.gate.create_futures_order = create
        await create(**attempts[0])
        await self.executor.execute_many(self.half(1556))
        self.assertEqual([-10], [o['size'] for o in self.markets()])
        self.assertEqual('10', self.gate.positions['BTCUSDT']['size'])

    async def test_uncertain_stop_is_looked_up_before_repeat_creates_any_trigger(self):
        create = self.gate.create_price_order
        accepted = {}
        async def lose_response(**kwargs):
            accepted.update(await create(**kwargs))
            raise TimeoutError('accepted stop response lost')
        self.gate.create_price_order = lose_response
        with self.assertRaises(TimeoutError):
            await self.executor.execute_many(self.half())
        self.gate.create_price_order = create
        self.gate.find_price_order = AsyncMock(return_value=accepted)
        await self.executor.execute_many(self.half(1555))
        self.gate.find_price_order.assert_awaited_once()
        self.assertEqual(1, len(self.markets()))
        self.assertEqual(1, len(self.triggers()))

    async def test_legacy_partial_is_adopted_without_reduction(self):
        self.state.set_signal_status(1542, 'PARTIAL')
        self.gate.positions['BTCUSDT']['size'] = '5'
        await self.executor.execute_many(self.half())
        self.assertEqual([], self.markets())
        self.assertEqual(Decimal('5'), self.triggers()[0]['position_size'])
        self.assertTrue(self.state.get_signal(1542)['half_breakeven_closed'])

    async def test_repeated_failed_repairs_of_legacy_partial_keep_one_journal(self):
        self.state.set_signal_status(1542, 'PARTIAL')
        self.gate.positions['BTCUSDT']['size'] = '5'
        self.gate.create_price_order = AsyncMock(side_effect=GateIOError(400, 'REJECTED', 'retry'))
        for mid in (1554, 1555, 1556):
            with self.assertRaises(GateIOError):
                await self.executor.execute_many(self.half(mid))
            self.assertEqual(1, len(self.state.market_exits()))
        self.assertEqual([], self.markets())

    async def test_full_exit_still_closes_remainder_and_new_entry_can_half_again(self):
        await self.executor.execute_many(self.half())
        await self.executor.execute_many(parse_message('비트 나머지 시장가 익절 ㄱㄱ', message_id=1558))
        self.assertEqual('0', self.gate.positions['BTCUSDT']['size'])
        self.assertEqual({}, self.state.market_exits())
        entry = replace(self.entry, signal_id=1560, source_message_id=1560)
        await self.executor.execute_many((entry,))
        self.gate.positions['BTCUSDT'].update(size='30', entry_price='79000.1111', mark_price='80000')
        await self.executor.execute_many(self.half(1561, reply=1560))
        self.assertEqual('15', self.gate.positions['BTCUSDT']['size'])
        self.assertEqual([-10, 0, -15], [o['size'] for o in self.markets()])

    async def test_stale_reply_never_reduces_newer_position(self):
        await self.executor.execute_many(self.half())
        await self.executor.execute_many(parse_message('비트 시장가 익절 ㄱㄱ', message_id=1558))
        await self.executor.execute_many((replace(self.entry, signal_id=1560, source_message_id=1560),))
        self.gate.positions['BTCUSDT'].update(size='30', entry_price='79000', mark_price='80000')
        self.gate.calls.clear()
        await self.executor.execute_many(self.half(1561, reply=1542))
        self.assertEqual([], self.markets())
        self.assertEqual([], self.triggers())
        self.assertEqual('30', self.gate.positions['BTCUSDT']['size'])

    async def test_short_also_reduces_once_with_valid_tick_stop(self):
        self.state.patch_signal(1542, side=Side.SHORT.value)
        self.gate.positions['BTCUSDT'].update(size='-21', entry_price='80000.12345', mark_price='79000')
        await self.executor.execute_many(self.half())
        await self.executor.execute_many(self.half(1555))
        self.assertEqual([10], [o['size'] for o in self.markets()])
        self.assertEqual('-11', self.gate.positions['BTCUSDT']['size'])
        self.assertEqual(1, self.triggers()[0]['rule'])
        self.assertEqual(Decimal('80000.1'), self.triggers()[0]['trigger_price'])

    async def test_repeated_plain_partial_exits_remain_separate_instructions(self):
        for mid in (1554, 1555):
            await self.executor.execute_many(parse_message('비트 반익 ㄱㄱ', message_id=mid))
        self.assertEqual([-10, -5], [o['size'] for o in self.markets()])

    async def test_full_exit_retires_legacy_failed_followups_and_unblocks_next_pick(self):
        self.gate.create_price_order = AsyncMock(side_effect=GateIOError(400, 'BAD_TICK', 'rejected'))
        # Reproduce the deployed behavior before the semantic guard existed.
        with patch('live.market_exit.is_half_breakeven', return_value=False):
            for mid in (1554, 1555):
                with self.assertRaises(GateIOError):
                    await self.executor.execute_many(self.half(mid))
        self.assertEqual(2, len(self.state.market_exits()))
        self.assertEqual('5', self.gate.positions['BTCUSDT']['size'])
        await self.executor.execute_many(parse_message('비트 나머지 시장가 익절 ㄱㄱ', message_id=1558))
        self.assertEqual({}, self.state.market_exits())
        self.assertEqual({}, self.state.trigger_submissions())
        await self.executor.execute_many((replace(self.entry, signal_id=1560, source_message_id=1560),))
        self.assertEqual('ACTIVE', self.state.get_signal(1560)['status'])

    async def test_legacy_rejected_planned_trigger_is_rounded_on_recovery(self):
        self.gate.create_price_order = AsyncMock(side_effect=GateIOError(400, 'BAD_TICK', 'rejected'))
        with self.assertRaises(GateIOError):
            await self.executor.execute_many(self.half())
        key, output = next(iter(self.state.trigger_submissions().items()))
        output['trigger_price'] = '80000.12345'
        self.state.save_trigger_submission(key, output)
        accepted_prices = []
        original_create = FakeGate.create_price_order
        async def strict(**kwargs):
            self.assertEqual(0, kwargs['trigger_price'] % Decimal('.1'))
            accepted_prices.append(kwargs['trigger_price'])
            return await original_create(self.gate, **kwargs)
        self.gate.create_price_order = strict
        await self.executor.resume_market_exits()
        self.assertEqual([Decimal('80000.1')], accepted_prices)
        self.assertEqual(1, len(self.markets()))

    async def test_parallel_messages_in_queue_reduce_once_per_exchange(self):
        other = FakeGate()
        other.positions['BTCUSDT'].update(size='40', entry_price='80000.12345', mark_price='81000')
        other_state = StateStore(Path(self.temp.name) / 'okx.json')
        other_state.upsert_signal(self.entry, 'test')
        d = ActionDispatcher(Path(self.temp.name) / 'queue.sqlite3', {
            'GATE': self.executor, 'OKX': ActionExecutor(other, other_state, self.cfg)})
        try:
            await d.dispatch(self.half(), 'first')
            await d.dispatch(self.half(1555), 'repeat')
            d.start()
            await asyncio.wait_for(d.drain(), 10)
            self.assertTrue(all(r['status'] == 'done' for r in d.db.execute('SELECT * FROM jobs')))
            self.assertEqual('10', self.gate.positions['BTCUSDT']['size'])
            self.assertEqual('20', other.positions['BTCUSDT']['size'])
            self.assertEqual(1, len(self.markets()))
            self.assertEqual(1, sum(n == 'create_futures_order' and o['price'] == 0 for n, o in other.calls))
        finally:
            await d.close()

    async def test_restart_unblocks_failed_gate_pick_without_touching_okx_orders(self):
        from live.market_exit import MarketExiter

        other = FakeGate()
        other.positions['BTCUSDT'].update(size='40', entry_price='80000.12345', mark_price='81000')
        other_path = Path(self.temp.name) / 'okx.json'
        other_state = StateStore(other_path)
        other_state.upsert_signal(self.entry, 'test')
        path = Path(self.temp.name) / 'queue.sqlite3'
        d = ActionDispatcher(path, {'GATE': self.executor,
                                   'OKX': ActionExecutor(other, other_state, self.cfg)})
        create_trigger = self.gate.create_price_order
        self.gate.create_price_order = AsyncMock(side_effect=GateIOError(400, 'BAD_TICK', 'rejected'))
        new = parse_message(
            '비트코인 롱 10배\n1차매수 77800~79500 비중20%\n2차매수 76200~77700 비중30%\n'
            '3차매수 74200~76100 비중20%\n4차매수 72200~74100 비중20%\n5차매수 70200~72100 비중10%',
            message_id=1560)
        try:
            d.start()
            with patch('live.market_exit.is_half_breakeven', return_value=False):
                with self.assertLogs('live.dispatcher', level='ERROR'):
                    await d.dispatch(self.half(), 'first-half')
                    await asyncio.wait_for(d.drain(), 10)
                    await d.dispatch(self.half(1555), 'second-half')
                    await asyncio.wait_for(d.drain(), 10)
            with patch.object(MarketExiter, 'retire_partial_journals'):
                await d.dispatch(parse_message('비트 나머지 시장가 익절 ㄱㄱ', message_id=1558), 'full-exit')
                await asyncio.wait_for(d.drain(), 10)
            self.assertEqual(2, len(self.state.market_exits()))
            self.assertEqual('0', self.gate.positions['BTCUSDT']['size'])
            with self.assertLogs('live.dispatcher', level='ERROR'):
                await d.dispatch(new, 'new-pick')
                await asyncio.wait_for(d.drain(), 10)
            self.assertIsNone(self.state.get_signal(1560))
            self.assertEqual(20, len(other_state.entry_orders(1560)))
            self.assertEqual(1, d.db.execute("SELECT count(*) FROM jobs WHERE status='failed'").fetchone()[0])
        finally:
            await d.close()

        # Production bootstrap resumes old journals before retrying failed jobs.
        other_order_ids = set(other.open_futures_orders['BTCUSDT'])
        other.calls.clear()
        self.gate.calls.clear()
        self.gate.create_price_order = create_trigger
        executors = {'GATE': ActionExecutor(self.gate, StateStore(self.path), self.cfg),
                     'OKX': ActionExecutor(other, StateStore(other_path), self.cfg)}
        d = ActionDispatcher(path, executors)
        d.startup = {name: e.resume_market_exits for name, e in executors.items()}
        try:
            d.start()
            await asyncio.wait_for(d.drain(), 10)
            gate_state = executors['GATE'].state
            self.assertEqual({}, gate_state.market_exits())
            self.assertEqual('ACTIVE', gate_state.get_signal(1560)['status'])
            self.assertEqual(20, len(gate_state.entry_orders(1560)))
            self.assertEqual([], self.markets())
            self.assertEqual(other_order_ids, set(other.open_futures_orders['BTCUSDT']))
            self.assertEqual([], other.calls)
            self.assertEqual(0, d.db.execute("SELECT count(*) FROM jobs WHERE status='failed'").fetchone()[0])
            self.assertTrue(all(r['status'] in {'done', 'superseded'} for r in d.db.execute('SELECT * FROM jobs')))
        finally:
            await d.close()
