from __future__ import annotations

import asyncio
import json
import tempfile
import unittest
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from live.action_executor import ActionExecutor, ExecutionConfig, ExecutionRejected
from live.dispatcher import ActionDispatcher
from live.gateio_client import GateIOError
from live.recovery import recover_startup_message
from live.state_store import StateStore
from live.trading_message_parser import Side, parse_message
from tests.test_live_action_executor import FakeGate

TEXT = ('비트코인 롱 10배\n1차매수 80000~81000 비중20%\n'
        '2차매수 78000~79000 비중25%\n3차매수 76000~77000 비중30%\n'
        '4차매수 74000~75000 비중20%\n5차매수 72000~73000 비중5%')


class EntryWeightScalingTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.root = Path(self.folder.name)
        self.config = ExecutionConfig(True, Decimal('3'), 20, 20, 'cross', 30, 600)

    async def asyncTearDown(self):
        self.folder.cleanup()

    def executor(self, path='state.json', points=20):
        gate = FakeGate()
        state = StateStore(self.root / path)
        return gate, state, ActionExecutor(gate, state, replace(self.config, grid_points=points))

    def assert_weights(self, state, expected):
        self.assertEqual([Decimal(v) for v in expected],
                         [Decimal(leg['weight_pct']) for leg in state.get_signal(2000)['entries']])

    async def test_both_exchange_queues_keep_original_action_and_submit_half_weights(self):
        for side in (Side.LONG, Side.SHORT):
            with self.subTest(side=side):
                action = replace(parse_message(TEXT, message_id=2000)[0], side=side)
                cases = {name: self.executor(f'{name}-{side.value}.json') for name in ('GATE', 'OKX')}
                dispatcher = ActionDispatcher(self.root / f'{side.value}.sqlite3',
                                              {name: case[2] for name, case in cases.items()})
                try:
                    await dispatcher.dispatch((action,), 'entry')
                    for row in dispatcher.db.execute('SELECT actions FROM jobs'):
                        self.assertEqual(['20','25','30','20','5'],
                                         [leg['weight_pct'] for leg in json.loads(row[0])[0]['entries']])
                    dispatcher.start()
                    await asyncio.wait_for(dispatcher.drain(), 10)
                    for gate, state, _ in cases.values():
                        self.assert_weights(state, ['10','12.5','15','10','2.5'])
                        self.assertEqual('50.0', state.get_signal(2000)['allocation_pct'])
                        self.assertEqual(Decimal('485'), Decimal(state.get_signal(2000)['planned_margin']))
                        orders = [v for n,v in gate.calls if n == 'create_futures_order']
                        self.assertEqual(100, len(orders))
                        for i, weight in enumerate(map(Decimal, ['10','12.5','15','10','2.5'])):
                            for order in orders[i*20:(i+1)*20]:
                                units = int(Decimal('970')*weight/100*10/20
                                            /(order['price']*Decimal('.0001')))
                                self.assertEqual(units if side is Side.LONG else -units, order['size'])
                        self.assertEqual([10], [v['leverage'] for n,v in gate.calls if n == 'set_leverage'])
                    self.assertEqual([Decimal(x) for x in ['20','25','30','20','5']],
                                     [leg.weight_pct for leg in action.entries])
                finally:
                    await dispatcher.close()

    async def test_repeated_recovery_after_restart_never_halves_saved_execution_weights_again(self):
        gate, state, executor = self.executor(points=4)
        action = parse_message(TEXT, message_id=2000)[0]
        await executor.execute_many((action,))
        original_ids = {o['gate_order_id'] for o in state.entry_orders(2000)}
        file = self.root / 'recover_msg.txt'
        for _ in range(3):
            file.write_text(TEXT)
            state = StateStore(state.path)
            executor = ActionExecutor(gate, state, replace(self.config, grid_points=4))
            gate.calls.clear()
            self.assertTrue(await recover_startup_message(file, executor))
            self.assert_weights(state, ['10','12.5','15','10','2.5'])
            self.assertEqual(original_ids, {o['gate_order_id'] for o in state.entry_orders(2000)})
            self.assertFalse(any(n in {'create_futures_order','cancel_futures_order','set_leverage'} for n,_ in gate.calls))

    async def test_recovery_after_close_uses_raw_weights_once_for_new_orders(self):
        gate, state, executor = self.executor(points=4)
        await executor.execute_many(parse_message(TEXT, message_id=2000))
        await executor.execute_many(parse_message('비트 시장가 익절 ㄱㄱ', message_id=2001))
        file = self.root / 'recover_msg.txt';file.write_text(TEXT)
        gate.calls.clear()
        restarted = ActionExecutor(gate, StateStore(state.path), replace(self.config, grid_points=4))
        self.assertTrue(await recover_startup_message(file, restarted))
        self.assert_weights(restarted.state, ['10','12.5','15','10','2.5'])
        self.assertEqual(20, sum(n == 'create_futures_order' for n,_ in gate.calls))

    async def test_legacy_filled_leg_is_preserved_while_unfilled_legs_are_halved(self):
        gate, state, executor = self.executor(points=4)
        action = parse_message(TEXT, message_id=2000)[0]
        # Simulate a plan accepted by the previous deployment at full source weights.
        with patch('live.action_executor._execution_entry_plan', side_effect=lambda raw: raw):
            await executor.execute_many((action,))
        first = [o for o in state.entry_orders(2000) if o['step'] == 1]
        gate.fill_order(first[0]['gate_order_id'], 3)
        position = dict(gate.positions['BTCUSDT'])
        gate.calls.clear()
        restarted = ActionExecutor(gate, StateStore(state.path), replace(self.config, grid_points=4))
        with patch.object(restarted.state, 'is_recent_action', return_value=False):
            await restarted.execute_many((action,))
        self.assert_weights(restarted.state, ['20','12.5','15','10','2.5'])
        self.assertEqual(position, gate.positions['BTCUSDT'])
        self.assertEqual({o['gate_order_id'] for o in first},
                         {o['gate_order_id'] for o in restarted.state.entry_orders(2000) if o['step'] == 1})
        created = [v for n,v in gate.calls if n == 'create_futures_order']
        self.assertEqual(16, len(created))
        self.assertTrue(all(not o['reduce_only'] and not o['close'] and o['price'] > 0 for o in created))

    async def test_legacy_partial_submission_resumes_persisted_sizes_without_rescaling(self):
        gate, state, executor = self.executor(points=4)
        create = gate.create_futures_order
        count = 0
        async def fail_second(**kwargs):
            nonlocal count
            count += 1
            if count == 2:
                raise GateIOError(400, 'INSUFFICIENT_AVAILABLE', 'explicit rejection')
            return await create(**kwargs)
        gate.create_futures_order = fail_second
        with patch('live.action_executor._execution_entry_plan', side_effect=lambda raw: raw):
            with self.assertRaises(GateIOError):
                await executor.execute_many(parse_message(TEXT, message_id=2000))
        saved = state.entry_submissions()['2000']['outputs']
        intended = [(o['local_id'], o['size']) for o in saved]
        gate.create_futures_order = create
        restarted = ActionExecutor(gate, StateStore(state.path), replace(self.config, grid_points=4))
        await restarted.resume_entry_submissions()
        self.assertEqual(dict(intended), {o['local_id']:o['size'] for o in restarted.state.entry_orders(2000)})
        self.assertEqual(20, len(gate.open_futures_orders['BTCUSDT']))

    async def test_halving_does_not_make_an_overallocated_original_pick_valid(self):
        gate, _, executor = self.executor()
        text = TEXT + '\n5차매수 70000~71000 비중20%'
        with self.assertRaisesRegex(ExecutionRejected, 'entry weights exceed 100%'):
            await executor.execute_many(parse_message(text, message_id=2000))
        self.assertFalse(any(n in {'create_futures_order','cancel_futures_order','set_leverage'} for n,_ in gate.calls))

    async def test_legacy_frozen_allocation_still_blocks_increases_past_shared_capital(self):
        gate, state, executor = self.executor(points=4)
        raw = parse_message('비트코인 롱 10배\n1차매수 80000~81000 비중90%\n'
                            '2차매수 78000~79000 비중10%', message_id=2000)[0]
        with patch('live.action_executor._execution_entry_plan', side_effect=lambda action: action):
            await executor.execute_many((raw,))
        first = next(o for o in state.entry_orders(2000) if o['step'] == 1)
        gate.fill_order(first['gate_order_id'], 3)
        changed = replace(raw, entries=(replace(raw.entries[0], weight_pct=Decimal('0')),
                                        replace(raw.entries[1], weight_pct=Decimal('100'))))
        gate.calls.clear()
        with self.assertRaisesRegex(ExecutionRejected, 'frozen legs exceeds shared capital'):
            await executor.execute_many((changed,))
        self.assertFalse(any(n in {'create_futures_order','cancel_futures_order'} for n,_ in gate.calls))
        self.assertEqual('100', state.get_signal(2000)['allocation_pct'])
