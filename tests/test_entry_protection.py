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
from live.entry_amendment import EntryAmender
from live.gateio_client import GateIOClient, GateIOError
from live.okx_client import OKXClient
from live.state_store import StateStore
from live.trading_message_parser import parse_message, Side
from tests.test_live_action_executor import FakeGate
from tests.test_okx_client import INSTRUMENT


TEXT = ('비트코인 롱 10배\n1차매수 79.6~80.7K 비중20%\n2차매수 77.8~79.5K 비중20%\n'
        '3차매수 76.2~77.7K 비중20%\n4차매수 74.2~76.1K 비중20%\n5차매수 72.2~74.1K 비중20%\n'
        '익절가 대기\n손절가 대기')


class ProtectionGateway(FakeGate):
    """Real adapter trigger payloads with an in-memory exchange, no network."""
    def __init__(self, exchange):
        super().__init__()
        self.adapter = OKXClient(live_trading=True) if exchange == 'OKX' else GateIOClient(
            api_key='test', api_secret='test', host='https://api.gateio.ws', live_trading=True)
        self.adapter.get_contract = self.get_contract
        self.adapter._request = self.request
        if exchange == 'OKX':
            self.adapter._lots['BTCUSDT'] = Decimal('.01')
        self.payloads = []

    async def request(self, method, path, *, body, **kwargs):
        self.payloads.append(body)
        return [{'algoId': str(self.next_id)}] if path.endswith('order-algo') else {'id': str(self.next_id)}

    async def create_price_order(self, **kwargs):
        response = await self.adapter.create_price_order(**kwargs)
        await super().create_price_order(**kwargs)
        return response

    def fire_stop(self):
        body = self.payloads[-1]
        if 'closeFraction' in body:
            assert body['closeFraction'] == '1' and 'sz' not in body
        else:
            assert body['initial']['close'] and body['initial']['size'] == 0
        self.positions['BTCUSDT']['size'] = '0'
        self.open_price_orders['BTCUSDT'].clear()


class EntryProtectionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.cfg = ExecutionConfig(True, Decimal('3'), 20, 4, 'cross', 30, 604800)
        self.gate = FakeGate()
        self.state = StateStore(self.root / 'state.json')
        self.executor = ActionExecutor(self.gate, self.state, self.cfg)
        self.entry = parse_message(TEXT, message_id=1566)[0]
        await self.executor.execute_many((self.entry,))
        self.fill(1)
        self.gate.calls.clear()

    def fill(self, step, *, partial=False):
        row = next(o for o in self.state.entry_orders(1566) if o['step'] == step)
        self.gate.fill_order(row['gate_order_id'], 1 if partial else None)

    def revision(self, price='71899', *, change_leg=False):
        text = TEXT.replace('손절가 대기', f'손절가 {price}$')
        if change_leg:
            text = text.replace('80.7K', '80.8K')
        return parse_message(text, message_id=1566)[0]

    def calls(self, name):
        return [o for n, o in self.gate.calls if n == name]

    async def test_stop_only_edit_on_filled_position_does_not_replace_grid(self):
        ids = set(self.gate.open_futures_orders['BTCUSDT'])
        result = await self.executor.execute_many((self.revision(),))
        self.assertEqual('executed', result[0].status)
        self.assertEqual(1, len(self.calls('create_price_order')))
        self.assertEqual(Decimal('71899'), self.calls('create_price_order')[0]['trigger_price'])
        self.assertEqual(ids, set(self.gate.open_futures_orders['BTCUSDT']))
        self.assertEqual([], self.calls('create_futures_order'))
        self.assertEqual([], self.calls('cancel_futures_order'))
        self.assertEqual('71899', self.state.get_signal(1566)['stop_loss'])
        self.assertEqual({}, self.state.trigger_submissions())

    async def test_incident_filled_leg_and_stop_edit_protects_before_entry_audit(self):
        audit = EntryAmender.audit
        async def checked(amender, signal_id):
            self.assertEqual(1, len(self.calls('create_price_order')))
            return await audit(amender, signal_id)
        with patch.object(EntryAmender, 'audit', checked):
            await self.executor.execute_many((self.revision(change_leg=True),))
        self.assertEqual(Decimal('80700.0'), Decimal(self.state.get_signal(1566)['entries'][0]['high']))
        self.assertEqual('71899', self.state.get_signal(1566)['stop_loss'])
        self.assertEqual([], self.calls('cancel_futures_order'))

    async def test_partial_fill_and_unfilled_leg_price_edit_keep_protection_independent(self):
        action = replace(self.revision(), entries=tuple(
            replace(leg, low=leg.low-100, high=leg.high-100) if leg.step == 2 else leg
            for leg in self.entry.entries))
        await self.executor.execute_many((action,))
        mutations = [(n, o) for n, o in self.gate.calls if n in {
            'create_price_order', 'cancel_futures_order', 'create_futures_order'}]
        self.assertEqual('create_price_order', mutations[0][0])
        self.assertEqual(4, len(self.calls('cancel_futures_order')))
        self.assertEqual('71899', self.state.get_signal(1566)['stop_loss'])

    async def test_same_stop_and_cosmetic_edits_do_not_cancel_or_recreate(self):
        await self.executor.execute_many((self.revision(),))
        self.gate.calls.clear()
        await self.executor.execute_many((self.revision(change_leg=True),))
        self.assertEqual([], self.calls('create_price_order'))
        self.assertEqual([], self.calls('cancel_price_order'))

    async def test_stop_rejection_is_not_saved_as_applied_and_restart_resumes_it(self):
        create = self.gate.create_price_order
        self.gate.create_price_order = AsyncMock(side_effect=GateIOError(400, 'REJECTED', 'retry'))
        before = self.state.get_signal(1566).get('last_entry_revision_hash')
        with self.assertRaises(GateIOError):
            await self.executor.execute_many((self.revision(),))
        self.assertIsNone(self.state.get_signal(1566)['stop_loss'])
        self.assertEqual(before, self.state.get_signal(1566).get('last_entry_revision_hash'))
        self.assertEqual(1, len(self.state.trigger_submissions()))
        self.gate.create_price_order = create
        state = StateStore(self.state.path)
        restarted = ActionExecutor(self.gate, state, self.cfg)
        await restarted.resume_entry_protections()
        await restarted.execute_many((self.revision(),))
        self.assertEqual(1, len(self.calls('create_price_order')))
        self.assertEqual('71899', state.get_signal(1566)['stop_loss'])
        self.assertEqual({}, state.trigger_submissions())

    async def test_response_loss_is_discovered_before_new_stop_identity(self):
        create = self.gate.create_price_order
        accepted = {}
        async def lose(**kwargs):
            accepted.update(await create(**kwargs))
            raise TimeoutError('accepted response lost')
        self.gate.create_price_order = lose
        with self.assertRaises(TimeoutError):
            await self.executor.execute_many((self.revision(),))
        self.assertIsNone(self.state.get_signal(1566)['stop_loss'])
        self.gate.create_price_order = create
        self.gate.find_price_order = AsyncMock(return_value=accepted)
        await self.executor.resume_entry_protections()
        await self.executor.execute_many((self.revision(),))
        self.assertEqual(1, len(self.calls('create_price_order')))
        self.gate.find_price_order.assert_awaited_once()
        self.assertEqual({}, self.state.trigger_submissions())

    async def test_changed_stop_replaces_only_owned_stop_not_manual_orders(self):
        await self.executor.execute_many((self.revision(),))
        owned = next(iter(self.gate.open_price_orders['BTCUSDT']))
        self.gate.open_price_orders['BTCUSDT']['manual'] = {'id': 'manual'}
        self.gate.calls.clear()
        await self.executor.execute_many((self.revision('72000'),))
        self.assertEqual([{'order_id': owned}], self.calls('cancel_price_order'))
        self.assertIn('manual', self.gate.open_price_orders['BTCUSDT'])
        self.assertEqual('72000', self.state.get_signal(1566)['stop_loss'])

    async def test_new_stop_after_uncertain_old_submission_discovers_then_replaces_it(self):
        create = self.gate.create_price_order
        accepted = {}
        async def lose(**kwargs):
            accepted.update(await create(**kwargs))
            raise TimeoutError('accepted response lost')
        self.gate.create_price_order = lose
        with self.assertRaises(TimeoutError):
            await self.executor.execute_many((self.revision(),))
        self.gate.create_price_order = create
        self.gate.find_price_order = AsyncMock(return_value=accepted)
        await self.executor.execute_many((self.revision('72000'),))
        self.gate.find_price_order.assert_awaited_once()
        self.assertEqual(2, len(self.calls('create_price_order')))
        self.assertEqual([{'order_id': accepted['id']}], self.calls('cancel_price_order'))
        self.assertEqual('72000', self.state.get_signal(1566)['stop_loss'])
        self.assertEqual({}, self.state.trigger_submissions())

    async def test_stop_cancellation_failure_keeps_journal_and_restart_finishes_update(self):
        await self.executor.execute_many((self.revision(),))
        cancel = self.gate.cancel_price_order
        self.gate.cancel_price_order = AsyncMock(side_effect=GateIOError(500, 'TEMPORARY', 'retry'))
        with self.assertRaises(GateIOError):
            await self.executor.execute_many((self.revision('72000'),))
        self.assertEqual('71899', self.state.get_signal(1566)['stop_loss'])
        self.assertEqual('planned', next(iter(self.state.trigger_submissions().values()))['phase'])
        self.gate.cancel_price_order = cancel
        state = StateStore(self.state.path)
        await ActionExecutor(self.gate, state, self.cfg).resume_entry_protections()
        self.assertEqual('72000', state.get_signal(1566)['stop_loss'])
        self.assertEqual(1, len(self.gate.open_price_orders['BTCUSDT']))
        self.assertEqual({}, state.trigger_submissions())

    async def test_recovery_discards_unsubmitted_stop_if_position_was_manually_closed(self):
        create = self.gate.create_price_order
        self.gate.create_price_order = AsyncMock(side_effect=GateIOError(400, 'REJECTED', 'retry'))
        with self.assertRaises(GateIOError):
            await self.executor.execute_many((self.revision(),))
        self.gate.create_price_order = create
        self.gate.positions['BTCUSDT']['size'] = '0'
        state = StateStore(self.state.path)
        await ActionExecutor(self.gate, state, self.cfg).resume_entry_protections()
        self.assertEqual([], self.calls('create_price_order'))
        self.assertIsNone(state.get_signal(1566)['stop_loss'])
        self.assertEqual({}, state.trigger_submissions())

    async def test_protection_recovery_failure_does_not_block_queued_full_exit(self):
        self.gate.create_price_order = AsyncMock(side_effect=GateIOError(400, 'REJECTED', 'retry'))
        with self.assertRaises(GateIOError):
            await self.executor.execute_many((self.revision(),))
        restarted = ActionExecutor(self.gate, StateStore(self.state.path), self.cfg)
        with self.assertLogs('live.action_executor', level='ERROR'):
            await restarted.resume_entry_protections()
        await restarted.execute_many(parse_message('비트 시장가 손절 ㄱㄱ', message_id=1570))
        self.assertEqual('0', self.gate.positions['BTCUSDT']['size'])
        self.assertEqual({}, restarted.state.trigger_submissions())

    async def test_stop_change_after_half_does_not_reopen_entry_grid(self):
        await self.executor.execute_many(parse_message('비트 반익반본 ㄱㄱ', message_id=1570))
        self.gate.calls.clear()
        await self.executor.execute_many((self.revision(),))
        self.assertEqual(1, len(self.calls('create_price_order')))
        self.assertEqual([], self.calls('create_futures_order'))
        self.assertTrue(self.state.get_signal(1566)['entry_edit_disabled'])

    async def test_stale_closed_pick_cannot_set_stop_on_newer_position(self):
        await self.executor.execute_many(parse_message('비트 시장가 익절 ㄱㄱ', message_id=1570))
        new = replace(self.entry, signal_id=1571, source_message_id=1571)
        await self.executor.execute_many((new,))
        self.gate.positions['BTCUSDT'].update(size='10', entry_price='80000')
        self.gate.calls.clear()
        with self.assertRaises(ExecutionRejected):
            await self.executor.execute_many((self.revision(),))
        self.assertEqual([], self.calls('create_price_order'))

    async def test_unfilled_plan_retains_attached_stop_on_entry_orders(self):
        self.gate.positions['BTCUSDT']['size'] = '0'
        # Fresh unfilled plan, not an already closed filled position.
        self.state = StateStore(self.root / 'flat.json')
        self.gate = FakeGate()
        self.executor = ActionExecutor(self.gate, self.state, self.cfg)
        await self.executor.execute_many((self.entry,))
        self.gate.calls.clear()
        await self.executor.execute_many((self.revision(),))
        self.assertEqual([], self.calls('create_price_order'))
        self.assertTrue(all(o['stop_loss'] == Decimal('71899') for o in self.calls('create_futures_order')))
        self.assertEqual(20, len(self.calls('create_futures_order')))

    async def test_current_manually_protected_processed_revision_is_not_replayed_on_deploy(self):
        # The already processed live revision includes SL, while old code left
        # stop_loss=None. A deployment must not replay it and duplicate manual SL.
        action = self.revision(change_leg=True)
        from live.action_executor import _execution_entry_plan
        from live.state_store import action_json
        import hashlib
        key = hashlib.sha256((action_json(_execution_entry_plan(replace(action, leverage=11)))
            + '|ENTRY_GRID:4:uniform-v2').encode()).hexdigest()
        self.state.patch_signal(1566, last_entry_revision_hash=key)
        self.gate.open_price_orders['BTCUSDT']['manual'] = {'id': 'manual'}
        restarted = ActionExecutor(self.gate, StateStore(self.state.path), self.cfg)
        await restarted.resume_entry_protections()
        result = await restarted.execute_many((action,))
        self.assertEqual('unchanged', result[0].status)
        self.assertEqual([], self.calls('create_price_order'))
        self.assertEqual([], self.calls('cancel_price_order'))
        self.assertIn('manual', self.gate.open_price_orders['BTCUSDT'])

    async def test_matching_manual_full_stop_is_kept_without_taking_ownership(self):
        self.gate.open_price_orders['BTCUSDT']['manual'] = {
            'id': 'manual', 'trigger_kind': 'STOP', 'close_position': True,
            'trigger_price': '71899', 'position_direction': 1}
        await self.executor.execute_many((self.revision(),))
        self.assertEqual([], self.calls('create_price_order'))
        self.assertEqual([], self.calls('cancel_price_order'))
        self.assertEqual([], self.state.open_orders(kinds=('STOP',)))
        self.assertEqual('71899', self.state.get_signal(1566)['stop_loss'])

    async def test_conflicting_manual_full_stop_is_not_cancelled_or_marked_applied(self):
        self.gate.open_price_orders['BTCUSDT']['manual'] = {
            'id': 'manual', 'trigger_kind': 'STOP', 'close_position': True,
            'trigger_price': '71000', 'position_direction': 1}
        with self.assertRaisesRegex(ExecutionRejected, 'manual position stop conflicts'):
            await self.executor.execute_many((self.revision(),))
        self.assertEqual([], self.calls('create_price_order'))
        self.assertEqual([], self.calls('cancel_price_order'))
        self.assertIsNone(self.state.get_signal(1566)['stop_loss'])

    async def test_crossed_stop_keeps_existing_protection_and_reports_failure(self):
        await self.executor.execute_many((self.revision(),))
        self.gate.calls.clear()
        with self.assertRaisesRegex(ExecutionRejected, 'already crossed'):
            await self.executor.execute_many((self.revision('90000'),))
        self.assertEqual([], self.calls('cancel_price_order'))
        self.assertEqual('71899', self.state.get_signal(1566)['stop_loss'])

    async def test_short_stop_uses_buy_close_and_correct_trigger_direction(self):
        self.state.patch_signal(1566, side='SHORT')
        self.gate.positions['BTCUSDT'].update(size='-10', entry_price='80000', mark_price='79000')
        action = replace(self.revision('82000'), side=Side.SHORT)
        # Audit attribution uses original long fills, so isolate the protection
        # check by freezing entry updates as in a prior partial exit.
        self.state.patch_signal(1566, entry_edit_disabled=True, status='PARTIAL')
        await self.executor.execute_many((action,))
        self.assertEqual(Decimal('-10'), self.calls('create_price_order')[0]['position_size'])
        self.assertEqual(1, self.calls('create_price_order')[0]['rule'])

    async def test_take_profit_revision_uses_separate_trigger_path(self):
        action = replace(self.entry, take_profit=Decimal('85000'))
        await self.executor.execute_many((action,))
        self.assertEqual('TP', self.calls('create_price_order')[0]['trigger_kind'])
        self.assertEqual('85000', self.state.get_signal(1566)['take_profit'])

    async def test_both_exchange_payloads_close_full_position_after_additional_fill(self):
        for name in ('GATE', 'OKX'):
            with self.subTest(exchange=name):
                g = ProtectionGateway(name)
                s = StateStore(self.root / (name + '.json'))
                e = ActionExecutor(g, s, self.cfg)
                await e.execute_many((self.entry,))
                first = next(o for o in s.entry_orders(1566) if o['step'] == 1)
                g.fill_order(first['gate_order_id'], 1)
                await e.execute_many((self.revision(),))
                self.assertEqual('1', g.positions['BTCUSDT']['size'])
                second = next(o for o in s.entry_orders(1566) if o['step'] == 2)
                g.fill_order(second['gate_order_id'], 2)
                self.assertEqual('3', g.positions['BTCUSDT']['size'])
                g.fire_stop()
                self.assertEqual('0', g.positions['BTCUSDT']['size'])

    async def test_new_revision_supersedes_failed_old_stop_and_restart_does_not_restore_old_price(self):
        d = ActionDispatcher(self.root / 'q.sqlite3', {'GATE': self.executor})
        create = self.gate.create_price_order
        self.gate.create_price_order = AsyncMock(side_effect=GateIOError(400, 'REJECTED', 'retry'))
        try:
            d.start()
            with self.assertLogs('live.dispatcher', level='ERROR'):
                await d.dispatch((self.revision(),), 'old-stop')
                await asyncio.wait_for(d.drain(), 5)
            self.gate.create_price_order = create
            await d.dispatch((self.revision('72000'),), 'new-stop')
            await asyncio.wait_for(d.drain(), 5)
            self.assertEqual(['superseded', 'done'], [r[0] for r in d.db.execute('SELECT status FROM jobs ORDER BY seq')])
        finally:
            await d.close()
        count = len(self.calls('create_price_order'))
        d = ActionDispatcher(self.root / 'q.sqlite3', {'GATE': ActionExecutor(self.gate, StateStore(self.state.path), self.cfg)})
        try:
            d.start()
            await asyncio.wait_for(d.drain(), 5)
            self.assertEqual(count, len(self.calls('create_price_order')))
            self.assertEqual('72000', StateStore(self.state.path).get_signal(1566)['stop_loss'])
        finally:
            await d.close()


class AdapterProtectionTests(unittest.IsolatedAsyncioTestCase):
    async def test_okx_partial_stop_keeps_explicit_size(self):
        c = OKXClient(live_trading=True)
        c._request = AsyncMock(return_value=[INSTRUMENT])
        await c.get_contract('BTCUSDT')
        c._request = AsyncMock(return_value=[{'algoId': '1'}])
        await c.create_price_order(symbol='BTCUSDT', position_size=Decimal('100'),
            trigger_price=Decimal('71000'), fraction=Decimal('.5'), text='t-stop',
            margin_mode='cross', expiration=600, rule=2, trigger_kind='STOP')
        body = c._request.call_args.kwargs['body']
        self.assertEqual('0.50', body['sz'])
        self.assertNotIn('closeFraction', body)

    async def test_manual_stop_metadata_is_normalized_in_both_adapters(self):
        gate = GateIOClient(api_key='test', api_secret='test', host='https://api.gateio.ws', live_trading=False)
        gate._request = AsyncMock(return_value=[{'id': '10', 'order_type': 'plan-close-long-position',
            'initial': {'size': 0, 'price': '0', 'is_close': True},
            'trigger': {'price': '71899', 'rule': 2}}])
        okx = OKXClient(live_trading=False)
        okx._request = AsyncMock(side_effect=[[{'algoId': '10', 'instId': 'BTC-USDT-SWAP',
            'side': 'sell', 'closeFraction': '1', 'slTriggerPx': '71899'}], []])
        for c in (gate, okx):
            rows = await c.get_open_price_orders('BTCUSDT')
            self.assertEqual('71899', rows[0]['trigger_price'])
            self.assertEqual(1, rows[0]['position_direction'])
            self.assertTrue(rows[0]['close_position'])
            self.assertEqual('STOP', rows[0]['trigger_kind'])
