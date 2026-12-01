from __future__ import annotations

import asyncio
import copy
import os
import tempfile
import unittest
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from live.action_executor import ActionExecutor, ExecutionConfig
from live.dispatcher import ActionDispatcher
from live.exchange import ExchangeError
from live.gateio_client import GateIOClient
from live.runtime import recover_exchanges
from live.state_store import StateStore
from live.trading_message_parser import parse_message
from tests.test_live_action_executor import FakeGate


ENTRY = '비트코인 롱 10배\n1차매수 80000~81000 비중20%'


class ProfitGate(FakeGate):
    def __init__(self):
        super().__init__()
        self.history = []
        self.transfers = []
        self.transfer_state = 'success'

    async def get_closed_positions(self, symbol, since):
        return copy.deepcopy(self.history)

    async def transfer_profit(self, amount, client_id):
        self.transfers.append({'id': str(len(self.transfers) + 1), 'amount': amount, 'client_id': client_id})
        self.account['total'] = str(Decimal(self.account['total']) - Decimal(amount))
        self.account['available'] = self.account['total']
        return self.transfers[-1]['id']

    async def get_profit_transfer(self, transfer_id, client_id):
        row = next((t for t in self.transfers if t['id'] == transfer_id or t['client_id'] == client_id), None)
        if row is None:
            return None
        return {**row, 'currency': 'USDT', 'state': self.transfer_state, 'correct_route': True}


class ProfitTransferTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.path = Path(self.folder.name)
        self.clock = 2_000_000_000.25
        self.patcher = patch('live.profit_transfer.time.time', side_effect=lambda: self.clock)
        self.patcher.start()
        self.gate = ProfitGate()
        self.state = StateStore(self.path / 'state.json')
        self.config = ExecutionConfig(True, Decimal('3'), 20, 2, 'cross', 30, 600,
                                      profit_transfer_enabled=True)
        self.executor = ActionExecutor(self.gate, self.state, self.config)

    async def asyncTearDown(self):
        self.patcher.stop()
        self.folder.cleanup()

    def records(self):
        return list(self.state.profit_transfers().get('records', {}).values())

    async def enter(self, message=1, text=ENTRY):
        self.clock += 100
        action = parse_message(text, message_id=message)
        await self.executor.execute_many(action)
        return self.records()[-1] if self.records() else None

    async def fill(self):
        self.gate.fill_order(next(iter(self.gate.open_futures_orders['BTCUSDT'])))
        await self.executor.maintain_profit_transfers()

    def history_row(self, record, pnl='100', **changes):
        ids = {o['gate_order_id'] for o in self.state.entry_orders(record['signal_id'])}
        filled = sum(abs(int(o['size'])) - abs(int(o['left']))
                     for o in self.gate.futures_order_history.values()
                     if o['id'] in ids)
        return {'key': f"position:{record['started_at']}", 'symbol': record['symbol'],
                'side': record['side'], 'opened_at': str(int(record['started_at'])),
                'closed_at': str(self.clock), 'net_pnl': pnl, 'fully_closed': True,
                'closed_quantity': str(filled), **changes}

    async def close(self, record, pnl='100'):
        self.clock += 10
        await self.executor.execute_many(parse_message('비트 시장가 익절 ㄱㄱ', message_id=record['signal_id'] + 10000))
        self.gate.history.append(self.history_row(record, pnl))

    async def settle(self):
        await self.executor.maintain_profit_transfers()
        self.clock += 3
        await self.executor.maintain_profit_transfers()

    def restart(self, **changes):
        self.state = StateStore(self.path / 'state.json')
        self.executor = ActionExecutor(self.gate, self.state, replace(self.config, **changes))

    async def test_enrolls_durably_before_first_order_post(self):
        create = self.gate.create_futures_order
        async def check(**kwargs):
            persisted = StateStore(self.state.path).profit_transfers()
            self.assertEqual(1, len(persisted['records']))
            self.assertTrue(StateStore(self.state.path).entry_submissions())
            return await create(**kwargs)
        self.gate.create_futures_order = check
        await self.enter()

    async def test_legacy_open_position_and_edits_are_not_enrolled(self):
        self.executor = ActionExecutor(self.gate, self.state, replace(self.config, profit_transfer_enabled=False))
        await self.enter()
        await self.fill()
        self.restart()
        await self.executor.execute_many(parse_message(ENTRY + '\n손절가 70000', message_id=1))
        await self.executor.maintain_profit_transfers()
        self.assertEqual([], self.records())
        self.assertEqual([], self.gate.transfers)

    async def test_legacy_pending_submission_is_not_enrolled_on_resume(self):
        self.executor = ActionExecutor(self.gate, self.state, replace(self.config, profit_transfer_enabled=False))
        self.gate.create_futures_order = AsyncMock(side_effect=ExchangeError(400, 'REJECTED', 'not placed'))
        with self.assertRaises(ExchangeError):
            await self.enter()
        self.restart()
        self.gate.create_futures_order = FakeGate.create_futures_order.__get__(self.gate)
        await self.executor.resume_entry_submissions()
        self.assertEqual([], self.records())

    async def test_restart_keeps_enrolled_open_position_then_transfers_once(self):
        record = await self.enter()
        await self.fill()
        self.restart()
        await self.close(record)
        await self.settle()
        self.restart()
        await self.executor.maintain_profit_transfers()
        self.assertEqual(['50.00000000'], [t['amount'] for t in self.gate.transfers])
        self.assertEqual('confirmed', self.records()[0]['phase'])

    async def test_partial_history_snapshots_not_added_to_final_cumulative_total(self):
        record = await self.enter()
        await self.fill()
        partial = self.history_row(record, '60', fully_closed=False)
        self.gate.history = [partial]
        await self.executor.maintain_profit_transfers()
        self.assertFalse(self.gate.transfers)
        await self.close(record, '100')
        self.gate.history[0]['closed_at'] = str(self.clock - 1)
        await self.settle()
        self.assertEqual('100', self.records()[0]['net_pnl'])
        self.assertEqual('50.00000000', self.gate.transfers[0]['amount'])

    async def test_loss_recovery_uses_per_exchange_cumulative_high_water(self):
        for message, pnl in enumerate(('100', '-80', '100'), start=1):
            record = await self.enter(message)
            await self.fill()
            await self.close(record, pnl)
            await self.settle()
        self.assertEqual(['50.00000000', '10.00000000'], [t['amount'] for t in self.gate.transfers])
        ledger = self.state.profit_transfers()
        self.assertEqual('120', ledger['cumulative_pnl'])
        self.assertEqual('120', ledger['high_water'])

    async def test_gate_position_basis_after_upgrade_ignores_old_loss_without_replaying_settlements(self):
        for message, pnl in enumerate(('100', '-317', '25'), start=1):
            record = await self.enter(message)
            await self.fill()
            await self.close(record, pnl)
            await self.settle()
        existing_records = self.records()
        self.assertEqual(['confirmed', 'no_transfer', 'no_transfer'], [r['phase'] for r in existing_records])

        record = await self.enter(4)
        await self.fill()
        # A lifecycle already tracking before rollout uses the new basis when
        # it settles. Old confirmed and zero-transfer records stay untouched.
        self.restart(profit_transfer_basis='position')
        await self.close(record, '1.32513475')
        await self.settle()
        await self.executor.maintain_profit_transfers()
        self.assertEqual(['50.00000000', '0.66256737'], [t['amount'] for t in self.gate.transfers])
        by_signal = {r['signal_id']: r for r in self.records()}
        self.assertEqual(existing_records, [by_signal[i] for i in (1, 2, 3)])
        self.assertEqual('position', by_signal[4]['profit_basis'])

    async def test_gate_position_basis_does_not_offset_separately_closed_cleanup_lifecycles(self):
        self.restart(profit_transfer_basis='position')
        record = await self.enter()
        await self.fill()
        await self.close(record, '100')
        self.gate.history[-1]['closed_quantity'] = str(int(self.gate.history[-1]['closed_quantity']) - 1)
        self.gate.history.append(self.history_row(record, '-120', key='cleanup-cycle',
                                                 opened_at=str(self.clock - 1), closed_quantity='1'))
        await self.settle()
        self.assertEqual('50.00000000', self.gate.transfers[0]['amount'])
        self.assertEqual('-20', self.records()[0]['net_pnl'])
        self.assertEqual('100', self.records()[0]['new_profit'])

    async def test_net_pnl_is_not_charged_fees_a_second_time(self):
        record = await self.enter()
        await self.fill()
        await self.close(record, '97.50')
        await self.settle()
        self.assertEqual('48.75000000', self.gate.transfers[0]['amount'])

    async def test_history_delay_does_not_block_orders_or_guess_profit(self):
        record = await self.enter()
        await self.fill()
        await self.close(record)
        self.gate.history = []
        await self.executor.maintain_profit_transfers()
        self.assertEqual('settling', self.records()[0]['phase'])
        await self.enter(2)
        self.assertEqual(2, len(self.records()))
        self.assertEqual(2, len(self.gate.open_futures_orders['BTCUSDT']))
        self.assertFalse(self.gate.transfers)
        self.gate.history = [self.history_row(record)]
        await self.settle()
        self.assertEqual('settling', self.records()[0]['phase'])
        self.assertEqual(2, len(self.gate.open_futures_orders['BTCUSDT']))
        self.assertFalse(self.gate.transfers)

    async def test_unfilled_grid_stays_open_and_cancelled_unfilled_plan_has_no_payout(self):
        record = await self.enter()
        await self.executor.maintain_profit_transfers()
        self.assertEqual('tracking', self.records()[0]['phase'])
        self.assertEqual(2, len(self.gate.open_futures_orders['BTCUSDT']))
        await self.close(record)
        self.gate.history = []
        await self.settle()
        self.assertEqual('unfilled', self.records()[0]['phase'])
        self.assertEqual('0', self.state.profit_transfers()['cumulative_pnl'])

    async def test_native_or_manual_full_close_cancels_owned_grid_then_settles(self):
        record = await self.enter()
        await self.fill()
        self.gate.positions['BTCUSDT']['size'] = '0'
        self.clock += 10
        self.gate.history = [self.history_row(record)]
        await self.settle()
        self.assertFalse(self.gate.open_futures_orders['BTCUSDT'])
        self.assertEqual('CLOSED', self.state.get_signal(1)['status'])
        self.assertEqual('confirmed', self.records()[0]['phase'])

    async def test_gate_missing_cancelled_grid_requires_zero_fills_before_accounting(self):
        record = await self.enter()
        await self.fill()
        order_id = next(iter(self.gate.open_futures_orders['BTCUSDT']))
        cancel = self.gate.cancel_futures_order

        async def cancel_with_stale_snapshot(key):
            snapshot = await cancel(key)
            if key == order_id:
                self.gate.futures_order_history.pop(key)
                return {**snapshot, 'status': 'open', 'finish_as': None}
            return snapshot

        self.gate.cancel_futures_order = cancel_with_stale_snapshot
        self.gate.has_entry_order_fills = AsyncMock(return_value=True)
        await self.close(record, pnl='-7.21')
        with self.assertLogs(level='ERROR'), self.assertRaises(ExchangeError):
            await self.executor.maintain_profit_transfers()
        self.assertEqual('settling', self.records()[0]['phase'])
        self.assertEqual('0', self.state.profit_transfers()['cumulative_pnl'])
        self.gate.has_entry_order_fills.return_value = False
        await self.settle()
        self.gate.has_entry_order_fills.assert_awaited_with('BTCUSDT', order_id)
        self.assertEqual(2, self.gate.has_entry_order_fills.await_count)
        self.assertEqual('no_transfer', self.records()[0]['phase'])
        self.assertEqual('-7.21', self.state.profit_transfers()['cumulative_pnl'])
        self.assertEqual([], self.gate.transfers)

    async def test_old_opposite_and_baseline_history_cannot_be_paid(self):
        baseline = {'key': 'old', 'symbol': 'BTCUSDT', 'side': 'LONG',
                    'opened_at': str(int(self.clock + 100)), 'closed_at': str(self.clock + 100),
                    'net_pnl': '100000', 'fully_closed': True}
        self.gate.history = [baseline]
        record = await self.enter()
        await self.fill()
        await self.close(record, '100')
        self.gate.history += [self.history_row(record, '9999', key='old-opening', opened_at='1'),
                              self.history_row(record, '9999', key='short', side='SHORT')]
        await self.settle()
        self.assertEqual('100', self.records()[0]['net_pnl'])

    async def test_reused_position_id_with_different_opening_is_a_new_lifecycle(self):
        first = await self.enter()
        await self.fill()
        await self.close(first)
        self.gate.history[-1]['key'] = f"same-id:{first['started_at']}"
        await self.settle()
        second = await self.enter(2)
        await self.fill()
        await self.close(second)
        self.gate.history[-1]['key'] = f"same-id:{second['started_at']}"
        await self.settle()
        self.assertEqual(2, len(self.gate.transfers))

    async def test_multiple_fully_closed_cycles_from_cleanup_are_summed_once(self):
        record = await self.enter()
        await self.fill()
        await self.close(record, '100')
        self.gate.history[-1]['closed_quantity'] = str(int(self.gate.history[-1]['closed_quantity']) - 1)
        self.gate.history.append(self.history_row(record, '-2', key='cleanup-cycle',
                                                 opened_at=str(self.clock - 1), closed_quantity='1'))
        await self.settle()
        self.assertEqual('49.00000000', self.gate.transfers[0]['amount'])

    async def test_history_must_stabilize_before_funds_move(self):
        record = await self.enter()
        await self.fill()
        await self.close(record)
        await self.executor.maintain_profit_transfers()
        self.assertFalse(self.gate.transfers)
        self.clock += 3
        self.gate.history[-1]['net_pnl'] = '99'
        await self.executor.maintain_profit_transfers()
        self.assertFalse(self.gate.transfers)
        self.clock += 3
        await self.executor.maintain_profit_transfers()
        self.assertEqual('49.50000000', self.gate.transfers[0]['amount'])

    async def test_accepted_transfer_response_loss_is_discovered_never_reposted(self):
        record = await self.enter()
        await self.fill()
        await self.close(record)
        send = self.gate.transfer_profit
        async def lose(amount, client_id):
            await send(amount, client_id)
            raise TimeoutError('response lost')
        self.gate.transfer_profit = lose
        with self.assertRaises(TimeoutError):
            await self.settle()
        self.assertEqual('submitting', self.records()[0]['phase'])
        self.restart()
        await self.executor.maintain_profit_transfers()
        self.assertEqual(1, len(self.gate.transfers))
        self.assertEqual('confirmed', self.records()[0]['phase'])
        self.assertEqual('100', self.state.profit_transfers()['cumulative_pnl'])

    async def test_uncertain_transfer_does_not_block_orders_or_post_again(self):
        record = await self.enter()
        await self.fill()
        await self.close(record)
        self.gate.transfer_profit = AsyncMock(side_effect=TimeoutError('unknown'))
        with self.assertRaises(TimeoutError):
            await self.settle()
        self.restart()
        await self.executor.maintain_profit_transfers()
        await self.enter(2)
        self.assertEqual(2, len(self.gate.open_futures_orders['BTCUSDT']))
        self.assertEqual('submitting', self.records()[0]['phase'])
        self.gate.transfer_profit.assert_awaited_once()

    async def test_known_rejection_can_retry_after_balance_or_permission_fix(self):
        record = await self.enter()
        await self.fill()
        await self.close(record)
        send = self.gate.transfer_profit
        self.gate.transfer_profit = AsyncMock(side_effect=ExchangeError(403, 'FORBIDDEN', 'permission'))
        with self.assertRaises(ExchangeError):
            await self.settle()
        self.assertEqual('planned', self.records()[0]['phase'])
        self.gate.transfer_profit = send
        self.clock += 31
        self.restart()
        await self.executor.maintain_profit_transfers()
        self.assertEqual(1, len(self.gate.transfers))
        self.assertEqual('100', self.state.profit_transfers()['cumulative_pnl'])

    async def test_inflight_transfer_waits_for_success(self):
        record = await self.enter()
        await self.fill()
        await self.close(record)
        self.gate.transfer_state = 'pending'
        await self.settle()
        self.assertEqual('submitting', self.records()[0]['phase'])
        self.restart()
        self.gate.transfer_state = 'success'
        await self.executor.maintain_profit_transfers()
        self.assertEqual('confirmed', self.records()[0]['phase'])
        self.assertEqual(1, len(self.gate.transfers))

    async def test_manual_orders_or_other_position_block_transfer_without_cancelling_them(self):
        record = await self.enter()
        await self.fill()
        await self.close(record)
        self.gate.open_futures_orders['ETHUSDT']['manual'] = {'id': 'manual'}
        await self.settle()
        self.assertFalse(self.gate.transfers)
        self.assertIn('manual', self.gate.open_futures_orders['ETHUSDT'])
        self.gate.open_futures_orders['ETHUSDT'].clear()
        self.gate.positions['ETHUSDT']['size'] = '1'
        await self.settle()
        self.assertFalse(self.gate.transfers)
        self.gate.positions['ETHUSDT']['size'] = '0'
        await self.settle()
        self.assertEqual(1, len(self.gate.transfers))

    async def test_disabled_and_dry_run_never_enroll_or_transfer(self):
        for changes in ({'profit_transfer_enabled': False}, {'live_trading': False}):
            with self.subTest(changes=changes):
                state = StateStore(self.path / ('state-' + next(iter(changes)) + '.json'))
                executor = ActionExecutor(ProfitGate(), state, replace(self.config, **changes))
                await executor.execute_many(parse_message(ENTRY, message_id=1))
                await executor.maintain_profit_transfers()
                self.assertEqual({}, state.profit_transfers())

    async def test_nonfinite_pnl_and_transfer_identity_conflicts_never_complete(self):
        record = await self.enter()
        await self.fill()
        await self.close(record, 'NaN')
        await self.executor.maintain_profit_transfers()
        self.clock += 3
        with self.assertRaisesRegex(RuntimeError, 'non-finite'):
            await self.executor.maintain_profit_transfers()
        self.assertFalse(self.gate.transfers)

    async def test_recovery_rebinding_updates_tracking_without_reenrolling(self):
        # A recovered negative ID is promoted after the real Telegram ID is found.
        record = await self.enter(-1)
        self.state.rebind_recovered_signal(-1, 42)
        self.restart()
        self.assertEqual(42, self.records()[0]['signal_id'])
        self.assertEqual(record['id'], self.records()[0]['id'])

    async def test_next_entry_sizes_from_post_transfer_balance(self):
        record = await self.enter()
        await self.fill()
        await self.close(record)
        await self.settle()
        await self.enter(2)
        self.assertEqual('950.00000000', self.state.get_signal(2)['account_total_at_entry'])

    async def test_history_quantity_lag_blocks_payment_even_when_pnl_looks_stable(self):
        record = await self.enter()
        await self.fill()
        await self.close(record)
        total = self.gate.history[-1]['closed_quantity']
        self.gate.history[-1]['closed_quantity'] = str(int(total) - 1)
        await self.settle()
        self.assertFalse(self.gate.transfers)
        self.gate.history[-1]['closed_quantity'] = total
        await self.settle()
        self.assertEqual(1, len(self.gate.transfers))

    async def test_percentage_is_frozen_at_enrollment_and_small_amounts_carry_forward(self):
        record = await self.enter()
        await self.fill()
        self.restart(profit_transfer_pct=Decimal('75'))
        await self.close(record, '.000000011')
        await self.settle()
        self.assertEqual('no_transfer', self.records()[0]['phase'])
        self.assertEqual('5.5E-9', self.state.profit_transfers()['carry'])
        self.restart()  # 50%, independent of the previous restart configuration
        record = await self.enter(2)
        await self.fill()
        await self.close(record, '.000000011')
        await self.settle()
        self.assertEqual('0.00000001', self.gate.transfers[0]['amount'])

    async def test_failed_write_ahead_prevents_post_and_does_not_double_book_profit(self):
        record = await self.enter()
        await self.fill()
        await self.close(record)
        save = self.state._save
        failed = False
        def fail_before_post():
            nonlocal failed
            phases = [r['phase'] for r in self.state._data['profit_transfers']['records'].values()]
            if 'submitting' in phases and not failed:
                failed = True
                raise OSError('fsync failed')
            return save()
        with patch.object(self.state, '_save', side_effect=fail_before_post):
            with self.assertRaises(OSError):
                await self.settle()
        self.assertFalse(self.gate.transfers)
        self.assertEqual('planned', self.records()[0]['phase'])
        await self.executor.maintain_profit_transfers()
        self.assertEqual('100', self.state.profit_transfers()['cumulative_pnl'])
        self.assertEqual(1, len(self.gate.transfers))

    async def test_accounting_write_failure_does_not_persist_half_an_accounting_update(self):
        record = await self.enter()
        await self.fill()
        await self.close(record)
        await self.executor.maintain_profit_transfers()
        self.clock += 3
        save = self.state._save
        failed = False
        def fail_accounting():
            nonlocal failed
            phases = [r['phase'] for r in self.state._data['profit_transfers']['records'].values()]
            if 'planned' in phases and not failed:
                failed = True
                raise OSError('accounting fsync failed')
            return save()
        with patch.object(self.state, '_save', side_effect=fail_accounting):
            with self.assertRaises(OSError):
                await self.executor.maintain_profit_transfers()
        self.assertEqual('0', self.state.profit_transfers()['cumulative_pnl'])
        self.assertEqual('settling', self.records()[0]['phase'])
        await self.executor.maintain_profit_transfers()
        self.assertEqual('100', self.state.profit_transfers()['cumulative_pnl'])
        self.assertEqual('50.00000000', self.gate.transfers[0]['amount'])

    async def test_new_entry_enrolls_locally_without_querying_history(self):
        self.gate.get_closed_positions = AsyncMock(side_effect=TimeoutError('history offline'))
        await self.enter()
        self.gate.get_closed_positions.assert_not_awaited()
        self.assertEqual('tracking', self.records()[0]['phase'])
        self.assertEqual(2, len(self.gate.open_futures_orders['BTCUSDT']))

    async def test_wrong_transfer_amount_is_never_confirmed_or_reposted(self):
        record = await self.enter()
        await self.fill()
        await self.close(record)
        query = self.gate.get_profit_transfer
        async def wrong(*args):
            row = await query(*args)
            return {**row, 'amount': '999'}
        self.gate.get_profit_transfer = wrong
        with self.assertRaisesRegex(RuntimeError, 'does not match'):
            await self.settle()
        self.restart()
        self.gate.get_profit_transfer = query
        await self.executor.maintain_profit_transfers()
        self.assertEqual(1, len(self.gate.transfers))
        self.assertEqual('confirmed', self.records()[0]['phase'])

    async def test_transfer_mismatch_logs_expected_and_actual_without_blocking_entry(self):
        record = await self.enter()
        await self.fill()
        await self.close(record)
        query = self.gate.get_profit_transfer
        for changes in ({'amount': '999'}, {'currency': 'BTC'}, {'correct_route': False}):
            with self.subTest(changes=changes):
                async def wrong(*args):
                    return {**await query(*args), **changes}
                self.gate.get_profit_transfer = wrong
                with self.assertLogs('live.events', level='INFO') as logs:
                    with self.assertRaisesRegex(RuntimeError, 'does not match'):
                        await self.settle()
                mismatch = next(r for r in logs.records if r.event == 'PROFIT_TRANSFER_MISMATCH')
                self.assertEqual({'currency': 'USDT', 'amount': '50.00000000', 'correct_route': True},
                                 mismatch.fields['expected'])
                for key, value in changes.items():
                    self.assertEqual(value, mismatch.fields['actual'][key])
                self.assertEqual('submitting', self.records()[0]['phase'])
                self.assertEqual(1, len(self.gate.transfers))
        self.restart()
        await self.enter(message=2)
        self.assertEqual(2, len(self.gate.open_futures_orders['BTCUSDT']))

    async def test_restart_confirms_uppercase_gate_transfer_then_recovers_with_new_balance(self):
        import live.runtime as runtime
        self.config = replace(self.config, profit_transfer_pct=Decimal('30'))
        self.restart()
        record = await self.enter(message=1589)
        await self.fill()
        await self.close(record, pnl='0.984293302')
        query = self.gate.get_profit_transfer
        async def old_validation(*args):
            return {**await query(*args), 'correct_route': False}
        self.gate.get_profit_transfer = old_validation
        with self.assertRaisesRegex(RuntimeError, 'does not match'):
            await self.settle()
        self.assertEqual('0.29528799', self.records()[0]['amount'])
        self.assertEqual('submitting', self.records()[0]['phase'])
        # Simulate the deployed fix reading the already accepted transfer after
        # restart. The production adapter is used; its only request must be GET.
        adapter = GateIOClient(api_key='test', api_secret='test', host='https://example.invalid')
        adapter._request = AsyncMock(return_value={
            'tx_id': self.records()[0]['transfer_id'], 'status': 'success', 'currency': 'USDT',
            'amount': '0.29528799', 'from_account': 'futures', 'to_account': 'spot', 'settle': 'USDT'})
        self.gate.get_profit_transfer = adapter.get_profit_transfer
        self.gate.account.update(total='1005.914589769367', available='1005.914589769367')
        self.restart()
        okx = FakeGate()
        okx.validate_account = AsyncMock()
        okx_state = StateStore(self.path / 'okx.json')
        okx_executor = ActionExecutor(okx, okx_state, replace(self.config, profit_transfer_enabled=False))
        await okx_executor.execute_many(parse_message(ENTRY, message_id=1589))
        okx_posts = len([v for name, v in okx.calls if name == 'create_futures_order'])
        path = self.path / 'recover_msg.txt'
        path.write_text(ENTRY)
        os.utime(path, (self.clock + 1, self.clock + 1))
        runner = SimpleNamespace(recent_messages=AsyncMock(return_value=[]))
        dispatcher = ActionDispatcher(self.path / 'recover.sqlite3',
                                      {'GATE': self.executor, 'OKX': okx_executor})
        try:
            with patch.object(runtime, 'PROJECT_ROOT', self.path):
                await recover_exchanges(None, dispatcher, runner)
                await dispatcher.startup['GATE']()
                await dispatcher.startup['OKX']()
                # Completed venue receipts make repeating startup idempotent.
                await dispatcher.startup['GATE']()
                await dispatcher.startup['OKX']()
            self.assertEqual('submitting', self.records()[0]['phase'])
            adapter._request.assert_not_awaited()
            await self.executor.maintain_profit_transfers()
            self.assertEqual('confirmed', self.records()[0]['phase'])
            self.assertIsNone(self.records()[0]['error'])
            self.assertEqual(1, len(self.gate.transfers))
            self.assertTrue(adapter._request.await_count)
            self.assertTrue(all(call.args[0] == 'GET' for call in adapter._request.await_args_list))
            self.assertEqual(Decimal('1005.914589769367') * Decimal('.97'),
                             Decimal(self.state.get_signal(1589)['sizing_capital']))
            self.assertEqual(2, len(self.gate.open_futures_orders['BTCUSDT']))
            self.assertEqual(okx_posts, len([v for name, v in okx.calls if name == 'create_futures_order']))
            self.assertFalse(path.exists())
        finally:
            await dispatcher.close()

    async def test_confirmed_failed_transfer_gets_a_new_attempt_identity(self):
        record = await self.enter()
        await self.fill()
        await self.close(record)
        self.gate.transfer_state = 'failed'
        await self.settle()
        self.assertEqual('planned', self.records()[0]['phase'])
        self.assertNotEqual(record['client_id'], self.records()[0]['client_id'])
        self.clock += 31
        self.gate.transfer_state = 'success'
        await self.executor.maintain_profit_transfers()
        self.assertEqual('confirmed', self.records()[0]['phase'])
        self.assertEqual(2, len(self.gate.transfers))
        self.assertEqual('100', self.state.profit_transfers()['cumulative_pnl'])

    async def test_queue_places_entry_while_previous_position_volume_mismatches(self):
        self.restart(profit_transfer_basis='position')
        record = await self.enter()
        await self.fill()
        await self.close(record)
        self.gate.history[-1]['closed_quantity'] = '396'
        await self.executor.maintain_profit_transfers()
        self.assertEqual('settling', self.records()[0]['phase'])
        self.clock += 100
        d = ActionDispatcher(self.path / 'queue.sqlite3', {'GATE': self.executor})
        try:
            await d.dispatch(parse_message(ENTRY, message_id=2), 'entry-2')
            d.start()
            await asyncio.wait_for(d.drain(), timeout=3)
            self.assertEqual('done', d.db.execute('SELECT status FROM jobs').fetchone()[0])
            self.assertEqual('ACTIVE', self.state.get_signal(2)['status'])
            self.assertEqual(2, len(self.gate.open_futures_orders['BTCUSDT']))
            self.assertEqual('settling', self.records()[0]['phase'])
            self.assertFalse(self.gate.transfers)
        finally:
            await d.close()
        second = self.records()[1]
        await self.fill()
        await self.close(second, '20')
        await self.settle()
        self.assertEqual(['settling', 'confirmed'], [r['phase'] for r in self.records()])
        self.assertEqual(['10.00000000'], [t['amount'] for t in self.gate.transfers])

    async def test_recovered_same_signal_does_not_feed_new_fills_into_old_settlement(self):
        self.restart(profit_transfer_basis='position')
        first = await self.enter()
        await self.fill()
        await self.close(first)
        original = self.gate.history[-1]
        # The old unmatched close equals both cycles' combined entry volume.
        # Auditing by signal ID alone would accept it after the second closes.
        original['closed_quantity'] = str(2 * int(original['closed_quantity']))
        await self.executor.maintain_profit_transfers()
        self.clock += 100
        revision = parse_message(ENTRY + '\n손절가 70000', message_id=first['signal_id'])
        await self.executor.execute_many(revision, restore_entry=True)
        second = self.records()[1]
        await self.fill()
        self.clock += 10
        await self.executor.execute_many(parse_message('비트 시장가 익절 ㄱㄱ', message_id=10002))
        self.gate.history.append(self.history_row(
            second, '20', closed_quantity=str(int(original['closed_quantity']) // 2)))
        await self.settle()
        self.assertEqual(['settling', 'confirmed'], [r['phase'] for r in self.records()])
        self.assertEqual(['10.00000000'], [t['amount'] for t in self.gate.transfers])


if __name__ == '__main__':
    unittest.main()
