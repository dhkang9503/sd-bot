from __future__ import annotations

import tempfile
import unittest
from dataclasses import replace
from decimal import Decimal
from pathlib import Path

from live.action_executor import ActionExecutor, ExecutionConfig, ExecutionRejected, _execution_entry_plan
from live.gateio_client import ContractSpec
from live.recovery import recover_startup_message
from live.state_store import StateStore
from live.trading_message_parser import Side, parse_message
from tests.test_live_action_executor import FakeGate


class ExecutionLeverageTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name)
        self.gate = FakeGate()
        self.state = StateStore(self.path / 'state.json')
        self.config = ExecutionConfig(True, Decimal('3'), 20, 20, 'cross', 30, 604800, Decimal('5'))
        self.executor = ActionExecutor(self.gate, self.state, self.config)
        self.text = '비트코인 롱 10배\n1차매수 80000~81000 비중20%\n2차매수 78000~79000 비중20%'
        self.entry = parse_message(self.text, message_id=1000)[0]

    async def asyncTearDown(self):
        self.temp.cleanup()

    def calls(self, name):
        return [kwargs for operation, kwargs in self.gate.calls if operation == name]

    async def test_ten_uses_eleven_for_both_symbols_and_sides_and_order_sizes(self):
        for symbol in ('BTCUSDT', 'ETHUSDT'):
            for side in (Side.LONG, Side.SHORT):
                with self.subTest(symbol=symbol, side=side):
                    gate = FakeGate()
                    state = StateStore(self.path / f'{symbol}-{side.value}.json')
                    executor = ActionExecutor(gate, state, self.config)
                    entries = self.entry.entries if symbol == 'BTCUSDT' else tuple(
                        replace(leg, low=Decimal('1900'), high=Decimal('2000')) for leg in self.entry.entries
                    )
                    action = replace(self.entry, symbols=(symbol,), side=side, entries=entries)
                    await executor.execute_many((action,))
                    self.assertEqual(10, action.leverage)
                    self.assertEqual([11], [x['leverage'] for n, x in gate.calls if n == 'set_leverage'])
                    saved = state.get_signal(1000)
                    self.assertEqual(11, saved['leverage'])
                    self.assertEqual(10, saved['source_leverage'])
                    self.assertEqual(Decimal('388'), Decimal(saved['planned_margin']))
                    orders = [x for n, x in gate.calls if n == 'create_futures_order']
                    multiplier = Decimal('.0001') if symbol == 'BTCUSDT' else Decimal('.01')
                    for order in orders:
                        expected = int(Decimal('970')*Decimal('.2')*11/20/(order['price']*multiplier))
                        self.assertEqual(expected if side is Side.LONG else -expected, order['size'])

    async def test_other_message_leverages_are_unchanged(self):
        for leverage in (5, 8, 11, 12, 15, 20):
            gate = FakeGate()
            state = StateStore(self.path / f'leverage-{leverage}.json')
            executor = ActionExecutor(gate, state, self.config)
            await executor.execute_many((replace(self.entry, leverage=leverage),))
            self.assertEqual([leverage], [x['leverage'] for n, x in gate.calls if n == 'set_leverage'])

    async def test_effective_leverage_must_pass_config_and_contract_limits(self):
        capped = ActionExecutor(self.gate, self.state, replace(self.config, max_leverage=10))
        with self.assertRaisesRegex(ExecutionRejected, 'leverage 11'):
            await capped.execute_many((self.entry,))
        self.assertEqual([], self.calls('create_futures_order'))

        async def limited_contract(symbol):
            return ContractSpec('BTC_USDT', Decimal('.0001'), Decimal('.1'), Decimal('1'), Decimal('10'))
        self.gate.get_contract = limited_contract
        with self.assertRaisesRegex(ExecutionRejected, 'exchange contract limit'):
            await self.executor.execute_many((self.entry,))
        self.assertEqual([], self.calls('set_leverage'))
        self.assertEqual([], self.calls('create_futures_order'))

    async def test_unfilled_edit_and_restart_keep_execution_leverage(self):
        await self.executor.execute_many((self.entry,))
        self.gate.calls.clear()
        changed = replace(self.entry, entries=(self.entry.entries[0], replace(
            self.entry.entries[1], low=Decimal('77000'), high=Decimal('78000'))))
        restarted = ActionExecutor(self.gate, StateStore(self.path/'state.json'), self.config)
        await restarted.execute_many((changed,))
        saved = restarted.state.get_signal(1000)
        self.assertEqual(11, saved['leverage'])
        self.assertEqual(10, saved['source_leverage'])
        self.assertEqual([], self.calls('set_leverage'))
        for order in self.calls('create_futures_order'):
            expected = int(Decimal('970')*Decimal('.2')*11/20/(order['price']*Decimal('.0001')))
            self.assertEqual(expected, order['size'])

    async def test_old_active_ten_plan_keeps_ten_on_price_edit(self):
        self.state.upsert_signal(_execution_entry_plan(self.entry), 'legacy', account_total='1000',
                                 sizing_capital='970', planned_margin='388',
                                 entry_policy={'grid_points':20,'first_order_weight_pct':'5'})
        for step,price,size in [(1,81000,10),(2,79000,20)]:
            response=await self.gate.create_futures_order(symbol='BTCUSDT',size=size,
                price=Decimal(price),tif='gtc',text=f't-legacy{step}',reduce_only=False,close=False)
            self.state.add_order(f'legacy{step}',1000,'BTCUSDT','ENTRY',response['id'],
                                 step=step,grid_index=0,size=size,price=str(price))
            if step==1:
                self.gate.fill_order(response['id'])
        self.gate.calls.clear()
        await self.executor.execute_many((replace(self.entry, entries=(
            self.entry.entries[0], replace(self.entry.entries[1], low=Decimal('77000')))),))
        self.assertEqual(10,self.state.get_signal(1000)['leverage'])
        self.assertEqual([], self.calls('set_leverage'))
        self.assertEqual(20,len(self.calls('create_futures_order')))
        for order in self.calls('create_futures_order'):
            expected=int(Decimal('970')*Decimal('.2')*10/20/(order['price']*Decimal('.0001')))
            self.assertEqual(expected,order['size'])

    async def test_recovery_of_active_eleven_grid_reuses_original_ten_signal_without_replacing_orders(self):
        await self.executor.execute_many((self.entry,))
        file = self.path / 'recover_msg.txt'
        file.write_text(self.text)
        self.gate.calls.clear()
        restarted = ActionExecutor(self.gate, StateStore(self.path / 'state.json'), self.config)

        self.assertTrue(await recover_startup_message(file, restarted))
        self.assertFalse(file.exists())
        self.assertEqual(11, restarted.state.get_signal(1000)['leverage'])
        self.assertEqual([], self.calls('set_leverage'))
        self.assertEqual([], self.calls('cancel_futures_order'))
        self.assertEqual([], self.calls('create_futures_order'))

    async def test_recovery_original_ten_reuses_stored_eleven_signal_id(self):
        await self.executor.execute_many((self.entry,))
        await self.executor.execute_many(parse_message('비트 시장가 익절 ㄱㄱ',message_id=2000))
        file=self.path/'recover_msg.txt'
        file.write_text(self.text)
        self.gate.calls.clear()
        await recover_startup_message(file,self.executor)
        self.assertFalse(file.exists())
        self.assertEqual(1000,self.state.active_signals()[0]['signal_id'])
        self.assertEqual(11,self.state.get_signal(1000)['leverage'])
        self.assertEqual([11],[x['leverage'] for x in self.calls('set_leverage')])

    async def test_existing_twelve_plan_is_not_silently_resized_by_ten_message(self):
        await self.executor.execute_many((replace(self.entry, leverage=12),))
        self.gate.calls.clear()
        with self.assertRaisesRegex(ExecutionRejected, 'cannot amend entry symbol, direction or leverage'):
            await self.executor.execute_many((self.entry,))
        self.assertEqual(12, self.state.get_signal(1000)['leverage'])
        self.assertEqual([], self.calls('set_leverage'))
        self.assertEqual([], self.calls('cancel_futures_order'))
        self.assertEqual([], self.calls('create_futures_order'))

    async def test_dry_run_records_both_execution_and_source_leverage(self):
        dry=ActionExecutor(self.gate,self.state,replace(self.config,live_trading=False))
        await dry.execute_many((self.entry,))
        self.assertEqual(11,self.state.get_signal(1000)['leverage'])
        self.assertEqual(10,self.state.get_signal(1000)['source_leverage'])
        self.assertEqual([],self.gate.calls)


if __name__=='__main__':
    unittest.main()

