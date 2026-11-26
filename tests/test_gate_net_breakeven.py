import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock

from live.action_executor import ActionExecutor, ExecutionConfig
from live.gateio_client import GateIOClient, GateIOError
from live.state_store import StateStore
from live.trading_message_parser import Action, ActionType, PriceMode, TargetKind, parse_message
from tests.test_live_action_executor import FakeGate


class GateNetBreakevenTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.state = StateStore(Path(tmp.name) / 'state.json')
        self.gate = FakeGate()
        self.gate.get_close_taker_rate = AsyncMock(return_value=Decimal('0.0005'))
        self.gate.get_close_quote = AsyncMock(return_value=Decimal('59248.7'))
        self.executor = ActionExecutor(self.gate, self.state,
                                       ExecutionConfig(True, Decimal(3), 20, 4, 'cross', 30, 604800))
        self.entry = parse_message('비트코인 롱 10배\n1차매수 58000~59500 비중20%', message_id=1600)[0]
        await self.executor.execute_many((self.entry,))
        self.position = self.gate.positions['BTCUSDT']
        self.position.update(size='638', entry_price='59381.692006269592', mark_price='59249', realised_pnl='-1.5')
        self.gate.calls.clear()
        self.half = parse_message('비트 반익반본 ㄱㄱ', message_id=1612, reply_to_message_id=1600)

    async def test_incident_skips_half_and_stop_without_canceling_any_orders(self):
        self.state.add_order('prior', 1600, 'BTCUSDT', 'STOP', '123')
        self.gate.open_price_orders['BTCUSDT']['123'] = {'id': '123'}
        result = await self.executor.execute_many(self.half)
        self.assertEqual(['profit_guard_skipped', 'ignored'], [r.status for r in result])
        self.assertEqual([], self.gate.calls)
        self.assertEqual('638', self.position['size'])
        self.assertFalse(self.state.get_signal(1600).get('entry_edit_disabled'))
        self.assertEqual({}, self.state.market_exits())

    async def test_standalone_stop_accounts_for_loss_and_keeps_original_if_wrong_side(self):
        self.position.update(size='319', realised_pnl='-6.2589', mark_price='59500')
        self.gate.get_close_quote.return_value = Decimal('59500')
        self.state.add_order('prior', 1600, 'BTCUSDT', 'STOP', '123')
        self.gate.open_price_orders['BTCUSDT']['123'] = {'id': '123'}
        stop = Action(ActionType.SET_STOP, 1619, 1600, ('BTCUSDT',), TargetKind.SIGNAL,
                      price_mode=PriceMode.BREAKEVEN)
        result = await self.executor.execute_many((stop,))
        self.assertEqual('ignored', result[0].status)
        self.assertEqual([], self.gate.calls)
        self.position.update(mark_price='59680')
        self.gate.get_close_quote.return_value = Decimal('59679')
        await self.executor.execute_many((self.half[1],))
        self.assertEqual(['create_price_order', 'cancel_price_order'], [n for n, _ in self.gate.calls])
        self.assertEqual(Decimal('59607.7'), self.gate.calls[0][1]['trigger_price'])
        self.assertEqual(2, self.gate.calls[0][1]['rule'])

    async def test_short_that_is_above_cost_threshold_is_not_reduced(self):
        self.position.update(size='-638', entry_price='60000', mark_price='59980', realised_pnl='-1.5')
        self.gate.get_close_quote.return_value = Decimal('59981')
        result = await self.executor.execute_many(self.half)
        self.assertEqual('profit_guard_skipped', result[0].status)
        self.assertEqual([], self.gate.calls)
        self.gate.get_close_quote.assert_awaited_once_with('BTCUSDT', long=False)

    async def test_profitable_half_keeps_old_stop_when_followup_is_rejected(self):
        self.position.update(mark_price='59800')
        self.gate.get_close_quote.return_value = Decimal('59799')
        self.state.add_order('prior', 1600, 'BTCUSDT', 'STOP', '123')
        self.gate.open_price_orders['BTCUSDT']['123'] = {'id': '123'}
        self.gate.create_price_order = AsyncMock(side_effect=GateIOError(400, 'STOP_REJECTED', 'test'))
        with self.assertRaises(GateIOError):
            await self.executor.execute_many(self.half)
        self.assertEqual('319', self.position['size'])
        self.assertTrue(self.state.get_signal(1600)['half_breakeven_closed'])
        self.assertEqual({'123'}, set(self.gate.open_price_orders['BTCUSDT']))
        self.assertFalse(any(n == 'cancel_price_order' for n, _ in self.gate.calls))

    async def test_explicit_full_exit_still_applies_in_loss(self):
        await self.executor.execute_many(parse_message('비트 시장가 손절 ㄱㄱ', message_id=1614))
        self.assertEqual('0', self.position['size'])
        self.gate.get_close_taker_rate.assert_not_awaited()


class GateTriggerHistoryTests(unittest.IsolatedAsyncioTestCase):
    async def test_cancel_treats_only_matching_finished_gate_history_as_terminal(self):
        client = GateIOClient(api_key='test', api_secret='test', host='https://example.test', live_trading=True)
        for status, expected_success in [('finished', True), ('open', False)]:
            missing = GateIOError(400, 'AUTO_ORDER_NOT_FOUND', 'No order found')
            snapshot = {'id_string': '2125641426963267584', 'status': status, 'finish_as': 'succeeded'}
            client._request = AsyncMock(side_effect=[missing, snapshot])
            if expected_success:
                self.assertEqual(snapshot, await client.cancel_price_order(snapshot['id_string']))
            else:
                with self.assertRaises(GateIOError):
                    await client.cancel_price_order(snapshot['id_string'])
            self.assertEqual(['DELETE', 'GET'], [call.args[0] for call in client._request.await_args_list])
