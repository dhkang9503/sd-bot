from __future__ import annotations

import unittest
from unittest.mock import AsyncMock

from live.gateio_client import GateIOClient
from live.okx_client import OKXClient


class ProfitAdapterTests(unittest.IsolatedAsyncioTestCase):
    def gate(self, live=True):
        return GateIOClient(api_key='test', api_secret='test', host='https://example.invalid', live_trading=live)

    def okx(self, live=True):
        return OKXClient(api_key='test', api_secret='test', passphrase='test',
                         host='https://example.invalid', live_trading=live)

    def gate_history(self, **changes):
        return {'contract': 'BTC_USDT', 'side': 'long', 'first_open_time': 100,
                'accum_size': '10',
                'time': 200, 'pnl': '97', 'pnl_pnl': '100', 'pnl_fee': '-2', 'pnl_fund': '-1', **changes}

    def okx_history(self, **changes):
        return {'instId': 'BTC-USDT-SWAP', 'mgnMode': 'cross', 'direction': 'long',
                'posId': '123', 'cTime': '100000', 'uTime': '200000', 'type': '2',
                'closeTotalPos': '1.00',
                'realizedPnl': '97', 'pnl': '100', 'fee': '-2', 'fundingFee': '-1', **changes}

    async def test_gate_history_uses_total_pnl_and_opening_lifecycle(self):
        c = self.gate()
        c._request = AsyncMock(return_value=[self.gate_history()])
        rows = await c.get_closed_positions('BTCUSDT', 99)
        self.assertEqual('97', rows[0]['net_pnl'])
        self.assertEqual('100', rows[0]['opened_at'])
        self.assertIn('100', rows[0]['key'])
        self.assertEqual('/futures/usdt/position_close', c._request.call_args.args[1])

    async def test_gate_history_pages_and_detects_a_stuck_cursor(self):
        c = self.gate()
        first = [self.gate_history(first_open_time=n) for n in range(100)]
        c._request = AsyncMock(side_effect=[first, [self.gate_history(first_open_time=101)]])
        self.assertEqual(101, len(await c.get_closed_positions('BTCUSDT', 0)))
        self.assertEqual(100, c._request.await_args_list[1].kwargs['params']['offset'])
        c._request = AsyncMock(side_effect=[first, first])
        with self.assertRaisesRegex(RuntimeError, 'did not advance'):
            await c.get_closed_positions('BTCUSDT', 0)

    async def test_okx_history_uses_realized_not_price_only_pnl(self):
        c = self.okx()
        c.units = AsyncMock(return_value=100)
        c._request = AsyncMock(return_value=[self.okx_history(), self.okx_history(cTime='150000')])
        rows = await c.get_closed_positions('BTCUSDT', 99)
        self.assertEqual('97', rows[0]['net_pnl'])
        self.assertEqual('100', rows[0]['opened_at'])
        self.assertNotEqual(rows[0]['key'], rows[1]['key'])
        self.assertTrue(rows[0]['fully_closed'])

    async def test_okx_partial_and_full_close_types_are_distinguished(self):
        c = self.okx()
        c.units = AsyncMock(return_value=100)
        c._request = AsyncMock(return_value=[self.okx_history(type=str(t)) for t in range(1, 7)])
        rows = await c.get_closed_positions('BTCUSDT', 99)
        self.assertEqual([False, True, True, False, False, True], [r['fully_closed'] for r in rows])

    async def test_okx_history_paginates_by_update_time(self):
        c = self.okx()
        c.units = AsyncMock(return_value=100)
        c._request = AsyncMock(side_effect=[
            [self.okx_history(uTime=str(300000 - i)) for i in range(100)], [self.okx_history()]])
        self.assertEqual(101, len(await c.get_closed_positions('BTCUSDT', 99)))
        self.assertEqual('299901', c._request.await_args_list[1].kwargs['params']['after'])

    async def test_history_rejects_mismatched_instrument_and_missing_net_pnl(self):
        for c, rows in ((self.gate(), [self.gate_history(contract='ETH_USDT')]),
                        (self.okx(), [self.okx_history(instId='ETH-USDT-SWAP')])):
            c._request = AsyncMock(return_value=rows)
            with self.assertRaises(RuntimeError):
                await c.get_closed_positions('BTCUSDT', 0)
        c = self.okx()
        row = self.okx_history()
        del row['realizedPnl']
        c._request = AsyncMock(return_value=[row])
        with self.assertRaises(KeyError):
            await c.get_closed_positions('BTCUSDT', 0)

    async def test_gate_internal_transfer_route_and_status_are_verified(self):
        c = self.gate()
        c._request = AsyncMock(return_value={'tx_id': 123})
        self.assertEqual('123', await c.transfer_profit('50.00000000', 'client'))
        self.assertEqual({'currency': 'USDT', 'from': 'futures', 'to': 'spot',
                          'settle': 'usdt', 'amount': '50.00000000'}, c._request.call_args.kwargs['body'])
        c._request = AsyncMock(return_value={'tx_id': '123', 'status': 'success',
            'currency': 'USDT', 'amount': '50', 'from_account': 'futures', 'to_account': 'spot', 'settle': 'usdt'})
        result = await c.get_profit_transfer('123', 'client')
        self.assertTrue(result['correct_route'])
        self.assertEqual('success', result['state'])

    async def test_gate_missing_transaction_id_cannot_trigger_another_transfer(self):
        c = self.gate()
        c._request = AsyncMock()
        with self.assertRaisesRegex(RuntimeError, 'POST will not be retried'):
            await c.get_profit_transfer(None, 'client')
        c._request.assert_not_awaited()

    async def test_gate_production_uppercase_settlement_is_confirmed_by_get_only(self):
        c = self.gate()
        row = {'tx_id': '2002131203990', 'status': 'success', 'currency': 'USDT',
               'amount': '0.29528799', 'from_account': 'futures', 'to_account': 'spot', 'settle': 'USDT'}
        c._request = AsyncMock(return_value=row)
        result = await c.get_profit_transfer('2002131203990', 'existing-client')
        self.assertTrue(result['correct_route'])
        self.assertEqual('success', result['state'])
        self.assertEqual('0.29528799', result['amount'])
        self.assertEqual(row, result['details'])
        c._request.assert_awaited_once_with('GET', '/wallet/transfers',
                                          params={'tx_id': '2002131203990'}, private=True)

    async def test_gate_transfer_identifiers_ignore_case_but_not_different_or_missing_routes(self):
        c = self.gate()
        row = {'tx_id': '123', 'status': ' SUCCESS ', 'currency': ' usdt ',
               'amount': '50.00000000', 'from_account': ' FUTURES ', 'to_account': ' SPOT ', 'settle': ' USDT '}
        c._request = AsyncMock(return_value=row)
        result = await c.get_profit_transfer('123', 'client')
        self.assertEqual(('success', 'USDT', True),
                         (result['state'], result['currency'], result['correct_route']))
        for changes in ({'settle': 'BTC'}, {'settle': None}, {'settle': ''},
                        {'from_account': 'spot'}, {'to_account': 'futures'}):
            with self.subTest(changes=changes):
                c._request = AsyncMock(return_value={**row, **changes})
                self.assertFalse((await c.get_profit_transfer('123', 'client'))['correct_route'])
        del row['settle']
        c._request = AsyncMock(return_value=row)
        self.assertFalse((await c.get_profit_transfer('123', 'client'))['correct_route'])

    async def test_okx_internal_transfer_uses_client_identity_and_funding_destination(self):
        c = self.okx()
        c._request = AsyncMock(return_value=[{'transId': '123'}])
        self.assertEqual('123', await c.transfer_profit('50', 'client'))
        self.assertEqual({'ccy': 'USDT', 'amt': '50', 'from': '18', 'to': '6',
                          'type': '0', 'clientId': 'client'}, c._request.call_args.kwargs['body'])
        c._request = AsyncMock(return_value=[{'transId': '123', 'clientId': 'client',
            'from': '18', 'to': '6', 'ccy': 'USDT', 'amt': '50', 'state': 'success', 'type': '0'}])
        result = await c.get_profit_transfer(None, 'client')
        self.assertTrue(result['correct_route'])
        self.assertEqual({'type': '0', 'clientId': 'client'}, c._request.call_args.kwargs['params'])

    async def test_okx_status_rejects_identity_mismatch(self):
        c = self.okx()
        c._request = AsyncMock(return_value=[{'transId': 'different'}])
        with self.assertRaisesRegex(RuntimeError, 'identity mismatch'):
            await c.get_profit_transfer('123', 'client')

    async def test_profit_transfer_is_blocked_in_both_dry_run_adapters(self):
        for c in (self.gate(False), self.okx(False)):
            c._request = AsyncMock()
            with self.assertRaises(RuntimeError):
                await c.transfer_profit('50', 'client')
            c._request.assert_not_awaited()

    async def test_transfer_precision_amount_and_usdt_guard(self):
        for c in (self.gate(), self.okx()):
            c._request = AsyncMock()
            for amount in ('0', '-1', 'NaN', 'Infinity'):
                with self.assertRaises(ValueError):
                    await c.transfer_profit(amount, 'client')
            c._request.assert_not_awaited()
        c = self.gate()
        c.settle = 'btc'
        c._request = AsyncMock()
        with self.assertRaises(ValueError):
            await c.transfer_profit('1', 'client')
        c._request.assert_not_awaited()
