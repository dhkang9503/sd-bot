from __future__ import annotations
import base64
import hashlib
import hmac
import unittest
from decimal import Decimal
from unittest.mock import AsyncMock
from live.okx_client import OKXClient, OKXError

INSTRUMENT = {'instId':'BTC-USDT-SWAP','state':'live','ctType':'linear','settleCcy':'USDT',
              'ctVal':'.01','ctMult':'1','lotSz':'.01','minSz':'.01','tickSz':'.1','lever':'100','maxLmtSz':'100000'}

def order(**changes):
    return {'instId':'BTC-USDT-SWAP','ordId':'10','clOrdId':'sditest','side':'buy','sz':'1.25',
            'accFillSz':'.25','state':'partially_filled','px':'80000',**changes}

class OKXClientTests(unittest.IsolatedAsyncioTestCase):
    def client(self):
        return OKXClient(api_key='key',api_secret='secret',passphrase='pass',live_trading=True,demo=True)

    async def spec(self,c):
        c._request=AsyncMock(return_value=[INSTRUMENT])
        return await c.get_contract('BTCUSDT')

    async def test_signs_exact_path_payload_and_demo_header(self):
        c=self.client();stamp='2026-10-17T00:00:00.000Z';path='/api/v5/account/balance?ccy=USDT'
        headers=c._headers(stamp,'GET',path,'')
        expected=base64.b64encode(hmac.new(b'secret',(stamp+'GET'+path).encode(),hashlib.sha256).digest()).decode()
        self.assertEqual(expected,headers['OK-ACCESS-SIGN'])
        self.assertEqual('1',headers['x-simulated-trading'])

    async def test_contract_units_include_lot_size(self):
        c=self.client();s=await self.spec(c)
        self.assertEqual(Decimal('.0001'),s.quanto_multiplier)
        self.assertEqual(1,s.min_size)
        self.assertEqual(125,await c.units('BTCUSDT','1.25'))
        with self.assertRaises(RuntimeError):await c.units('BTCUSDT','1.255')

    async def test_normalizes_partial_fills_and_short_direction(self):
        c=self.client();await self.spec(c)
        row=await c.normalize_order(order(side='sell'))
        self.assertEqual(-125,row['size']);self.assertEqual(-100,row['left'])
        self.assertEqual('open',row['status']);self.assertEqual('t-sditest',row['text'])

    async def test_places_lots_not_coin_quantity_and_queries_ack(self):
        c=self.client();await self.spec(c)
        c._request=AsyncMock(return_value=[{'ordId':'10'}])
        c.get_futures_order=AsyncMock(return_value={'id':'10','status':'open'})
        await c.create_futures_order(symbol='BTCUSDT',size=125,price=Decimal('80000'),tif='gtc',text='t-sditest')
        body=c._request.call_args.kwargs['body']
        self.assertEqual('1.25',body['sz']);self.assertEqual('net',body['posSide'])
        self.assertEqual('cross',body['tdMode']);self.assertEqual('sditest',body['clOrdId'])
        c.get_futures_order.assert_awaited_once_with('10')

    async def test_accepted_post_lookup_failure_stays_uncertain(self):
        c=self.client();await self.spec(c)
        c._request=AsyncMock(return_value=[{'ordId':'10'}])
        c.get_futures_order=AsyncMock(side_effect=OKXError(404,'ORDER_NOT_FOUND','not visible yet'))
        with self.assertRaises(OKXError) as caught:
            await c.create_futures_order(symbol='BTCUSDT',size=125,price=Decimal('80000'),tif='gtc',text='t-sditest')
        self.assertEqual(408,caught.exception.status)

    async def test_full_close_uses_actual_position_and_reduce_only_market(self):
        c=self.client();await self.spec(c)
        c._request=AsyncMock(return_value=[{'ordId':'10'}]);c.get_position=AsyncMock(return_value={'size':'-50'})
        c.get_futures_order=AsyncMock(return_value={})
        await c.create_futures_order(symbol='BTCUSDT',size=0,price=Decimal(0),tif='ioc',text='t-exit',close=True)
        body=c._request.call_args.kwargs['body']
        self.assertEqual('buy',body['side']);self.assertEqual('0.50',body['sz'])
        self.assertTrue(body['reduceOnly']);self.assertEqual('market',body['ordType'])

    async def test_account_uses_cash_balance_as_sizing_base(self):
        c=self.client();c._request=AsyncMock(return_value=[{'details':[{'ccy':'USDT','cashBal':'2000','eq':'1950','availEq':'800','upl':'-50'}]}])
        self.assertEqual({'currency':'USDT','total':'2000','available':'800','unrealised_pnl':'-50'},await c.get_account())

    async def test_unsupported_account_mode_is_not_silently_changed(self):
        c=self.client();c._request=AsyncMock(return_value=[{'posMode':'long_short_mode','acctLv':'2'}])
        with self.assertRaises(RuntimeError):await c.validate_account()
        self.assertTrue(all(call.args[0]=='GET' for call in c._request.await_args_list))

    async def test_pending_orders_paginate_beyond_100(self):
        c=self.client();await self.spec(c)
        rows=[order(ordId=str(i)) for i in range(100)]
        c._request=AsyncMock(side_effect=[rows,[order(ordId='101')]])
        result=await c.get_open_futures_orders('BTCUSDT')
        self.assertEqual(101,len(result));self.assertEqual('99',c._request.await_args_list[1].kwargs['params']['after'])

    async def test_trigger_kind_is_explicit_even_when_mark_crosses_stop(self):
        c=self.client();await self.spec(c);c._request=AsyncMock(return_value=[{'algoId':'12'}])
        await c.create_price_order(symbol='BTCUSDT',position_size=Decimal('100'),trigger_price=Decimal('81000'),
            fraction=Decimal('1'),text='t-trigger',margin_mode='cross',expiration=600,rule=1,trigger_kind='STOP')
        body=c._request.call_args.kwargs['body']
        self.assertIn('slTriggerPx',body);self.assertNotIn('tpTriggerPx',body)

    async def test_cancel_waits_for_terminal_order_state(self):
        c=self.client();c._request=AsyncMock(return_value=[])
        c.get_futures_order=AsyncMock(side_effect=[{'symbol':'BTCUSDT','status':'open'},
            {'symbol':'BTCUSDT','status':'open'},{'symbol':'BTCUSDT','status':'finished'}])
        row=await c.cancel_futures_order('10')
        self.assertEqual('finished',row['status'])
        self.assertEqual(3,c.get_futures_order.await_count)

    async def test_live_false_blocks_mutations_before_any_network_request(self):
        c=OKXClient(live_trading=False)
        with self.assertRaisesRegex(RuntimeError,'mutation blocked'):
            await c._request('POST','/api/v5/trade/order',body={})
        self.assertIsNone(c._session)

    async def test_attached_protection_has_traceable_client_identity(self):
        c=self.client();await self.spec(c)
        c._request=AsyncMock(return_value=[{'ordId':'10'}]);c.get_futures_order=AsyncMock(return_value={})
        await c.create_futures_order(symbol='BTCUSDT',size=10,price=Decimal('80000'),tif='gtc',text='t-sditest',
                                    take_profit=Decimal('85000'),stop_loss=Decimal('78000'))
        attached=c._request.call_args.kwargs['body']['attachAlgoOrds'][0]
        self.assertEqual('asditest',attached['attachAlgoClOrdId'])
        self.assertEqual('-1',attached['slOrdPx']);self.assertEqual('-1',attached['tpOrdPx'])
