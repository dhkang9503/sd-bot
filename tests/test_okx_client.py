from __future__ import annotations
import base64
import hashlib
import hmac
import json
import unittest
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock, patch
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

    async def test_cancel_finished_orders_does_not_post_or_change_fill_snapshot(self):
        for finish, left in (('filled', 0), ('cancelled', 75)):
            with self.subTest(finish=finish):
                c=self.client();c._request=AsyncMock()
                snapshot={'symbol':'BTCUSDT','status':'finished','finish_as':finish,
                          'size':125,'left':left,'text':'t-sditest'}
                c.get_futures_order=AsyncMock(return_value=snapshot)
                self.assertEqual(snapshot,await c.cancel_futures_order('10'))
                c._request.assert_not_awaited()

    async def test_cancel_rejection_is_settled_only_by_confirmed_terminal_state(self):
        for code in ('51400','51401','50004'):
            for finish in ('filled','cancelled'):
                with self.subTest(code=code,finish=finish):
                    c=self.client()
                    c._request=AsyncMock(side_effect=OKXError(404 if code=='51400' else 400,code,'race'))
                    terminal={'symbol':'BTCUSDT','status':'finished','finish_as':finish}
                    c.get_futures_order=AsyncMock(side_effect=[
                        {'symbol':'BTCUSDT','status':'open'},terminal])
                    self.assertEqual(terminal,await c.cancel_futures_order('10'))

    async def test_cancel_rejection_cannot_close_a_confirmed_open_order(self):
        for status,code in ((404,'51400'),(400,'51155'),(408,'50004')):
            with self.subTest(code=code):
                c=self.client()
                c._request=AsyncMock(side_effect=OKXError(status,code,'rejected'))
                c.get_futures_order=AsyncMock(return_value={'symbol':'BTCUSDT','status':'open'})
                with self.assertRaises(OKXError) as caught:
                    await c.cancel_futures_order('10')
                self.assertEqual(409 if status==404 else status,caught.exception.status)
                self.assertEqual('CANCEL_UNCONFIRMED' if status==404 else code,caught.exception.label)

    async def test_cancel_ack_without_terminal_state_remains_unconfirmed(self):
        c=self.client();c._request=AsyncMock(return_value=[])
        c.get_futures_order=AsyncMock(return_value={'symbol':'BTCUSDT','status':'open'})
        with patch('live.okx_client.asyncio.sleep',new_callable=AsyncMock):
            with self.assertRaisesRegex(RuntimeError,'not yet confirmed'):
                await c.cancel_futures_order('10')

    async def test_cancel_not_found_cannot_mask_a_failed_confirmation_lookup(self):
        for lookup_status in (404,408,500):
            with self.subTest(lookup_status=lookup_status):
                c=self.client()
                c._request=AsyncMock(side_effect=OKXError(404,'51400','cancel rejected'))
                c.get_futures_order=AsyncMock(side_effect=[{'symbol':'BTCUSDT','status':'open'},
                    OKXError(lookup_status,'LOOKUP_RESULT','confirmation lookup failed')])
                with self.assertRaises(OKXError) as caught:
                    await c.cancel_futures_order('10')
                self.assertEqual(lookup_status,caught.exception.status)

    def http_response(self,c,payload,status=200):
        response=MagicMock(status=status)
        response.text=AsyncMock(return_value=json.dumps(payload))
        c._session=MagicMock()
        c._session.request.return_value.__aenter__=AsyncMock(return_value=response)
        c._session.request.return_value.__aexit__=AsyncMock(return_value=False)

    async def test_wrapped_per_order_errors_keep_detailed_code_and_log(self):
        for envelope in ('0','1','2'):
            for code,status in (('51400',404),('51603',404),('51401',400),('51155',400),('50004',408)):
                with self.subTest(envelope=envelope,code=code):
                    c=self.client()
                    detail={'ordId':'10','clOrdId':'sditest','sCode':code,'sMsg':'detailed rejection'}
                    self.http_response(c,{'code':envelope,'msg':'All operations failed','data':[detail]})
                    with self.assertLogs('live.events',level='INFO') as logs:
                        with self.assertRaises(OKXError) as caught:
                            await c._request('POST','/api/v5/trade/cancel-order',body={'ordId':'10'})
                    self.assertEqual((status,code,'detailed rejection'),
                                     (caught.exception.status,caught.exception.label,caught.exception.detail))
                    response=next(r for r in logs.records if r.event=='API_RESPONSE')
                    self.assertEqual(envelope,response.fields['error_code'])
                    self.assertEqual([detail],response.fields['order_errors'])

    async def test_envelope_failure_without_order_details_is_not_success(self):
        c=self.client();self.http_response(c,{'code':'1','msg':'All operations failed','data':[]})
        with self.assertRaises(OKXError) as caught:
            await c._request('POST','/api/v5/trade/cancel-order',body={})
        self.assertEqual('1',caught.exception.label)

    async def test_http_error_is_not_downgraded_by_per_order_code(self):
        for http_status in (401,500):
            with self.subTest(http_status=http_status):
                c=self.client();self.http_response(c,{'code':'1','msg':'failure',
                    'data':[{'sCode':'51400','sMsg':'not found'}]},status=http_status)
                with self.assertRaises(OKXError) as caught:
                    await c._request('POST','/api/v5/trade/cancel-order',body={})
                self.assertEqual(http_status,caught.exception.status)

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
