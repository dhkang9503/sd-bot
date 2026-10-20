from __future__ import annotations

import asyncio
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

from live.action_executor import ActionExecutor, ExecutionConfig
from live.dispatcher import ActionDispatcher
from live.okx_client import OKXClient, OKXError
from live.state_store import StateStore
from live.trading_message_parser import parse_message
from tests.test_live_action_executor import FakeGate


class OKXCancelGateway(FakeGate):
    """Common executor fake using the real OKX cancellation state machine."""

    def __init__(self):
        super().__init__()
        self.client = OKXClient(live_trading=True, demo=False)
        self.client.get_futures_order = self.get_futures_order
        self.client._request = self.request
        self.legacy = False

    async def request(self, method, path, *, body):
        assert (method, path) == ('POST', '/api/v5/trade/cancel-order')
        row = await self.get_futures_order(body['ordId'])
        if row['status'] == 'finished':
            # Before the fix, code=1 masked the nested already-finished error.
            raise OKXError(400, '1', 'All operations failed')
        await super().cancel_futures_order(body['ordId'])
        return []

    async def cancel_futures_order(self, order_id):
        if self.legacy:
            await self.request('POST', '/api/v5/trade/cancel-order', body={'ordId': order_id})
            return await self.get_futures_order(order_id)
        return await self.client.cancel_futures_order(order_id)


class OKXExitRecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def test_restart_finishes_old_exit_and_retries_only_failed_okx_entry(self):
        """Reproduce 1502 exit -> Gate 1513 succeeds / OKX fails -> restart."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            cfg = ExecutionConfig(True, Decimal('3'), 20, 20, 'cross', 30, 600)
            gateways = {'GATE': FakeGate(), 'OKX': OKXCancelGateway()}
            states = {name: StateStore(root / (name + '.json')) for name in gateways}
            executors = {name: ActionExecutor(g, states[name], cfg) for name, g in gateways.items()}
            path = root / 'queue.sqlite3'
            d = ActionDispatcher(path, executors)
            old = parse_message('비트코인 롱 10배\n1차매수 81300~83000 비중20%', message_id=1502)
            new = parse_message(
                '비트코인 롱 10배\n1차매수 81300~82700 비중20%\n'
                '2차매수 79200~81200 비중20%\n3차매수 77200~78800 비중20%\n'
                '4차매수 75200~76800 비중20%\n5차매수 73200~75100 비중20%',
                message_id=1513,
            )
            try:
                await d.dispatch(old, 'old-entry')
                d.start()
                await asyncio.wait_for(d.drain(), 10)
                filled_id = states['OKX'].entry_orders(1502)[0]['gate_order_id']
                gateways['OKX'].fill_order(filled_id)
                gateways['OKX'].legacy = True
                with self.assertLogs(level='ERROR'):
                    await d.dispatch(parse_message('시장가 익절 ㄱㄱ', message_id=1510,
                                                  reply_to_message_id=1502), 'old-exit')
                    await asyncio.wait_for(d.drain(), 10)
                # Market reduction and live-limit cancellations succeeded, but
                # the filled order is still OPEN locally and blocks new entries.
                self.assertEqual('0', gateways['OKX'].positions['BTCUSDT']['size'])
                self.assertEqual({}, gateways['OKX'].open_futures_orders['BTCUSDT'])
                self.assertTrue(states['OKX'].market_exits())
                # A later repeat exit also fails against the same old journal,
                # as in the live queue. Both must settle before the new entry.
                with self.assertLogs(level='ERROR'):
                    await d.dispatch(parse_message('시장가 익절 ㄱㄱ', message_id=1512,
                                                  reply_to_message_id=1502), 'repeat-old-exit')
                    await asyncio.wait_for(d.drain(), 10)
                with self.assertLogs('live.dispatcher', level='ERROR'):
                    await d.dispatch(new, 'new-entry')
                    await asyncio.wait_for(d.drain(), 10)
                jobs = {(r['exchange'], r['id']): r['status'] for r in d.db.execute('SELECT * FROM jobs')}
                self.assertEqual(3, sum(s == 'failed' for s in jobs.values()))
                self.assertEqual(100, len(states['GATE'].entry_orders(1513)))
                self.assertIsNone(states['OKX'].get_signal(1513))
            finally:
                await d.close()

            gate_ids = set(gateways['GATE'].open_futures_orders['BTCUSDT'])
            gateways['GATE'].calls.clear()
            gateways['OKX'].calls.clear()
            gateways['OKX'].legacy = False
            restarted = {name: ActionExecutor(g, StateStore(root / (name + '.json')), cfg)
                         for name, g in gateways.items()}
            d = ActionDispatcher(path, restarted)
            # Same bootstrap ordering as recover_exchanges in production.
            d.startup = {name: e.resume_market_exits for name, e in restarted.items()}
            try:
                d.start()
                await asyncio.wait_for(d.drain(), 15)
                self.assertTrue(all(r['status'] == 'done' for r in d.db.execute('SELECT * FROM jobs')))
                self.assertEqual({}, restarted['OKX'].state.market_exits())
                self.assertEqual('CLOSED', restarted['OKX'].state.get_signal(1502)['status'])
                self.assertEqual('ACTIVE', restarted['OKX'].state.get_signal(1513)['status'])
                self.assertEqual(100, len(restarted['OKX'].state.entry_orders(1513)))
                self.assertEqual(100, len(gateways['OKX'].open_futures_orders['BTCUSDT']))
                self.assertEqual('filled', gateways['OKX'].futures_order_history[filled_id]['finish_as'])
                self.assertEqual(gate_ids, set(gateways['GATE'].open_futures_orders['BTCUSDT']))
                self.assertEqual([], gateways['GATE'].calls)
                self.assertEqual(100, sum(name == 'create_futures_order'
                                         for name, _ in gateways['OKX'].calls))
                self.assertTrue(all(row['price'] != 0 for name, row in gateways['OKX'].calls
                                    if name == 'create_futures_order'))
            finally:
                await d.close()
