from __future__ import annotations
import asyncio
import tempfile
import unittest
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock
from live.dispatcher import ActionDispatcher
from live.action_executor import ActionExecutor, ExecutionConfig, ExecutionResult
from live.state_store import StateStore
from live.trading_message_parser import parse_message, ActionType
from tests.test_live_action_executor import FakeGate

ENTRY = '비트코인 롱 10배\n1차매수 80000~81000 비중20%'

class DispatcherTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name)
        self.dispatchers = []
        self.action = parse_message(ENTRY, message_id=1480)

    async def asyncTearDown(self):
        for dispatcher in self.dispatchers:
            if dispatcher.db:
                await dispatcher.close()
                dispatcher.db = None
        self.temp.cleanup()

    def make(self, executors):
        d = ActionDispatcher(self.path / 'queue.sqlite3', executors)
        self.dispatchers.append(d)
        return d

    async def test_fanout_atomic_dedupe_and_parallel_failure_isolation(self):
        entered = asyncio.Event()
        release = asyncio.Event()
        async def slow(*args, **kw):
            entered.set()
            await release.wait()
            raise RuntimeError('Gate unavailable')
        gate, okx = AsyncMock(), AsyncMock()
        gate.execute_many.side_effect = slow
        okx.execute_many.return_value = [ExecutionResult(ActionType.UPSERT_ENTRY_PLAN,'executed','ok')]
        d = self.make({'GATE':gate,'OKX':okx})
        await d.dispatch(self.action,'msg:1480:hash')
        self.assertFalse(await d.dispatch(self.action,'msg:1480:hash'))
        self.assertEqual(2,d.db.execute('SELECT count(*) FROM jobs').fetchone()[0])
        d.start()
        await asyncio.wait_for(entered.wait(),1)
        for _ in range(50):
            if okx.execute_many.await_count:break
            await asyncio.sleep(.01)
        okx.execute_many.assert_awaited_once()
        release.set()
        with self.assertLogs('live.dispatcher',level='ERROR'):
            await asyncio.wait_for(d.drain(),2)
        rows = {r['exchange']:r['status'] for r in d.db.execute('SELECT * FROM jobs')}
        self.assertEqual({'GATE':'failed','OKX':'done'},rows)

    async def test_pending_jobs_survive_restart_and_keep_fifo_per_exchange(self):
        one = AsyncMock()
        d = self.make({'GATE':one})
        await d.dispatch(self.action,'one')
        later = parse_message(ENTRY.replace('80000','79000'),message_id=1481)
        await d.dispatch(later,'two')
        await d.close();d.db=None
        two = AsyncMock();two.execute_many.return_value=[]
        d2=self.make({'GATE':two});d2.start();await asyncio.wait_for(d2.drain(),2)
        self.assertEqual([1480,1481],[c.args[0][0].source_message_id for c in two.execute_many.await_args_list])

    async def test_exit_at_order_boundary_stops_remaining_grid_and_cleans_position(self):
        gate=FakeGate();state=StateStore(self.path/'gate.json')
        cfg=ExecutionConfig(True,Decimal('3'),20,20,'cross',30,600)
        executor=ActionExecutor(gate,state,cfg)
        d=self.make({'GATE':executor})
        create=gate.create_futures_order
        sent=False
        async def first(**kw):
            nonlocal sent
            row=await create(**kw)
            if not sent:
                sent=True
                gate.fill_order(row['id'])
                await d.dispatch(parse_message('비트 시장가 익절 ㄱㄱ',message_id=1482),'exit')
            return row
        gate.create_futures_order=first
        await d.dispatch(self.action,'entry');d.start();await asyncio.wait_for(d.drain(),5)
        self.assertEqual('0',gate.positions['BTCUSDT']['size'])
        self.assertEqual({},gate.open_futures_orders['BTCUSDT'])
        self.assertEqual({},state.entry_submissions())
        statuses=[r[0] for r in d.db.execute('SELECT status FROM jobs ORDER BY seq')]
        self.assertEqual(['superseded','done'],statuses)
        self.assertEqual(1,len([x for n,x in gate.calls if n=='create_futures_order' and not x.get('reduce_only')]))

    async def test_new_entry_response_loss_is_discovered_without_duplicate_on_restart(self):
        gate=FakeGate();state=StateStore(self.path/'gate.json')
        cfg=ExecutionConfig(True,Decimal('3'),20,4,'cross',30,600)
        executor=ActionExecutor(gate,state,cfg)
        create=gate.create_futures_order
        once=True
        async def lose(**kw):
            nonlocal once
            row=await create(**kw)
            if once:
                once=False
                raise TimeoutError('accepted response lost')
            return row
        gate.create_futures_order=lose
        with self.assertRaises(TimeoutError):await executor.execute_many(self.action)
        gate.create_futures_order=create
        restarted=ActionExecutor(gate,StateStore(state.path),cfg)
        await restarted.resume_entry_submissions()
        orders=[x for n,x in gate.calls if n=='create_futures_order']
        self.assertEqual(4,len(orders))
        self.assertEqual(4,len({o['text'] for o in orders}))

    async def test_durable_job_scope_does_not_repeat_partial_exit_after_dedup_window(self):
        from live.logging_setup import job_context
        gate=FakeGate();state=StateStore(self.path/'gate.json')
        executor=ActionExecutor(gate,state,ExecutionConfig(True,Decimal('3'),20,4,'cross',0,600))
        gate.positions['BTCUSDT']['size']='100'
        close=parse_message('비트 반익절 ㄱㄱ',message_id=1500)
        # Use explicit fraction with a known parser exit to avoid fixture phrasing.
        close=(replace(parse_message('비트 시장가 익절 ㄱㄱ',message_id=1500)[0],fraction=Decimal('.5')),)
        token=job_context.set('persisted-queue-job')
        try:
            await executor.execute_many(close)
            await executor.execute_many(close)
        finally:job_context.reset(token)
        self.assertEqual('50',gate.positions['BTCUSDT']['size'])

    async def test_minimum_order_reduces_grid_count_instead_of_dropping_allocation(self):
        gate=FakeGate();state=StateStore(self.path/'gate.json')
        executor=ActionExecutor(gate,state,ExecutionConfig(True,Decimal('3'),20,95,'cross',30,600))
        gate.account={'total':'10','available':'10'}
        await executor.execute_many(self.action)
        rows=state.entry_orders(1480)
        self.assertGreater(len(rows),0)
        self.assertLess(len(rows),95)
        used=sum(Decimal(r['size'])*Decimal(r['price'])*Decimal('.0001')/10 for r in rows)
        target=Decimal('10')*Decimal('.97')*Decimal('.10')
        self.assertLessEqual(used,target)
        self.assertGreater(used,target-Decimal('.81'))  # At most one rounded lot is left unused.

    async def test_order_limit_rejects_before_any_grid_is_submitted(self):
        gate=FakeGate();state=StateStore(self.path/'gate.json')
        original=await gate.get_contract('BTCUSDT')
        gate.get_contract=AsyncMock(return_value=replace(original,orders_limit=5))
        executor=ActionExecutor(gate,state,ExecutionConfig(True,Decimal('3'),20,20,'cross',30,600))
        with self.assertRaisesRegex(RuntimeError,'pending order limit'):
            await executor.execute_many(self.action)
        self.assertFalse(any(n=='create_futures_order' for n,_ in gate.calls))

    async def test_failed_job_is_retried_once_after_restart(self):
        executor=AsyncMock();executor.execute_many.side_effect=RuntimeError('temporary unavailable')
        d=self.make({'GATE':executor})
        await d.dispatch(self.action,'retry')
        with self.assertLogs('live.dispatcher',level='ERROR'):
            d.start();await d.drain()
        await d.close();d.db=None
        executor2=AsyncMock();executor2.execute_many.return_value=[]
        d2=self.make({'GATE':executor2});d2.start();await d2.drain()
        executor2.execute_many.assert_awaited_once()
        self.assertEqual('done',d2.db.execute('SELECT status FROM jobs').fetchone()[0])

    async def test_restart_keeps_completed_exit_before_failed_followup(self):
        from live.gateio_client import GateIOError
        gate=FakeGate();state=StateStore(self.path/'gate.json')
        executor=ActionExecutor(gate,state,ExecutionConfig(True,Decimal('3'),20,4,'cross',0,600))
        gate.positions['BTCUSDT'].update(size='100',entry_price='80000')
        create=gate.create_price_order
        gate.create_price_order=AsyncMock(side_effect=GateIOError(400,'TEST','definitive trigger rejection'))
        d=self.make({'GATE':executor})
        await d.dispatch(parse_message('비트 반익반본 ㄱㄱ',message_id=1550),'partial-then-stop')
        with self.assertLogs('live.dispatcher',level='ERROR'):
            d.start();await d.drain()
        self.assertEqual('50',gate.positions['BTCUSDT']['size'])
        await d.close();d.db=None
        gate.create_price_order=create
        restarted=ActionExecutor(gate,StateStore(state.path),executor.config)
        await restarted.resume_market_exits()
        d2=self.make({'GATE':restarted});d2.start();await d2.drain()
        self.assertEqual('50',gate.positions['BTCUSDT']['size'])
        self.assertEqual(1,len([r for n,r in gate.calls if n=='create_futures_order' and r['price']==0]))

    async def test_uncertain_protection_is_discovered_without_second_post(self):
        gate=FakeGate();state=StateStore(self.path/'gate.json')
        executor=ActionExecutor(gate,state,ExecutionConfig(True,Decimal('3'),20,4,'cross',0,600))
        gate.positions['BTCUSDT'].update(size='100',entry_price='80000')
        action=parse_message('비트 반익반본 ㄱㄱ',message_id=1550)[-1]
        create=gate.create_price_order
        accepted=None
        async def lose(**kw):
            nonlocal accepted
            accepted=await create(**kw)
            raise TimeoutError('accepted trigger response lost')
        gate.create_price_order=lose
        with self.assertRaises(TimeoutError):await executor.execute_many((action,))
        gate.create_price_order=create
        gate.find_price_order=AsyncMock(return_value=accepted)
        restarted=ActionExecutor(gate,StateStore(state.path),executor.config)
        await restarted.execute_many((action,))
        self.assertEqual(1,len([r for n,r in gate.calls if n=='create_price_order']))
        self.assertEqual({},restarted.state.trigger_submissions())

    async def test_queue_never_replays_dry_jobs_as_live_orders(self):
        gate=FakeGate();state=StateStore(self.path/'gate.json')
        dry=ActionExecutor(gate,state,ExecutionConfig(False,Decimal('3'),20,4,'cross',30,600))
        d=self.make({'GATE':dry});await d.dispatch(self.action,'dry-job')
        await d.close();d.db=None
        live=ActionExecutor(gate,state,replace(dry.config,live_trading=True))
        d2=self.make({'GATE':live});d2.start();await d2.drain()
        self.assertFalse(any(n=='create_futures_order' for n,_ in gate.calls))
        self.assertEqual('pending',d2.db.execute('SELECT status FROM jobs').fetchone()[0])

    async def test_only_one_process_can_own_the_queue(self):
        executor=AsyncMock()
        d=self.make({'GATE':executor})
        with self.assertRaisesRegex(RuntimeError,'another bot process'):
            ActionDispatcher(self.path/'queue.sqlite3',{'GATE':executor})

