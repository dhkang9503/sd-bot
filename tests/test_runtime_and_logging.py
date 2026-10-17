from __future__ import annotations
import asyncio
import importlib.util
import io
import json
import logging
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from live.runtime import recover_exchanges
from live.dispatcher import ActionDispatcher
from live.action_executor import ActionExecutor, ExecutionConfig
from live.state_store import StateStore
from live.logging_setup import JsonFormatter, ContextFilter, exchange_context, job_context
from tests.test_live_action_executor import FakeGate

TEXT='비트코인 롱 10배\n1차매수 80000~81000 비중20%'

class RuntimeRecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def test_one_successful_exchange_is_not_repeated_after_other_fails(self):
        import live.runtime as runtime
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);file=root/'recover_msg.txt';file.write_text(TEXT)
            gate,okx=FakeGate(),FakeGate()
            okx.validate_account=AsyncMock()
            config=ExecutionConfig(True,Decimal('3'),20,4,'cross',30,600)
            states={n:StateStore(root/(n+'.json')) for n in ('GATE','OKX')}
            executors={n:ActionExecutor(g,states[n],config) for n,g in [('GATE',gate),('OKX',okx)]}
            runner=SimpleNamespace(recent_messages=AsyncMock(return_value=[SimpleNamespace(id=1480,raw_text=TEXT)]))
            d=ActionDispatcher(root/'q.sqlite3',executors)
            create=okx.create_futures_order
            okx.create_futures_order=AsyncMock(side_effect=RuntimeError('unavailable before acknowledgement'))
            with patch.object(runtime,'PROJECT_ROOT',root):
                await recover_exchanges(None,d,runner)
                await d.startup['GATE']()
                with self.assertLogs('live.recovery',level='ERROR'):
                    await d.startup['OKX']()
                self.assertTrue(file.exists())
                count=len([x for n,x in gate.calls if n=='create_futures_order'])
                # Restore definitively unsubmitted test request to planned; an
                # actually ambiguous POST is deliberately not blindly retried.
                journal=states['OKX'].entry_submissions()['1480']
                journal['outputs'][0]['phase']='planned'
                states['OKX'].save_entry_submission(1480,journal)
                okx.create_futures_order=create
                await d.startup['GATE']()
                await d.startup['OKX']()
                self.assertFalse(file.exists())
                self.assertEqual(count,len([x for n,x in gate.calls if n=='create_futures_order']))
            await d.close()

    async def test_offline_startup_does_not_block_other_worker(self):
        with tempfile.TemporaryDirectory() as folder:
            gate,okx=AsyncMock(),AsyncMock()
            okx.execute_many.return_value=[]
            d=ActionDispatcher(Path(folder)/'q.sqlite3',{'GATE':gate,'OKX':okx})
            d.startup['GATE']=AsyncMock(side_effect=RuntimeError('offline'))
            from live.trading_message_parser import parse_message
            await d.dispatch(parse_message(TEXT,message_id=1480),'one')
            with self.assertLogs('live.dispatcher',level='ERROR'):
                d.start()
                for _ in range(50):
                    if okx.execute_many.await_count:break
                    await asyncio.sleep(.01)
                okx.execute_many.assert_awaited_once()
                gate.execute_many.assert_not_awaited()
                await d.close()

class LoggingTests(unittest.TestCase):
    def test_structured_log_has_context_and_escapes_multiline(self):
        rec=logging.LogRecord('live.runner',logging.INFO,'',1,'text=%s',('line1\nline2',),None)
        rec.event='MESSAGE_RECEIVED';rec.fields={'message_id':1482}
        et=exchange_context.set('OKX');jt=job_context.set('job')
        try:ContextFilter().filter(rec)
        finally:exchange_context.reset(et);job_context.reset(jt)
        result=JsonFormatter().format(rec)
        self.assertEqual(1,len(result.splitlines()))
        obj=json.loads(result)
        self.assertEqual('OKX',obj['exchange']);self.assertEqual('job',obj['job_id'])
        self.assertEqual(1482,obj['message_id'])

    def test_known_secrets_and_signature_fields_are_redacted(self):
        import live.logging_setup as logs
        with patch.object(logs,'_SECRETS',('long-secret-value',)):
            record=logging.LogRecord('test',logging.ERROR,'',1,'secret long-secret-value SIGN=abc123',(),None)
            output=JsonFormatter().format(record)
        self.assertNotIn('long-secret-value',output);self.assertNotIn('abc123',output)
        self.assertIsInstance(json.loads(output),dict)

class DiagnosticsTests(unittest.TestCase):
    def module(self):
        spec=importlib.util.spec_from_file_location('collect_diagnostics',Path(__file__).resolve().parents[1]/'deploy/collect_diagnostics.py')
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module);return module

    def test_safe_paths_cannot_escape_deployment(self):
        module=self.module()
        with self.assertRaises(ValueError):module.safe_path('/etc/shadow','x')

    def test_redaction_does_not_expose_secret_in_exception_or_log(self):
        module=self.module()
        out=module.redact('API_KEY=abcd1234 secret=xyz SECRET-VALUE', ['SECRET-VALUE'])
        self.assertNotIn('abcd1234',out);self.assertNotIn('SECRET-VALUE',out)

    def test_collection_only_invokes_read_only_commands_and_marks_truncation(self):
        module=self.module()
        with tempfile.TemporaryDirectory() as folder, patch.object(module,'ROOT',Path(folder)):
            response=SimpleNamespace(stdout='ActiveState=active\nInvocationID='+'a'*32+'\nNRestarts=0')
            logs=SimpleNamespace(stdout='\n'.join(json.dumps({'MESSAGE':json.dumps({'level':'INFO','event':'JOB_COMPLETED'})}) for _ in range(3)))
            with patch.object(module.subprocess,'run',side_effect=[response,logs]) as run, patch('sys.stdout',new_callable=io.StringIO) as output:
                args=module.parser().parse_args(['--max-lines','2'])
                module.collect(args)
                self.assertTrue(json.loads(output.getvalue().splitlines()[-1])['truncated'])
                self.assertEqual(['systemctl','journalctl'],[c.args[0][0] for c in run.call_args_list])

class RecoveryExitOrderingTests(unittest.IsolatedAsyncioTestCase):
    async def test_old_recovery_file_cannot_reopen_after_a_newer_exit(self):
        from live.recovery import recover_startup_message
        from live.trading_message_parser import parse_message
        import time
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);path=root/'recover_msg.txt';path.write_text(TEXT)
            cutoff=path.stat().st_mtime
            state=StateStore(root/'state.json');gate=FakeGate()
            executor=ActionExecutor(gate,state,ExecutionConfig(True,Decimal('3'),20,4,'cross',30,600))
            action=parse_message(TEXT,message_id=1480)[0]
            await executor.execute_many((action,))
            await executor.execute_many(parse_message('비트 시장가 익절 ㄱㄱ',message_id=1482))
            gate.calls.clear()
            ok=await recover_startup_message(path,executor,consume=False,reject_exit_after=cutoff)
            self.assertTrue(ok)
            self.assertFalse(any(n=='create_futures_order' for n,_ in gate.calls))
