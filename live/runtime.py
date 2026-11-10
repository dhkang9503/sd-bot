"""Independent exchange startup and multi-exchange recovery receipts."""
from __future__ import annotations
import asyncio
import hashlib
import time
from .config import PROJECT_ROOT
from .logging_setup import event, exchange_context
from .recovery import recover_startup_message


async def recover_exchanges(settings, dispatcher, runner):
    path = PROJECT_ROOT / 'recover_msg.txt'
    try:
        body, stat = path.read_bytes(), path.stat()
        recovery_key = hashlib.sha256(body + str(stat.st_mtime_ns).encode()).hexdigest()
    except FileNotFoundError:
        body = recovery_key = None
    with dispatcher.db:
        dispatcher.db.execute('CREATE TABLE IF NOT EXISTS recovery_receipts '
                              '(recovery_key TEXT, exchange TEXT, PRIMARY KEY(recovery_key,exchange))')
    history_lock = asyncio.Lock()
    history = None
    async def load(limit):
        nonlocal history
        async with history_lock:
            if history is None:
                history = await runner.recent_messages(limit)
            return history

    async def bootstrap(name):
        executor = dispatcher.executors[name]
        gateway = executor.gateway
        if name == 'OKX':
            await gateway.validate_account()
            await asyncio.gather(gateway.get_contract('BTCUSDT'), gateway.get_contract('ETHUSDT'))
        # Read balance even in dry-run if credentials exist; no exchange mutation.
        if getattr(gateway, 'api_key', None):
            account = await gateway.get_account()
            event('ACCOUNT_SNAPSHOT', account=account)
        await executor.resume_market_exits()
        try:
            await executor.maintain_profit_transfers()
        except Exception as exc:
            # An unresolved transfer must not stop this worker from receiving
            # a queued market exit. Only new entries wait for settlement.
            event('PROFIT_STARTUP_PENDING', destination=name, error=str(exc))
        await executor.resume_entry_protections()
        if not executor.profit.enabled or not executor.profit.pending():
            await executor.resume_entry_submissions()
        else:
            event('ENTRY_RECOVERY_WAITING_FOR_PROFIT', destination=name)
        await executor.resume_entry_amendments()
        if body is None:
            return
        already = dispatcher.db.execute('SELECT 1 FROM recovery_receipts WHERE recovery_key=? AND exchange=?',
                                        (recovery_key, name)).fetchone()
        if not already:
            success = await recover_startup_message(path, executor, load_recent_messages=load, consume=False, reject_exit_after=stat.st_mtime)
            if not success:
                event('RECOVERY_RETAINED', destination=name, reason='not completed')
                return
            with dispatcher.db:
                dispatcher.db.execute('INSERT OR IGNORE INTO recovery_receipts VALUES (?,?)', (recovery_key, name))
        done = {r[0] for r in dispatcher.db.execute('SELECT exchange FROM recovery_receipts WHERE recovery_key=?',
                                                   (recovery_key,))}
        if set(dispatcher.executors) <= done:
            try:
                # Never delete a newly replaced recovery instruction.
                if path.read_bytes() == body and path.stat().st_mtime_ns == stat.st_mtime_ns:
                    path.unlink()
                    event('RECOVERY_ALL_COMPLETED', exchanges=sorted(done))
            except FileNotFoundError:
                pass
    for name in dispatcher.executors:
        dispatcher.startup[name] = lambda n=name: bootstrap(n)


async def heartbeat(dispatcher, runner):
    while True:
        for name in dispatcher.executors:
            worker = dispatcher.tasks.get(name)
            counts = dict(dispatcher.db.execute('SELECT status,count(*) FROM jobs WHERE exchange=? GROUP BY status', (name,)).fetchall())
            event('EXECUTOR_HEALTH', destination=name, jobs=counts, ready=dispatcher.ready.get(name, False),
                  worker_alive=worker is not None and not worker.done(), active_job=dispatcher.current.get(name),
                  last_completed=dispatcher.last_completed.get(name), last_received=getattr(runner, 'last_received', None))
        await asyncio.sleep(30)

