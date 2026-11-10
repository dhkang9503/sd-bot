"""Atomic fan-out to durable per-exchange queues and independent asyncio workers."""
from __future__ import annotations
import asyncio
import hashlib
import fcntl
import json
import logging
import sqlite3
import time
from decimal import Decimal
from pathlib import Path
from typing import Any
from .action_executor import ExecutionResult
from .state_store import action_json
from .trading_message_parser import Action, ActionType, EntryLeg, Side, TargetKind, PriceMode
from .logging_setup import event, exchange_context, job_context
from .profit_transfer import ProfitSettlementPending


class EntryInterrupted(RuntimeError):
    pass


class WorkerStopping(RuntimeError):
    pass


def decode_action(record: dict[str, Any]) -> Action:
    data = dict(record)
    data['type'] = ActionType(data['type'])
    data['target'] = TargetKind(data['target'])
    data['symbols'] = tuple(data['symbols'])
    data['side'] = Side(data['side']) if data.get('side') else None
    data['price_mode'] = PriceMode(data['price_mode']) if data.get('price_mode') else None
    for key in ('fraction', 'price', 'take_profit', 'stop_loss'):
        data[key] = Decimal(data[key]) if data.get(key) is not None else None
    data['entries'] = tuple(EntryLeg(int(leg['step']), *(Decimal(leg[k]) for k in ('low', 'high', 'weight_pct')))
                            for leg in data['entries'])
    return Action(**data)


class ActionDispatcher:
    manages_event_dedup = True

    def __init__(self, path: Path, executors: dict[str, Any], receipt_state=None):
        path.parent.mkdir(parents=True, exist_ok=True)
        self._instance_lock = path.with_name(path.name + '.lock').open('a')
        try:
            fcntl.flock(self._instance_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            self._instance_lock.close()
            raise RuntimeError('another bot process owns the execution queue')
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('PRAGMA synchronous=FULL')
        self.db.executescript('''
          CREATE TABLE IF NOT EXISTS deliveries (id TEXT PRIMARY KEY, created REAL NOT NULL);
          CREATE TABLE IF NOT EXISTS jobs (
            seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT UNIQUE NOT NULL,
            exchange TEXT NOT NULL, actions TEXT NOT NULL, priority INTEGER NOT NULL,
            restore INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL,
            created REAL NOT NULL, updated REAL NOT NULL, error TEXT, progress INTEGER NOT NULL DEFAULT 0,
            mode TEXT NOT NULL DEFAULT 'live');
        ''')
        if 'mode' not in {r[1] for r in self.db.execute('PRAGMA table_info(jobs)')}:
            self.db.execute("ALTER TABLE jobs ADD COLUMN mode TEXT NOT NULL DEFAULT 'live'")
        with self.db:
            self.db.execute("UPDATE jobs SET status='pending' WHERE status='failed'")
        self.executors = executors
        self.receipt_state = receipt_state
        self.wakes = {name: asyncio.Event() for name in executors}
        self.tasks: dict[str, asyncio.Task] = {}
        self.stopping = False
        self.current: dict[str, str] = {}
        self.last_completed: dict[str, float] = {}
        self.startup = {}
        self.ready = {}
        for name, executor in executors.items():
            executor.checkpoint = lambda signal_id, symbol, n=name: self.checkpoint(n, signal_id, symbol)

    def mode(self, name):
        executor = self.executors[name]
        if getattr(executor.config, 'live_trading', False) is not True:
            return 'dry'
        return 'demo' if getattr(executor.gateway, 'demo', False) is True else 'live'

    def has_delivery(self, key: str) -> bool:
        if self.db.execute('SELECT 1 FROM deliveries WHERE id=?', (key,)).fetchone():
            return True
        # Respect message bodies processed by the pre-queue deployment.
        if self.receipt_state:
            events = self.receipt_state._data['events']
            prefix, digest = key.rsplit(':', 1)
            return key in events or any(k.startswith(prefix + ':') and k.endswith(':' + digest) for k in events)
        return False

    async def dispatch(self, actions: tuple[Action, ...], delivery_key: str, *, restore_entry=False) -> bool:
        serialized = '[' + ','.join(action_json(action) for action in actions) + ']'
        priority = 0 if any(a.type is ActionType.CLOSE_MARKET for a in actions) else 1
        now = time.time()
        with self.db:
            cursor = self.db.execute('INSERT OR IGNORE INTO deliveries VALUES (?,?)', (delivery_key, now))
            if not cursor.rowcount:
                return False
            for name in self.executors:
                job_id = hashlib.sha256((name + ':' + delivery_key).encode()).hexdigest()[:24]
                self.db.execute('INSERT INTO jobs(id,exchange,actions,priority,restore,status,created,updated,mode) '
                                'VALUES (?,?,?,?,?,?,?,?,?)',
                                (job_id, name, serialized, priority, int(restore_entry), 'pending', now, now, self.mode(name)))
        for name, wake in self.wakes.items():
            event('JOB_ENQUEUED', destination=name, delivery_key=delivery_key, priority=priority)
            wake.set()
        return True

    async def execute_many(self, actions, *, restore_entry=False):
        key = 'actions:' + hashlib.sha256(''.join(action_json(a) for a in actions).encode()).hexdigest()
        await self.dispatch(actions, key, restore_entry=restore_entry)
        return [ExecutionResult(a.type, 'queued', 'persisted for all enabled exchanges') for a in actions]

    def start(self):
        for name in self.executors:
            self.tasks[name] = asyncio.create_task(self.worker(name), name='executor-' + name)

    async def checkpoint(self, name: str, signal_id: int, symbol: str):
        # Yield after a confirmed order, never cancel an in-flight HTTP request.
        await asyncio.sleep(0)
        if self.stopping:
            raise WorkerStopping('stopping at a persisted entry boundary')
        rows = self.db.execute("SELECT actions FROM jobs WHERE exchange=? AND priority=0 AND status IN ('pending','running') AND id != ? AND mode=?", (name, self.current.get(name, ''), self.mode(name)))
        for row in rows:
            for record in json.loads(row['actions']):
                a = decode_action(record)
                if a.type is not ActionType.CLOSE_MARKET:
                    continue
                if ((a.target is TargetKind.SIGNAL and a.signal_id == signal_id)
                        or (a.target is TargetKind.SYMBOLS and symbol in a.symbols)
                        or a.target is TargetKind.ALL_ACTIVE):
                    event('ENTRY_YIELDED_TO_EXIT', signal_id=signal_id, symbol=symbol)
                    raise EntryInterrupted('exit queued; entry paused at a confirmed order boundary')

    def invalidate_older(self, name, row, actions):
        def symbols(action):
            if action.symbols:
                return set(action.symbols)
            if action.target is TargetKind.ALL_ACTIVE:
                return {'BTCUSDT','ETHUSDT'}
            signal = self.executors[name].state.get_signal(action.signal_id) if action.signal_id is not None else None
            return {signal['symbol']} if signal else set()
        targets = set().union(*(symbols(a) for a in actions if a.type is ActionType.CLOSE_MARKET))
        if not targets:
            return
        prior = self.db.execute("SELECT id,actions FROM jobs WHERE exchange=? AND seq<? AND status IN ('pending','failed','running') AND mode=?",
                                (name,row['seq'], self.mode(name))).fetchall()
        with self.db:
            for item in prior:
                old = tuple(decode_action(a) for a in json.loads(item['actions']))
                if any(symbols(a) & targets for a in old):
                    self.db.execute("UPDATE jobs SET status='superseded',error='newer exit completed',updated=? WHERE id=?",
                                    (time.time(),item['id']))
                    event('JOB_SUPERSEDED_BY_EXIT', superseded_job=item['id'])

    def next_job(self, name):
        # A claimed job surviving a crash is retried using exchange journals.
        return self.db.execute("SELECT * FROM jobs WHERE exchange=? AND status IN ('pending','running') AND mode=? "
                               'ORDER BY priority,seq LIMIT 1', (name,self.mode(name))).fetchone()

    def invalidate_entry_revisions(self, name, row, actions):
        signals = {a.signal_id for a in actions if a.type is ActionType.UPSERT_ENTRY_PLAN}
        if not signals:
            return
        prior = self.db.execute("SELECT id,actions FROM jobs WHERE exchange=? AND seq<? "
            "AND status IN ('pending','failed') AND mode=?", (name, row['seq'], self.mode(name))).fetchall()
        with self.db:
            for item in prior:
                old = tuple(decode_action(a) for a in json.loads(item['actions']))
                if old and all(a.type is ActionType.UPSERT_ENTRY_PLAN and a.signal_id in signals for a in old):
                    self.db.execute("UPDATE jobs SET status='superseded',error='newer entry revision completed',updated=? WHERE id=?",
                                    (time.time(), item['id']))
                    event('ENTRY_REVISION_SUPERSEDED', superseded_job=item['id'])

    async def maintain_profit(self, name):
        executor = self.executors[name]
        if getattr(executor.config, 'profit_transfer_enabled', False) is not True:
            return
        # A queued market exit always goes first. Settlement uses this same
        # worker, not a concurrent task touching the trading account.
        row = self.next_job(name)
        if row is not None and row['priority'] == 0:
            return
        try:
            await executor.maintain_profit_transfers()
        except Exception:
            logging.getLogger(__name__).exception('PROFIT_MAINTENANCE_FAILED')

    async def wait_for_work(self, name):
        try:
            await asyncio.wait_for(self.wakes[name].wait(), timeout=30)
        except asyncio.TimeoutError:
            pass

    async def worker(self, name):
        token = exchange_context.set(name)
        executor = self.executors[name]
        try:
            while not self.stopping:
                if not self.ready.get(name, False):
                    try:
                        if name in self.startup:
                            await self.startup[name]()
                        self.ready[name] = True
                        event('EXECUTOR_READY')
                    except EntryInterrupted:
                        self.ready[name] = True
                    except Exception:
                        logging.getLogger(__name__).exception('EXECUTOR_STARTUP_FAILED')
                        try:
                            await asyncio.wait_for(self.wakes[name].wait(), timeout=30)
                            self.wakes[name].clear()
                        except asyncio.TimeoutError:
                            pass
                        continue
                self.wakes[name].clear()
                row = self.next_job(name)
                if row is None:
                    await self.maintain_profit(name)
                    # Recheck after maintenance awaits: dispatch() may have
                    # enqueued an exit while the settlement API was running.
                    if self.next_job(name) is None:
                        await self.wait_for_work(name)
                    continue
                self.current[name] = row['id']
                jt = job_context.set(row['id'])
                with self.db:
                    self.db.execute("UPDATE jobs SET status='running',updated=? WHERE id=?", (time.time(), row['id']))
                event('JOB_STARTED', queue_wait_ms=(time.time()-row['created'])*1000)
                try:
                    actions = tuple(decode_action(r) for r in json.loads(row['actions']))
                    # Persist batch progress: a completed CLOSE followed by a failed
                    # stop update must not execute the partial reduction twice.
                    results = []
                    for index in range(row['progress'], len(actions)):
                        if actions[index].type is ActionType.CLOSE_MARKET:
                            batch = actions[index:]
                            results.extend(await executor.execute_many(batch, restore_entry=bool(row['restore'])))
                            progress = len(actions)
                        else:
                            results.extend(await executor.execute_many((actions[index],), restore_entry=bool(row['restore'])))
                            progress = index + 1
                        with self.db:
                            self.db.execute('UPDATE jobs SET progress=?,updated=? WHERE id=?', (progress, time.time(), row['id']))
                        if progress == len(actions):
                            break
                    status, error = 'done', None
                    self.invalidate_entry_revisions(name, row, actions)
                    empty_full_exit = (any(r.action_type is ActionType.CLOSE_MARKET and r.status == 'ignored'
                                           for r in results)
                        and any(a.type is ActionType.CLOSE_MARKET and (a.fraction or Decimal('1')) >= 1
                                and a.target in {TargetKind.ALL_ACTIVE, TargetKind.SYMBOLS} for a in actions))
                    # An entry awaiting profit settlement has no orders yet.
                    # A full exit still supersedes it when the account is flat.
                    if empty_full_exit or any(r.action_type is ActionType.CLOSE_MARKET and r.status == 'executed' for r in results):
                        self.invalidate_older(name, row, actions)
                    event('JOB_COMPLETED' , results=[f'{r.action_type.value}:{r.status}' for r in results])
                    self.last_completed[name] = time.time()
                except WorkerStopping as exc:
                    status, error = 'pending', str(exc)
                except EntryInterrupted as exc:
                    status, error = 'superseded', str(exc)
                    event('JOB_SUPERSEDED', reason=error)
                except ProfitSettlementPending as exc:
                    status, error = 'pending', str(exc)
                    event('JOB_WAITING_FOR_PROFIT_SETTLEMENT', reason=error)
                except Exception as exc:
                    status, error = 'failed', str(exc)
                    logging.getLogger(__name__).exception('JOB_FAILED')
                with self.db:
                    self.db.execute('UPDATE jobs SET status=?,error=?,updated=? WHERE id=?',
                                    (status, error, time.time(), row['id']))
                self.current.pop(name, None)
                job_context.reset(jt)
                if not self.stopping:
                    if status == 'pending' and error:
                        await self.wait_for_work(name)
                    else:
                        await self.maintain_profit(name)
        finally:
            exchange_context.reset(token)

    async def drain(self):
        while any(self.next_job(name) is not None for name in self.executors) or self.current:
            await asyncio.sleep(0.01)

    async def close(self):
        self.stopping = True
        # Graceful stop waits for an in-flight operation and persisted boundary.
        for wake in self.wakes.values():
            wake.set()
        if self.tasks:
            await asyncio.gather(*self.tasks.values(), return_exceptions=True)
        self.db.close()
        self._instance_lock.close()

