"""Initial grid write-ahead journal. Never blindly retry an uncertain POST."""
from __future__ import annotations
from decimal import Decimal
from typing import Any
from .exchange import ExchangeError
from .logging_setup import event


class EntrySubmission:
    def __init__(self, executor):
        self.executor = executor
        self.state, self.gateway = executor.state, executor.gateway

    def save(self, journal):
        self.state.save_entry_submission(journal['signal_id'], journal)

    async def bind(self, journal, output, snapshot):
        from .action_executor import ExecutionRejected
        if (snapshot.get('text') != 't-' + output['local_id']
                or int(snapshot.get('size', 0)) != output['size']
                or Decimal(str(snapshot.get('price', '0'))) != Decimal(output['price'])):
            raise ExecutionRejected('initial order lookup conflicts with persisted intent')
        self.state.add_order(output['local_id'], journal['signal_id'], journal['symbol'], 'ENTRY',
                             snapshot.get('id_string') or snapshot['id'],
                             **{k: output[k] for k in ('step', 'grid_index', 'size', 'price', 'take_profit', 'stop_loss')})
        if not self.state.observe_entry_order(output['local_id'], snapshot):
            raise ExecutionRejected('initial order acknowledgement has unknown fill state')
        event('ORDER_ACKNOWLEDGED', signal_id=journal['signal_id'], operation_id=output['local_id'],
              order_id=snapshot.get('id_string') or snapshot.get('id'), step=output['step'],
              grid_index=output['grid_index'], size=output['size'], price=output['price'],
              status=snapshot.get('status'), remaining=snapshot.get('left'))
        output['phase'] = 'acknowledged'
        self.save(journal)

    async def discover(self, journal):
        for output in journal['outputs']:
            if output['phase'] == 'submitting':
                snapshot = await self.gateway.get_futures_order('t-' + output['local_id'])
                await self.bind(journal, output, snapshot)

    async def resume(self, signal_id: int) -> int:
        from .action_executor import ExecutionRejected
        journal = self.state.entry_submissions().get(str(signal_id))
        if journal is None:
            return 0
        if journal.get('abandoned'):
            raise ExecutionRejected('initial submission has unresolved identity; review required')
        await self.discover(journal)
        signal = self.state.get_signal(signal_id)
        if not signal or signal.get('entry_edit_disabled') or signal['status'] not in {'ACTIVE', 'PARTIAL'}:
            raise ExecutionRejected('initial entry no longer active')
        spec = await self.gateway.get_contract(journal['symbol'])
        planned = [o for o in journal['outputs'] if o['phase'] == 'planned']
        await self.executor.check_order_capacity(journal['symbol'], spec, len(planned))
        for output in journal['outputs']:
            if output['phase'] == 'acknowledged':
                continue
            await self.executor.entry_checkpoint(signal_id, journal['symbol'])
            output['phase'] = 'submitting'
            self.save(journal)
            try:
                snapshot = await self.gateway.create_futures_order(
                    symbol=journal['symbol'], size=output['size'], price=Decimal(output['price']),
                    tif='gtc', text='t-' + output['local_id'], reduce_only=False, close=False,
                    margin_mode=self.executor.config.margin_mode,
                    take_profit=Decimal(output['take_profit']) if output.get('take_profit') else None,
                    stop_loss=Decimal(output['stop_loss']) if output.get('stop_loss') else None)
            except ExchangeError as exc:
                if 400 <= exc.status < 500 and exc.status not in {408, 409}:
                    output['phase'] = 'planned'
                    self.save(journal)
                raise
            await self.bind(journal, output, snapshot)
            await self.executor.entry_checkpoint(signal_id, journal['symbol'])
        self.state.save_entry_submission(signal_id, None)
        event('ENTRY_SUBMISSION_COMPLETED', signal_id=signal_id, order_count=len(journal['outputs']))
        return len(journal['outputs'])

    async def abandon(self, signal_id: int) -> None:
        journal = self.state.entry_submissions().get(str(signal_id))
        if journal is None:
            return
        try:
            await self.discover(journal)
        except Exception:
            journal['abandoned'] = True
            self.save(journal)
            raise
        self.state.save_entry_submission(signal_id, None)
