"""Persist standalone TP/SL identities before POST and resolve lost responses."""
from decimal import Decimal
from .exchange import ExchangeError


class TriggerSubmission:
    def __init__(self, executor):
        self.executor = executor
        self.state, self.gateway = executor.state, executor.gateway

    async def resume(self, key, output):
        if output['phase'] == 'submitting':
            snapshot = await self.gateway.find_price_order(output['symbol'], output['text'])
        else:
            output['phase'] = 'submitting'
            self.state.save_trigger_submission(key, output)
            try:
                snapshot = await self.gateway.create_price_order(
                    symbol=output['symbol'], position_size=Decimal(output['position_size']),
                    trigger_price=Decimal(output['trigger_price']), fraction=Decimal(output['fraction']),
                    text=output['text'], margin_mode=self.executor.config.margin_mode,
                    expiration=self.executor.config.trigger_expiration_seconds,
                    rule=output['rule'], trigger_kind=output['kind'])
            except ExchangeError as exc:
                if 400 <= exc.status < 500 and exc.status not in {408,409}:
                    output['phase'] = 'planned'
                    self.state.save_trigger_submission(key, output)
                raise
        self.state.add_order(output['text'][2:], output['signal_id'], output['symbol'], output['kind'],
                             snapshot.get('id_string') or snapshot['id'])
        self.state.complete_operation('trigger:' + key)
        self.state.save_trigger_submission(key, None)
        return snapshot

    async def abandon(self, signal_id, symbol):
        # Discover uncertain triggers but do not create a pending one on exit.
        for key, output in self.state.trigger_submissions().items():
            if output['symbol'] != symbol or (signal_id is not None and output['signal_id'] != signal_id):
                continue
            if output['phase'] == 'submitting':
                snapshot = await self.gateway.find_price_order(symbol, output['text'])
                self.state.add_order(output['text'][2:], output['signal_id'], symbol, output['kind'], snapshot['id'])
            self.state.save_trigger_submission(key, None)
