"""Persist standalone TP/SL identities before POST and resolve lost responses."""
from decimal import Decimal, ROUND_HALF_UP
from .exchange import ExchangeError
from .logging_setup import event


class TriggerSubmission:
    def __init__(self, executor):
        self.executor = executor
        self.state, self.gateway = executor.state, executor.gateway

    async def resume(self, key, output):
        if output['phase'] == 'submitting':
            snapshot = await self.gateway.find_price_order(output['symbol'], output['text'])
        else:
            # Repair old, definitively rejected planned triggers too. Never
            # change the persisted body of an uncertain ('submitting') POST.
            spec = await self.gateway.get_contract(output['symbol'])
            raw = Decimal(output['trigger_price'])
            step = spec.price_step
            if not raw.is_finite() or not step.is_finite() or step <= 0:
                raise RuntimeError('invalid trigger price or tick size')
            price = (raw / step).to_integral_value(rounding=ROUND_HALF_UP) * step
            if price <= 0:
                raise RuntimeError('invalid normalized trigger price')
            if price != raw:
                event('TRIGGER_PRICE_NORMALIZED', symbol=output['symbol'],
                      signal_id=output['signal_id'], raw_price=str(raw),
                      price=str(price), price_step=str(step))
            if output.get('replace_existing') and not output.get('replace_after_acceptance'):
                await self.executor._cancel_stored_orders(signal_id=output['signal_id'],
                    symbols=(output['symbol'],), kinds=(output['kind'],))
            output['trigger_price'] = str(price)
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
        order_id = str(snapshot.get('id_string') or snapshot['id'])
        if output.get('replace_after_acceptance'):
            await self.executor._cancel_stored_orders(signal_id=output['signal_id'],
                symbols=(output['symbol'],), kinds=(output['kind'],), exclude_order_id=order_id)
        self.state.add_order(output['text'][2:], output['signal_id'], output['symbol'], output['kind'],
                             order_id,
                             trigger_price=output['trigger_price'], position_size=output['position_size'],
                             fraction=output['fraction'], rule=output['rule'],
                             close_position=output['kind'] == 'STOP' and Decimal(output['fraction']) >= 1)
        if output.get('entry_field'):
            self.state.patch_signal(output['signal_id'], **{output['entry_field']: output['entry_value']})
            event('ENTRY_PROTECTION_APPLIED', signal_id=output['signal_id'], symbol=output['symbol'],
                  kind=output['kind'], price=output['trigger_price'],
                  order_id=snapshot.get('id_string') or snapshot['id'])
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
