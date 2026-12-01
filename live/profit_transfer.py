"""Closed-position profit settlement and write-ahead internal transfers.

Called only inside the exchange executor's lock. An entry enrolls before its
first order POST; deployment never enrolls an existing position or old journal.
"""
from __future__ import annotations

import asyncio
import hashlib
import logging
import time
import uuid
from decimal import Decimal, InvalidOperation, ROUND_DOWN

from .exchange import ExchangeError
from .logging_setup import event


TERMINAL = {'confirmed', 'no_transfer', 'unfilled'}
QUANTUM = Decimal('0.00000001')


def number(value) -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise RuntimeError('invalid profit settlement number') from exc
    if not result.is_finite():
        raise RuntimeError('non-finite profit settlement number')
    return result


class ProfitTransfer:
    def __init__(self, executor):
        self.executor = executor
        self.state, self.gateway = executor.state, executor.gateway

    @property
    def enabled(self):
        return self.executor.config.live_trading and self.executor.config.profit_transfer_enabled

    def new_record(self, action):
        if not self.enabled:
            return None
        identity = uuid.uuid4().hex
        return {'id': identity, 'client_id': 'sdp' + identity[:29],
                'signal_id': action.signal_id, 'symbol': action.symbols[0],
                'side': action.side.value, 'started_at': time.time(),
                'exclude_pre_entry_closes': True,
                'excluded_order_ids': [o['gate_order_id'] for o in self.state.entry_orders(action.signal_id)],
                'pct': str(self.executor.config.profit_transfer_pct),
                'phase': 'tracking', 'ever_position': False}

    def save(self, ledger, record, **changes):
        record.update(changes, updated_at=time.time())
        ledger['records'][record['id']] = record
        self.state.save_profit_transfers(ledger)

    def log(self, name, record, **fields):
        event(name, signal_id=record['signal_id'], symbol=record['symbol'],
              settlement_id=record['id'], phase=record['phase'], **fields)

    def entries(self, record, *, before_orders=None):
        excluded = set(record.get('excluded_order_ids', ()))
        return [o for o in self.state.entry_orders(record['signal_id'])
                if o.get('gate_order_id') not in excluded
                and (before_orders is None or o.get('gate_order_id') in before_orders)]

    def matching_history(self, record, rows, *, before=None):
        """Use the latest cumulative snapshot per opening lifecycle, not every row.

        posId alone is not a lifecycle identity (OKX reuses it). The opening
        timestamp is mandatory; older positions never qualify by close time.
        """
        selected = {}
        lower = int(record['started_at'])
        for row in rows:
            if row['side'] != record['side'] or row['symbol'] != record['symbol']:
                continue
            opened, closed = number(row['opened_at']), number(row['closed_at'])
            if opened < lower or closed < opened or closed > Decimal(str(time.time() + 5)):
                continue
            if record.get('exclude_pre_entry_closes') and closed <= Decimal(str(record['started_at'])):
                continue
            if record.get('history_until') is not None and closed > Decimal(str(record['history_until'])):
                continue
            # Gate only reports second-level times. An ambiguous boundary
            # belongs in review rather than in the earlier record's profit.
            if before is not None and closed >= int(before):
                continue
            key = row['key']
            if key in record.get('excluded_history_keys', ()):
                continue
            if key not in selected or closed > number(selected[key]['closed_at']):
                selected[key] = row
            elif closed == number(selected[key]['closed_at']) and row != selected[key]:
                raise RuntimeError('conflicting position-history snapshots')
        return list(selected.values())

    async def _history(self, record, *, before=None):
        rows = await self.gateway.get_closed_positions(record['symbol'], record['started_at'])
        return self.matching_history(record, rows, before=before)

    async def _refresh_closed_entry(self, amender, order):
        try:
            await amender.refresh(order)
        except ExchangeError as exc:
            check = getattr(self.gateway, 'has_entry_order_fills', None)
            age = time.time() - order.get('created_at', 0)
            # Only after _flat_and_clear and a confirmed position lifecycle.
            # Never infer fills from a missing order or use an old timestamp
            # outside the personal-trade API's history window.
            if (not check or exc.status != 404 or exc.label != 'ORDER_NOT_FOUND'
                    or order.get('status') != 'CANCELLED' or not order.get('fill_known')
                    or order.get('filled_quantity') != 0 or not 0 <= age <= 90 * 86400
                    or not order.get('size') or not order.get('price')):
                raise
            order_id = order['gate_order_id']
            if await check(order['symbol'], order_id):
                raise
            if not self.state.observe_entry_order(order['local_id'], {
                'id_string': order_id, 'size': order['size'], 'left': order['size'],
                'price': order['price'], 'status': 'finished', 'finish_as': 'no_fills_confirmed',
            }):
                raise
            event('GATE_CANCELLED_ENTRY_NO_FILLS_CONFIRMED', signal_id=order['signal_id'], order_id=order_id)

    async def _flat_and_clear(self):
        # Cross margin is account-wide: don't take collateral from another
        # supported position or from manual orders. Never cancel manual orders.
        for symbol in ('BTCUSDT', 'ETHUSDT'):
            position, limits, triggers = await asyncio.gather(
                self.gateway.get_position(symbol), self.gateway.get_open_futures_orders(symbol),
                self.gateway.get_open_price_orders(symbol))
            if number(position['size']) != 0 or limits or triggers:
                return False
        return not (self.state.entry_submissions() or self.state.entry_amendments()
                    or self.state.trigger_submissions()
                    or any(not t['done'] for j in self.state.market_exits().values() for t in j['targets']))

    async def _cleanup(self, record):
        from .market_exit import MarketExiter
        from .trading_message_parser import Action, ActionType, TargetKind
        active = self.state.active_signal_for_symbol(record['symbol'])
        if active and active['signal_id'] != record['signal_id']:
            raise RuntimeError('another signal owns the position during profit settlement')
        action = Action(type=ActionType.CLOSE_MARKET, source_message_id=record['signal_id'],
                        target=TargetKind.SIGNAL, signal_id=record['signal_id'],
                        symbols=(record['symbol'],), fraction=Decimal('1'),
                        reason='PROFIT_POSITION_ENDED_' + record['id'])
        exiter = MarketExiter(self.executor)
        fingerprint, journal, _ = await exiter.prepare(action, (record['symbol'],), ())
        journal['profit_settlement_id'] = record['id']
        exiter.save(journal)
        await exiter.run(fingerprint, journal, recovering=True)
        self.log('PROFIT_EXIT_CLEANED', record)

    async def _prepare(self, ledger, record, *, newer_start=None, before_orders=None):
        active = self.state.active_signal_for_symbol(record['symbol'])
        cleanup_allowed = newer_start is None and (active is None or active['signal_id'] == record['signal_id'])
        if cleanup_allowed and record['phase'] == 'settling':
            from .market_exit import MarketExiter
            for key, journal in self.state.market_exits().items():
                if journal.get('profit_settlement_id') == record['id']:
                    await MarketExiter(self.executor).run(key, journal, recovering=True)
        owner = self.state.get_signal(record['signal_id'])
        if owner is None:
            raise RuntimeError('profit tracking signal is missing')
        if cleanup_allowed:
            position = await self.gateway.get_position(record['symbol'])
            size = number(position['size'])
            if size:
                if owner['status'] in {'ACTIVE', 'PARTIAL'}:
                    direction = 1 if record['side'] == 'LONG' else -1
                    if size * direction < 0:
                        raise RuntimeError('profit tracking position direction changed')
                    if not record['ever_position']:
                        self.save(ledger, record, ever_position=True)
                return
        owns_open_orders = cleanup_allowed and bool(self.state.open_orders(signal_id=record['signal_id']))
        needs_cleanup = cleanup_allowed and (owns_open_orders or owner['status'] in {'ACTIVE', 'PARTIAL'})
        rows = await self._history(record, before=newer_start)
        complete = rows and all(r['fully_closed'] for r in rows)
        if record['phase'] == 'tracking':
            # A flat, wholly unfilled grid must keep waiting. A completed
            # history record distinguishes native TP/SL/manual exit from it.
            if cleanup_allowed and not complete and owner['status'] in {'ACTIVE', 'PARTIAL'}:
                limits = await self.gateway.get_open_futures_orders(record['symbol'])
                filled = record['ever_position'] or any(
                    o.get('filled_quantity') for o in self.entries(record, before_orders=before_orders))
                if not filled and (limits or str(record['signal_id']) in self.state.entry_submissions()):
                    return
            self.save(ledger, record, phase='settling', ended_at=time.time())
            self.log('PROFIT_SETTLEMENT_STARTED', record)
        if not complete:
            # Only skip an unfilled plan with confirmed terminal entry states.
            # Missing history after any fill must remain pending, never guessed.
            from .entry_amendment import EntryAmender
            entries = self.entries(record, before_orders=before_orders)
            for order in entries:
                await EntryAmender(self.executor).refresh(order)
            entries = self.entries(record, before_orders=before_orders)
            initial_pending = str(record['signal_id']) in self.state.entry_submissions()
            if (not record['ever_position'] and not initial_pending
                    and all(o.get('fill_known') and o.get('exchange_status') == 'finished'
                            and not o.get('filled_quantity') for o in entries)):
                if needs_cleanup:
                    await self._cleanup(record)
                self.save(ledger, record, phase='unfilled', net_pnl='0', amount='0')
                self.log('PROFIT_SETTLEMENT_UNFILLED', record)
            else:
                self.log('PROFIT_HISTORY_PENDING', record)
            return
        # Cleanup may race another entry fill. Re-read history and exposure
        # afterwards, including any extra closed lifecycle from that cleanup.
        if needs_cleanup:
            await self._cleanup(record)
        if record.get('history_until') is None:
            # Never credit a later unrelated manual lifecycle to this record.
            # Only actual cleanup may extend the initial flat observation.
            self.save(ledger, record, history_until=time.time() if needs_cleanup else record['ended_at'])
        if not await self._flat_and_clear():
            self.log('PROFIT_ACCOUNT_NOT_CLEAR', record)
            return
        final_rows = await self._history(record, before=newer_start)
        if not final_rows or not all(r['fully_closed'] for r in final_rows):
            self.log('PROFIT_HISTORY_PENDING', record)
            return
        from .entry_amendment import EntryAmender
        amender = EntryAmender(self.executor)
        for order in self.entries(record, before_orders=before_orders):
            await self._refresh_closed_entry(amender, order)
        entries = self.entries(record, before_orders=before_orders)
        if not entries or any(o.get('exchange_status') != 'finished' for o in entries):
            self.log('PROFIT_FILL_AUDIT_PENDING', record)
            return
        filled = sum((number(o['filled_quantity']) for o in entries), Decimal('0'))
        closed = sum((number(r['closed_quantity']) for r in final_rows), Decimal('0'))
        if filled != closed or filled <= 0:
            self.log('PROFIT_HISTORY_VOLUME_PENDING', record, filled_quantity=str(filled),
                     closed_quantity=str(closed))
            return
        # Require a stable history read on a later tick before moving money:
        # a final market fill/fee may not yet be reflected in the history API.
        snapshot = sorted(final_rows, key=lambda r: r['key'])
        if record.get('history_snapshot') != snapshot:
            self.save(ledger, record, history_snapshot=snapshot, history_seen_at=time.time())
            self.log('PROFIT_HISTORY_CONFIRMING', record)
            return
        if time.time() - record['history_seen_at'] < 2:
            return
        # Accounting and the transfer intent are persisted together. A crash
        # cannot book the same close twice or forget an outstanding entitlement.
        zero = Decimal('0')
        position_pnls = [number(r['net_pnl']) for r in snapshot]
        net = sum(position_pnls, zero)
        cumulative = number(ledger['cumulative_pnl']) + net
        high_water = number(ledger['high_water'])
        basis = self.executor.config.profit_transfer_basis
        if basis == 'position':
            # Each deduplicated lifecycle already includes partial exits and
            # fees. A separately closed losing position never offsets it.
            new_profit = sum((max(zero, pnl) for pnl in position_pnls), zero)
        else:
            new_profit = max(zero, cumulative - high_water)
        entitlement = new_profit * number(record['pct']) / 100 + number(ledger['carry'])
        amount = entitlement.quantize(QUANTUM, rounding=ROUND_DOWN)
        ledger.update(cumulative_pnl=str(cumulative), high_water=str(max(high_water, cumulative)),
                      carry=str(entitlement - amount))
        self.save(ledger, record, phase='planned' if amount > 0 else 'no_transfer',
                  net_pnl=str(net), new_profit=str(new_profit), amount=format(amount, 'f'),
                  profit_basis=basis, cumulative_pnl=str(cumulative), high_water=ledger['high_water'])
        self.log('PROFIT_SETTLED', record, profit_basis=basis, net_pnl=str(net), new_profit=str(new_profit),
                 amount=record['amount'], cumulative_pnl=str(cumulative), high_water=ledger['high_water'])

    async def _transfer(self, ledger, record):
        if record['phase'] == 'planned':
            if time.time() < record.get('retry_after', 0):
                return
            if not await self._flat_and_clear():
                self.log('PROFIT_ACCOUNT_NOT_CLEAR', record)
                return
            account = await self.gateway.get_account()
            if number(account['available']) < number(record['amount']):
                self.log('PROFIT_TRANSFER_INSUFFICIENT', record, amount=record['amount'])
                return
            self.save(ledger, record, phase='submitting', submitted_at=time.time())
            self.log('PROFIT_TRANSFER_REQUESTED', record, amount=record['amount'], client_id=record['client_id'])
            try:
                transfer_id = await self.gateway.transfer_profit(record['amount'], record['client_id'])
            except ExchangeError as exc:
                # Explicit business rejections can be retried. Timeouts,
                # processing responses and transport errors remain uncertain.
                if (exc.status in {400, 401, 403, 404, 422}
                        and exc.label not in {'58124', '50004', 'UNKNOWN'}):
                    self.save(ledger, record, phase='planned', error=str(exc), retry_after=time.time() + 30)
                raise
            self.save(ledger, record, transfer_id=str(transfer_id))
        if record['phase'] != 'submitting':
            return
        # Includes recovery after an accepted POST whose response was lost.
        # Gate needs its returned tx_id; without it, hold for review. OKX can
        # discover by persisted clientId. Absence never authorizes another POST.
        result = await self.gateway.get_profit_transfer(record.get('transfer_id'), record['client_id'])
        if result is None:
            self.log('PROFIT_TRANSFER_UNCONFIRMED', record, amount=record['amount'])
            return
        if (result['currency'] != 'USDT' or number(result['amount']) != number(record['amount'])
                or not result['correct_route']):
            self.log('PROFIT_TRANSFER_MISMATCH', record,
                     transfer_id=record.get('transfer_id'),
                     expected={'currency': 'USDT', 'amount': record['amount'], 'correct_route': True},
                     actual={key: result.get(key) for key in (
                         'id', 'state', 'currency', 'amount', 'correct_route', 'details')})
            raise RuntimeError('profit transfer response does not match persisted intent')
        if result['state'] == 'success':
            self.save(ledger, record, phase='confirmed', transfer_id=result['id'], error=None)
            self.log('PROFIT_TRANSFER_COMPLETED', record, amount=record['amount'], transfer_id=result['id'])
        elif result['state'] in {'fail', 'failed'}:
            attempt = record.get('attempt', 0) + 1
            next_id = hashlib.sha256(f"{record['id']}:{attempt}".encode()).hexdigest()
            self.save(ledger, record, phase='planned', transfer_id=None, attempt=attempt,
                      client_id='sdp' + next_id[:29], retry_after=time.time() + 30)
            self.log('PROFIT_TRANSFER_FAILED', record, transfer_id=result['id'])
        else:
            self.log('PROFIT_TRANSFER_UNCONFIRMED', record, transfer_id=result['id'], amount=record['amount'])

    async def tick(self):
        if not self.enabled:
            return
        ledger = self.state.profit_transfers()
        records = sorted(ledger.get('records', {}).values(), key=lambda r: r['started_at'])
        next_by_symbol = {}
        next_by_signal = {}
        boundaries = {}
        for record in reversed(records):
            boundaries[record['id']] = (next_by_symbol.get(record['symbol']),
                                        next_by_signal.get(record['signal_id']))
            next_by_symbol[record['symbol']] = record['started_at']
            # A signal ID can be reused via recover_msg. The next entry's
            # pre-entry order IDs delimit the earlier record's eligible fills.
            next_by_signal[record['signal_id']] = set(record.get('excluded_order_ids', ()))
        error = None
        for record in records:
            if record['phase'] in TERMINAL:
                continue
            try:
                if record['phase'] in {'tracking', 'settling'}:
                    newer_start, before_orders = boundaries[record['id']]
                    await self._prepare(ledger, record, newer_start=newer_start, before_orders=before_orders)
                if record['phase'] in {'planned', 'submitting'}:
                    await self._transfer(ledger, record)
            except Exception as exc:
                # A failed fsync/replace may have rolled back a state mutation.
                # Never persist the uncommitted local accounting/phase while
                # recording its error; reload the last durable intent instead.
                persisted = self.state.profit_transfers()
                durable = persisted['records'][record['id']]
                self.save(persisted, durable, error=str(exc)[:1000])
                self.log('PROFIT_SETTLEMENT_ERROR', durable, level=logging.ERROR, error=str(exc)[:1000])
                ledger = self.state.profit_transfers()
                error = error or exc
            # A high-water calculation depends on every prior result. Gate's
            # per-position amounts don't depend on an unresolved earlier close.
            if self.executor.config.profit_transfer_basis == 'high_water' and (
                    error is not None or record['phase'] not in TERMINAL | {'tracking'}):
                break
        if error is not None:
            raise error
